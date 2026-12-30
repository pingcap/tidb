// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ingestor/ingestctrl/region_job.go`: peer writes and leader ingest.
use crate::{Error, Result, local::Ingestor};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tidb_br::logutil;
pub use tidb_br::restore::split::RegionInfo;
use tidb_br::restore::split::{SplitAndScatter, SplitClient as _};
use tidb_driver_error::panic_recovery::{as_std_error, ErrorGroupWithRecover};
use tidb_goruntime::sync::Mutex;
use tidb_ingestor_engineapi::{IngestData, Range};
use tidb_log::Field;
use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_proto::{errorpb, import_sstpb as sst, kvrpcpb, metapb};
use tikv_client::request::{EncodeKeyspace, KeyMode, Keyspace};

/// Go `sst.ImportSST_WriteClient`: the write stream to one store. Dropping it
/// before it is closed gives up the write.
pub trait WriteStream {
    /// Go `SendMsg`.
    fn send_msg(&mut self, ctx: &Context, request: sst::WriteRequest) -> Result<()>;
    /// Go `CloseAndRecv`.
    fn close_and_recv(self: Box<Self>, ctx: &Context) -> Result<sst::WriteResponse>;
}

/// The stream of a client that writes a store's requests at once.
struct BufferedWriteStream<'a> {
    requests: Vec<sst::WriteRequest>,
    write: Box<dyn FnOnce(Vec<sst::WriteRequest>) -> Result<sst::WriteResponse> + 'a>,
}
impl WriteStream for BufferedWriteStream<'_> {
    fn send_msg(&mut self, _: &Context, request: sst::WriteRequest) -> Result<()> {
        self.requests.push(request);
        Ok(())
    }
    fn close_and_recv(self: Box<Self>, _: &Context) -> Result<sst::WriteResponse> {
        (self.write)(self.requests)
    }
}

/// A gRPC write stream, whose call runs on the store's runtime.
struct RemoteWriteStream<'a, S: tikv_client::PdClient> {
    store: &'a tidb_kv::driver::tikv_store::TikvStore<S>,
    /// The request side; closing it ends the stream.
    requests: Option<tokio::sync::mpsc::Sender<sst::WriteRequest>>,
    call: tokio::task::JoinHandle<std::result::Result<sst::WriteResponse, tonic::Status>>,
    /// The response of a store that answered before the stream was closed.
    response: Option<sst::WriteResponse>,
}
impl<S: tikv_client::PdClient> RemoteWriteStream<'_, S> {
    /// Go `RecvMsg`.
    fn recv_msg(&mut self, ctx: &Context) -> Result<sst::WriteResponse> {
        let call = &mut self.call;
        self.store.block_on(under_ctx(ctx, async move {
            match call.await {
                Ok(response) => response.map_err(|e| Error::Source(std::sync::Arc::new(e))),
                Err(e) => Err(Error::Other(e.to_string())),
            }
        }))
    }
}
impl<S: tikv_client::PdClient> WriteStream for RemoteWriteStream<'_, S> {
    fn send_msg(&mut self, ctx: &Context, request: sst::WriteRequest) -> Result<()> {
        if self.response.is_some() {
            return Ok(());
        }
        let requests = self.requests.as_ref().expect("the write stream is open");
        let sent = self.store.block_on(under_ctx(ctx, async move { Ok(requests.send(request).await.is_ok()) }))?;
        if !sent {
            // Go: if it's EOF, need RecvMsg to get the error.
            self.response = Some(self.recv_msg(ctx)?);
        }
        Ok(())
    }
    fn close_and_recv(mut self: Box<Self>, ctx: &Context) -> Result<sst::WriteResponse> {
        self.requests = None;
        match self.response.take() {
            Some(response) => Ok(response),
            None => self.recv_msg(ctx),
        }
    }
}
impl<S: tikv_client::PdClient> Drop for RemoteWriteStream<'_, S> {
    fn drop(&mut self) {
        self.call.abort();
    }
}

/// Runs an RPC under `ctx` ([`Context::under`]).
async fn under_ctx<T>(ctx: &Context, call: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    ctx.under(call).await?
}

/// Go `importClientFactory` and `split.SplitClient` operations used by jobs.
/// The production implementation below uses PD and the generated ImportSST client.
pub trait ImportClient: Send + Sync + SplitAndScatter {
    /// Go `ImportSST.Write` to one peer, including the metadata first.
    fn write(&self, store_id: u64, requests: Vec<sst::WriteRequest>) -> Result<sst::WriteResponse>;
    /// Go `importClientFactory.create` and `ImportSST.Write`: the write stream
    /// to the store of one peer. By default the requests go to [`Self::write`]
    /// when the stream is closed.
    fn open_write<'a>(&'a self, _: &Context, store_id: u64) -> Result<Box<dyn WriteStream + 'a>> {
        Ok(Box::new(BufferedWriteStream {
            requests: Vec::new(),
            write: Box::new(move |requests| self.write(store_id, requests)),
        }))
    }
    /// Go `checkMultiIngestSupport`, initialized by `NewBackend`.
    fn check_multi_ingest_support(&self, _: &Context) -> Result<bool> {
        Ok(true)
    }
    /// Go `local.pdCli.GetTS` composed into a timestamp.
    fn get_ts(&self) -> Result<u64> {
        Err(Error::Other("the import client has no PD".into()))
    }
    /// Go `Backend.supportMultiIngest` after the capability probe.
    fn supports_multi_ingest(&self) -> bool {
        true
    }
    /// Go `ImportSST.MultiIngest`.
    fn multi_ingest(
        &self,
        ctx: &Context,
        store_id: u64,
        request: sst::MultiIngestRequest,
    ) -> Result<sst::IngestResponse>;
    /// Go `ImportSST.Ingest` for older servers.
    fn ingest(&self, ctx: &Context, store_id: u64, request: sst::IngestRequest) -> Result<sst::IngestResponse>;
    /// Go `ImportSST.DuplicateDetect`, consuming the streamed responses.
    fn duplicate_detect(
        &self,
        store_id: u64,
        request: sst::DuplicateDetectRequest,
        consume: &mut (dyn FnMut(sst::DuplicateDetectResponse) -> Result<()> + Send),
    ) -> Result<()>;
    /// Go `pdCli.GetAllStores(ctx, opt.WithExcludeTombstone())`.
    fn get_all_stores(&self, _: &Context) -> Result<Vec<metapb::Store>> {
        Ok(Vec::new())
    }
    /// Go `getSplitConfFromStore`: TiKV's `coprocessor.region-split-size`
    /// and `region-split-keys` from its status port's `/config`.
    fn split_conf_from_store(&self, _: &Context, host: &str) -> Result<(i64, i64)> {
        Err(Error::Other(format!("no status port at {host}")))
    }
    /// Go `ImportSSTClient.AddForcePartitionRange` on one store.
    fn add_force_partition_range(
        &self,
        _store_id: u64,
        _: sst::AddPartitionRangeRequest,
    ) -> Result<()> {
        Ok(())
    }
    /// Go `ImportSSTClient.RemoveForcePartitionRange` on one store.
    fn remove_force_partition_range(
        &self,
        _store_id: u64,
        _: sst::RemovePartitionRangeRequest,
    ) -> Result<()> {
        Ok(())
    }
    /// Go `Backend.pdHTTPCli`, as `PauseSchedulersByKeyRange` calls it.
    fn pd_http_client(&self) -> Option<std::sync::Arc<dyn tidb_br::pdutil::LabelRuleClient>> {
        None
    }
    /// Go `tikvCodec.GetAPIVersion`.
    fn api_version(&self) -> i32;
    /// Go `tikvCodec.EncodeKey`, before the import protocol's memcomparable encoding.
    fn encode_key(&self, key: &[u8]) -> Vec<u8>;
    /// Go `pdHTTPCli.GetStores`: each store's address and Go `StoreState`
    /// value (Up 0, Offline 1, Tombstone 2).
    fn get_stores(&self) -> Result<Vec<(String, i64)>> {
        Err(Error::Other("this import client has no PD HTTP client".into()))
    }
    /// Go `pdHTTPCli.GetStores`: each store with its version and capacity.
    fn stores_info(&self) -> Result<Vec<tikv_client::pd_http::StoreInfo>> {
        Err(Error::Other("this import client has no PD HTTP client".into()))
    }
    /// Go `pdHTTPCli.GetStore`.
    fn store_info(&self, _: &Context, store_id: u64) -> Result<tikv_client::pd_http::StoreInfo> {
        self.stores_info()?
            .into_iter()
            .find(|store| store.store.id as u64 == store_id)
            .ok_or_else(|| Error::Other(format!("store {store_id} not found")))
    }
    /// Go `tikv.SwitchMode`: `ImportSST.SwitchMode` on the store at
    /// `address` over a new connection.
    fn switch_mode(&self, address: &str, request: sst::SwitchModeRequest) -> Result<()> {
        let _ = (address, request);
        Err(Error::Other("this import client cannot switch TiKV mode".into()))
    }
}
/// Go lightning `config.DefaultRegionSplitBatchSize`, the
/// `BackendConfig.RegionSplitBatchSize` of every backend TiDB opens.
const DEFAULT_REGION_SPLIT_BATCH_SIZE: usize = 4096;

type ImportSstClient = sst::import_sst_client::ImportSstClient<tonic::transport::Channel>;

/// Go `importClientFactory`, over the connected store's PD client and runtime,
/// and `Backend.splitCli`.
pub struct RemoteImportClient<S: tikv_client::PdClient> {
    split_cli: tidb_br::restore::split::PdSplitClient,
    store: tidb_kv::driver::tikv_store::TikvStore<S>,
    security: tidb_pd_client::ClusterSecurity,
    support_multi_ingest: std::sync::OnceLock<bool>,
    clients: Mutex<HashMap<u64, ImportSstClient>>,
}

/// Go `local.pdHTTPCli`, which a store without PD's HTTP addresses has none
/// of.
pub(crate) fn available_pd_http<C>(client: Option<C>) -> Result<C> {
    client.ok_or_else(|| Error::Other("pd http client is not available".into()))
}

impl<S: tikv_client::PdClient> RemoteImportClient<S> {
    /// Go `local.pdHTTPCli`.
    fn pd_http_cli(&self) -> Result<tikv_client::pd_http::Client> {
        available_pd_http(self.store.pd_http_client())
    }

    /// Go `newImportClientFactory`.
    pub fn new(
        store: tidb_kv::driver::tikv_store::TikvStore<S>,
        security: tidb_pd_client::ClusterSecurity,
    ) -> Self {
        // Go `split.NewCodecAwareClient(..., config.RegionSplitBatchSize,
        // config.RegionSplitConcurrency)`, the latter GOMAXPROCS.
        let split_cli = tidb_br::restore::split::new_client(
            Arc::new(store.clone()),
            store.pd_http_client(),
            security.clone(),
            Arc::clone(store.runtime()),
            DEFAULT_REGION_SPLIT_BATCH_SIZE,
            tidb_goruntime::proc::gomaxprocs(),
            None,
        );
        Self {
            split_cli,
            store,
            security,
            support_multi_ingest: std::sync::OnceLock::new(),
            clients: Mutex::new(HashMap::new()),
        }
    }
    /// Go `importClientFactoryImpl.create` over `GRPCConns.GetGrpcConn`: a
    /// store's one connection, which HTTP/2 shares between its calls.
    fn create(&self, ctx: &Context, store_id: u64) -> Result<ImportSstClient> {
        if let Some(client) = self.clients.lock().unwrap().get(&store_id) {
            return Ok(client.clone());
        }
        let client = self.make_conn(ctx, store_id)?;
        self.clients.lock().unwrap().insert(store_id, client.clone());
        Ok(client)
    }
    /// Go `importClientFactoryImpl.makeConn`.
    fn make_conn(&self, ctx: &Context, store_id: u64) -> Result<ImportSstClient> {
        let store = self.split_cli.get_store(ctx, store_id).map_err(Error::Source)?;
        // TiFlash imports at its peer address; TiKV has none.
        let addr = if store.peer_address.is_empty() { store.address } else { store.peer_address };
        self.dial(ctx, &addr)
    }
    /// An ImportSST client of the service at `addr`.
    fn dial(&self, ctx: &Context, addr: &str) -> Result<ImportSstClient> {
        let endpoint = tidb_pd_client::secure_endpoint(addr, &self.security)
            .map_err(|e| Error::Source(Arc::new(e)))?
            // Go `dialTimeout`, `gRPCKeepAliveTime` and `gRPCKeepAliveTimeout`.
            .connect_timeout(Duration::from_secs(5 * 60))
            .http2_keep_alive_interval(Duration::from_secs(10 * 60))
            .keep_alive_timeout(Duration::from_secs(5 * 60));
        let channel = self
            .store
            .block_on(under_ctx(ctx, async move { endpoint.connect().await.map_err(|e| Error::Source(Arc::new(e))) }))?;
        Ok(ImportSstClient::new(channel).max_decoding_message_size(usize::MAX))
    }
}
impl<S: tikv_client::PdClient> tidb_br::restore::split::ScanRegions for RemoteImportClient<S> {
    /// Go `SplitClient.ScanRegions`: PD's regions in the engine's key space,
    /// the store's codec without the memcomparable encoding.
    fn scan_regions(&self, ctx: &Context, key: &[u8], end_key: &[u8], limit: usize) -> tidb_br::errors::Result<Vec<RegionInfo>> {
        let pd = self.store.store().pd_client();
        let ranges = vec![tidb_proto::pdpb::KeyRange { start_key: key.to_vec(), end_key: end_key.to_vec() }];
        let regions = self
            .store
            .block_on(under_ctx(ctx, async move {
                pd.batch_scan_regions(ranges, limit, tikv_client::RegionScanOptions::default())
                    .await
                    .map_err(|e| Error::Source(Arc::new(e)))
            }))
            .map_err(|e| Arc::new(e) as tidb_br::errors::Error)?;
        Ok(regions
            .into_iter()
            .map(|region| {
                let region = region.into_data();
                RegionInfo { region: region.region, leader: region.leader, ..Default::default() }
            })
            .collect())
    }
}
impl<S: tikv_client::PdClient> SplitAndScatter for RemoteImportClient<S> {
    fn split_keys_and_scatter(&self, ctx: &Context, keys: &[Vec<u8>]) -> tidb_br::errors::Result<Vec<RegionInfo>> {
        self.split_cli.split_keys_and_scatter(ctx, keys)
    }
    fn wait_regions_scattered(&self, ctx: &Context, regions: &[RegionInfo]) -> (usize, tidb_br::errors::Result<()>) {
        self.split_cli.wait_regions_scattered(ctx, regions)
    }
}
impl<S: tikv_client::PdClient> ImportClient for RemoteImportClient<S> {
    /// Go `pdHTTPCli.GetStores`: each store's address and state.
    fn get_stores(&self) -> Result<Vec<(String, i64)>> {
        Ok(self.stores_info()?.into_iter().map(|s| (s.store.address, s.store.state)).collect())
    }
    /// Go `pdHTTPCli.GetStores`.
    fn stores_info(&self) -> Result<Vec<tikv_client::pd_http::StoreInfo>> {
        let pd = self.pd_http_cli()?;
        let stores = self
            .store
            .block_on(async move { pd.get_stores().await })
            .map_err(|e| Error::Other(e.to_string()))?;
        Ok(stores.stores)
    }
    /// Go `pdHTTPCli.GetStore`.
    fn store_info(&self, ctx: &Context, store_id: u64) -> Result<tikv_client::pd_http::StoreInfo> {
        let pd = self.pd_http_cli()?;
        self.store.block_on(under_ctx(ctx, async move {
            pd.get_store(store_id).await.map_err(|e| Error::Source(Arc::new(e)))
        }))
    }
    /// Go `tikv.SwitchMode` over a new connection to the store.
    fn switch_mode(&self, address: &str, request: sst::SwitchModeRequest) -> Result<()> {
        let mut client = self.dial(&Context::background(), address)?;
        match self.store.block_on(async move { client.switch_mode(request).await }) {
            Ok(_) => Ok(()),
            // Go `ignoreUnimplementedError`: a TiFlash store.
            Err(status) if status.code() == tonic::Code::Unimplemented => Ok(()),
            Err(status) => Err(Error::Other(status.to_string())),
        }
    }
    /// Go `pdCli.GetAllStores(ctx, opt.WithExcludeTombstone())`.
    fn get_all_stores(&self, ctx: &Context) -> Result<Vec<metapb::Store>> {
        if let Some(error) = ctx.err() {
            return Err(error.into());
        }
        self.store
            .get_all_stores(true)
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))
    }
    /// Go `getSplitConfFromStore`: `tls.WithHost(host).GetJSON(ctx, "/config")`
    /// and `units.FromHumanSize` of the split size.
    fn split_conf_from_store(&self, _: &Context, host: &str) -> Result<(i64, i64)> {
        #[derive(serde::Deserialize, Default)]
        #[serde(default)]
        struct Coprocessor {
            #[serde(rename = "region-split-size")]
            region_split_size: String,
            #[serde(rename = "region-split-keys")]
            region_split_keys: i64,
        }
        #[derive(serde::Deserialize, Default)]
        #[serde(default)]
        struct Nested {
            coprocessor: Coprocessor,
        }
        let host = host.trim_start_matches("http://").trim_start_matches("https://");
        let scheme = tidb_store_driver_txn::cluster_http::internal_http_schema(&self.security);
        let client = tidb_store_driver_txn::cluster_http::internal_http_client(&self.security)
            .map_err(Error::Other)?;
        let response = client
            .get(format!("{scheme}://{host}/config"))
            .send()
            .map_err(|error| Error::Other(error.to_string()))?;
        if !response.status().is_success() {
            return Err(Error::Other(format!(
                "get {scheme}://{host}/config failed: {}",
                response.status()
            )));
        }
        let nested: Nested = response.json().map_err(|error| Error::Other(error.to_string()))?;
        let split_size = tidb_config_configtypes::from_human_size(&nested.coprocessor.region_split_size)
            .map_err(Error::Other)?;
        Ok((split_size, nested.coprocessor.region_split_keys))
    }
    /// Go `ImportSSTClient.AddForcePartitionRange`.
    fn add_force_partition_range(
        &self,
        store_id: u64,
        request: sst::AddPartitionRangeRequest,
    ) -> Result<()> {
        let mut client = self.create(&Context::background(), store_id)?;
        self.store
            .block_on(async move { client.add_force_partition_range(request).await })
            .map(|_| ())
            .map_err(|e| Error::Other(e.to_string()))
    }
    /// Go `ImportSSTClient.RemoveForcePartitionRange`.
    fn remove_force_partition_range(
        &self,
        store_id: u64,
        request: sst::RemovePartitionRangeRequest,
    ) -> Result<()> {
        let mut client = self.create(&Context::background(), store_id)?;
        self.store
            .block_on(async move { client.remove_force_partition_range(request).await })
            .map(|_| ())
            .map_err(|e| Error::Other(e.to_string()))
    }
    /// Go `Backend.pdHTTPCli`.
    fn pd_http_client(&self) -> Option<std::sync::Arc<dyn tidb_br::pdutil::LabelRuleClient>> {
        self.store
            .pd_http_client()
            .map(|client| std::sync::Arc::new(client) as std::sync::Arc<dyn tidb_br::pdutil::LabelRuleClient>)
    }
    fn get_ts(&self) -> Result<u64> {
        self.store
            .get_timestamp_async()
            .wait()
            .map_err(|e| Error::Other(e.to_string()))
    }
    /// Go `ImportSST.Write`.
    fn write(&self, id: u64, requests: Vec<sst::WriteRequest>) -> Result<sst::WriteResponse> {
        let mut client = self.create(&Context::background(), id)?;
        self.store
            .block_on(async move { client.write(tokio_stream::iter(requests)).await })
            .map(|r| r.into_inner())
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))
    }
    /// Go `ImportSST.Write`: the call runs beside the sender, which it holds
    /// back by one request.
    fn open_write<'a>(&'a self, ctx: &Context, store_id: u64) -> Result<Box<dyn WriteStream + 'a>> {
        let mut client = self.create(ctx, store_id)?;
        let (requests, received) = tokio::sync::mpsc::channel(1);
        let call = self.store.block_on(async move {
            tokio::spawn(async move {
                client
                    .write(tokio_stream::wrappers::ReceiverStream::new(received))
                    .await
                    .map(tonic::Response::into_inner)
            })
        });
        Ok(Box::new(RemoteWriteStream { store: &self.store, requests: Some(requests), call, response: None }))
    }
    /// Go `checkMultiIngestSupport`, retaining the result for all region workers.
    fn check_multi_ingest_support(&self, ctx: &Context) -> Result<bool> {
        if let Some(supported) = self.support_multi_ingest.get() {
            return Ok(*supported);
        }
        let stores = self.get_all_stores(ctx)?;
        let supported = crate::local::check_multi_ingest_support(ctx, &stores, |id| {
            self.multi_ingest(ctx, id, sst::MultiIngestRequest::default())
                .map(|_| ())
        })?;
        let _ = self.support_multi_ingest.set(supported);
        Ok(supported)
    }
    /// Go `Backend.supportMultiIngest`.
    fn supports_multi_ingest(&self) -> bool {
        self.support_multi_ingest.get().copied().unwrap_or(true)
    }
    /// Go `ImportSST.MultiIngest`.
    fn multi_ingest(
        &self,
        ctx: &Context,
        id: u64,
        request: sst::MultiIngestRequest,
    ) -> Result<sst::IngestResponse> {
        let mut client = self.create(ctx, id)?;
        self.store.block_on(under_ctx(ctx, async move {
            client.multi_ingest(request).await.map(|r| r.into_inner()).map_err(|e| Error::Source(std::sync::Arc::new(e)))
        }))
    }
    /// Go `ImportSST.Ingest`.
    fn ingest(&self, ctx: &Context, id: u64, request: sst::IngestRequest) -> Result<sst::IngestResponse> {
        let mut client = self.create(ctx, id)?;
        self.store.block_on(under_ctx(ctx, async move {
            client.ingest(request).await.map(|r| r.into_inner()).map_err(|e| Error::Source(std::sync::Arc::new(e)))
        }))
    }
    /// Go `ImportSST.DuplicateDetect`.
    fn duplicate_detect(
        &self,
        id: u64,
        request: sst::DuplicateDetectRequest,
        consume: &mut (dyn FnMut(sst::DuplicateDetectResponse) -> Result<()> + Send),
    ) -> Result<()> {
        let mut client = self.create(&Context::background(), id)?;
        self.store.block_on(async move {
            let mut stream = client
                .duplicate_detect(request)
                .await
                .map_err(|e| Error::Source(std::sync::Arc::new(e)))?
                .into_inner();
            while let Some(response) = stream
                .message()
                .await
                .map_err(|e| Error::Source(std::sync::Arc::new(e)))?
            {
                consume(response)?;
            }
            Ok(())
        })
    }
    /// Go `tikv.Codec.GetAPIVersion`.
    fn api_version(&self) -> i32 {
        self.store.store().keyspace().api_version() as i32
    }
    /// Go `tikv.Codec.EncodeKey`.
    fn encode_key(&self, key: &[u8]) -> Vec<u8> {
        encode_key(self.store.store().keyspace(), key)
    }
}

/// Go `tikv.Codec.EncodeKey` of a store in `keyspace`.
fn encode_key(keyspace: Keyspace, key: &[u8]) -> Vec<u8> {
    tikv_client::Key::from(key.to_vec()).encode_keyspace(keyspace, KeyMode::Txn).into()
}

/// Go `store.GetCodec()`, as the global-sort writers encode keys with it.
#[must_use]
pub fn get_codec<S: tikv_client::PdClient>(store: &tidb_kv::driver::tikv_store::TikvStore<S>) -> tidb_ingestor_simplesst::KeyCodec {
    let keyspace = store.store().keyspace();
    std::sync::Arc::new(move |key| encode_key(keyspace, key))
}
/// Go `newWriteRequest`.
pub fn new_write_request(
    meta: sst::SstMeta,
    resource_group_name: &str,
    task_type: &str,
) -> sst::WriteRequest {
    sst::WriteRequest {
        context: Some(kvrpcpb::Context {
            resource_control_context: Some(kvrpcpb::ResourceControlContext {
                resource_group_name: resource_group_name.into(),
                ..Default::default()
            }),
            request_source: format!("internal_lightning_{task_type}"),
            txn_source: 1 << 16,
            ..Default::default()
        }),
        chunk: Some(sst::write_request::Chunk::Meta(meta)),
    }
}
/// An engine error as a backend error: the backend's own error as it was, a
/// Go `*errors.Error` kept as one, any other with its cause.
pub(crate) fn engine_error(e: tidb_ingestor_engineapi::Error) -> Error {
    let e = match e.downcast::<Error>() {
        Ok(e) => return *e,
        Err(e) => e,
    };
    if let Some(t) = e.downcast_ref::<tidb_terror::TerrorError>() {
        return Error::Ingest(t.clone());
    }
    if let Some(tidb_ingestor_simplesst::Error::Terror(t)) = e.downcast_ref::<tidb_ingestor_simplesst::Error>() {
        return Error::Ingest(t.clone());
    }
    Error::Source(Arc::from(e))
}

/// Go `execute.Collector.Processed`: the bytes and pairs written.
pub type Collector = Arc<dyn Fn(i64, i64) + Send + Sync>;

/// Go lightning `config.SplitRegionSize`.
pub const SPLIT_REGION_SIZE: u64 = 96 * tidb_size::MB;
/// Go lightning `config.SplitRegionKeys`.
pub const SPLIT_REGION_KEYS: i64 = 960_000;

/// zap `zap.Reflect("metas", metas)` and the like, for a debug log.
fn reflect(name: &'static str, value: &impl std::fmt::Debug) -> Field {
    Field::string(name, format!("{value:?}"))
}

/// The write streams of one job, one for each peer of its region.
struct PeerStreams<'a> {
    ingestor: &'a Ingestor,
    region: &'a metapb::Region,
    commit_ts: u64,
    context: Option<kvrpcpb::Context>,
    streams: Vec<Box<dyn WriteStream + 'a>>,
}

impl<'a> PeerStreams<'a> {
    /// The part of Go `doWrite` that opens a stream to every peer and binds
    /// `meta` to it.
    fn open(ctx: &Context, ingestor: &'a Ingestor, region: &'a metapb::Region, meta: sst::SstMeta) -> Result<Self> {
        let request = new_write_request(meta, &ingestor.cfg.resource_group_name, &ingestor.cfg.task_type);
        let mut streams = Vec::with_capacity(region.peers.len());
        for peer in &region.peers {
            let annotate_err = |error, msg| annotate_err(error, region, peer, msg);
            let mut stream =
                ingestor.importer.open_write(ctx, peer.store_id).map_err(|error| annotate_err(error, "when create client"))?;
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockWritePeerErr").is_some() {
                return Err(annotate_err(Error::Other("mock write peer error".into()), "when open write stream"));
            }
            stream.send_msg(ctx, request.clone()).map_err(|error| annotate_err(error, "when send meta"))?;
            streams.push(stream);
        }
        Ok(Self { ingestor, region, commit_ts: 0, context: request.context, streams })
    }

    /// Go `doWrite`'s `flushKVs`: sends the pairs, of `size` bytes, to every
    /// peer.
    fn flush_kvs(&mut self, ctx: &Context, pairs: Vec<sst::Pair>, size: usize) -> Result<()> {
        let count = pairs.len();
        let batch = sst::WriteRequest {
            context: self.context.clone(),
            chunk: Some(sst::write_request::Chunk::Batch(sst::WriteBatch { commit_ts: self.commit_ts, pairs })),
        };
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/shortWaitNTimeout", |val| {
            // Add 20 to make sure the ctx is timed out.
            tidb_goruntime::proc::sleep(Duration::from_millis(val.int().max(0) as u64 + 20));
        });
        for (stream, peer) in self.streams.iter_mut().zip(&self.region.peers) {
            self.ingestor.write_limiter.wait_n(ctx, peer.store_id, size)?;
            stream.send_msg(ctx, batch.clone()).map_err(|error| annotate_err(error, self.region, peer, "when send data"))?;
        }
        let collector = self.ingestor.collector.lock().unwrap().clone();
        if let Some(collector) = collector {
            collector(size as i64, count as i64);
        }
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/afterFlushKVs", |_| {
            tidb_log::info(&format!("afterFlushKVs count={count},size={size}"), &[]);
        });
        Ok(())
    }

    /// Closes every stream and returns the SSTs the peer `leader_id` wrote.
    fn close(self, ctx: &Context, leader_id: u64) -> Result<Vec<sst::SstMeta>> {
        let mut leader_peer_metas = Vec::new();
        for (stream, peer) in self.streams.into_iter().zip(&self.region.peers) {
            let annotate_err = |error| annotate_err(error, self.region, peer, "when close write stream");
            let response = stream.close_and_recv(ctx).map_err(annotate_err)?;
            if let Some(error) = response.error {
                return Err(annotate_err(Error::Other(format!("resp error: {}", error.message))));
            }
            if peer.id == leader_id {
                leader_peer_metas = response.metas;
                tidb_log::debug("get metas after write kv stream to tikv", &[reflect("metas", &leader_peer_metas)]);
            }
        }
        Ok(leader_peer_metas)
    }
}

/// Go `doWrite`'s `annotateErr`: the error with the peer, store and region it
/// is about, to help debug.
fn annotate_err(error: Error, region: &metapb::Region, peer: &metapb::Peer, msg: &str) -> Error {
    let message = format!(
        "peer {}, store {}, region {}, epoch {}, {msg}",
        peer.id,
        peer.store_id,
        region.id,
        logutil::region_epoch_text(region.region_epoch.as_ref()),
    );
    Error::Source(Arc::new(tidb_terror::annotate(Arc::new(error), message)))
}

impl Ingestor {
    /// The SST metadata of a write of `[first_key, last_key]` to `region`.
    fn new_sst_meta(&self, region: &metapb::Region, first_key: &[u8], last_key: &[u8]) -> sst::SstMeta {
        let (mut start, mut end) = (Vec::new(), Vec::new());
        tidb_codec::encode_bytes(&mut start, first_key);
        tidb_codec::encode_bytes(&mut end, last_key);
        let mut meta = sst::SstMeta {
            uuid: uuid::Uuid::new_v4().as_bytes().to_vec(),
            region_id: region.id,
            region_epoch: region.region_epoch,
            range: Some(sst::Range { start, end }),
            api_version: self.importer.api_version(),
            ..Default::default()
        };
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/changeEpochVersion", |val| {
            let epoch = meta.region_epoch.get_or_insert_with(Default::default);
            let i = val.int();
            if i >= 0 {
                epoch.version += i as u64;
            } else {
                epoch.conf_ver = epoch.conf_ver.wrapping_sub(i.unsigned_abs());
            }
        });
        meta
    }

    /// Go `Ingestor.doWrite`: writes the job's pairs to all peers of its
    /// region, up to the region's size, and keeps the leader's SST metadata.
    pub(crate) fn do_write(&self, ctx: &Context, job: &RegionJob) -> Result<TiKVWriteResult> {
        let begin = std::time::Instant::now();
        let RegionInfo { region, leader, .. } = job.region.as_ref().expect("a region job has its region");
        let data = job.ingest_data.as_ref().expect("a region job has its ingest data");
        let (start, end) = (&job.key_range.start, &job.key_range.end);
        let Some((first_key, last_key)) = data.get_first_and_last_key(start, end).map_err(engine_error)? else {
            tidb_log::debug(
                "keys within region is empty, skip doIngest",
                &[
                    logutil::key("start", start),
                    logutil::key("regionStart", &region.start_key),
                    logutil::key("end", end),
                    logutil::key("regionEnd", &region.end_key),
                ],
            );
            return Ok(TiKVWriteResult { empty_job: true, ..Default::default() });
        };
        let meta = self.new_sst_meta(region, &first_key, &last_key);
        let leader_id = leader.map_or(0, |leader| leader.id);
        let mut streams = PeerStreams::open(ctx, self, region, meta.clone())?;
        streams.commit_ts = data.get_ts();
        if streams.commit_ts == 0 {
            return Err(Error::Other("data commitTS is 0".into()));
        }

        // if region-split-size <= 96MiB, we bump the threshold a bit to avoid too many retry split
        // because the range-properties is not 100% accurate
        let region_max_size = if job.region_split_size <= SPLIT_REGION_SIZE {
            job.region_split_size * 4 / 3
        } else {
            job.region_split_size
        };
        let (mut pairs, mut size) = (Vec::new(), 0);
        let mut result = TiKVWriteResult::default();
        let mut iter = data.new_iter(start, end).map_err(engine_error)?;
        while let Some((key, value)) = iter.next_pair().map_err(engine_error)? {
            let kv_size = key.len() + value.len();
            pairs.push(sst::Pair { key, value, ..Default::default() });
            size += kv_size;
            result.count += 1;
            result.total_bytes += kv_size as u64;
            if size >= self.cfg.kv_write_batch_size {
                let next = Vec::with_capacity(pairs.len());
                streams.flush_kvs(ctx, std::mem::replace(&mut pairs, next), size)?;
                size = 0;
            }
            if result.total_bytes >= region_max_size || result.count >= job.region_split_keys {
                // we will shrink the key range of this job to real written range
                if let Some((remaining, _)) = iter.next_pair().map_err(engine_error)? {
                    tidb_log::info(
                        "write to tikv partial finish",
                        &[
                            Field::new("count", tidb_log::Value::I64(result.count as i64)),
                            Field::new("size", tidb_log::Value::I64(result.total_bytes as i64)),
                            logutil::key("startKey", start),
                            logutil::key("endKey", end),
                            logutil::key("remainStart", &remaining),
                            logutil::region(region),
                            logutil::leader(leader.as_ref()),
                            Field::new("commitTS", tidb_log::Value::U64(streams.commit_ts)),
                        ],
                    );
                    result.remaining_start_key = Some(remaining);
                }
                break;
            }
        }
        if !pairs.is_empty() {
            streams.flush_kvs(ctx, pairs, size)?;
        }
        result.sst_meta = streams.close(ctx, leader_id)?;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/NoLeader", |_| {
            tidb_log::warn("enter failpoint NoLeader", &[]);
            result.sst_meta.clear();
        });
        let written = [
            Field::new("kv_pairs", tidb_log::Value::I64(result.count as i64)),
            Field::new("total_bytes", tidb_log::Value::I64(result.total_bytes as i64)),
        ];
        // if there is no leader currently, we don't forward the stage to wrote and let caller
        // handle the retry.
        if result.sst_meta.is_empty() {
            let [kv_pairs, total_bytes] = written;
            tidb_log::warn(
                "write to tikv no leader",
                &[
                    logutil::region(region),
                    logutil::leader(leader.as_ref()),
                    Field::new("leader_id", tidb_log::Value::U64(leader_id)),
                    logutil::sst_meta(&meta),
                    kv_pairs,
                    total_bytes,
                ],
            );
            return Err(Error::Source(Arc::new(tidb_terror::annotate(
                Arc::new(tidb_ingestor_errdef::ERR_NO_LEADER.gen_with_stack_by_args(&[(region.id as i64).into()])),
                format!("write to tikv with no leader returned, expected leader id {leader_id}"),
            ))));
        }
        let take_time = begin.elapsed();
        let [kv_pairs, total_bytes] = written;
        tidb_log::debug(
            "write to kv",
            &[
                reflect("region", job.region.as_ref().unwrap()),
                Field::new("leader", tidb_log::Value::U64(leader_id)),
                reflect("meta", &meta),
                reflect("return metas", &result.sst_meta),
                kv_pairs,
                total_bytes,
                Field::new("takeTime", tidb_log::Value::Duration(take_time.as_nanos() as i64)),
            ],
        );
        if let Some(metrics) = tidb_lightning_metric::from_context(ctx) {
            metrics
                .sst_seconds_histogram
                .with_label_values(&[tidb_lightning_metric::SST_PROCESS_WRITE])
                .observe(take_time.as_secs_f64());
        }
        Ok(result)
    }

    /// Go `Ingestor.ingest`: ingests the written SSTs, again when a request
    /// itself failed. An error a store answered with is the caller's to handle.
    pub(crate) fn ingest(&self, ctx: &Context, job: &mut RegionJob) -> Result<()> {
        let begin = std::time::Instant::now();
        if job.write_result.as_ref().is_none_or(|written| written.sst_meta.is_empty()) {
            return Ok(());
        }
        let mut last_retried_err = None;
        for retry in 0..crate::local::MAX_RETRY_TIMES {
            let answered = self.do_ingest(ctx, job);
            let region = job.region.as_ref().expect("a region job has its region");
            let metas = &job.write_result.as_ref().unwrap().sst_meta;
            match answered {
                Ok(None) => {
                    if let Some(metrics) = tidb_lightning_metric::from_context(ctx) {
                        metrics
                            .sst_seconds_histogram
                            .with_label_values(&[tidb_lightning_metric::SST_PROCESS_INGEST])
                            .observe(begin.elapsed().as_secs_f64());
                    }
                    return Ok(());
                }
                Ok(Some(error)) => return Err(new_ingest_api_error(error, region, metas)),
                Err(error) => {
                    if tidb_lightning_log::is_context_canceled_error(Some(&error)) {
                        return Err(error);
                    }
                    tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.with_label_values(&[&error.to_string()]).inc();
                    tidb_log::warn(
                        "meet underlying error, will retry ingest",
                        &[
                            tidb_logutil::zap_error(&error),
                            logutil::sst_metas(metas),
                            logutil::region(&region.region),
                            logutil::leader(region.leader.as_ref()),
                            Field::new("retry", tidb_log::Value::I64(retry as i64)),
                        ],
                    );
                    last_retried_err = Some(error);
                }
            }
        }
        last_retried_err.map_or(Ok(()), Err)
    }

    /// Go `Ingestor.checkWriteStall`: whether TiKV is busy, asked of every
    /// peer with an empty `MultiIngest`. Returns the busy store's error.
    fn check_write_stall(&self, ctx: &Context, region: &RegionInfo) -> Result<Option<errorpb::Error>> {
        for peer in &region.region.peers {
            let response = self.importer.multi_ingest(ctx, peer.store_id, sst::MultiIngestRequest::default())?;
            if let Some(error) = response.error.filter(|e| e.server_is_busy.is_some()) {
                return Ok(Some(error));
            }
        }
        Ok(None)
    }

    /// Go `Ingestor.doIngest`: ingests the job's SSTs in batches, taking each
    /// ingested one off the list. Returns the error a store answered with.
    fn do_ingest(&self, ctx: &Context, job: &mut RegionJob) -> Result<Option<errorpb::Error>> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/diskFullOnIngest").is_some() {
            return Ok(Some(errorpb::Error {
                message: "propose failed: tikv disk full, cmd diskFullOpt={:?}, leader diskUsage={:?}".into(),
                disk_full: Some(errorpb::DiskFull { store_id: vec![1], ..Default::default() }),
                ..Default::default()
            }));
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/doIngestFailed").is_some() {
            return Err(Error::Other("injected error".into()));
        }
        let region = job.region.as_ref().expect("a region job has its region");
        let metas = &mut job.write_result.as_mut().expect("a written job has its result").sst_meta;
        let limiter = Arc::clone(&self.ingest_limiter.lock().unwrap());
        let support_multi_ingest = self.importer.supports_multi_ingest();
        if self.cfg.should_check_write_stall && limiter.no_limit() && support_multi_ingest {
            if let Some(busy) = self.check_write_stall(ctx, region)? {
                return Ok(Some(busy));
            }
        }
        while !metas.is_empty() {
            if let Some(error) = ctx.err() {
                return Err(error.into());
            }
            let count = if support_multi_ingest { metas.len().min(limiter.burst().max(1)) } else { 1 };
            let ingest_metas = &metas[..count];
            tidb_log::debug("ingest meta", &[reflect("meta", &ingest_metas)]);
            if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/FailIngestMeta") {
                return Ok(fail_ingest_meta(region, &val.string()));
            }
            let Some(leader) = region.leader else {
                return Err(Error::Source(tidb_br::errors::annotatef(
                    &tidb_br::errors::ERR_PD_LEADER_NOT_FOUND,
                    format!("region id {} has no leader", region.region.id),
                )));
            };
            let request_context = kvrpcpb::Context {
                region_id: region.region.id,
                region_epoch: region.region.region_epoch,
                peer: Some(leader),
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: self.cfg.resource_group_name.clone(),
                    ..Default::default()
                }),
                request_source: format!("internal_lightning_{}", self.cfg.task_type),
                ..Default::default()
            };
            limiter.acquire(leader.store_id, count)?;
            let response = if support_multi_ingest {
                let request = sst::MultiIngestRequest { context: Some(request_context), ssts: ingest_metas.to_vec() };
                self.importer.multi_ingest(ctx, leader.store_id, request)
            } else {
                let request = sst::IngestRequest { context: Some(request_context), sst: Some(ingest_metas[0].clone()) };
                self.importer.ingest(ctx, leader.store_id, request)
            };
            limiter.release(leader.store_id, count);
            if let Some(error) = response?.error {
                return Ok(Some(error));
            }
            metas.drain(..count);
        }
        Ok(None)
    }
}

/// The answer the failpoint `FailIngestMeta` gives.
fn fail_ingest_meta(region: &RegionInfo, kind: &str) -> Option<errorpb::Error> {
    match kind {
        "notleader" => Some(errorpb::Error {
            not_leader: Some(errorpb::NotLeader { region_id: region.region.id, leader: region.leader }),
            ..Default::default()
        }),
        "epochnotmatch" => Some(errorpb::Error {
            epoch_not_match: Some(errorpb::EpochNotMatch { current_regions: vec![region.region.clone()] }),
            ..Default::default()
        }),
        _ => None,
    }
}

/// Go `ingestcli.NewIngestAPIError` with `extractRegionFromErr`: the store's
/// error, with the region that replaced the job's.
fn new_ingest_api_error(error: errorpb::Error, region: &RegionInfo, metas: &[sst::SstMeta]) -> Error {
    let replacement = error
        .epoch_not_match
        .as_ref()
        .and_then(|epoch| extract_region_from_err(region, metas, &epoch.current_regions));
    match (ingest_api_error(error), replacement) {
        (Error::Ingest(error), Some(region)) => Error::IngestRegion { error, region },
        (error, _) => error,
    }
}

/// Go `extractRegionFromErr`: the region the SSTs still fit, led by the store
/// that led `region`. A NextGen store reports only the region of the same ID,
/// never all that now cover the range, so its answer is not used.
fn extract_region_from_err(
    region: &RegionInfo,
    metas: &[sst::SstMeta],
    current_regions: &[metapb::Region],
) -> Option<RegionInfo> {
    if tidb_config_kerneltype::is_next_gen() {
        return None;
    }
    let current = current_regions.iter().find(|current| crate::localhelper::inside_region(current, metas))?;
    let store = region.leader?.store_id;
    let leader = current.peers.iter().find(|peer| peer.store_id == store)?;
    Some(RegionInfo { region: current.clone(), leader: Some(*leader), ..Default::default() })
}

/// Go `jobStageTp`, the retry boundary after an import failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobStage {
    /// Go `regionScanned`.
    RegionScanned,
    /// Go `wrote`.
    Wrote,
    /// Go `needRescan`.
    NeedRescan,
    /// Go `ingested`.
    Ingested,
}
impl std::fmt::Display for JobStage {
    /// Go `jobStageTp.String`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::RegionScanned => "regionScanned",
            Self::Wrote => "wrote",
            Self::NeedRescan => "needRescan",
            Self::Ingested => "ingested",
        })
    }
}
/// Go `getNextStageOnIngestError` (without a replacement region).
pub fn get_next_stage_on_ingest_error(error: &Error) -> JobStage {
    if matches!(error, Error::IngestRegion { .. }) {
        return JobStage::RegionScanned;
    }
    if let Error::Ingest(e) = error {
        if tidb_ingestor_errdef::ERR_KV_INGEST_FAILED.equal(Some(e)) {
            JobStage::RegionScanned
        } else if tidb_ingestor_errdef::ERR_KV_SERVER_IS_BUSY.equal(Some(e)) {
            JobStage::Wrote
        } else {
            JobStage::NeedRescan
        }
    } else {
        JobStage::Wrote
    }
}
/// Go `ingestcli.NewIngestAPIError`, retaining disk-full identity for DXF.
pub fn ingest_api_error(error: errorpb::Error) -> Error {
    use tidb_ingestor_errdef::*;
    let kind = if error.not_leader.is_some() {
        &*ERR_KV_NOT_LEADER
    } else if error.epoch_not_match.is_some() {
        &*ERR_KV_EPOCH_NOT_MATCH
    } else if error.message.contains("raft: proposal dropped") {
        &*ERR_KV_RAFT_PROPOSAL_DROPPED
    } else if error.server_is_busy.is_some() {
        &*ERR_KV_SERVER_IS_BUSY
    } else if error.region_not_found.is_some() {
        &*ERR_KV_REGION_NOT_FOUND
    } else if error.read_index_not_ready.is_some() {
        &*ERR_KV_READ_INDEX_NOT_READY
    } else if error.disk_full.is_some() {
        &*ERR_KV_DISK_FULL
    } else {
        &*ERR_KV_INGEST_FAILED
    };
    let message = if kind.equal(Some(&*ERR_KV_INGEST_FAILED)) {
        get_ingest_failed_msg(&error)
    } else {
        error.message
    };
    Error::Ingest(kind.gen_with_stack(message))
}
/// Go `ingestcli.getIngestFailedMsg`.
fn get_ingest_failed_msg(error: &errorpb::Error) -> String {
    let tp = if error.key_not_in_region.is_some() {
        "KeyNotInRegion"
    } else if error.stale_command.is_some() {
        "StaleCommand"
    } else if error.store_not_match.is_some() {
        "StoreNotMatch"
    } else if error.raft_entry_too_large.is_some() {
        "RaftEntryTooLarge"
    } else if error.max_timestamp_not_synced.is_some() {
        "MaxTimestampNotSynced"
    } else if error.proposal_in_merging_mode.is_some() {
        "ProposalInMergingMode"
    } else if error.data_is_not_ready.is_some() {
        "DataIsNotReady"
    } else if error.region_not_initialized.is_some() {
        "RegionNotInitialized"
    } else if error.recovery_in_progress.is_some() {
        "RecoveryInProgress"
    } else if error.flashback_in_progress.is_some() {
        "FlashbackInProgress"
    } else if error.flashback_not_prepared.is_some() {
        "FlashbackNotPrepared"
    } else if error.is_witness.is_some() {
        "IsWitness"
    } else if error.mismatch_peer_id.is_some() {
        "MismatchPeerId"
    } else if error.bucket_version_not_match.is_some() {
        "BucketVersionNotMatch"
    } else if error.undetermined_result.is_some() {
        "UndeterminedResult"
    } else {
        ""
    };
    match (tp.is_empty(), error.message.is_empty()) {
        (true, _) => error.message.clone(),
        (false, true) => tp.into(),
        (false, false) => format!("{tp} {}", error.message),
    }
}
#[cfg(test)]
mod import_client_tests {
    use super::*;

    /// Go `importClientFactoryImpl.makeConn`: a TiFlash store takes imports
    /// at its peer address, a TiKV store, which has none, at its address.
    #[test]
    fn a_store_is_dialed_at_its_peer_address() {
        let (_rpc, cluster, pd) = tikv_client::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        // A channel per store: a dial that was hung up on is retried.
        let (tiflash, tiflash_dials) = std::sync::mpsc::channel();
        let (tikv, tikv_dials) = std::sync::mpsc::channel();
        let listen = |dialed: &std::sync::mpsc::Sender<&'static str>, name: &'static str| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let dialed = dialed.clone();
            std::thread::spawn(move || listener.incoming().for_each(|_| dialed.send(name).unwrap_or_default()));
            addr
        };
        cluster.update_store_addr(1, listen(&tiflash, "tiflash address"), Vec::new());
        cluster.update_store_peer_addr(1, listen(&tiflash, "tiflash peer address"), Vec::new());
        cluster.update_store_addr(2, listen(&tikv, "tikv address"), Vec::new());
        cluster.update_store_peer_addr(2, "", Vec::new());

        let runtime = tidb_kv::driver::tikv_store::store_runtime().unwrap();
        let store = tidb_kv::driver::tikv_store::TikvStore::new(
            Arc::clone(&runtime),
            runtime
                .block_on(tikv_client::tikv::KvStore::new_with_pd_client(
                    Arc::new(pd),
                    Arc::new(tikv_client::tikv::MockSafePointKv::new()),
                    tikv_client::Config::default(),
                ))
                .unwrap(),
        );
        let client = RemoteImportClient::new(store, tidb_pd_client::ClusterSecurity::default());
        for (store_id, dials, want) in [(1, tiflash_dials, "tiflash peer address"), (2, tikv_dials, "tikv address")] {
            // The listeners hang up on every caller.
            let error = client.add_force_partition_range(store_id, sst::AddPartitionRangeRequest::default()).unwrap_err();
            let dialed = dials.recv_timeout(Duration::from_secs(10)).unwrap_or_else(|_| panic!("no dial: {error:?}"));
            assert_eq!(dialed, want);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Engine;
    use crate::local::{BackendConfig, LocalEngine};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_ingestor_engineapi::Engine as _;
    /// Go `doImport` over a local engine, as `ImportEngine` hands it.
    fn do_import(
        ctx: &Context,
        engine: &Arc<Engine>,
        client: &Arc<MockImportClient>,
        cfg: &BackendConfig,
        split_size: u64,
        split_keys: usize,
    ) -> Result<()> {
        let local = LocalEngine::new(Arc::clone(engine), split_size, split_keys)?;
        let ingestor = Ingestor::new_for_test(ctx, cfg.clone(), Arc::clone(client) as _);
        import_local(ctx, &ingestor, local, split_size, split_keys)
    }
    /// Go `Ingestor.doImport` of `local`'s own split keys.
    fn import_local(
        ctx: &Context,
        ingestor: &Arc<Ingestor>,
        mut local: LocalEngine,
        split_size: u64,
        split_keys: usize,
    ) -> Result<()> {
        let keys = local.get_region_split_keys().map_err(engine_error)?;
        ingestor.do_import(ctx, &mut local, &keys, split_size, split_keys)
    }
    /// Go `region_job_test.go:TestNewWriteRequest`.
    #[test]
    fn test_new_write_request() {
        assert_eq!(
            new_write_request(sst::SstMeta::default(), "", "")
                .context
                .unwrap()
                .txn_source,
            1 << 16
        );
    }
    /// Go `region_job_test.go:TestGetNextStageOnIngestError`, cases with no replacement region.
    #[test]
    fn test_get_next_stage_on_ingest_error() {
        use tidb_ingestor_errdef::*;
        assert_eq!(
            get_next_stage_on_ingest_error(&Error::Other("DNS timeout".into())),
            JobStage::Wrote
        );
        for (kind, stage) in [
            (&*ERR_KV_NOT_LEADER, JobStage::NeedRescan),
            (&*ERR_KV_EPOCH_NOT_MATCH, JobStage::NeedRescan),
            (&*ERR_KV_RAFT_PROPOSAL_DROPPED, JobStage::NeedRescan),
            (&*ERR_KV_SERVER_IS_BUSY, JobStage::Wrote),
            (&*ERR_KV_REGION_NOT_FOUND, JobStage::NeedRescan),
            (&*ERR_KV_READ_INDEX_NOT_READY, JobStage::NeedRescan),
            (&*ERR_KV_INGEST_FAILED, JobStage::RegionScanned),
        ] {
            assert_eq!(
                get_next_stage_on_ingest_error(&Error::Ingest(kind.gen_with_stack(""))),
                stage
            );
        }
    }
    /// Go `ingestcli/ingest_err_test.go:TestConvertPBError2Error`.
    #[test]
    fn test_convert_pb_error2_error() {
        use tidb_ingestor_errdef::*;
        for (error, kind) in [
            (
                errorpb::Error {
                    not_leader: Some(Default::default()),
                    ..Default::default()
                },
                &*ERR_KV_NOT_LEADER,
            ),
            (
                errorpb::Error {
                    epoch_not_match: Some(Default::default()),
                    ..Default::default()
                },
                &*ERR_KV_EPOCH_NOT_MATCH,
            ),
            (
                errorpb::Error {
                    message: "raft: proposal dropped".into(),
                    ..Default::default()
                },
                &*ERR_KV_RAFT_PROPOSAL_DROPPED,
            ),
            (
                errorpb::Error {
                    server_is_busy: Some(Default::default()),
                    ..Default::default()
                },
                &*ERR_KV_SERVER_IS_BUSY,
            ),
            (
                errorpb::Error {
                    region_not_found: Some(Default::default()),
                    ..Default::default()
                },
                &*ERR_KV_REGION_NOT_FOUND,
            ),
            (
                errorpb::Error {
                    read_index_not_ready: Some(Default::default()),
                    ..Default::default()
                },
                &*ERR_KV_READ_INDEX_NOT_READY,
            ),
            (
                errorpb::Error {
                    disk_full: Some(Default::default()),
                    ..Default::default()
                },
                &*ERR_KV_DISK_FULL,
            ),
            (
                errorpb::Error {
                    stale_command: Some(Default::default()),
                    ..Default::default()
                },
                &*ERR_KV_INGEST_FAILED,
            ),
        ] {
            assert!(kind.equal(Some(&ingest_api_error(error))));
        }
    }
    #[derive(Default)]
    struct MockImportClient {
        writes: Mutex<Vec<u64>>,
        ingests: Mutex<Vec<u64>>,
        busy: AtomicBool,
        not_leader: AtomicBool,
        changed_peers: AtomicBool,
        single_ingest: bool,
        busy_store: Option<u64>,
        region_boundaries: Vec<Vec<u8>>,
        scans: std::sync::atomic::AtomicUsize,
        write_errors: Mutex<HashMap<Vec<u8>, std::collections::VecDeque<Error>>>,
        ingest_errors: Mutex<HashMap<Vec<u8>, std::collections::VecDeque<errorpb::Error>>>,
        region_fail_after: Option<usize>,
        /// How many ingest requests fail before a store sees one.
        broken_ingests: std::sync::atomic::AtomicUsize,
        stores: Vec<tikv_client::pd_http::StoreInfo>,
        /// The messages of each store in the order of their sending, kept
        /// when set.
        sent: Option<Mutex<Vec<(u64, &'static str)>>>,
    }
    /// A stream that logs each message as it is sent.
    struct LoggedStream<'a>(u64, &'a Mutex<Vec<(u64, &'static str)>>, Vec<sst::SstMeta>);
    impl WriteStream for LoggedStream<'_> {
        fn send_msg(&mut self, _: &Context, request: sst::WriteRequest) -> Result<()> {
            let message = match request.chunk {
                Some(sst::write_request::Chunk::Meta(meta)) => {
                    self.2.push(meta);
                    "meta"
                }
                _ => "batch",
            };
            self.1.lock().unwrap().push((self.0, message));
            Ok(())
        }
        fn close_and_recv(self: Box<Self>, _: &Context) -> Result<sst::WriteResponse> {
            self.1.lock().unwrap().push((self.0, "close"));
            Ok(sst::WriteResponse { metas: self.2, ..Default::default() })
        }
    }
    impl tidb_br::restore::split::SplitAndScatter for MockImportClient {
        /// Go `split.SplitClient.SplitKeysAndScatter`.
        fn split_keys_and_scatter(&self, _: &Context, _: &[Vec<u8>]) -> tidb_br::errors::Result<Vec<crate::region_job::RegionInfo>> {
            Ok(Vec::new())
        }
        /// Go `split.SplitClient.WaitRegionsScattered`.
        fn wait_regions_scattered(&self, _: &Context, _: &[crate::region_job::RegionInfo]) -> (usize, tidb_br::errors::Result<()>) {
            (0, Ok(()))
        }
    }
    impl tidb_br::restore::split::ScanRegions for MockImportClient {
        /// Go `testSplitClient.ScanRegions`.
        fn scan_regions(&self, ctx: &Context, key: &[u8], end_key: &[u8], limit: usize) -> tidb_br::errors::Result<Vec<RegionInfo>> {
            if let Some(error) = ctx.err() {
                return Err(Arc::new(error));
            }
            let scan = self.scans.fetch_add(1, Ordering::SeqCst);
            if self.region_fail_after.is_some_and(|count| scan >= count) {
                return Err(tidb_br::errors::errorf("meet error when generateJobForRange"));
            }
            let offset = if self.changed_peers.load(Ordering::SeqCst) { 10 } else { 0 };
            let peers = (1 + offset..=3 + offset)
                .map(|id| metapb::Peer { id, store_id: id, ..Default::default() })
                .collect::<Vec<_>>();
            let starts = std::iter::once(&[][..]).chain(self.region_boundaries.iter().map(Vec::as_slice));
            let ends = self.region_boundaries.iter().map(Vec::as_slice).chain([&[][..]]);
            Ok(starts
                .zip(ends)
                .filter(|(start, end)| (end.is_empty() || key < *end) && (end_key.is_empty() || *start < end_key))
                .take(limit)
                .map(|(start, end)| RegionInfo {
                    leader: Some(peers[0]),
                    region: metapb::Region {
                        id: 1,
                        peers: peers.clone(),
                        start_key: start.to_vec(),
                        end_key: end.to_vec(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .collect())
        }
    }
    impl ImportClient for MockImportClient {
        /// Go `GetStoresInfo`.
        fn stores_info(&self) -> Result<Vec<tikv_client::pd_http::StoreInfo>> {
            Ok(self.stores.clone())
        }
        /// Go `ImportSST.Write`'s stream.
        fn open_write<'a>(&'a self, _: &Context, store_id: u64) -> Result<Box<dyn WriteStream + 'a>> {
            Ok(match &self.sent {
                Some(sent) => Box::new(LoggedStream(store_id, sent, Vec::new())),
                None => Box::new(BufferedWriteStream {
                    requests: Vec::new(),
                    write: Box::new(move |requests| self.write(store_id, requests)),
                }),
            })
        }
        /// Go `ImportSST.Write`.
        fn write(&self, id: u64, requests: Vec<sst::WriteRequest>) -> Result<sst::WriteResponse> {
            self.writes.lock().unwrap().push(id);
            if let Some(sst::write_request::Chunk::Batch(batch)) = &requests[1].chunk {
                if let Some(error) = self
                    .write_errors
                    .lock()
                    .unwrap()
                    .get_mut(&batch.pairs[0].key)
                    .and_then(|errors| errors.pop_front())
                {
                    return Err(error);
                }
            }
            let Some(sst::write_request::Chunk::Meta(meta)) = requests[0].chunk.clone() else {
                panic!("missing metadata");
            };
            assert!(requests[1..].iter().all(
                |r| matches!(&r.chunk,Some(sst::write_request::Chunk::Batch(b)) if b.commit_ts==42)
            ));
            Ok(sst::WriteResponse {
                metas: vec![meta],
                ..Default::default()
            })
        }
        /// Go `Backend.supportMultiIngest`.
        fn supports_multi_ingest(&self) -> bool {
            !self.single_ingest
        }
        /// Go `ImportSST.MultiIngest`.
        fn multi_ingest(
            &self,
            _: &Context,
            id: u64,
            request: sst::MultiIngestRequest,
        ) -> Result<sst::IngestResponse> {
            assert!(!self.single_ingest);
            self.ingests.lock().unwrap().push(id);
            if self.broken_ingests.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
                return Err(Error::Source(std::sync::Arc::new(tonic::Status::unavailable("connection reset"))));
            }
            if let Some(range) = request.ssts.first().and_then(|meta| meta.range.as_ref()) {
                let (_, key) = tidb_codec::decode_bytes(&range.start).unwrap();
                if let Some(error) = self
                    .ingest_errors
                    .lock()
                    .unwrap()
                    .get_mut(&key)
                    .and_then(|errors| errors.pop_front())
                {
                    return Ok(sst::IngestResponse { error: Some(error) });
                }
            }
            if !request.ssts.is_empty() && self.not_leader.swap(false, Ordering::SeqCst) {
                self.changed_peers.store(true, Ordering::SeqCst);
                return Ok(sst::IngestResponse {
                    error: Some(errorpb::Error {
                        not_leader: Some(errorpb::NotLeader {
                            leader: Some(metapb::Peer {
                                store_id: 11,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                });
            }
            Ok(sst::IngestResponse {
                error: if self.busy_store.is_none_or(|store| store == id)
                    && self.busy.swap(false, Ordering::SeqCst)
                {
                    Some(errorpb::Error {
                        server_is_busy: Some(Default::default()),
                        ..Default::default()
                    })
                } else {
                    None
                },
            })
        }
        /// Go `ImportSST.Ingest`.
        fn ingest(&self, _: &Context, id: u64, request: sst::IngestRequest) -> Result<sst::IngestResponse> {
            assert!(self.single_ingest);
            assert!(request.sst.is_some());
            self.ingests.lock().unwrap().push(id);
            Ok(sst::IngestResponse::default())
        }
        /// Go `ImportSST.DuplicateDetect`.
        fn duplicate_detect(
            &self,
            _: u64,
            _: sst::DuplicateDetectRequest,
            _: &mut (dyn FnMut(sst::DuplicateDetectResponse) -> Result<()> + Send),
        ) -> Result<()> {
            Ok(())
        }
        /// Go `tikv.Codec.GetAPIVersion`.
        fn api_version(&self) -> i32 {
            0
        }
        /// Go `tikv.Codec.EncodeKey`.
        fn encode_key(&self, key: &[u8]) -> Vec<u8> {
            key.to_vec()
        }
    }
    /// Go `local_test.go:TestPartialWriteIngestBusy`: a busy response must
    /// retry the existing SST, then import the remaining partial range.
    #[test]
    fn test_partial_write_ingest_busy() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(dir.path().join("engine"), 42, false, 1024).unwrap());
        engine
            .append_rows(
                0,
                &[
                    (b"a".to_vec(), b"a".to_vec(), vec![]),
                    (b"a2".to_vec(), b"a2".to_vec(), vec![]),
                ],
            )
            .unwrap();
        engine.flush().unwrap();
        let client = Arc::new(MockImportClient {
            writes: Mutex::new(vec![]),
            ingests: Mutex::new(vec![]),
            busy: AtomicBool::new(true),
            ..Default::default()
        });
        let cfg = BackendConfig {
            local_store_dir: dir.path().into(),
            resource_group_name: String::new(),
            task_type: String::new(),
            worker_concurrency: 1.into(),
            mem_table_size: 1024,
            local_writer_mem_cache_size: 1024,
            dupe_detect_enabled: false,
            kv_write_batch_size: 16 * 1024,
            should_check_write_stall: false,
            checkpoint_enabled: false,
            pause_pd_scheduler_scope: crate::local::PAUSE_PD_SCHEDULER_SCOPE_GLOBAL.into(),
            raft_kv2_switch_mode_duration: Duration::ZERO,
        };
        do_import(&Context::background(), &engine, &client, &cfg, 1, 960000).unwrap();
        assert_eq!(*client.writes.lock().unwrap(), [1, 2, 3, 1, 2, 3]);
        assert_eq!(*client.ingests.lock().unwrap(), [1, 1, 1]);
    }
    /// An engine of the keys `rows` with values of `value_len` bytes.
    fn engine_of(dir: &std::path::Path, rows: usize, value_len: usize) -> std::sync::Arc<Engine> {
        let engine = std::sync::Arc::new(Engine::open(dir.join("engine"), 42, false, 1 << 20).unwrap());
        for row in 0..rows {
            engine.append_rows(0, &[(format!("k{row:04}").into_bytes(), vec![7; value_len], vec![])]).unwrap();
        }
        engine.flush().unwrap();
        engine
    }
    /// Go `Ingestor.ingest`: an ingest request that itself failed is sent
    /// again, up to `maxRetryTimes`, without writing the SSTs again.
    #[test]
    fn a_failed_ingest_request_is_sent_again() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_of(dir.path(), 1, 1);
        let client = Arc::new(MockImportClient { broken_ingests: 2.into(), ..Default::default() });
        do_import(&Context::background(), &engine, &client, &import_test_config(dir.path()), 96 << 20, 960_000).unwrap();
        assert_eq!(*client.writes.lock().unwrap(), [1, 2, 3]);
        assert_eq!(*client.ingests.lock().unwrap(), [1, 1, 1]);
    }
    /// Go `doWrite`: every peer's stream gets its metadata first, then each
    /// batch goes to all of them.
    #[test]
    fn each_batch_goes_to_every_peer_in_turn() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_of(dir.path(), 2, 16);
        let client = Arc::new(MockImportClient { sent: Some(Mutex::default()), ..Default::default() });
        let mut cfg = import_test_config(dir.path());
        cfg.kv_write_batch_size = 16;
        do_import(&Context::background(), &engine, &client, &cfg, 96 << 20, 960_000).unwrap();
        let sent = client.sent.as_ref().unwrap().lock().unwrap();
        let want: Vec<_> = ["meta", "batch", "batch", "close"].into_iter().flat_map(|m| (1..=3).map(move |id| (id, m))).collect();
        assert_eq!(*sent, want);
    }
    /// Two pairs, which log each reading beside the messages of the streams.
    struct LoggedData(Arc<MockImportClient>);
    /// The pairs of [`LoggedData`] still to be read.
    struct LoggedIter<'a>(&'a LoggedData, std::vec::IntoIter<tidb_ingestor_engineapi::Pair>);
    impl tidb_ingestor_engineapi::ForwardIter for LoggedIter<'_> {
        fn next_pair(&mut self) -> std::result::Result<Option<tidb_ingestor_engineapi::Pair>, tidb_ingestor_engineapi::Error> {
            self.0.0.sent.as_ref().unwrap().lock().unwrap().push((0, "read"));
            Ok(self.1.next())
        }
    }
    impl IngestData for LoggedData {
        fn get_first_and_last_key(
            &self,
            _: &[u8],
            _: &[u8],
        ) -> std::result::Result<Option<tidb_ingestor_engineapi::Pair>, tidb_ingestor_engineapi::Error> {
            Ok(Some((b"a".to_vec(), b"b".to_vec())))
        }
        fn new_iter<'a>(
            &'a self,
            _: &[u8],
            _: &[u8],
        ) -> std::result::Result<Box<dyn tidb_ingestor_engineapi::ForwardIter + 'a>, tidb_ingestor_engineapi::Error> {
            let pairs = [b"a", b"b"].map(|key| (key.to_vec(), vec![7; 16]));
            Ok(Box::new(LoggedIter(self, Vec::from(pairs).into_iter())))
        }
        fn get_ts(&self) -> u64 {
            42
        }
        fn finish(&self, _: i64, _: i64) {}
    }
    /// Go `doWrite`'s `flushKVs`: a batch is sent as soon as it is read, so a
    /// job's pairs are never all in memory.
    #[test]
    fn a_write_sends_each_batch_before_it_reads_the_next() {
        let client = Arc::new(MockImportClient { sent: Some(Mutex::default()), ..Default::default() });
        let ctx = Context::background();
        let mut cfg = import_test_config(std::path::Path::new("unused"));
        cfg.kv_write_batch_size = 16;
        let ingestor = Ingestor::new_for_test(&ctx, cfg, Arc::clone(&client) as _);
        let data = Arc::new(LoggedData(Arc::clone(&client)));
        let job = RegionJob::new(region_of(1), Some(data), Range::default(), 96 << 20, 960_000, None);
        ingestor.do_write(&ctx, &job).unwrap();
        let sent = client.sent.as_ref().unwrap().lock().unwrap();
        let to_all = |message| (1..=3).map(move |id| (id, message));
        let read = || std::iter::once((0, "read"));
        let want: Vec<_> = to_all("meta")
            .chain(read())
            .chain(to_all("batch"))
            .chain(read())
            .chain(to_all("batch"))
            .chain(read())
            .chain(to_all("close"))
            .collect();
        assert_eq!(*sent, want);
    }
    /// Go `doWrite`'s `regionMaxSize`: with a split size of at most 96 MiB a
    /// region of up to 4/3 of it is written at once.
    #[test]
    fn a_region_of_100_mib_is_written_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_of(dir.path(), 100, 1 << 20);
        let client = Arc::new(MockImportClient { sent: Some(Mutex::default()), ..Default::default() });
        // The range holds more than the split size, as when the engine's
        // range properties underestimate it.
        assert_eq!(engine.get_region_split_keys(192 << 20, 960_000).unwrap().len(), 2);
        let ctx = Context::background();
        let local = LocalEngine::new(engine, 192 << 20, 960_000).unwrap();
        let ingestor = Ingestor::new_for_test(&ctx, import_test_config(dir.path()), Arc::clone(&client) as _);
        import_local(&ctx, &ingestor, local, 96 << 20, 960_000).unwrap();
        let closes = client.sent.as_ref().unwrap().lock().unwrap().iter().filter(|(_, m)| *m == "close").count();
        assert_eq!(closes, 3, "one write to each peer");
    }
    /// Go `blkStoreRegionJobWorker.preRunJob`: the stores of a job's peers
    /// are checked for free space, unless they do it themselves.
    #[test]
    fn a_full_store_fails_the_job_before_the_write() {
        use tikv_client::pd_http::{MetaStore, StoreInfo, StoreStatus};
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_of(dir.path(), 1, 1);
        let store = |id: u64, available: &str| StoreInfo {
            store: MetaStore { id: id as _, address: format!("tikv{id}"), ..Default::default() },
            status: StoreStatus { capacity: "100 GB".into(), available: available.into(), ..Default::default() },
        };
        let client = Arc::new(MockImportClient {
            stores: vec![store(1, "50 GB"), store(2, "4 GB"), store(3, "50 GB")],
            ..Default::default()
        });
        let import = |check_tikv_space| {
            let ctx = Context::background();
            let local = LocalEngine::new(Arc::clone(&engine), 96 << 20, 960_000).unwrap();
            let ingestor = Ingestor::over(&ctx, import_test_config(dir.path()), Arc::clone(&client) as _, check_tikv_space);
            import_local(&ctx, &ingestor, local, 96 << 20, 960_000)
        };
        let error = import(true).unwrap_err().to_string();
        assert!(error.contains("the remaining storage capacity of TiKV(tikv2) is less than 10%"), "{error}");
        assert!(client.writes.lock().unwrap().is_empty());
        import(false).unwrap();
        assert_eq!(*client.writes.lock().unwrap(), [1, 2, 3]);
    }
    /// Go `TestNotLeaderErrorNeedUpdatePeers` and partial-write test setup.
    fn import_test_config(path: &std::path::Path) -> BackendConfig {
        BackendConfig {
            local_store_dir: path.into(),
            resource_group_name: String::new(),
            task_type: String::new(),
            worker_concurrency: 1.into(),
            mem_table_size: 1024,
            local_writer_mem_cache_size: 1024,
            dupe_detect_enabled: false,
            kv_write_batch_size: 16 * 1024,
            should_check_write_stall: false,
            checkpoint_enabled: false,
            pause_pd_scheduler_scope: crate::local::PAUSE_PD_SCHEDULER_SCOPE_GLOBAL.into(),
            raft_kv2_switch_mode_duration: std::time::Duration::ZERO,
        }
    }
    /// Go `TestNotLeaderErrorNeedUpdatePeers`: write and busy-check the new peers
    /// after rescanning, including replacement of the old leader.
    #[test]
    fn test_not_leader_error_need_update_peers() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(dir.path().join("engine"), 42, false, 1024).unwrap());
        engine
            .append_rows(0, &[(b"a".to_vec(), b"a".to_vec(), vec![])])
            .unwrap();
        engine.flush().unwrap();
        let client = Arc::new(MockImportClient {
            not_leader: AtomicBool::new(true),
            ..Default::default()
        });
        let mut cfg = import_test_config(dir.path());
        cfg.should_check_write_stall = true;
        do_import(
            &Context::background(),
            &engine,
            &client,
            &cfg,
            96 * 1024 * 1024,
            960_000,
        )
        .unwrap();
        assert_eq!(*client.writes.lock().unwrap(), [1, 2, 3, 11, 12, 13]);
        assert_eq!(
            *client.ingests.lock().unwrap(),
            [1, 2, 3, 1, 11, 12, 13, 11]
        );
        assert_eq!(engine.imported_statistics(), (2, 1));
    }
    /// Go `TestPartialWriteIngestErrorWontPanic`: a not-leader response after a
    /// partial write must rescan without dereferencing the cleared write result.
    #[test]
    fn test_partial_write_ingest_error_wont_panic() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(dir.path().join("engine"), 42, false, 1024).unwrap());
        engine
            .append_rows(
                0,
                &[
                    (b"a".to_vec(), b"a".to_vec(), vec![]),
                    (b"a2".to_vec(), b"a2".to_vec(), vec![]),
                ],
            )
            .unwrap();
        engine.flush().unwrap();
        let client = Arc::new(MockImportClient {
            not_leader: AtomicBool::new(true),
            ..Default::default()
        });
        do_import(
            &Context::background(),
            &engine,
            &client,
            &import_test_config(dir.path()),
            1,
            960_000,
        )
        .unwrap();
        assert_eq!(
            *client.writes.lock().unwrap(),
            [1, 2, 3, 11, 12, 13, 11, 12, 13]
        );
        assert_eq!(*client.ingests.lock().unwrap(), [1, 11, 11]);
        assert_eq!(engine.imported_statistics(), (6, 2));
    }
    /// Region `base` with a leader and two followers on the stores after `base`.
    fn region_of(base: u64) -> RegionInfo {
        let peers: Vec<_> = (0..3).map(|i| metapb::Peer { id: base + i, store_id: base + i, ..Default::default() }).collect();
        RegionInfo {
            leader: Some(peers[0]),
            region: metapb::Region { id: base, peers, ..Default::default() },
            ..Default::default()
        }
    }
    /// Go `TestMultiIngest`'s unsupported-cluster fallback through `doIngest`:
    /// single-SST imports remove completed entries and bypass MultiIngest probes.
    #[test]
    fn test_multi_ingest_fallback() {
        let client = Arc::new(MockImportClient {
            single_ingest: true,
            ..Default::default()
        });
        let mut cfg = import_test_config(std::path::Path::new("unused"));
        cfg.should_check_write_stall = true;
        let ctx = Context::background();
        let ingestor = Ingestor::new_for_test(&ctx, cfg, Arc::clone(&client) as _);
        let mut job = RegionJob::new(region_of(1), None, Range::default(), 0, 0, None);
        job.write_result = Some(TiKVWriteResult { sst_meta: vec![sst::SstMeta::default(); 3], ..Default::default() });
        assert!(ingestor.do_ingest(&ctx, &mut job).unwrap().is_none());
        assert!(job.write_result.unwrap().sst_meta.is_empty());
        assert_eq!(*client.ingests.lock().unwrap(), [1, 1, 1]);
    }
    /// Go `TestCtxCancelIsIgnored`: cancellation from a failed worker must not
    /// replace the disk-full cause while the generator prepares its next range.
    #[test]
    fn test_ctx_cancel_is_ignored() {
        let _delay = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeGenerateJob",
            "sleep(1000)",
        );
        let _disk = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/WriteToTiKVNotEnoughDiskSpace",
            "return()",
        );
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(dir.path().join("engine"), 42, false, 1024).unwrap());
        for key in [b'a', b'b', b'c'] {
            engine
                .append_rows(0, &[(vec![key], vec![key], vec![])])
                .unwrap();
            engine.flush().unwrap();
        }
        assert_eq!(
            engine.get_region_split_keys(1, 1).unwrap(),
            [vec![b'a'], vec![b'b'], vec![b'c', 0]]
        );
        let client = Arc::new(MockImportClient {
            region_boundaries: vec![vec![b'b'], vec![b'c']],
            ..Default::default()
        });
        let error = do_import(
            &Context::background(),
            &engine,
            &client,
            &import_test_config(dir.path()),
            1,
            1,
        )
        .unwrap_err();
        assert!(tidb_ingestor_errdef::ERR_KV_DISK_FULL.equal(Some(&error)));
        assert_eq!(
            client.scans.load(Ordering::SeqCst),
            1,
            "cancelled generator must not scan the next range"
        );
    }
    /// Go `TestWorkerFailedWhenGeneratingJobs`: worker failure before the first
    /// PD scan cancels the generator and releases all outstanding references.
    #[test]
    fn test_worker_failed_when_generating_jobs() {
        let _dummy = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/sendDummyJob",
            "return()",
        );
        let _disk = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/WriteToTiKVNotEnoughDiskSpace",
            "return()",
        );
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(dir.path().join("engine"), 42, false, 1024).unwrap());
        engine
            .append_rows(0, &[(b"a".to_vec(), b"a".to_vec(), vec![])])
            .unwrap();
        engine.flush().unwrap();
        let client = Arc::new(MockImportClient::default());
        let error = do_import(
            &Context::background(),
            &engine,
            &client,
            &import_test_config(dir.path()),
            96 * 1024 * 1024,
            960_000,
        )
        .unwrap_err();
        assert!(tidb_ingestor_errdef::ERR_KV_DISK_FULL.equal(Some(&error)));
        assert_eq!(client.scans.load(Ordering::SeqCst), 0);
    }
    /// Go `doWrite`'s `changeEpochVersion` (the SST meta's epoch, version up
    /// or conf version down) and `NoLeader` (no leader metas: `ErrNoLeader`
    /// annotated with the expected leader, a retryable error).
    #[test]
    fn do_write_change_epoch_version_and_no_leader() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::background();
        let ingestor =
            Ingestor::new_for_test(&ctx, import_test_config(dir.path()), Arc::new(MockImportClient::default()) as _);
        let mut region = region_of(1);
        region.region.region_epoch = Some(metapb::RegionEpoch { conf_ver: 5, version: 9 });
        region.leader = Some(region.region.peers[1]);
        let data = engine_of(dir.path(), 1, 1);
        let job = RegionJob::new(region, Some(data as _), Range::default(), 96 << 20, 960_000, None);
        let write = || ingestor.do_write(&ctx, &job);
        for (terms, epoch) in [("return(3)", (5, 12)), ("return(-2)", (3, 9))] {
            let _fp = tidb_failpoint::enable_for_test(
                "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/changeEpochVersion",
                terms,
            );
            let result = write().unwrap();
            let got = result.sst_meta[0].region_epoch.unwrap();
            assert_eq!((got.conf_ver, got.version), epoch, "{terms}");
        }
        let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/NoLeader", "return");
        let Err(error) = write() else { panic!("NoLeader writes no SST") };
        assert!(
            error.to_string().starts_with("write to tikv with no leader returned, expected leader id 2: "),
            "{error}"
        );
        assert!(tidb_ingestor_errdef::ERR_NO_LEADER.equal(Some(&error as &dyn std::error::Error)));
        assert!(crate::job_worker::is_retryable_import_tikv_error(&error));
    }

    /// Go `TestCheckPeersBusy`: follower 12 stalls only its own region; region
    /// 21/22/23 still ingests, and the unfinished range retains its retry count.
    #[test]
    fn test_check_peers_busy() {
        let client = Arc::new(MockImportClient {
            busy: AtomicBool::new(true),
            busy_store: Some(12),
            ..Default::default()
        });
        let mut cfg = import_test_config(std::path::Path::new("unused"));
        cfg.should_check_write_stall = true;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(dir.path().join("engine"), 42, false, 1024).unwrap());
        let rows = [b'a', b'b'].map(|key| (vec![key], vec![key], vec![]));
        engine.append_rows(0, &rows).unwrap();
        engine.flush().unwrap();
        let ctx = Context::background();
        let ingestor = Ingestor::new_for_test(&ctx, cfg, Arc::clone(&client) as _);
        let mut retry = None;
        for (base, start, end) in [(11, b'a', b'b'), (21, b'b', b'c')] {
            let range = Range { start: vec![start], end: vec![end] };
            let mut job = RegionJob::new(region_of(base), Some(engine.clone() as _), range, 96 << 20, 960_000, None);
            job.retry_count = 20;
            job.write_result = Some(ingestor.do_write(&ctx, &job).unwrap());
            job.stage = JobStage::Wrote;
            if let Err(error) = ingestor.ingest(&ctx, &mut job) {
                job.last_retryable_error = Some(error);
                retry = Some(job);
            } else {
                assert!(job.write_result.unwrap().sst_meta.is_empty());
            }
        }
        assert_eq!(*client.writes.lock().unwrap(), [11, 12, 13, 21, 22, 23]);
        assert_eq!(*client.ingests.lock().unwrap(), [11, 12, 21, 22, 23, 21]);
        let (tx, rx) = tidb_goruntime::chan::unbounded();
        tx.send(retry.unwrap()).unwrap();
        drop(tx);
        let (out, _) = tidb_goruntime::chan::bounded(0);
        let retryer = RegionJobRetryer::new(&ctx, out);
        let dispatcher = Dispatcher::new(&ctx, rx, &retryer);
        dispatcher.mark_all_jobs_succeeded();
        dispatcher.run().unwrap();
        let queue = retryer.queue.lock().unwrap();
        let job = &queue.2.first_key_value().unwrap().1;
        assert_eq!(job.stage, JobStage::Wrote);
        assert_eq!(job.retry_count, 21);
        assert_eq!(job.key_range, Range { start: b"a".to_vec(), end: b"b".to_vec() });
    }
    /// Go `TestDoImport`: write retry, partial writes, ingest/write rescans,
    /// initial-generation failure, rescan-generation failure and fatal write.
    #[test]
    fn test_do_import() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(dir.path().join("engine"), 42, false, 1024).unwrap());
        let rows: Vec<_> = ["a", "b", "b2", "c", "c2"]
            .map(|key| (key.as_bytes().to_vec(), key.as_bytes().to_vec(), vec![]))
            .into();
        engine.append_rows(0, &rows).unwrap();
        engine.flush().unwrap();
        let client = Arc::new(MockImportClient {
            region_boundaries: vec![b"b".to_vec(), b"c".to_vec(), b"c2".to_vec(), b"d".to_vec()],
            ..Default::default()
        });
        for (key, message) in [
            (b"a".as_slice(), "RequestTooNew"),
            (b"c2".as_slice(), "is not fully replicated"),
        ] {
            client.write_errors.lock().unwrap().insert(
                key.to_vec(),
                [Error::Source(std::sync::Arc::new(tonic::Status::unknown(
                    message,
                )))]
                .into(),
            );
        }
        client.ingest_errors.lock().unwrap().insert(
            b"c".to_vec(),
            [errorpb::Error {
                epoch_not_match: Some(Default::default()),
                ..Default::default()
            }]
            .into(),
        );
        let mut cfg = import_test_config(dir.path());
        cfg.worker_concurrency = 2.into();
        do_import(&Context::background(), &engine, &client, &cfg, 1, 960_000).unwrap();
        assert_eq!(engine.imported_statistics().1, 5);
        assert!(
            client
                .write_errors
                .lock()
                .unwrap()
                .values()
                .all(|errors| errors.is_empty())
        );
        assert!(
            client
                .ingest_errors
                .lock()
                .unwrap()
                .values()
                .all(|errors| errors.is_empty())
        );
        // The scan itself retries, twice at each of its two levels here.
        tidb_br::restore::split::WAIT_REGION_ONLINE_ATTEMPT_TIMES.store(2, Ordering::SeqCst);
        for rescan in [false, true] {
            let client = Arc::new(MockImportClient {
                region_fail_after: Some(usize::from(rescan)),
                not_leader: AtomicBool::new(rescan),
                ..Default::default()
            });
            let error =
                do_import(&Context::background(), &engine, &client, &cfg, 1, 960_000).unwrap_err();
            assert!(error.to_string().contains("meet error when generateJobForRange"), "{error}");
        }
        let client = Arc::new(MockImportClient::default());
        client
            .write_errors
            .lock()
            .unwrap()
            .insert(b"a".to_vec(), [Error::Other("fatal error".into())].into());
        let error =
            do_import(&Context::background(), &engine, &client, &cfg, 1, 960_000).unwrap_err();
        assert_eq!(
            error.to_string(),
            "peer 1, store 1, region 1, epoch <nil>, when close write stream: fatal error"
        );
        // Go `TestDoImport`'s "context canceled before import completes"
        // (955fd6550b6): a cancelled caller's import is never reported done.
        for mid_flight in [false, true] {
            let (parent, cancel) = Context::with_cancel(&Context::background());
            let cancel = std::sync::Arc::new(cancel);
            let _hook = mid_flight.then(|| {
                let cancel = std::sync::Arc::clone(&cancel);
                tidb_failpoint::enable_call_for_test(
                    "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeExecuteRegionJob",
                    move |_| cancel.cancel(),
                )
            });
            if !mid_flight {
                cancel.cancel();
            }
            let result = do_import(&parent, &engine, &Arc::new(MockImportClient::default()), &cfg, 1, 960_000);
            let error = result.expect_err("a cancelled import is not done");
            assert!(error.to_string().contains("context canceled"), "mid_flight={mid_flight}: {error}");
        }

        // Go "context cancellation waits for running workers" (3f3660863c5):
        // doImport returns only after a worker blocked in its job exits.
        let (parent, cancel) = Context::with_cancel(&Context::background());
        let (started_tx, started) = tidb_goruntime::chan::bounded::<()>(1);
        let exited = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _hook = {
            let exited = std::sync::Arc::clone(&exited);
            tidb_failpoint::enable_call_for_test(
                "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeExecuteRegionJob",
                move |ctx: &mut dyn std::any::Any| {
                    let ctx = ctx.downcast_ref::<Context>().expect("beforeExecuteRegionJob passes the worker context");
                    let _ = started_tx.try_send(());
                    let _ = ctx.done().recv();
                    tidb_goruntime::proc::sleep(Duration::from_millis(200));
                    exited.store(true, std::sync::atomic::Ordering::SeqCst);
                },
            )
        };
        tidb_goruntime::thread::scope(|scope| {
            let import = scope.spawn(|| do_import(&parent, &engine, &Arc::new(MockImportClient::default()), &cfg, 1, 960_000));
            started.recv_timeout(Duration::from_secs(10)).expect("a region job worker starts");
            cancel.cancel();
            let error = import.join().unwrap().expect_err("a cancelled import is not done");
            assert!(error.to_string().contains("context canceled"), "{error}");
            assert!(
                exited.load(std::sync::atomic::Ordering::SeqCst),
                "doImport returned before its running worker exited"
            );
        });
    }
    /// Go `ingestcli/ingest_err_test.go:TestGetIngestFailedMsg`.
    #[test]
    fn test_get_ingest_failed_msg() {
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                key_not_in_region: Some(Default::default()),
                ..Default::default()
            }),
            "KeyNotInRegion"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                stale_command: Some(Default::default()),
                ..Default::default()
            }),
            "StaleCommand"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            }),
            "StoreNotMatch"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                raft_entry_too_large: Some(Default::default()),
                ..Default::default()
            }),
            "RaftEntryTooLarge"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                max_timestamp_not_synced: Some(Default::default()),
                ..Default::default()
            }),
            "MaxTimestampNotSynced"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                proposal_in_merging_mode: Some(Default::default()),
                ..Default::default()
            }),
            "ProposalInMergingMode"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                data_is_not_ready: Some(Default::default()),
                ..Default::default()
            }),
            "DataIsNotReady"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                region_not_initialized: Some(Default::default()),
                ..Default::default()
            }),
            "RegionNotInitialized"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                recovery_in_progress: Some(Default::default()),
                ..Default::default()
            }),
            "RecoveryInProgress"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                flashback_in_progress: Some(Default::default()),
                ..Default::default()
            }),
            "FlashbackInProgress"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                flashback_not_prepared: Some(Default::default()),
                ..Default::default()
            }),
            "FlashbackNotPrepared"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                is_witness: Some(Default::default()),
                ..Default::default()
            }),
            "IsWitness"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                mismatch_peer_id: Some(Default::default()),
                ..Default::default()
            }),
            "MismatchPeerId"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                bucket_version_not_match: Some(Default::default()),
                ..Default::default()
            }),
            "BucketVersionNotMatch"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                undetermined_result: Some(Default::default()),
                ..Default::default()
            }),
            "UndeterminedResult"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                region_not_initialized: Some(Default::default()),
                message: "the message".into(),
                ..Default::default()
            }),
            "RegionNotInitialized the message"
        );
        assert_eq!(
            get_ingest_failed_msg(&errorpb::Error {
                message: "the message".into(),
                ..Default::default()
            }),
            "the message"
        );
    }
}


/// Go `tikvWriteResult`.
#[derive(Default, Clone)]
pub struct TiKVWriteResult {
    /// Go `emptyJob`.
    pub empty_job: bool,
    /// Go `count`.
    pub count: u64,
    /// Go `totalBytes`.
    pub total_bytes: u64,
    /// Go `remainingStartKey`.
    pub remaining_start_key: Option<Vec<u8>>,
    /// Go `sstMeta`.
    pub sst_meta: Vec<sst::SstMeta>,
}
/// Go `regionJob`: the data of one key range to write to and ingest into one
/// region.
pub struct RegionJob {
    /// Go `keyRange`: it may change while the job runs, after partial data is
    /// written or the region splits.
    pub key_range: Range,
    /// Go `region`.
    pub region: Option<RegionInfo>,
    /// Go `stage`, changed only by [`RegionJob::convert_stage_to`].
    pub stage: JobStage,
    /// Go `writeResult`, available in the wrote and ingested stages.
    pub write_result: Option<TiKVWriteResult>,
    /// Go `ingestData`.
    pub ingest_data: Option<Arc<dyn IngestData>>,
    /// Go `regionSplitSize`.
    pub region_split_size: u64,
    /// Go `regionSplitKeys`.
    pub region_split_keys: u64,
    /// Go `retryCount`.
    pub retry_count: usize,
    /// Go `waitUntil`.
    pub wait_until: std::time::Instant,
    /// Go `lastRetryableErr`.
    pub last_retryable_error: Option<Error>,
    /// Go `metrics`.
    pub(crate) metrics: Option<Arc<tidb_lightning_metric::Common>>,
    /// Go `ref` until `done`: dropping the job releases it.
    pub(crate) job_ref: Option<JobRef>,
}
impl RegionJob {
    /// Go `newRegionJob`.
    pub fn new(
        region: RegionInfo,
        data: Option<Arc<dyn IngestData>>,
        key_range: Range,
        region_split_size: u64,
        region_split_keys: u64,
        metrics: Option<&Arc<tidb_lightning_metric::Common>>,
    ) -> Self {
        Self {
            key_range,
            region: Some(region),
            stage: JobStage::RegionScanned,
            write_result: None,
            ingest_data: data,
            region_split_size,
            region_split_keys,
            retry_count: 0,
            wait_until: std::time::Instant::now(),
            last_retryable_error: None,
            metrics: metrics.cloned(),
            job_ref: None,
        }
    }
    /// Go `regionJob.convertStageTo`.
    pub fn convert_stage_to(&mut self, stage: JobStage) {
        self.stage = stage;
        match stage {
            JobStage::RegionScanned => self.write_result = None,
            JobStage::NeedRescan => self.region = None,
            JobStage::Ingested => {
                // when writing is skipped because key range is empty
                let Some(written) = &self.write_result else { return };
                if let Some(data) = &self.ingest_data {
                    data.finish(written.total_bytes as i64, written.count as i64);
                }
                if let Some(metrics) = &self.metrics {
                    metrics
                        .bytes_counter
                        .with_label_values(&[tidb_lightning_metric::STATE_IMPORTED])
                        .inc_by(written.total_bytes as f64);
                }
            }
            JobStage::Wrote => {}
        }
    }
}
impl tidb_resourcemanager_pool_workerpool::TaskMayPanic<Error> for RegionJob {
    /// Go `regionJob.RecoverArgs`.
    fn recover_args(&self) -> (String, String, Option<Error>) {
        ("regionJob".into(), "regionJob".into(), None)
    }
}

/// Go `newRegionJobs`: the jobs of `sorted_job_ranges` in `sorted_regions`,
/// whose bounds are already decoded.
pub fn new_region_jobs(
    sorted_regions: &[RegionInfo],
    data: Option<&Arc<dyn IngestData>>,
    sorted_job_ranges: &[Range],
    region_split_size: u64,
    region_split_keys: u64,
    metrics: Option<&Arc<tidb_lightning_metric::Common>>,
) -> Vec<RegionJob> {
    let mut jobs = Vec::with_capacity(sorted_regions.len().max(sorted_job_ranges.len()) * 2);
    let mut regions = sorted_regions.iter();
    let Some(mut region) = regions.next() else { return jobs };
    for job_range in sorted_job_ranges {
        let mut push = |region: &RegionInfo, end: &[u8]| {
            let start = job_range.start.clone().max(region.region.start_key.clone());
            jobs.push(RegionJob::new(
                region.clone(),
                data.cloned(),
                Range { start, end: end.to_vec() },
                region_split_size,
                region_split_keys,
                metrics,
            ));
        };
        // build the job and move to next region for these cases:
        //
        // --region--)           or   -----region--)
        // -------job range--)        --job range--)
        while !crate::localhelper::before_end(&job_range.end, &region.region.end_key) {
            push(region, &region.region.end_key);
            let Some(next) = regions.next() else { return jobs };
            region = next;
        }
        // now we can make sure
        //
        //               --region--)
        // --job range--)
        //
        // only need to handle the case that job range has remaining part after above loop:
        //
        //            [----region--)
        // --job range--)
        if region.region.start_key < job_range.end {
            push(region, &job_range.end);
        }
    }
    jobs
}

#[cfg(test)]
mod job_tests {
    use super::*;
    /// Go `TestNewRegionJobs`, all six range-intersection cases.
    #[test]
    fn test_new_region_jobs() {
        for (regions, ranges, expected) in [
            (vec![1, 0], vec![2, 3, 4], vec![2, 3, 4]),
            (vec![1, 4], vec![1, 2, 3, 4], vec![1, 2, 3, 4]),
            (vec![1, 2, 3, 4], vec![1, 4], vec![1, 2, 3, 4]),
            (vec![1, 3, 5, 7], vec![2, 4, 6], vec![2, 3, 4, 5, 6]),
            (vec![1, 4, 7], vec![2, 3, 4, 5, 6], vec![2, 3, 4, 5, 6]),
            (
                vec![1, 5, 6, 7, 8, 12],
                vec![1, 2, 3, 4, 9, 10, 12],
                vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12],
            ),
        ] {
            let regions: Vec<_> = regions
                .windows(2)
                .map(|keys| RegionInfo {
                    region: metapb::Region {
                        start_key: vec![keys[0]],
                        end_key: if keys[1] == 0 { vec![] } else { vec![keys[1]] },
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .collect();
            let ranges_of = |keys: &[u8]| -> Vec<_> {
                keys.windows(2).map(|keys| Range { start: vec![keys[0]], end: vec![keys[1]] }).collect()
            };
            let jobs = new_region_jobs(&regions, None, &ranges_of(&ranges), 0, 0, None);
            assert_eq!(
                jobs.into_iter()
                    .map(|job| job.key_range)
                    .collect::<Vec<_>>(),
                ranges_of(&expected)
            );
        }
    }
    /// Go `TestExtractRegionFromErrForNextGen`, and the classic answer to the
    /// same store error.
    #[test]
    fn test_extract_region_from_err_for_next_gen() {
        let leader = metapb::Peer { id: 1, ..Default::default() };
        let region = |version| metapb::Region {
            id: 1,
            start_key: vec![1],
            end_key: vec![3],
            region_epoch: Some(metapb::RegionEpoch { conf_ver: 1, version }),
            peers: vec![leader],
            ..Default::default()
        };
        let meta = |start| sst::SstMeta {
            range: Some(sst::Range { start, end: vec![2] }),
            ..Default::default()
        };
        let job_region = RegionInfo { region: region(1), leader: Some(leader), ..Default::default() };
        let error = errorpb::Error {
            epoch_not_match: Some(errorpb::EpochNotMatch { current_regions: vec![region(2)] }),
            ..Default::default()
        };
        let error = new_ingest_api_error(error, &job_region, &[meta(vec![1]), meta(vec![1, 1])]);
        assert_eq!(matches!(error, Error::IngestRegion { .. }), !tidb_config_kerneltype::is_next_gen());
    }
}

/// Go `regionJobRetryer`; owned jobs replace Go's reference-counted queue.
/// The queue lock is never held while delivering a job to a blocked worker.
pub struct RegionJobRetryer {
    ctx: Context,
    cancel: tidb_gocontext::CancelFunc,
    queue: Mutex<(
        bool,
        u64,
        std::collections::BTreeMap<(std::time::Instant, u64), RegionJob>,
    )>,
    reload: tidb_goruntime::chan::Sender<()>,
    wake: tidb_goruntime::chan::Receiver<()>,
    output: Mutex<Option<tidb_goruntime::chan::Sender<RegionJob>>>,
}
impl RegionJobRetryer {
    /// Go `newRegionJobRetryer`.
    pub fn new(ctx: &Context, output: tidb_goruntime::chan::Sender<RegionJob>) -> Self {
        let (ctx, cancel) = Context::with_cancel(ctx);
        let (reload, wake) = tidb_goruntime::chan::bounded(1);
        Self {
            ctx,
            cancel,
            queue: Mutex::new((false, 0, Default::default())),
            reload,
            wake,
            output: Mutex::new(Some(output)),
        }
    }
    /// Go `regionJobRetryer.push`, returning ownership when the queue is closed.
    pub fn push(&self, job: RegionJob) -> std::result::Result<(), RegionJob> {
        let mut queue = self.queue.lock().unwrap();
        if queue.0 {
            return Err(job);
        }
        let id = queue.1;
        queue.1 += 1;
        queue.2.insert((job.wait_until, id), job);
        let _ = self.reload.try_send(());
        Ok(())
    }
    /// Go `regionJobRetryer.run`; cancellation drops queued and in-flight jobs.
    pub fn run(&self) {
        let Some(output) = self.output.lock().unwrap().clone() else {
            return;
        };
        loop {
            if self.ctx.err().is_some() {
                break;
            }
            let deadline = self
                .queue
                .lock()
                .unwrap()
                .2
                .first_key_value()
                .map(|(key, _)| key.0);
            match deadline {
                None => {
                    tidb_goruntime::select! { recv(self.ctx.done()) -> _ => break,recv(self.wake) -> _ => {} }
                }
                Some(deadline) => {
                    let wait = tidb_goruntime::chan::after(
                        deadline.saturating_duration_since(std::time::Instant::now()),
                    );
                    tidb_goruntime::select! { recv(self.ctx.done()) -> _ => break,recv(self.wake) -> _ => continue,recv(wait) -> _ => {} }
                    let Some((_, job)) = self.queue.lock().unwrap().2.pop_first() else {
                        continue;
                    };
                    tidb_goruntime::select! { recv(self.ctx.done()) -> _ => break,send(output,job) -> result => if result.is_err() { break; } }
                }
            }
        }
        self.cleanup_unprocessed_jobs();
    }
    /// Go `regionJobRetryer.close`, after all jobs have completed.
    pub fn close(&self) {
        self.cancel.cancel();
        self.output.lock().unwrap().take();
    }
    /// Go `regionJobRetryer.cleanupUnprocessedJobs`.
    fn cleanup_unprocessed_jobs(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.0 = true;
        queue.2.clear();
    }
}
/// Go `maxRetryBackoffSecond`.
const MAX_RETRY_BACKOFF_SECOND: u64 = 30;

/// Go `dispatcher`: hands the jobs the workers are done with to the retryer,
/// or ends them.
pub struct Dispatcher<'a> {
    /// Go `workerCtx`.
    ctx: Context,
    /// Go `allJobsSucceeded`, which tells the normal closing of the result
    /// channel from an error's cleanup: closed when the sender is taken.
    all_jobs_succeeded: Mutex<Option<tidb_goruntime::chan::Sender<()>>>,
    succeeded: tidb_goruntime::chan::Receiver<()>,
    /// Go `jobFromWorkerCh`.
    input: tidb_goruntime::chan::Receiver<RegionJob>,
    /// Go `retryer`.
    retryer: &'a RegionJobRetryer,
}
impl<'a> Dispatcher<'a> {
    /// Go `newDispatcher`.
    pub fn new(ctx: &Context, input: tidb_goruntime::chan::Receiver<RegionJob>, retryer: &'a RegionJobRetryer) -> Self {
        let (sender, succeeded) = tidb_goruntime::chan::bounded(0);
        Self { ctx: ctx.clone(), all_jobs_succeeded: Mutex::new(Some(sender)), succeeded, input, retryer }
    }

    /// Go `dispatcher.markAllJobsSucceeded`.
    pub fn mark_all_jobs_succeeded(&self) {
        self.all_jobs_succeeded.lock().unwrap().take();
    }

    /// Go `dispatcher.run`.
    pub fn run(&self) -> Result<()> {
        let ended = || Err(self.ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled).into());
        loop {
            let job = tidb_goruntime::select! {
                recv(self.ctx.done()) -> _ => return ended(),
                recv(self.input) -> job => job,
            };
            let Ok(job) = job else {
                tidb_failpoint::inject_call(
                    "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeWaitForRegionJobWorkerPoolOutcome",
                    &mut (),
                );
                tidb_goruntime::select! {
                    recv(self.ctx.done()) -> _ => return ended(),
                    recv(self.succeeded) -> _ => {}
                }
                self.retryer.close();
                return Ok(());
            };
            match job.stage {
                JobStage::RegionScanned | JobStage::Wrote => self.retry(job)?,
                JobStage::Ingested => {}
                JobStage::NeedRescan => panic!("should not reach here"),
            }
        }
    }

    /// `dispatcher.run`'s retry of a job that is not ingested yet.
    fn retry(&self, mut job: RegionJob) -> Result<()> {
        let field = |name, text: String| Field::string(name, text);
        job.retry_count += 1;
        if job.retry_count > crate::local::MAX_WRITE_AND_INGEST_RETRY_TIMES.load(std::sync::atomic::Ordering::SeqCst) {
            if let Some(last_err) = job.last_retryable_error.take() {
                return Err(last_err);
            }
            let last_err = Error::Other("retry limit exceeded".into());
            tidb_log::error(
                "lastRetryableErr should not be nil",
                &[
                    logutil::key("startKey", &job.key_range.start),
                    logutil::key("endKey", &job.key_range.end),
                    field("stage", job.stage.to_string()),
                    tidb_logutil::zap_error(&last_err),
                ],
            );
            return Err(last_err);
        }
        // max retry backoff time: 2+4+8+16+30*26=810s
        let mut backoff = Duration::from_secs((1_u64 << job.retry_count.min(5)).min(MAX_RETRY_BACKOFF_SECOND));
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/adjustRegionJobRetryBackoff",
            &mut backoff,
        );
        job.wait_until = std::time::Instant::now() + backoff;
        let mut fields = vec![
            logutil::key("startKey", &job.key_range.start),
            logutil::key("endKey", &job.key_range.end),
            field("stage", job.stage.to_string()),
            Field::new("retryCount", tidb_log::Value::I64(job.retry_count as i64)),
            Field::string("waitUntil", tidb_log::format_time(&(chrono::Local::now() + backoff).fixed_offset())),
        ];
        fields.extend(job.last_retryable_error.as_ref().map(short_error));
        tidb_log::info("put job back to jobCh to retry later", &fields);
        // A closed retryer (a worker failed) gives the job back, which ends it.
        drop(self.retryer.push(job));
        Ok(())
    }
}

/// Go `log.ShortError` of a backend error.
pub(crate) fn short_error(error: &Error) -> Field {
    Field::string("error", error.to_string())
}

struct BalanceState {
    jobs: std::collections::BTreeMap<u64, RegionJob>,
    next: u64,
    load: HashMap<u64, usize>,
}
/// Go `storeBalancer`; a single mutex makes selection and peer-load accounting
/// atomic, including repeated peer store IDs.
pub struct StoreBalancer {
    state: Mutex<BalanceState>,
}
impl Default for StoreBalancer {
    /// Go `newStoreBalancer`.
    fn default() -> Self {
        Self {
            state: Mutex::new(BalanceState {
                jobs: Default::default(),
                next: 0,
                load: Default::default(),
            }),
        }
    }
}
impl StoreBalancer {
    /// Go `storeBalancer.runReadToWorkerCh` queue insertion.
    pub fn push(&self, job: RegionJob) {
        let mut state = self.state.lock().unwrap();
        let id = state.next;
        state.next += 1;
        state.jobs.insert(id, job);
    }
    /// Go `storeBalancer.jobLen`.
    pub fn job_len(&self) -> usize {
        self.state.lock().unwrap().jobs.len()
    }
    /// Go `storeBalancer.pickJob`.
    pub fn pick_job(&self) -> Option<RegionJob> {
        let mut state = self.state.lock().unwrap();
        let id = *state
            .jobs
            .iter()
            .min_by_key(|(_, job)| {
                job.region.as_ref().map_or(0, |region| {
                    region
                        .region
                        .peers
                        .iter()
                        .map(|p| state.load.get(&p.store_id).copied().unwrap_or(0))
                        .sum::<usize>()
                })
            })
            .map(|(id, _)| id)?;
        let job = state.jobs.remove(&id).unwrap();
        if let Some(region) = &job.region {
            for peer in &region.region.peers {
                *state.load.entry(peer.store_id).or_default() += 1;
            }
        }
        Some(job)
    }
    /// Go `storeBalancer.releaseStoreLoad`.
    pub fn release_store_load(&self, peers: &[metapb::Peer]) {
        let mut state = self.state.lock().unwrap();
        for peer in peers {
            let Some(load) = state.load.get_mut(&peer.store_id) else {
                tidb_intest::assert_with_message(false, format!("missing key in storeLoadMap. key: {}", peer.store_id));
                tidb_log::error("missing key in storeLoadMap", &[Field::new("storeID", tidb_log::Value::U64(peer.store_id))]);
                continue;
            };
            *load -= 1;
        }
    }
    /// Whether no store has a job being processed.
    pub(crate) fn no_load(&self) -> bool {
        self.state.lock().unwrap().load.values().all(|load| *load == 0)
    }
    /// Go `storeBalancer.run`. Neither side fails except by a panic, so it
    /// makes use of the error group.
    pub fn run(
        &self,
        ctx: &Context,
        input: tidb_goruntime::chan::Receiver<RegionJob>,
        output: tidb_goruntime::chan::Sender<RegionJob>,
    ) -> Result<()> {
        let (group, ctx) = ErrorGroupWithRecover::with_ctx(ctx, recovered_error);
        let (send_ctx, cancel_send) = Context::with_cancel(&ctx);
        let (wake_sender, wake) = tidb_goruntime::chan::bounded(1);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| {
                group.run(|| {
                    self.run_send_to_worker(&send_ctx, &wake, output);
                    Ok(())
                });
            });
            group.run(|| {
                self.run_read_to_worker_ch(&ctx, input, &wake_sender);
                cancel_send.cancel();
                Ok(())
            });
        });
        group.wait()?;
        self.state.lock().unwrap().jobs.clear();
        Ok(())
    }
    /// Go `storeBalancer.runReadToWorkerCh`.
    fn run_read_to_worker_ch(
        &self,
        ctx: &Context,
        input: tidb_goruntime::chan::Receiver<RegionJob>,
        wake_send_to_worker: &tidb_goruntime::chan::Sender<()>,
    ) {
        loop {
            tidb_goruntime::select! {
                recv(ctx.done()) -> _ => return,
                recv(input) -> job => {
                    let Ok(job) = job else { return };
                    self.push(job);
                    let _ = wake_send_to_worker.try_send(());
                }
            }
        }
    }
    /// Go `storeBalancer.runSendToWorker`.
    fn run_send_to_worker(
        &self,
        ctx: &Context,
        wake: &tidb_goruntime::chan::Receiver<()>,
        output: tidb_goruntime::chan::Sender<RegionJob>,
    ) {
        loop {
            tidb_goruntime::select! {
                recv(ctx.done()) -> _ => return,
                recv(wake) -> _ => {}
            }
            // after the job is picked and before the job is sent to worker, the score may
            // have changed so we should pick again to get the optimal job. However for
            // simplicity we don't do it. The optimal job will be picked in the next round.
            while let Some(job) = self.pick_job() {
                let peers = job.region.as_ref().map(|r| r.region.peers.clone()).unwrap_or_default();
                let sent = tidb_goruntime::select! {
                    recv(ctx.done()) -> _ => false,
                    send(output, job) -> sent => sent.is_ok(),
                };
                if !sent {
                    self.release_store_load(&peers);
                    return;
                }
            }
        }
    }
}

/// A recovered panic of the pipeline as its error.
pub(crate) fn recovered_error(error: tidb_driver_error::ExecError) -> Error {
    Error::Source(Arc::from(as_std_error(error)))
}

#[cfg(test)]
mod scheduling_tests {
    use super::*;
    /// Go `TestStoreBalancerPick region-job fixture`.
    fn job(id: u64, stores: &[u64]) -> RegionJob {
        RegionJob::new(
            RegionInfo {
                region: metapb::Region {
                    id,
                    peers: stores
                        .iter()
                        .enumerate()
                        .map(|(n, id)| metapb::Peer {
                            id: n as u64 + 1,
                            store_id: *id,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
            Range::default(),
            0,
            0,
            None,
        )
    }
    /// Go `TestRegionJobRetryer`, wake earlier deadline, blocked-send push,
    /// cancel cleanup, and happy-path channel closure.
    #[test]
    fn test_region_job_retryer() {
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (tx, rx) = tidb_goruntime::chan::bounded(0);
        let queue = RegionJobRetryer::new(&ctx, tx);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| queue.run());
            for id in 0..8 {
                let mut job = job(id, &[]);
                job.wait_until += Duration::from_secs(3600);
                assert!(queue.push(job).is_ok());
            }
            assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());
            assert!(queue.push(job(123, &[])).is_ok());
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(1))
                    .unwrap()
                    .region
                    .unwrap()
                    .region
                    .id,
                123
            );
            assert!(queue.push(job(456, &[])).is_ok());
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
            assert!(queue.push(job(789, &[])).is_ok());
            cancel.cancel();
        });
        assert!(queue.queue.lock().unwrap().2.is_empty());
        assert!(queue.push(job(1, &[])).is_err());
        let (tx, rx) = tidb_goruntime::chan::bounded(0);
        let queue = RegionJobRetryer::new(&Context::background(), tx);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| queue.run());
            assert!(queue.push(job(1, &[])).is_ok());
            rx.recv().unwrap();
            queue.close();
        });
        assert!(rx.recv().is_err());
    }
    /// Go `TestStoreBalancerPick`, including two peers on the same busy store.
    #[test]
    fn test_store_balancer_pick() {
        let b = StoreBalancer::default();
        b.push(job(1, &[1, 2]));
        let first = b.pick_job().unwrap();
        b.push(job(2, &[2, 2]));
        b.push(job(3, &[3, 4]));
        let idle = b.pick_job().unwrap();
        let busy = b.pick_job().unwrap();
        assert_eq!(idle.region.as_ref().unwrap().region.id, 3);
        assert_eq!(busy.region.as_ref().unwrap().region.id, 2);
        for j in [first, idle, busy] {
            b.release_store_load(&j.region.unwrap().region.peers);
        }
        assert!(b.state.lock().unwrap().load.values().all(|n| *n == 0));
    }
    /// Go `TestCancelBalancer`.
    #[test]
    fn test_cancel_balancer() {
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (tx, rx) = tidb_goruntime::chan::bounded(0);
        let (out, _rx) = tidb_goruntime::chan::bounded(0);
        let b = StoreBalancer::default();
        tidb_goruntime::thread::scope(|scope| {
            let running = scope.spawn(|| b.run(&ctx, rx, out));
            for n in 0..20 {
                tx.send(job(n, &[n % 10])).unwrap();
            }
            cancel.cancel();
            assert!(running.join().unwrap().is_ok());
        });
        assert_eq!(b.job_len(), 0);
        assert!(b.state.lock().unwrap().load.values().all(|n| *n == 0));
    }
    /// Go `TestStoreBalancerNoRace`, concurrent load release while picking.
    #[test]
    fn test_store_balancer_no_race() {
        let b = StoreBalancer::default();
        for n in 0..200 {
            b.push(job(n, &[n % 10, (n * 7) % 10]));
        }
        tidb_goruntime::thread::scope(|scope| {
            for _ in 0..4 {
                let b = &b;
                scope.spawn(move || {
                    while let Some(j) = b.pick_job() {
                        b.release_store_load(&j.region.unwrap().region.peers);
                    }
                });
            }
        });
        assert_eq!(b.job_len(), 0);
        assert!(b.state.lock().unwrap().load.values().all(|n| *n == 0));
    }
    /// Go `TestUpdateAndGetLimiterConcurrencySafety`.
    #[test]
    fn test_update_and_get_limiter_concurrency_safety() {
        let limiter = crate::localhelper::StoreWriteLimiter::new(0);
        tidb_goruntime::thread::scope(|scope| {
            for n in 0..100 {
                let limiter = &limiter;
                scope.spawn(move || limiter.update_limit(n));
                scope.spawn(move || {
                    let _ = limiter.limit();
                });
            }
        });
    }
}

/// The sending half of Go `generateAndSendJob`: ref all jobs before sending
/// any, so that an early one ending does not end the wait for the others.
/// Returns whether every job was sent; `ctx` ending drops the rest.
pub(crate) fn send_region_jobs(
    ctx: &Context,
    job_wg: &JobTracker,
    mut jobs: Vec<RegionJob>,
    output: &tidb_goruntime::chan::Sender<RegionJob>,
) -> bool {
    for job in &mut jobs {
        job.job_ref = Some(job_wg.acquire());
    }
    for job in jobs {
        let sent = tidb_goruntime::select! {
            recv(ctx.done()) -> _ => false,
            send(output, job) -> sent => sent.is_ok(),
        };
        if !sent {
            return false;
        }
    }
    true
}

/// Go `regionJob.ref/done` and `jobWg`, with scoped ownership instead of
/// manually pairing WaitGroup.Add/Done across every cancellation branch.
#[derive(Clone, Default)]
pub(crate) struct JobTracker(std::sync::Arc<(Mutex<usize>, tidb_goruntime::sync::Condvar)>);
pub(crate) struct JobRef(JobTracker);
impl JobTracker {
    /// Go `regionJob.ref`.
    pub(crate) fn acquire(&self) -> JobRef {
        *self.0.0.lock().unwrap() += 1;
        JobRef(self.clone())
    }
    /// Go `jobWg.Wait`, interrupted by worker failure/cancellation.
    pub(crate) fn wait(&self, ctx: &Context) {
        let mut count = self.0.0.lock().unwrap();
        while *count != 0 && ctx.err().is_none() {
            count = self
                .0
                .1
                .wait_timeout(count, Duration::from_millis(20))
                .unwrap()
                .0;
        }
    }
}
impl JobRef {
    /// Go rescan's references for every regenerated job before publication.
    pub(crate) fn acquire(&self) -> Self {
        self.0.acquire()
    }
}
impl Drop for JobRef {
    /// Go `regionJob.done`.
    fn drop(&mut self) {
        let mut count = self.0.0.0.lock().unwrap();
        *count -= 1;
        if *count == 0 {
            self.0.0.1.notify_all();
        }
    }
}

#[cfg(test)]
mod job_reference_tests {
    use super::*;
    /// Go `TestRefAllJobsBeforeSending` job ranges, including empty jobs.
    fn jobs(count: usize) -> Vec<RegionJob> {
        (0..count)
            .map(|index| {
                RegionJob::new(
                    RegionInfo::default(),
                    None,
                    Range { start: vec![b'a' + index as u8], end: vec![b'b' + index as u8] },
                    0,
                    0,
                    None,
                )
            })
            .collect()
    }
    /// Go `TestRefAllJobsBeforeSending`: no early cleanup when an empty first job finishes.
    #[test]
    fn test_ref_all_jobs_before_sending() {
        let tracker = JobTracker::default();
        let (sender, receiver) = tidb_goruntime::chan::bounded(0);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| send_region_jobs(&Context::background(), &tracker, jobs(5), &sender));
            for remaining in (1..=5).rev() {
                let job = receiver.recv().unwrap();
                assert_eq!(*tracker.0.0.lock().unwrap(), remaining);
                drop(job);
            }
        });
        assert_eq!(*tracker.0.0.lock().unwrap(), 0);
    }
    /// Go `TestGenerateAndSendJobDoneAllRefedJobsOnCancel`: cancel after first job.
    #[test]
    fn test_generate_and_send_job_done_all_refed_jobs_on_cancel() {
        let tracker = JobTracker::default();
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (sender, receiver) = tidb_goruntime::chan::bounded(0);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| send_region_jobs(&ctx, &tracker, jobs(4), &sender));
            let job = receiver.recv().unwrap();
            assert_eq!(*tracker.0.0.lock().unwrap(), 4);
            drop(job);
            cancel.cancel();
        });
        assert_eq!(*tracker.0.0.lock().unwrap(), 0);
    }
}
