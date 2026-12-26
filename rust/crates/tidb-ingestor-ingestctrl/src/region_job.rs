// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ingestor/ingestctrl/region_job.go`: peer writes and leader ingest.
use crate::{
    Error, Result, local::BackendConfig, rate_limiter::IngestLimiter,
    rate_limiter_param,
};
use std::collections::HashMap;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use tidb_gocontext::Context;
use tidb_proto::{errorpb, import_sstpb as sst, kvrpcpb, metapb};
use tikv_client::request::{EncodeKeyspace, KeyMode, Keyspace};

/// Go `split.RegionInfo`.
#[derive(Clone, Debug)]
pub struct RegionInfo {
    /// Region metadata with raw logical range bounds.
    pub region: metapb::Region,
    /// Current leader.
    pub leader: Option<metapb::Peer>,
}
/// Go `sst.ImportSST_WriteClient`: the write stream to one store. Dropping it
/// before it is closed gives up the write.
pub trait WriteStream {
    /// Go `SendMsg`.
    fn send(&mut self, ctx: &Context, request: sst::WriteRequest) -> Result<()>;
    /// Go `CloseAndRecv`.
    fn close_and_recv(self: Box<Self>, ctx: &Context) -> Result<sst::WriteResponse>;
}

/// The stream of a client that writes a store's requests at once.
struct BufferedWriteStream<'a> {
    requests: Vec<sst::WriteRequest>,
    write: Box<dyn FnOnce(Vec<sst::WriteRequest>) -> Result<sst::WriteResponse> + 'a>,
}
impl WriteStream for BufferedWriteStream<'_> {
    fn send(&mut self, _: &Context, request: sst::WriteRequest) -> Result<()> {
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
    fn recv(&mut self, ctx: &Context) -> Result<sst::WriteResponse> {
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
    fn send(&mut self, ctx: &Context, request: sst::WriteRequest) -> Result<()> {
        if self.response.is_some() {
            return Ok(());
        }
        let requests = self.requests.as_ref().expect("the write stream is open");
        let sent = self.store.block_on(under_ctx(ctx, async move { Ok(requests.send(request).await.is_ok()) }))?;
        if !sent {
            // Go: if it's EOF, need RecvMsg to get the error.
            self.response = Some(self.recv(ctx)?);
        }
        Ok(())
    }
    fn close_and_recv(mut self: Box<Self>, ctx: &Context) -> Result<sst::WriteResponse> {
        self.requests = None;
        match self.response.take() {
            Some(response) => Ok(response),
            None => self.recv(ctx),
        }
    }
}
impl<S: tikv_client::PdClient> Drop for RemoteWriteStream<'_, S> {
    fn drop(&mut self) {
        self.call.abort();
    }
}

/// Runs an RPC under `ctx`: it is dropped, and answers `ctx.Err()`, when
/// `ctx` ends first.
async fn under_ctx<T>(ctx: &Context, call: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    tokio::select! {
        biased;
        result = call => result,
        () = ctx.done_async() => {
            Err(Error::Source(std::sync::Arc::new(ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled))))
        }
    }
}

/// Go `importClientFactory` and `split.SplitClient` operations used by jobs.
/// The production implementation below uses PD and the generated ImportSST client.
pub trait ImportClient: Send + Sync + crate::localhelper::SplitClient {
    /// Go `SplitClient.GetRegion`.
    fn get_region(&self, key: &[u8]) -> Result<RegionInfo>;
    /// Go region-cache invalidation before rescanning changed peers or epochs.
    fn invalidate_region(&self, region: &RegionInfo);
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
    fn all_stores(&self, _: &Context) -> Result<Vec<metapb::Store>> {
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
    /// Go `tikv.SwitchMode`: `ImportSST.SwitchMode` on the store at
    /// `address` over a new connection.
    fn switch_mode(&self, address: &str, request: sst::SwitchModeRequest) -> Result<()> {
        let _ = (address, request);
        Err(Error::Other("this import client cannot switch TiKV mode".into()))
    }
}
/// Go `importClientFactory`, over the connected store's PD client and runtime.
pub struct RemoteImportClient<S: tikv_client::PdClient> {
    store: tidb_kv::driver::tikv_store::TikvStore<S>,
    security: tidb_pd_client::ClusterSecurity,
    support_multi_ingest: std::sync::OnceLock<bool>,
    clients:
        Mutex<HashMap<u64, sst::import_sst_client::ImportSstClient<tonic::transport::Channel>>>,
}
impl<S: tikv_client::PdClient> RemoteImportClient<S> {
    /// Go `newImportClientFactory`.
    pub fn new(
        store: tidb_kv::driver::tikv_store::TikvStore<S>,
        security: tidb_pd_client::ClusterSecurity,
    ) -> Self {
        Self {
            store,
            security,
            support_multi_ingest: std::sync::OnceLock::new(),
            clients: Mutex::new(HashMap::new()),
        }
    }
    /// Go `importClientFactoryImpl.create`.
    fn client(
        &self,
        store_id: u64,
    ) -> Result<sst::import_sst_client::ImportSstClient<tonic::transport::Channel>> {
        if let Some(client) = self.clients.lock().unwrap().get(&store_id) {
            return Ok(client.clone());
        }
        let pd = self.store.store().pd_client();
        let stores = self
            .store
            .block_on(async move { pd.get_all_stores().await })
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))?;
        let address = stores
            .into_iter()
            .find(|s| s.id == store_id)
            .ok_or_else(|| Error::Other(format!("store {store_id} not found")))?
            .address;
        let client = self.connect(&address)?;
        self.clients
            .lock()
            .unwrap()
            .insert(store_id, client.clone());
        Ok(client)
    }
}
impl<S: tikv_client::PdClient> RemoteImportClient<S> {
    /// An ImportSST client of the store at `address`.
    fn connect(&self, address: &str) -> Result<sst::import_sst_client::ImportSstClient<tonic::transport::Channel>> {
        let endpoint = tidb_pd_client::secure_endpoint(address, &self.security)
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))?
            .connect_timeout(Duration::from_secs(30))
            // Go `gRPCKeepAliveTime` and `gRPCKeepAliveTimeout`.
            .http2_keep_alive_interval(Duration::from_secs(10 * 60))
            .keep_alive_timeout(Duration::from_secs(5 * 60));
        let channel = self
            .store
            .block_on(endpoint.connect())
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))?;
        Ok(sst::import_sst_client::ImportSstClient::new(channel).max_decoding_message_size(usize::MAX))
    }
}
impl<S: tikv_client::PdClient> crate::localhelper::SplitClient for RemoteImportClient<S> {
    /// Go `SplitClient.SplitKeysAndScatter`, through TiKV's split RPC and PD scatter.
    fn split_keys_and_scatter(&self, ctx: &Context, keys: &[Vec<u8>]) -> Result<Vec<u64>> {
        if let Some(error) = ctx.err() {
            return Err(Error::Other(error.to_string()));
        }
        // Go's codec-aware split client takes the engine's encoded keys.
        let keys = keys.to_vec();
        let (ids, result) = self
            .store
            .block_on(tidb_kv::rpc::with_client_ctx(ctx, self.store.store().split_regions(keys, true, None)));
        result.map_err(|error| Error::Other(error.to_string()))?;
        Ok(ids)
    }
    /// Go `SplitClient.WaitRegionsScattered`.
    fn wait_regions_scattered(&self, ctx: &Context, regions: &[u64]) -> Result<usize> {
        let mut remaining = regions.len();
        for id in regions {
            if let Some(error) = ctx.err() {
                return Err(Error::Other(error.to_string()));
            }
            if self
                .store
                .block_on(tidb_kv::rpc::with_client_ctx(ctx, self.store.store().wait_scatter_region_finish(*id, 120_000)))
                .is_ok()
            {
                remaining -= 1;
            }
        }
        Ok(remaining)
    }
}
impl<S: tikv_client::PdClient> ImportClient for RemoteImportClient<S> {
    /// Go `pdHTTPCli.GetStores`: each store's address and state.
    fn get_stores(&self) -> Result<Vec<(String, i64)>> {
        Ok(self.stores_info()?.into_iter().map(|s| (s.store.address, s.store.state)).collect())
    }
    /// Go `pdHTTPCli.GetStores`.
    fn stores_info(&self) -> Result<Vec<tikv_client::pd_http::StoreInfo>> {
        let pd = self
            .store
            .pd_http_client()
            .ok_or_else(|| Error::Other("pd http client is not available".into()))?;
        let stores = self
            .store
            .block_on(async move { pd.get_stores().await })
            .map_err(|e| Error::Other(e.to_string()))?;
        Ok(stores.stores)
    }
    /// Go `tikv.SwitchMode` over a new connection to the store.
    fn switch_mode(&self, address: &str, request: sst::SwitchModeRequest) -> Result<()> {
        let mut client = self.connect(address)?;
        match self.store.block_on(async move { client.switch_mode(request).await }) {
            Ok(_) => Ok(()),
            // Go `ignoreUnimplementedError`: a TiFlash store.
            Err(status) if status.code() == tonic::Code::Unimplemented => Ok(()),
            Err(status) => Err(Error::Other(status.to_string())),
        }
    }
    /// Go `pdCli.GetAllStores(ctx, opt.WithExcludeTombstone())`.
    fn all_stores(&self, ctx: &Context) -> Result<Vec<metapb::Store>> {
        if let Some(error) = ctx.err() {
            return Err(Error::Other(error.to_string()));
        }
        let pd = self.store.store().pd_client();
        let stores = self
            .store
            .block_on(async move { pd.get_all_stores().await })
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))?;
        Ok(stores
            .into_iter()
            .filter(|store| store.state != metapb::StoreState::Tombstone as i32)
            .collect())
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
        let mut client = self.client(store_id)?;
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
        let mut client = self.client(store_id)?;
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
    /// Go `split.SplitClient.GetRegion`.
    fn get_region(&self, key: &[u8]) -> Result<RegionInfo> {
        let pd = self.store.store().pd_client();
        // The engine's key, already encoded (Go's codec-aware split client
        // keeps regions in that space, `encodeRegionKeys`).
        let key = tikv_client::Key::from(key.to_vec());
        let region = self
            .store
            .block_on(async move { pd.region_for_key(&key).await })
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))?
            .into_data();
        let metadata = region.region;
        Ok(RegionInfo {
            region: metadata,
            leader: region.leader,
        })
    }
    /// Go `Backend.generateJobForRange region-cache invalidation`.
    fn invalidate_region(&self, region: &RegionInfo) {
        let epoch = region.region.region_epoch.unwrap_or_default();
        let ver = tikv_client::RegionVerId {
            id: region.region.id,
            conf_ver: epoch.conf_ver,
            ver: epoch.version,
        };
        let pd = self.store.store().pd_client();
        self.store
            .block_on(async move { pd.invalidate_region_cache(ver).await });
    }
    /// Go `ImportSST.Write`.
    fn write(&self, id: u64, requests: Vec<sst::WriteRequest>) -> Result<sst::WriteResponse> {
        let mut client = self.client(id)?;
        self.store
            .block_on(async move { client.write(tokio_stream::iter(requests)).await })
            .map(|r| r.into_inner())
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))
    }
    /// Go `ImportSST.Write`: the call runs beside the sender, which it holds
    /// back by one request.
    fn open_write<'a>(&'a self, _: &Context, store_id: u64) -> Result<Box<dyn WriteStream + 'a>> {
        let mut client = self.client(store_id)?;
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
        let pd = self.store.store().pd_client();
        let stores = self
            .store
            .block_on(pd.get_all_stores())
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))?;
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
        let mut client = self.client(id)?;
        self.store.block_on(under_ctx(ctx, async move {
            client.multi_ingest(request).await.map(|r| r.into_inner()).map_err(|e| Error::Source(std::sync::Arc::new(e)))
        }))
    }
    /// Go `ImportSST.Ingest`.
    fn ingest(&self, ctx: &Context, id: u64, request: sst::IngestRequest) -> Result<sst::IngestResponse> {
        let mut client = self.client(id)?;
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
        let mut client = self.client(id)?;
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
/// Go `*errors.Error` kept as one.
pub(crate) fn engine_error(e: tidb_ingestor_engineapi::Error) -> Error {
    let e = match e.downcast::<Error>() {
        Ok(e) => return *e,
        Err(e) => e,
    };
    if let Some(t) = e.downcast_ref::<tidb_terror::TerrorError>() {
        return Error::Ingest(t.clone());
    }
    match e.downcast_ref::<tidb_ingestor_simplesst::Error>() {
        Some(tidb_ingestor_simplesst::Error::Terror(t)) => return Error::Ingest(t.clone()),
        // Go keeps `ErrFoundDuplicateKeys`'s key and value arguments.
        Some(dup @ tidb_ingestor_simplesst::Error::FoundDuplicateKeys { .. }) => {
            return Error::Source(std::sync::Arc::new(dup.clone()));
        }
        _ => {}
    }
    Error::Other(e.to_string())
}

/// Go `execute.Collector.Processed`: the bytes and pairs written.
pub type Collector = std::sync::Arc<dyn Fn(i64, i64) + Send + Sync>;

/// Go `blkStoreRegionJobWorker.preRunJob`: every store of the job's region has
/// room.
fn pre_run_job(client: &dyn ImportClient, check_tikv_space: bool, job: &RegionJob<'_>) -> Result<()> {
    if tidb_failpoint::eval(
        "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/WriteToTiKVNotEnoughDiskSpace",
    )
    .is_some()
    {
        return Err(Error::Ingest(tidb_ingestor_errdef::ERR_KV_DISK_FULL.gen_with_stack("the remaining storage capacity of TiKV is less than 10%; please increase the storage capacity of TiKV and try again")));
    }
    if check_tikv_space {
        let region = &job.region.as_ref().expect("a region job has its region").region;
        match client.stores_info() {
            Ok(stores) => {
                for peer in &region.peers {
                    if let Some(store) = stores.iter().find(|store| store.store.id as u64 == peer.store_id) {
                        crate::local::check_disk_avail(store)?;
                    }
                }
            }
            Err(error) => tidb_log::warn(
                "failed to get StoreInfo from pd http api",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
            ),
        }
    }
    Ok(())
}

/// Go `Backend.doImport` after `prepareAndSendJob`'s split and scatter: the
/// region jobs of every range `engine` loads (`generateAndSendJob`), run by
/// the job workers through the store balancer, the dispatcher and the
/// retryer, over the backend's per-store write limiter.
#[allow(clippy::too_many_arguments)]
pub fn do_import(
    ctx: &Context,
    engine: &mut dyn tidb_ingestor_engineapi::Engine,
    client: &dyn ImportClient,
    cfg: &BackendConfig,
    split_size: u64,
    split_keys: usize,
    write_limiter: &crate::localhelper::StoreWriteLimiter,
    collector: Option<&Collector>,
    check_tikv_space: bool,
    metrics: Option<&std::sync::Arc<tidb_lightning_metric::Common>>,
) -> Result<()> {
    let parent = ctx;
    let (ctx, cancel) = Context::with_cancel(ctx);
    let limiter = IngestLimiter::new(
        ctx.clone(),
        rate_limiter_param::get_max_ingest_concurrency() as usize,
        rate_limiter_param::get_max_ingest_per_sec(),
    );
    let tracker = JobTracker::default();
    let generating = tracker.acquire();
    let errors = Mutex::new(None);
    let fail = |error: Error| {
        errors.lock().unwrap().get_or_insert(error);
        cancel.cancel();
    };
    let (to_jobs, jobs) = tidb_goruntime::chan::bounded(0);
    let (to_worker, worker_jobs) = tidb_goruntime::chan::bounded(0);
    let (from_worker, done_jobs) = tidb_goruntime::chan::bounded(0);
    let retryer = RegionJobRetryer::new(&ctx, to_jobs.clone());
    let balancer = StoreBalancer::default();
    // Go `doWrite`: if region-split-size <= 96MiB, we bump the threshold a bit
    // to avoid too many retry split, because the range-properties is not 100%
    // accurate.
    let region_max_size = if split_size <= SPLIT_REGION_SIZE { split_size * 4 / 3 } else { split_size };
    let write = |ctx: &Context, job: &mut RegionJob<'_>| {
        let data = job.ingest_data.clone().expect("a region job has its ingest data");
        let mut iter = data.new_iter(&job.key_range.0, &job.key_range.1).map_err(engine_error)?;
        let mut pairs = Vec::new();
        let mut bytes = 0;
        let mut remaining = None;
        while let Some((key, value)) = iter.next_pair().map_err(engine_error)? {
            if !pairs.is_empty() && (bytes >= region_max_size || pairs.len() >= split_keys) {
                remaining = Some(key);
                break;
            }
            bytes += (key.len() + value.len()) as u64;
            pairs.push(sst::Pair {
                key,
                value,
                ..Default::default()
            });
        }
        if pairs.is_empty() {
            return Ok(TiKVWriteResult {
                empty_job: true,
                ..Default::default()
            });
        }
        let region = job.region.as_ref().unwrap();
        let mut result = do_write(
            ctx,
            client,
            cfg,
            region,
            pairs,
            data.get_ts(),
            write_limiter,
            collector,
        )
        .inspect_err(|_| client.invalidate_region(region))?;
        result.remaining_start_key = remaining;
        Ok(result)
    };
    let ingest = |ctx: &Context, job: &mut RegionJob<'_>| {
        let region = job.region.as_ref().unwrap();
        self::ingest(
            ctx,
            client,
            cfg,
            &limiter,
            region,
            &mut job.write_result.as_mut().unwrap().sst_meta,
        )
        .inspect_err(|error| {
            if get_next_stage_on_ingest_error(error) == JobStage::NeedRescan {
                client.invalidate_region(region);
            }
        })
    };
    let pre = |_: &Context, job: &mut RegionJob<'_>| pre_run_job(client, check_tikv_space, job);
    let after = |peers: &[metapb::Peer]| balancer.release_store_load(peers);
    let regenerate = |ctx: &Context, job: &RegionJob<'static>| {
        generate_region_jobs(
            ctx,
            job.ingest_data.as_ref().expect("a region job has its ingest data"),
            client,
            &job.key_range,
            split_size,
            split_keys as u64,
            metrics,
        )
    };
    tidb_metrics::globalsort::GLOBAL_SORT_INGEST_WORKER_CNT.with_label_values(&["execute job"]).set(0.0);
    let worker = crate::job_worker::RegionJobBaseWorker {
        ctx: ctx.clone(),
        write_fn: &write,
        ingest_fn: &ingest,
        pre_run_job_fn: &pre,
        after_run_job_fn: Some(&after),
        regenerate_jobs_fn: &regenerate,
    };
    tidb_goruntime::thread::scope(|scope| {
        scope.spawn(|| retryer.run());
        scope.spawn(|| balancer.run(&ctx, jobs, to_worker));
        scope.spawn(|| {
            if let Err(error) = (Dispatcher {
                ctx: ctx.clone(),
                input: done_jobs,
                retryer: &retryer,
            })
            .run()
            {
                fail(error);
            }
        });
        for _ in 0..cfg.worker_concurrency.get().max(1) {
            let input = worker_jobs.clone();
            let output = from_worker.clone();
            let worker = &worker;
            let fail = &fail;
            let ctx = &ctx;
            scope.spawn(move || loop {
                let job = tidb_goruntime::select! { recv(ctx.done()) -> _ => return,recv(input) -> job => match job { Ok(job) => job,Err(_) => return } };
                let result = worker.handle_task(job,&mut |job| { tidb_goruntime::select! { recv(ctx.done()) -> _ => {},send(output,job) -> _ => {} } });
                if let Err(error) = result { fail(error);return; }
            });
        }
        let generated = engine.load_ingest_data(&ctx, &mut |batch| {
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeGenerateJob",
                |_| {},
            );
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/sendDummyJob")
                .is_some()
            {
                let dummy = RegionJob::new(
                    RegionInfo {
                        region: metapb::Region::default(),
                        leader: None,
                    },
                    None,
                    vec![],
                    vec![],
                    0,
                    0,
                );
                send_region_jobs(&ctx, &tracker, vec![dummy], &to_jobs);
                ctx.sleep(Duration::from_secs(5));
            }
            // Go `generateJobForRange`: nothing to ingest in the batch.
            let ranges = &batch.sorted_ranges;
            let (start_of_all, end_of_all) = (&ranges[0].start, &ranges[ranges.len() - 1].end);
            if batch.data.get_first_and_last_key(start_of_all, end_of_all)?.is_none() {
                tidb_log::warn(
                    "There is no pairs in range",
                    &[
                        tidb_log::Field::new("startOfAllRanges", tidb_log::Value::Str(hex::encode(start_of_all))),
                        tidb_log::Field::new("endOfAllRanges", tidb_log::Value::Str(hex::encode(end_of_all))),
                    ],
                );
                return Ok(());
            }
            let data: std::sync::Arc<dyn tidb_ingestor_engineapi::IngestData> = batch.data;
            for range in ranges {
                let jobs = generate_region_jobs(
                    &ctx,
                    &data,
                    client,
                    &(range.start.clone(), range.end.clone()),
                    split_size,
                    split_keys as u64,
                    metrics,
                )?;
                send_region_jobs(&ctx, &tracker, jobs, &to_jobs);
            }
            Ok(())
        });
        let generated = generated.map_err(engine_error);
        if let Err(error) = generated {
            fail(error);
        }
        drop(generating);
        tracker.wait(&ctx);
        cancel.cancel();
    });
    // The receivers own any buffered jobs not accepted before cancellation.
    drop(worker_jobs);
    drop(from_worker);
    drop(to_jobs);
    if let Some(error) = errors.into_inner().unwrap() {
        return Err(error);
    }
    // Go master: the workers report only business errors and the worker
    // context also ends on a normal exit, so the parent's cancellation is the
    // retryer goroutine's return -- a cancelled import never reads as done.
    if let Some(error) = parent.err() {
        return Err(Error::Source(std::sync::Arc::new(error)));
    }
    Ok(())
}
/// Go `Backend.generateAndSendJob`: ref every job before publishing any job;
/// ownership releases unsent references on cancellation.
fn send_region_jobs<'a>(
    ctx: &Context,
    tracker: &JobTracker,
    mut jobs: Vec<RegionJob<'a>>,
    output: &tidb_goruntime::chan::Sender<RegionJob<'a>>,
) {
    for job in &mut jobs {
        job.completion = Some(tracker.acquire());
    }
    for job in jobs {
        tidb_goruntime::select! {
            recv(ctx.done()) -> _ => return,
            send(output, job) -> result => if result.is_err() { return; },
        }
    }
}

/// Go `Backend.generateJobForIngestData`, scanning fresh region metadata for
/// both initial jobs and a stale region's remaining range.
fn generate_region_jobs<'a>(
    ctx: &Context,
    data: &std::sync::Arc<dyn tidb_ingestor_engineapi::IngestData + 'a>,
    client: &dyn ImportClient,
    range: &(Vec<u8>, Vec<u8>),
    size: u64,
    keys: u64,
    metrics: Option<&std::sync::Arc<tidb_lightning_metric::Common>>,
) -> Result<Vec<RegionJob<'a>>> {
    let mut jobs = Vec::new();
    let mut start = range.0.clone();
    while crate::localhelper::before_end(&start, &range.1) {
        if let Some(error) = ctx.err() {
            return Err(Error::Source(std::sync::Arc::new(error)));
        }
        let mut region = None;
        let mut error = None;
        for attempt in 0..20 {
            match client.get_region(&start) {
                Ok(found) => {
                    region = Some(found);
                    break;
                }
                Err(err) => error = Some(err),
            }
            if attempt != 19 && ctx.sleep(Duration::from_secs(1)) {
                return Err(Error::Source(std::sync::Arc::new(ctx.err().unwrap())));
            }
        }
        let region = region.ok_or_else(|| error.unwrap())?;
        let end = if region.region.end_key.is_empty() {
            range.1.clone()
        } else if range.1.is_empty() {
            region.region.end_key.clone()
        } else {
            region.region.end_key.clone().min(range.1.clone())
        };
        if !end.is_empty() && end <= start {
            return Err(Error::Other("region does not contain ingest key".into()));
        }
        let mut job = RegionJob::new(
            region,
            Some(std::sync::Arc::clone(data)),
            start,
            end.clone(),
            size,
            keys,
        );
        job.metrics = metrics.cloned();
        jobs.push(job);
        if end.is_empty() {
            break;
        }
        start = end;
    }
    Ok(jobs)
}
/// Go `config.SplitRegionSize`.
const SPLIT_REGION_SIZE: u64 = 96 << 20;

/// Go `Backend.doWrite`, writing all peers at once and retaining the leader SST metadata.
fn do_write(
    ctx: &Context,
    client: &dyn ImportClient,
    cfg: &BackendConfig,
    region: &RegionInfo,
    pairs: Vec<sst::Pair>,
    ts: u64,
    write_limiter: &crate::localhelper::StoreWriteLimiter,
    collector: Option<&Collector>,
) -> Result<TiKVWriteResult> {
    if ts == 0 {
        return Err(Error::Other("data commitTS is 0".into()));
    }
    let leader = region.leader.as_ref().ok_or_else(|| {
        Error::Ingest(
            tidb_ingestor_errdef::ERR_NO_LEADER
                .gen_with_stack_by_args(&[(region.region.id as i64).into()]),
        )
    })?;
    let mut first = Vec::new();
    // Go `doWrite`: the stored keys, which the engine's writers encoded.
    tidb_codec::encode_bytes(&mut first, &pairs[0].key);
    let mut last = Vec::new();
    tidb_codec::encode_bytes(&mut last, &pairs[pairs.len() - 1].key);
    let meta = sst::SstMeta {
        uuid: uuid::Uuid::new_v4().as_bytes().to_vec(),
        region_id: region.region.id,
        region_epoch: region.region.region_epoch,
        range: Some(sst::Range {
            start: first,
            end: last,
        }),
        api_version: client.api_version(),
        ..Default::default()
    };
    let mut meta = meta;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/changeEpochVersion", |val| {
        let epoch = meta.region_epoch.get_or_insert_with(Default::default);
        let i = val.int();
        if i >= 0 {
            epoch.version += i as u64;
        } else {
            epoch.conf_ver = epoch.conf_ver.wrapping_sub(i.unsigned_abs());
        }
    });
    // Annotates the error with peer/store/region info to help debug.
    let annotate_err = |error: Error, peer: &metapb::Peer, msg: &str| {
        let message = format!(
            "peer {}, store {}, region {}, epoch {}, {msg}",
            peer.id,
            peer.store_id,
            region.region.id,
            region_epoch_text(region.region.region_epoch.as_ref()),
        );
        Error::Source(std::sync::Arc::new(tidb_terror::annotate(std::sync::Arc::new(error), message)))
    };
    let peers = &region.region.peers;
    let request = new_write_request(meta, &cfg.resource_group_name, &cfg.task_type);
    let mut clients = Vec::with_capacity(peers.len());
    for peer in peers {
        let mut stream =
            client.open_write(ctx, peer.store_id).map_err(|error| annotate_err(error, peer, "when create client"))?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockWritePeerErr").is_some() {
            return Err(annotate_err(Error::Other("mock write peer error".into()), peer, "when open write stream"));
        }
        stream.send(ctx, request.clone()).map_err(|error| annotate_err(error, peer, "when send meta"))?;
        clients.push(stream);
    }
    let mut flush_kvs = |pairs: Vec<sst::Pair>, size: usize| -> Result<()> {
        let count = pairs.len();
        let batch = sst::WriteRequest {
            context: request.context.clone(),
            chunk: Some(sst::write_request::Chunk::Batch(sst::WriteBatch { commit_ts: ts, pairs })),
        };
        for (stream, peer) in clients.iter_mut().zip(peers) {
            write_limiter.wait_n(ctx, peer.store_id, size)?;
            stream.send(ctx, batch.clone()).map_err(|error| annotate_err(error, peer, "when send data"))?;
        }
        if let Some(collector) = collector {
            collector(size as i64, count as i64);
        }
        Ok(())
    };
    let count = pairs.len() as u64;
    let mut total_bytes = 0;
    let mut batch = Vec::new();
    let mut size = 0;
    for pair in pairs {
        let kv_size = pair.key.len() + pair.value.len();
        size += kv_size;
        total_bytes += kv_size as u64;
        batch.push(pair);
        if size >= cfg.kv_write_batch_size {
            flush_kvs(std::mem::take(&mut batch), size)?;
            size = 0;
        }
    }
    if !batch.is_empty() {
        flush_kvs(batch, size)?;
    }
    let mut metas = Vec::new();
    for (stream, peer) in clients.into_iter().zip(peers) {
        let response =
            stream.close_and_recv(ctx).map_err(|error| annotate_err(error, peer, "when close write stream"))?;
        if let Some(error) = response.error {
            let error = Error::Other(format!("resp error: {}", error.message));
            return Err(annotate_err(error, peer, "when close write stream"));
        }
        if peer.id == leader.id {
            metas = response.metas;
        }
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/NoLeader", |_| {
        tidb_log::warn("enter failpoint NoLeader", &[]);
        metas.clear();
    });
    // If there is no leader currently, we don't forward the stage to wrote
    // and let caller handle the retry.
    if metas.is_empty() {
        tidb_log::warn(
            "write to tikv no leader",
            &[
                tidb_log::Field::new("region_id", tidb_log::Value::U64(region.region.id)),
                tidb_log::Field::new("leader_id", tidb_log::Value::U64(leader.id)),
            ],
        );
        return Err(Error::Source(std::sync::Arc::new(tidb_terror::annotate(
            std::sync::Arc::new(
                tidb_ingestor_errdef::ERR_NO_LEADER.gen_with_stack_by_args(&[(region.region.id as i64).into()]),
            ),
            format!("write to tikv with no leader returned, expected leader id {}", leader.id),
        ))));
    }
    Ok(TiKVWriteResult {
        count,
        total_bytes,
        sst_meta: metas,
        ..Default::default()
    })
}
/// Go `metapb.RegionEpoch.String`, the compact protobuf text.
fn region_epoch_text(epoch: Option<&metapb::RegionEpoch>) -> String {
    let Some(epoch) = epoch else { return "<nil>".to_owned() };
    let mut text = String::new();
    for (name, value) in [("conf_ver", epoch.conf_ver), ("version", epoch.version)] {
        if value != 0 {
            text.push_str(&format!("{name}:{value} "));
        }
    }
    text
}

/// Go `Ingestor.ingest`: ingests the written SSTs, again when a request
/// itself failed. An error a store answered with is the caller's to handle.
fn ingest(
    ctx: &Context,
    client: &dyn ImportClient,
    cfg: &BackendConfig,
    limiter: &IngestLimiter,
    region: &RegionInfo,
    metas: &mut Vec<sst::SstMeta>,
) -> Result<()> {
    if metas.is_empty() {
        return Ok(());
    }
    let mut last_retried_err = None;
    for retry in 0..crate::local::MAX_RETRY_TIMES {
        match do_ingest(ctx, client, cfg, limiter, region, metas) {
            Ok(None) => return Ok(()),
            Ok(Some(error)) => return Err(new_ingest_api_error(error, region, metas)),
            Err(error) => {
                if ctx.err() == Some(tidb_gocontext::CtxError::Canceled) {
                    return Err(error);
                }
                tidb_log::warn(
                    "meet underlying error, will retry ingest",
                    &[
                        tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
                        tidb_log::Field::new("region_id", tidb_log::Value::U64(region.region.id)),
                        tidb_log::Field::new("retry", tidb_log::Value::U64(retry)),
                    ],
                );
                last_retried_err = Some(error);
            }
        }
    }
    last_retried_err.map_or(Ok(()), Err)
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
    Some(RegionInfo { region: current.clone(), leader: Some(*leader) })
}

/// Go `Backend.doIngest`: remove successfully imported SSTs before retrying.
/// Returns the error a store answered with.
fn do_ingest(
    ctx: &Context,
    client: &dyn ImportClient,
    cfg: &BackendConfig,
    limiter: &IngestLimiter,
    region: &RegionInfo,
    metas: &mut Vec<sst::SstMeta>,
) -> Result<Option<errorpb::Error>> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/diskFullOnIngest")
        .is_some()
    {
        return Ok(Some(errorpb::Error {
            message: "propose failed: tikv disk full, cmd diskFullOpt={:?}, leader diskUsage={:?}"
                .into(),
            disk_full: Some(errorpb::DiskFull {
                store_id: vec![1],
                ..Default::default()
            }),
            ..Default::default()
        }));
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/doIngestFailed")
        .is_some()
    {
        return Err(Error::Other("injected error".into()));
    }
    if cfg.should_check_write_stall && limiter.no_limit() && client.supports_multi_ingest() {
        for peer in &region.region.peers {
            let response =
                client.multi_ingest(ctx, peer.store_id, sst::MultiIngestRequest::default())?;
            if let Some(error) = response.error.filter(|e| e.server_is_busy.is_some()) {
                return Ok(Some(error));
            }
        }
    }
    let leader = region.leader.as_ref().ok_or_else(|| {
        Error::Ingest(
            tidb_ingestor_errdef::ERR_NO_LEADER
                .gen_with_stack_by_args(&[(region.region.id as i64).into()]),
        )
    })?;
    let request_context = kvrpcpb::Context {
        region_id: region.region.id,
        region_epoch: region.region.region_epoch,
        peer: Some(*leader),
        resource_control_context: Some(kvrpcpb::ResourceControlContext {
            resource_group_name: cfg.resource_group_name.clone(),
            ..Default::default()
        }),
        request_source: format!("internal_lightning_{}", cfg.task_type),
        ..Default::default()
    };
    while !metas.is_empty() {
        if let Some(e) = ctx.err() {
            return Err(Error::Source(std::sync::Arc::new(e)));
        }
        let count = if client.supports_multi_ingest() {
            metas.len().min(limiter.burst().max(1))
        } else {
            1
        };
        limiter
            .acquire(leader.store_id, count)
            .map_err(|e| Error::Source(std::sync::Arc::new(e)))?;
        let response = if client.supports_multi_ingest() {
            client.multi_ingest(
                ctx,
                leader.store_id,
                sst::MultiIngestRequest {
                    context: Some(request_context.clone()),
                    ssts: metas[..count].to_vec(),
                },
            )
        } else {
            client.ingest(
                ctx,
                leader.store_id,
                sst::IngestRequest {
                    context: Some(request_context.clone()),
                    sst: Some(metas[0].clone()),
                },
            )
        };
        limiter.release(leader.store_id, count);
        if let Some(error) = response?.error {
            return Ok(Some(error));
        }
        metas.drain(..count);
    }
    Ok(None)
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
mod tests {
    use super::*;
    use crate::engine::Engine;
    use std::sync::atomic::{AtomicBool, Ordering};
    /// Go `doImport` over a local engine, as `ImportEngine` hands it.
    fn do_import(
        ctx: &Context,
        engine: &std::sync::Arc<Engine>,
        client: &dyn ImportClient,
        cfg: &BackendConfig,
        split_size: u64,
        split_keys: usize,
    ) -> Result<()> {
        let mut local = crate::local::LocalEngine::new(std::sync::Arc::clone(engine), split_size, split_keys)?;
        super::do_import(
            ctx,
            &mut local,
            client,
            cfg,
            split_size,
            split_keys,
            &crate::localhelper::StoreWriteLimiter::new(0),
            None,
            false,
            None,
        )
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
        fn send(&mut self, _: &Context, request: sst::WriteRequest) -> Result<()> {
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
    impl crate::localhelper::SplitClient for MockImportClient {
        /// Go `split.SplitClient.SplitKeysAndScatter`.
        fn split_keys_and_scatter(&self, _: &Context, _: &[Vec<u8>]) -> Result<Vec<u64>> {
            Ok(Vec::new())
        }
        /// Go `split.SplitClient.WaitRegionsScattered`.
        fn wait_regions_scattered(&self, _: &Context, _: &[u64]) -> Result<usize> {
            Ok(0)
        }
    }
    impl ImportClient for MockImportClient {
        /// Go `split.SplitClient.GetRegion`.
        fn get_region(&self, key: &[u8]) -> Result<RegionInfo> {
            let scan = self.scans.fetch_add(1, Ordering::SeqCst);
            if self.region_fail_after.is_some_and(|count| scan >= count) {
                return Err(Error::Other("meet error when generateJobForRange".into()));
            }
            let end_key = self
                .region_boundaries
                .iter()
                .find(|end| end.as_slice() > key)
                .cloned()
                .unwrap_or_default();
            let offset = if self.changed_peers.load(Ordering::SeqCst) {
                10
            } else {
                0
            };
            let peers = (1 + offset..=3 + offset)
                .map(|id| metapb::Peer {
                    id,
                    store_id: id,
                    ..Default::default()
                })
                .collect::<Vec<_>>();
            Ok(RegionInfo {
                leader: Some(peers[0]),
                region: metapb::Region {
                    id: 1,
                    peers,
                    end_key,
                    ..Default::default()
                },
            })
        }
        /// Go `Backend.generateJobForRange region-cache invalidation`.
        fn invalidate_region(&self, _: &RegionInfo) {}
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
        let client = MockImportClient {
            writes: Mutex::new(vec![]),
            ingests: Mutex::new(vec![]),
            busy: AtomicBool::new(true),
            ..Default::default()
        };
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
        let client = MockImportClient { broken_ingests: 2.into(), ..Default::default() };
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
        let client = MockImportClient { sent: Some(Mutex::default()), ..Default::default() };
        let mut cfg = import_test_config(dir.path());
        cfg.kv_write_batch_size = 16;
        do_import(&Context::background(), &engine, &client, &cfg, 96 << 20, 960_000).unwrap();
        let sent = client.sent.as_ref().unwrap().lock().unwrap();
        let want: Vec<_> = ["meta", "batch", "batch", "close"].into_iter().flat_map(|m| (1..=3).map(move |id| (id, m))).collect();
        assert_eq!(*sent, want);
    }
    /// Go `doWrite`'s `regionMaxSize`: with a split size of at most 96 MiB a
    /// region of up to 4/3 of it is written at once.
    #[test]
    fn a_region_of_100_mib_is_written_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_of(dir.path(), 100, 1 << 20);
        let client = MockImportClient { sent: Some(Mutex::default()), ..Default::default() };
        // The range holds more than the split size, as when the engine's
        // range properties underestimate it.
        assert_eq!(engine.get_region_split_keys(192 << 20, 960_000).unwrap().len(), 2);
        let mut local = crate::local::LocalEngine::new(engine, 192 << 20, 960_000).unwrap();
        super::do_import(
            &Context::background(),
            &mut local,
            &client,
            &import_test_config(dir.path()),
            96 << 20,
            960_000,
            &crate::localhelper::StoreWriteLimiter::new(0),
            None,
            false,
            None,
        )
        .unwrap();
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
        let client = MockImportClient {
            stores: vec![store(1, "50 GB"), store(2, "4 GB"), store(3, "50 GB")],
            ..Default::default()
        };
        let import = |check_tikv_space| {
            let mut local = crate::local::LocalEngine::new(std::sync::Arc::clone(&engine), 96 << 20, 960_000).unwrap();
            super::do_import(
                &Context::background(),
                &mut local,
                &client,
                &import_test_config(dir.path()),
                96 << 20,
                960_000,
                &crate::localhelper::StoreWriteLimiter::new(0),
                None,
                check_tikv_space,
                None,
            )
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
        let client = MockImportClient {
            not_leader: AtomicBool::new(true),
            ..Default::default()
        };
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
        let client = MockImportClient {
            not_leader: AtomicBool::new(true),
            ..Default::default()
        };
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
    /// Go `TestMultiIngest`'s unsupported-cluster fallback through `doIngest`:
    /// single-SST imports remove completed entries and bypass MultiIngest probes.
    #[test]
    fn test_multi_ingest_fallback() {
        let client = MockImportClient {
            single_ingest: true,
            ..Default::default()
        };
        let mut cfg = import_test_config(std::path::Path::new("unused"));
        cfg.should_check_write_stall = true;
        let ctx = Context::background();
        let limiter = IngestLimiter::new(ctx.clone(), 0, 0.0);
        let mut metas = vec![sst::SstMeta::default(); 3];
        do_ingest(
            &ctx,
            &client,
            &cfg,
            &limiter,
            &client.get_region(&[]).unwrap(),
            &mut metas,
        )
        .unwrap();
        assert!(metas.is_empty());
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
        let client = MockImportClient {
            region_boundaries: vec![vec![b'b'], vec![b'c']],
            ..Default::default()
        };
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
        let client = MockImportClient::default();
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
        let client = MockImportClient::default();
        let cfg = import_test_config(std::path::Path::new("unused"));
        let ctx = Context::background();
        let write_limiter = crate::localhelper::StoreWriteLimiter::new(0);
        let peers: Vec<_> = (1..=3)
            .map(|i| metapb::Peer {
                id: i,
                store_id: i,
                ..Default::default()
            })
            .collect();
        let region = RegionInfo {
            region: metapb::Region {
                id: 7,
                peers: peers.clone(),
                region_epoch: Some(metapb::RegionEpoch { conf_ver: 5, version: 9 }),
                ..Default::default()
            },
            leader: Some(peers[1]),
        };
        let pairs = [sst::Pair {
            key: b"a".to_vec(),
            value: b"a".to_vec(),
            ..Default::default()
        }];
        let write = || do_write(&ctx, &client, &cfg, &region, pairs.to_vec(), 42, &write_limiter, None);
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
        let client = MockImportClient {
            busy: AtomicBool::new(true),
            busy_store: Some(12),
            ..Default::default()
        };
        let mut cfg = import_test_config(std::path::Path::new("unused"));
        cfg.should_check_write_stall = true;
        let ctx = Context::background();
        let limiter = IngestLimiter::new(ctx.clone(), 0, 0.0);
        let write_limiter = crate::localhelper::StoreWriteLimiter::new(0);
        let mut retry = None;
        for (base, start, end) in [(10, b'a', b'b'), (20, b'b', b'c')] {
            let peers: Vec<_> = (1..=3)
                .map(|i| metapb::Peer {
                    id: base + i,
                    store_id: base + i,
                    ..Default::default()
                })
                .collect();
            let region = RegionInfo {
                region: metapb::Region {
                    id: base,
                    peers: peers.clone(),
                    ..Default::default()
                },
                leader: Some(peers[0]),
            };
            let mut result = do_write(
                &ctx,
                &client,
                &cfg,
                &region,
                vec![sst::Pair {
                    key: vec![start],
                    value: vec![start],
                    ..Default::default()
                }],
                42,
                &write_limiter,
                None,
            )
            .unwrap();
            let mut job = RegionJob::new(region.clone(), None, vec![start], vec![end], 0, 0);
            job.retry_count = 20;
            job.stage = JobStage::Wrote;
            if let Err(error) =
                ingest(&ctx, &client, &cfg, &limiter, &region, &mut result.sst_meta)
            {
                job.last_retryable_error = Some(error);
                retry = Some(job);
            } else {
                assert!(result.sst_meta.is_empty());
            }
        }
        assert_eq!(*client.writes.lock().unwrap(), [11, 12, 13, 21, 22, 23]);
        assert_eq!(*client.ingests.lock().unwrap(), [11, 12, 21, 22, 23, 21]);
        let (tx, rx) = tidb_goruntime::chan::unbounded();
        tx.send(retry.unwrap()).unwrap();
        drop(tx);
        let (out, _) = tidb_goruntime::chan::bounded(0);
        let retryer = RegionJobRetryer::new(&ctx, out);
        Dispatcher {
            ctx,
            input: rx,
            retryer: &retryer,
        }
        .run()
        .unwrap();
        let queue = retryer.queue.lock().unwrap();
        let job = &queue.2.first_key_value().unwrap().1;
        assert_eq!(job.stage, JobStage::Wrote);
        assert_eq!(job.retry_count, 21);
        assert_eq!(job.key_range, (b"a".to_vec(), b"b".to_vec()));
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
        let client = MockImportClient {
            region_boundaries: vec![b"b".to_vec(), b"c".to_vec(), b"c2".to_vec(), b"d".to_vec()],
            ..Default::default()
        };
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
        for rescan in [false, true] {
            let client = MockImportClient {
                region_fail_after: Some(usize::from(rescan)),
                not_leader: AtomicBool::new(rescan),
                ..Default::default()
            };
            let error =
                do_import(&Context::background(), &engine, &client, &cfg, 1, 960_000).unwrap_err();
            assert_eq!(error.to_string(), "meet error when generateJobForRange");
        }
        let client = MockImportClient::default();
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
            let result = do_import(&parent, &engine, &MockImportClient::default(), &cfg, 1, 960_000);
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
            let import = scope.spawn(|| do_import(&parent, &engine, &MockImportClient::default(), &cfg, 1, 960_000));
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
/// Go `regionJob`; Rust's lifetime keeps the ingest data alive through retries.
pub struct RegionJob<'a> {
    /// Go `keyRange`.
    pub key_range: (Vec<u8>, Vec<u8>),
    /// Go `region`.
    pub region: Option<RegionInfo>,
    /// Go `stage`.
    pub stage: JobStage,
    /// Go `writeResult`.
    pub write_result: Option<TiKVWriteResult>,
    /// Go `ingestData`.
    pub ingest_data: Option<std::sync::Arc<dyn tidb_ingestor_engineapi::IngestData + 'a>>,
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
    pub(crate) metrics: Option<std::sync::Arc<tidb_lightning_metric::Common>>,
    pub(crate) completion: Option<JobRef>,
}
impl<'a> RegionJob<'a> {
    /// Go `newRegionJob`.
    pub fn new(
        region: RegionInfo,
        data: Option<std::sync::Arc<dyn tidb_ingestor_engineapi::IngestData + 'a>>,
        start: Vec<u8>,
        end: Vec<u8>,
        size: u64,
        keys: u64,
    ) -> Self {
        Self {
            key_range: (start, end),
            region: Some(region),
            stage: JobStage::RegionScanned,
            write_result: None,
            ingest_data: data,
            region_split_size: size,
            region_split_keys: keys,
            retry_count: 0,
            wait_until: std::time::Instant::now(),
            last_retryable_error: None,
            metrics: None,
            completion: None,
        }
    }
    /// Go `regionJob.convertStageTo`.
    pub fn convert_stage_to(&mut self, stage: JobStage) {
        self.stage = stage;
        match stage {
            JobStage::RegionScanned => self.write_result = None,
            JobStage::NeedRescan => self.region = None,
            JobStage::Ingested => {
                if let (Some(data), Some(result)) = (&self.ingest_data, self.write_result.as_ref()) {
                    data.finish(result.total_bytes as i64, result.count as i64);
                }
                if let (Some(metrics), Some(result)) = (&self.metrics, self.write_result.as_ref()) {
                    metrics
                        .bytes_counter
                        .with_label_values(&[tidb_lightning_metric::STATE_IMPORTED])
                        .inc_by(result.total_bytes as f64);
                }
            }
            JobStage::Wrote => {}
        }
    }
}
/// Go `newRegionJobs`. RegionInfo already contains decoded logical bounds.
pub fn new_region_jobs<'a>(
    regions: &[RegionInfo],
    data: Option<std::sync::Arc<dyn tidb_ingestor_engineapi::IngestData + 'a>>,
    ranges: &[(Vec<u8>, Vec<u8>)],
    size: u64,
    keys: u64,
) -> Vec<RegionJob<'a>> {
    let mut jobs = Vec::new();
    for range in ranges {
        for region in regions {
            let start = range.0.clone().max(region.region.start_key.clone());
            let end = if region.region.end_key.is_empty() {
                range.1.clone()
            } else if range.1.is_empty() {
                region.region.end_key.clone()
            } else {
                range.1.clone().min(region.region.end_key.clone())
            };
            if crate::localhelper::before_end(&start, &end) {
                jobs.push(RegionJob::new(region.clone(), data.clone(), start, end, size, keys));
            }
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
                    leader: None,
                })
                .collect();
            let ranges: Vec<_> = ranges
                .windows(2)
                .map(|keys| (vec![keys[0]], vec![keys[1]]))
                .collect();
            let jobs = new_region_jobs(&regions, None, &ranges, 0, 0);
            assert_eq!(
                jobs.into_iter()
                    .map(|job| job.key_range)
                    .collect::<Vec<_>>(),
                expected
                    .windows(2)
                    .map(|keys| (vec![keys[0]], vec![keys[1]]))
                    .collect::<Vec<_>>()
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
        let job_region = RegionInfo { region: region(1), leader: Some(leader) };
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
pub struct RegionJobRetryer<'a> {
    ctx: Context,
    cancel: tidb_gocontext::CancelFunc,
    queue: Mutex<(
        bool,
        u64,
        std::collections::BTreeMap<(std::time::Instant, u64), RegionJob<'a>>,
    )>,
    reload: tidb_goruntime::chan::Sender<()>,
    wake: tidb_goruntime::chan::Receiver<()>,
    output: Mutex<Option<tidb_goruntime::chan::Sender<RegionJob<'a>>>>,
}
impl<'a> RegionJobRetryer<'a> {
    /// Go `newRegionJobRetryer`.
    pub fn new(ctx: &Context, output: tidb_goruntime::chan::Sender<RegionJob<'a>>) -> Self {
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
    pub fn push(&self, job: RegionJob<'a>) -> std::result::Result<(), RegionJob<'a>> {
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
/// Go `dispatcher`: stage-driven completion and capped exponential retries.
pub struct Dispatcher<'a, 'b> {
    /// Go `workerCtx`.
    pub ctx: Context,
    /// Go `jobFromWorkerCh`.
    pub input: tidb_goruntime::chan::Receiver<RegionJob<'a>>,
    /// Go `retryer`.
    pub retryer: &'b RegionJobRetryer<'a>,
}
impl Dispatcher<'_, '_> {
    /// Go `dispatcher.run`.
    pub fn run(&self) -> Result<()> {
        loop {
            let mut job = tidb_goruntime::select! { recv(self.ctx.done()) -> _ => return Ok(()),recv(self.input) -> job => match job { Ok(job) => job,Err(_) => { self.retryer.close();return Ok(()); } } };
            match job.stage {
                JobStage::RegionScanned | JobStage::Wrote => {
                    job.retry_count += 1;
                    if job.retry_count > crate::local::MAX_WRITE_AND_INGEST_RETRY_TIMES.load(std::sync::atomic::Ordering::SeqCst) {
                        return Err(job
                            .last_retryable_error
                            .take()
                            .unwrap_or_else(|| Error::Other("retry limit exceeded".into())));
                    }
                    let mut backoff =
                        Duration::from_secs((1_u64 << job.retry_count.min(5)).min(30));
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/adjustRegionJobRetryBackoff",
                        &mut backoff,
                    );
                    job.wait_until = std::time::Instant::now() + backoff;
                    let _ = self.retryer.push(job);
                }
                JobStage::Ingested => {}
                JobStage::NeedRescan => panic!("should not reach here"),
            }
        }
    }
}
struct BalanceState<'a> {
    jobs: std::collections::BTreeMap<u64, RegionJob<'a>>,
    next: u64,
    load: HashMap<u64, usize>,
}
/// Go `storeBalancer`; a single mutex makes selection and peer-load accounting
/// atomic, including repeated peer store IDs.
pub struct StoreBalancer<'a> {
    state: Mutex<BalanceState<'a>>,
}
impl<'a> Default for StoreBalancer<'a> {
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
impl<'a> StoreBalancer<'a> {
    /// Go `storeBalancer.runReadToWorkerCh` queue insertion.
    pub fn push(&self, job: RegionJob<'a>) {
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
    pub fn pick_job(&self) -> Option<RegionJob<'a>> {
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
            if let Some(load) = state.load.get_mut(&peer.store_id) {
                assert!(*load > 0);
                *load -= 1;
            }
        }
    }
    /// Go `storeBalancer.run`: read while the delivery worker is blocked.
    pub fn run(
        &self,
        ctx: &Context,
        input: tidb_goruntime::chan::Receiver<RegionJob<'a>>,
        output: tidb_goruntime::chan::Sender<RegionJob<'a>>,
    ) {
        let (wake_tx, wake) = tidb_goruntime::chan::bounded(1);
        let (ctx, cancel) = Context::with_cancel(ctx);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| loop {
                tidb_goruntime::select! {
                    recv(ctx.done()) -> _ => return,
                    recv(wake) -> _ => {}
                }
                while let Some(job) = self.pick_job() {
                    let peers = job.region.as_ref().map(|r| r.region.peers.clone()).unwrap_or_default();
                    tidb_goruntime::select! {
                        recv(ctx.done()) -> _ => { self.release_store_load(&peers);return; },
                        send(output,job) -> sent => if sent.is_err() { self.release_store_load(&peers);cancel.cancel();return; }
                    }
                }
            });
            loop {
                tidb_goruntime::select! {
                    recv(ctx.done()) -> _ => break,
                    recv(input) -> job => match job {
                        Ok(job) => { self.push(job);let _ = wake_tx.try_send(()); },
                        Err(_) => break,
                    }
                }
            }
            cancel.cancel();
        });
        self.state.lock().unwrap().jobs.clear();
    }
}
#[cfg(test)]
mod scheduling_tests {
    use super::*;
    /// Go `TestStoreBalancerPick region-job fixture`.
    fn job(id: u64, stores: &[u64]) -> RegionJob<'static> {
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
                leader: None,
            },
            None,
            vec![],
            vec![],
            0,
            0,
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
            scope.spawn(|| b.run(&ctx, rx, out));
            for n in 0..20 {
                tx.send(job(n, &[n % 10])).unwrap();
            }
            cancel.cancel();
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
    fn jobs(count: usize) -> Vec<RegionJob<'static>> {
        (0..count)
            .map(|index| {
                RegionJob::new(
                    RegionInfo {
                        region: metapb::Region::default(),
                        leader: None,
                    },
                    None,
                    vec![b'a' + index as u8],
                    vec![b'b' + index as u8],
                    0,
                    0,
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
