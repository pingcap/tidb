// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Root `tikv` package compatibility surface.
//!
//! The native Rust owners remain in `pd`, `region_cache`, `request`, `store`,
//! and `transaction`; this module supplies the store-wide lifecycle and
//! safe-point coordination that client-go keeps in its root `tikv` package.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::StreamExt;
use prost::Message;
use tokio::sync::Mutex as AsyncMutex;
use tonic::codegen::http::uri::PathAndQuery;
use crate::go::transport::Channel;
use tonic::Request as TonicRequest;
use tonic_prost::ProstCodec;

use crate::async_util::Cancellation;
use crate::config::Config;
use crate::oracle;
use crate::pd::{PdClient, PdRpcClient};
use crate::proto::{keyspacepb, kvrpcpb};
use crate::request::Plan;
use crate::request::NULL_KEYSPACE_ID;
use crate::{Error, Result, SecurityManager};
use crate::{Key, Timestamp, TimestampExt};

pub use crate::async_util::Pool;
// Shared client-go candidate policy for embedding transport/cache adapters.
pub use crate::backoff::{Backoff, DEFAULT_REGION_BACKOFF, DEFAULT_STORE_BACKOFF};
pub use crate::interceptor::{RpcInterceptor, RpcInterceptorChain, RpcInterceptorHandle};
pub use crate::kv::Getter;
#[doc(hidden)]
pub use crate::locate::{HealthStatusDetail, SlowScoreStat, StoreHealthStatus};
#[doc(hidden)]
pub use crate::locate::{ReplicaFlowsType, ReplicaSelectorState};
pub use crate::logutil::with_logger as with_log_context;
pub use crate::pd::PdClient as PlacementDriverClient;
#[doc(hidden)]
pub use crate::pd::ReplicaRouting;
pub use crate::pd::{get_store_liveness_timeout, set_store_liveness_timeout};
pub use crate::region::{RegionId, RegionVerId, RegionWithLeader, StoreId};
#[doc(hidden)]
pub use crate::region_cache::StoreLiveness;
pub use crate::region_cache::{
    change_pd_region_meta_circuit_breaker_settings, set_region_cache_ttl_secs,
    set_region_cache_ttl_with_jitter, InvalidReason, PdRegionMetaCircuitBreakerSettings, RegionCache,
    TiFlashLabelFilter, TiFlashRpcContextUnavailableDetail, TiFlashRpcContextUnavailableReason,
    TiFlashSelectionError,
};
#[doc(hidden)]
pub use crate::region_cache::{
    MixedReplicaSelection, ReplicaCandidate, ReplicaLiveness, StoreLoadStats,
};
pub use crate::request::{
    api_v1_excluded_prefixes as codec_v1_exclude_prefixes, api_v2_prefixes as codec_v2_prefixes,
    decode_api_key, ApiV1Codec, ApiV2Codec, KeyMode, Keyspace, DEFAULT_KEYSPACE_ID,
    DEFAULT_KEYSPACE_NAME,
};
pub use crate::resource_control::{
    disable_resource_control, enable_resource_control, set_resource_control_interceptor,
    unset_resource_control_interceptor,
};
pub use crate::retry::{
    RetryBackoffer as Backoffer, RetryConfig as BackoffConfig, BO_PD_RPC, BO_REGION_MISS,
    BO_TIFLASH_RPC, BO_TIKV_RPC, BO_TXN_LOCK,
};
pub use crate::store::{
    BatchCoprocessorStreamRequest, BatchCoprocessorStreamResponse, ClientEventListener,
    EndpointType, KvClient as Client, KvConnect, KvRpcClient, MppStreamRequest, MppStreamResponse,
    RegionStore, Request, Store, TikvConnect,
};
pub use crate::transaction::unionstore::{
    KvIterator as Iterator, MemDb as MemDB, MemDbSnapshot as MemBufferSnapshot,
    PipelinedMetrics as Metrics,
};
pub use crate::transaction::Client as TransactionClient;
pub use crate::transaction::SchemaVersion as SchemaVer;
pub use crate::transaction::{
    BinlogWriteResult, KvFilter, LockResolver, PipelinedTxnOptions, SchemaLeaseChecker,
    SchemaVersion, Transaction as KvTxn, TransactionOptions, MAX_TXN_TIME_USE,
};
pub use crate::util::enable_failpoints;
pub type MemBuffer = MemDB;
pub type MemDBCheckpoint = usize;
pub type Mode = KeyMode;
pub type KeyspaceId = u32;
pub use crate::{KeyRange, Variables};

/// Store label used as client-go's transaction/DC scope.
pub const DC_LABEL_KEY: &str = "zone";
pub const GC_SAVED_SAFE_POINT: &str = "/tidb/store/gcworker/saved_safe_point";
pub const GC_STATE_CACHE_INTERVAL: Duration = Duration::from_secs(100);
pub const GC_CPU_TIME_INACCURACY_BOUND: Duration = Duration::from_secs(10);
pub const POLL_TXN_SAFE_POINT_INTERVAL: Duration = Duration::from_secs(10);
pub const POLL_TXN_SAFE_POINT_QUICK_REPEAT_INTERVAL: Duration = Duration::from_secs(1);
pub const SAFE_TS_UPDATE_INTERVAL: Duration = Duration::from_secs(2);
pub const READ_TIMEOUT_SHORT: Duration = Duration::from_secs(30);
pub const READ_TIMEOUT_MEDIUM: Duration = Duration::from_secs(60);
pub const MAX_WRITE_EXECUTION_TIME: Duration = Duration::from_secs(20);
/// client-go `GCScanLockLimit`: half the lock resolver's resolved cache, so
/// GC does not sweep out the cache entries other readers rely on.
pub const GC_SCAN_LOCK_LIMIT: u32 = (crate::transaction::RESOLVED_CACHE_SIZE / 2) as u32;
pub const SPLIT_BATCH_REGION_LIMIT: usize = 2_048;
pub const MODE_RAW: Mode = KeyMode::Raw;
pub const MODE_TXN: Mode = KeyMode::Txn;
pub const NULLSPACE_ID: KeyspaceId = NULL_KEYSPACE_ID;

fn split_region_key_batches(keys: Vec<Vec<u8>>) -> Vec<Vec<Vec<u8>>> {
    crate::request::key_batches(keys, SPLIT_BATCH_REGION_LIMIT as isize)
}

/// client-go's `WithDefaultPipelinedTxn` values.
pub const fn default_pipelined_txn_options() -> PipelinedTxnOptions {
    PipelinedTxnOptions {
        enable: true,
        flush_concurrency: 128,
        resolve_lock_concurrency: 8,
        write_throttle_ratio: 0.0,
    }
}

/// client-go's parameterized `WithPipelinedTxn` values.
pub const fn pipelined_txn_options(
    flush_concurrency: usize,
    resolve_lock_concurrency: usize,
    write_throttle_ratio: f64,
) -> PipelinedTxnOptions {
    PipelinedTxnOptions {
        enable: true,
        flush_concurrency,
        resolve_lock_concurrency,
        write_throttle_ratio,
    }
}

const UNIFIED_TXN_SAFE_POINT_PATH: &str = GC_SAVED_SAFE_POINT;
const KEYSPACE_LEVEL_TXN_SAFE_POINT_PATH: &str =
    "/keyspaces/tidb/{keyspace_id}/tidb/store/gcworker/saved_safe_point";

pub fn new_backoffer(cancellation: Cancellation, max_sleep_ms: u64) -> Backoffer {
    Backoffer::new(cancellation, max_sleep_ms)
}

pub fn new_backoffer_with_variables(
    cancellation: Cancellation,
    max_sleep_ms: u64,
    variables: Arc<Variables>,
) -> Backoffer {
    Backoffer::with_variables(cancellation, max_sleep_ms, variables)
}

pub fn new_gc_resolve_lock_max_backoffer(cancellation: Cancellation) -> Backoffer {
    Backoffer::new(cancellation, 100_000)
}

pub fn new_noop_backoff(cancellation: Cancellation) -> Backoffer {
    Backoffer::noop(cancellation)
}

pub const fn bo_region_miss() -> BackoffConfig {
    BO_REGION_MISS
}

pub const fn bo_tiflash_rpc() -> BackoffConfig {
    BO_TIFLASH_RPC
}

pub const fn bo_txn_lock() -> BackoffConfig {
    BO_TXN_LOCK
}

pub const fn bo_pd_rpc() -> BackoffConfig {
    BO_PD_RPC
}

pub const fn bo_tikv_rpc() -> BackoffConfig {
    BO_TIKV_RPC
}

pub const fn new_region_ver_id(id: u64, conf_ver: u64, ver: u64) -> RegionVerId {
    RegionVerId { id, conf_ver, ver }
}

pub fn get_store_type_by_meta(store: &crate::proto::metapb::Store) -> EndpointType {
    EndpointType::from_store(store)
}

/// A key/value returned by a prefix safe-point lookup.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SafePointKeyValue {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Pluggable safe-point persistence used by production and deterministic tests.
#[async_trait]
pub trait SafePointKv: Send + Sync {
    async fn put(&self, key: &str, value: &str) -> Result<()>;
    async fn get(&self, key: &str) -> Result<String>;
    async fn get_with_prefix(&self, prefix: &str) -> Result<Vec<SafePointKeyValue>>;
    async fn close(&self) -> Result<()>;
}

/// Thread-safe in-memory safe-point store.
#[derive(Default)]
pub struct MockSafePointKv {
    store: RwLock<BTreeMap<String, String>>,
}

impl MockSafePointKv {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl SafePointKv for MockSafePointKv {
    async fn put(&self, key: &str, value: &str) -> Result<()> {
        self.store
            .write()
            .expect("mock safe-point lock poisoned")
            .insert(key.to_owned(), value.to_owned());
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<String> {
        Ok(self
            .store
            .read()
            .expect("mock safe-point lock poisoned")
            .get(key)
            .cloned()
            .unwrap_or_default())
    }

    async fn get_with_prefix(&self, prefix: &str) -> Result<Vec<SafePointKeyValue>> {
        let prefix = prefix.to_owned();
        Ok(self
            .store
            .read()
            .expect("mock safe-point lock poisoned")
            .range(prefix.clone()..)
            .take_while(|(key, _)| key.starts_with(&prefix))
            .map(|(key, value)| SafePointKeyValue {
                key: key.as_bytes().to_vec(),
                value: value.as_bytes().to_vec(),
            })
            .collect())
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

/// Minimal etcd-v3 KV client used only for safe-point compatibility.
pub struct EtcdSafePointKv {
    endpoints: Vec<String>,
    security: Arc<SecurityManager>,
    prefix: String,
    channel: AsyncMutex<Option<Channel>>,
    closed: AtomicBool,
}

impl EtcdSafePointKv {
    pub async fn new(
        endpoints: Vec<String>,
        security: Arc<SecurityManager>,
        prefix: impl Into<String>,
    ) -> Result<Self> {
        if endpoints.is_empty() {
            return Err(Error::StringError(
                "etcd endpoints must not be empty".to_owned(),
            ));
        }
        let this = Self {
            endpoints,
            security,
            prefix: prefix.into(),
            channel: AsyncMutex::new(None),
            closed: AtomicBool::new(false),
        };
        this.channel().await?;
        Ok(this)
    }

    fn key(&self, key: &str) -> Vec<u8> {
        format!("{}{}", self.prefix, key).into_bytes()
    }

    async fn channel(&self) -> Result<Channel> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::StringError("safe-point KV is closed".to_owned()));
        }
        let mut channel = self.channel.lock().await;
        if let Some(existing) = channel.as_ref() {
            return Ok(existing.clone());
        }
        let mut last_error = None;
        for endpoint in &self.endpoints {
            match self.security.connect(endpoint, |channel| channel).await {
                Ok(connected) => {
                    *channel = Some(connected.clone());
                    return Ok(connected);
                }
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| Error::StringError("cannot connect to etcd".to_owned())))
    }

    async fn unary<Req, Resp>(
        &self,
        request: Req,
        path: &'static str,
        timeout: Duration,
    ) -> Result<Resp>
    where
        Req: Message + Default + Send + Sync + 'static,
        Resp: Message + Default + Send + Sync + 'static,
    {
        let channel = self.channel().await?;
        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready()
            .await
            .map_err(|error| Error::StringError(format!("etcd service unavailable: {error}")))?;
        let mut request = TonicRequest::new(request);
        request.set_timeout(timeout);
        Ok(grpc
            .unary(
                request,
                PathAndQuery::from_static(path),
                ProstCodec::default(),
            )
            .await?
            .into_inner())
    }
}

#[async_trait]
impl SafePointKv for EtcdSafePointKv {
    async fn put(&self, key: &str, value: &str) -> Result<()> {
        let _: EtcdPutResponse = self
            .unary(
                EtcdPutRequest {
                    key: self.key(key),
                    value: value.as_bytes().to_vec(),
                },
                "/etcdserverpb.KV/Put",
                Duration::from_secs(5),
            )
            .await?;
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<String> {
        let response: EtcdRangeResponse = self
            .unary(
                EtcdRangeRequest {
                    key: self.key(key),
                    ..Default::default()
                },
                "/etcdserverpb.KV/Range",
                Duration::from_secs(5),
            )
            .await?;
        response
            .kvs
            .first()
            .map(|kv| String::from_utf8(kv.value.clone()))
            .transpose()
            .map_err(|error| Error::StringError(format!("safe point is not UTF-8: {error}")))
            .map(Option::unwrap_or_default)
    }

    async fn get_with_prefix(&self, prefix: &str) -> Result<Vec<SafePointKeyValue>> {
        let key = self.key(prefix);
        let response: EtcdRangeResponse = self
            .unary(
                EtcdRangeRequest {
                    range_end: prefix_end(&key),
                    key,
                },
                "/etcdserverpb.KV/Range",
                Duration::from_secs(15),
            )
            .await?;
        Ok(response
            .kvs
            .into_iter()
            .map(|kv| SafePointKeyValue {
                key: kv
                    .key
                    .strip_prefix(self.prefix.as_bytes())
                    .unwrap_or(&kv.key)
                    .to_vec(),
                value: kv.value,
            })
            .collect())
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::Release);
        self.channel.lock().await.take();
        Ok(())
    }
}

#[derive(Clone, PartialEq, Message)]
struct EtcdRangeRequest {
    #[prost(bytes = "vec", tag = "1")]
    key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    range_end: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct EtcdRangeResponse {
    #[prost(message, repeated, tag = "2")]
    kvs: Vec<EtcdKeyValue>,
}

#[derive(Clone, PartialEq, Message)]
struct EtcdKeyValue {
    #[prost(bytes = "vec", tag = "1")]
    key: Vec<u8>,
    #[prost(bytes = "vec", tag = "5")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct EtcdPutRequest {
    #[prost(bytes = "vec", tag = "1")]
    key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct EtcdPutResponse {}

fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    for index in (0..end.len()).rev() {
        if end[index] < u8::MAX {
            end[index] += 1;
            end.truncate(index + 1);
            return end;
        }
    }
    vec![0]
}

pub async fn save_safe_point(kv: &dyn SafePointKv, value: u64) -> Result<()> {
    kv.put(GC_SAVED_SAFE_POINT, &value.to_string()).await
}

pub async fn load_safe_point(kv: &dyn SafePointKv) -> Result<u64> {
    let value = kv.get(GC_SAVED_SAFE_POINT).await?;
    if value.is_empty() {
        return Ok(0);
    }
    value
        .parse()
        .map_err(|error| Error::StringError(format!("invalid saved safe point {value:?}: {error}")))
}

/// Cached transaction safe point and its source freshness timestamp.
///
/// The freshness is a monotonic reading, as client-go's `spTime` under
/// `time.Since`: a wall-clock step (a suspended machine, a clock adjustment)
/// does not age the cache.
pub struct TxnSafePointCache {
    /// A sequence lock over the pair: odd while an update writes it. Every
    /// read checks visibility, so readers only load (client-go's
    /// `spMutex.RLock` writes the lock word every reader shares); the pair
    /// changes once per safe-point refresh.
    seq: std::sync::atomic::AtomicU64,
    safe_point: std::sync::atomic::AtomicU64,
    /// When the safe point was read, in nanoseconds from [`Self::base`]
    /// (negative for an instant before it).
    updated_ns: std::sync::atomic::AtomicI64,
    base: Instant,
    /// Serializes updates (the sequence admits one writer).
    write: std::sync::Mutex<()>,
}

impl TxnSafePointCache {
    pub fn new(safe_point: u64, now: Instant) -> Self {
        Self {
            seq: std::sync::atomic::AtomicU64::new(0),
            safe_point: std::sync::atomic::AtomicU64::new(safe_point),
            updated_ns: std::sync::atomic::AtomicI64::new(0),
            base: now,
            write: std::sync::Mutex::new(()),
        }
    }

    pub fn update(&self, safe_point: u64, now: Instant) {
        use std::sync::atomic::Ordering;
        let _write = self.write.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let updated_ns = match now.checked_duration_since(self.base) {
            Some(after) => i64::try_from(after.as_nanos()).unwrap_or(i64::MAX),
            None => -i64::try_from(self.base.duration_since(now).as_nanos()).unwrap_or(i64::MAX),
        };
        let seq = self.seq.load(Ordering::Relaxed);
        self.seq.store(seq + 1, Ordering::Relaxed);
        std::sync::atomic::fence(Ordering::Release);
        self.safe_point.store(safe_point, Ordering::Relaxed);
        self.updated_ns.store(updated_ns, Ordering::Relaxed);
        self.seq.store(seq + 2, Ordering::Release);
    }

    /// The pair as one update left it.
    fn read(&self) -> (u64, Instant) {
        use std::sync::atomic::Ordering;
        loop {
            let before = self.seq.load(Ordering::Acquire);
            let safe_point = self.safe_point.load(Ordering::Relaxed);
            let updated_ns = self.updated_ns.load(Ordering::Relaxed);
            std::sync::atomic::fence(Ordering::Acquire);
            if before % 2 == 0 && self.seq.load(Ordering::Relaxed) == before {
                let offset = std::time::Duration::from_nanos(updated_ns.unsigned_abs());
                let updated = if updated_ns >= 0 { self.base + offset } else { self.base - offset };
                return (safe_point, updated);
            }
            std::hint::spin_loop();
        }
    }

    pub fn safe_point(&self) -> u64 {
        self.read().0
    }

    pub fn check_visibility_at(&self, start_timestamp: u64, now: Instant) -> Result<()> {
        let (safe_point, updated) = self.read();
        let elapsed = now.saturating_duration_since(updated);
        if elapsed > GC_STATE_CACHE_INTERVAL - GC_CPU_TIME_INACCURACY_BOUND {
            return Err(crate::error::new_pd_server_timeout(
                "start timestamp may fall behind safe point",
            )
            .into());
        }
        if start_timestamp < safe_point {
            return Err(crate::error::TransactionAbortedByGcError {
                transaction_start_timestamp: start_timestamp,
                transaction_start_time: oracle::get_time_from_ts(start_timestamp),
                transaction_safe_point: safe_point,
                transaction_safe_point_time: oracle::get_time_from_ts(safe_point),
            }
            .into());
        }
        Ok(())
    }

    pub fn check_visibility(&self, start_timestamp: u64) -> Result<()> {
        self.check_visibility_at(start_timestamp, Instant::now())
    }
}

/// Optional PD-HTTP resolved-TS provider. Invalid values fall back per store.
#[async_trait]
pub trait ResolvedTsProvider: Send + Sync {
    async fn min_resolved_ts(&self, store_ids: &[u64]) -> Result<(u64, HashMap<u64, u64>)>;
}

#[derive(Default)]
struct SafeTsState {
    stores: HashMap<u64, u64>,
    scopes: HashMap<String, u64>,
}

impl SafeTsState {
    fn set_store(&mut self, store_id: u64, safe_ts: u64) {
        if safe_ts == u64::MAX {
            return;
        }
        self.stores.insert(store_id, safe_ts);
    }

    fn set_scope(&mut self, scope: &str, safe_ts: u64) {
        if safe_ts == u64::MAX {
            return;
        }
        self.scopes.insert(scope.to_owned(), safe_ts);
    }

    fn set_scope_monotonic(&mut self, scope: &str, safe_ts: u64) {
        if safe_ts == u64::MAX {
            return;
        }
        let previous = self.scopes.get(scope).copied().unwrap_or(0);
        if safe_ts >= previous {
            self.scopes.insert(scope.to_owned(), safe_ts);
        }
    }

    fn update_scope_from_stores(&mut self, scope: &str, store_ids: &[u64]) {
        let mut minimum = u64::MAX;
        if store_ids.is_empty() {
            minimum = 0;
        }
        for store_id in store_ids {
            match self.stores.get(store_id).copied() {
                None => minimum = 0,
                Some(0) => {}
                Some(safe_ts) => minimum = minimum.min(safe_ts),
            }
        }
        if minimum == u64::MAX {
            minimum = 0;
        }
        self.set_scope(scope, minimum);
    }
}

pub(crate) struct StoreRuntime<PdC: PdClient = PdRpcClient> {
    uuid: String,
    cluster_id: u64,
    pd: Arc<PdC>,
    safe_point: Arc<TxnSafePointCache>,
    safe_ts: RwLock<SafeTsState>,
    provider: RwLock<Option<Arc<dyn ResolvedTsProvider>>>,
    compatible_loader: AsyncMutex<Option<Arc<dyn SafePointKv>>>,
    compatible_mode: AtomicBool,
    cancellation: Cancellation,
    tasks: AsyncMutex<Vec<crate::go::Task<()>>>,
    closed: AtomicBool,
    endpoints: Vec<String>,
    security: Arc<SecurityManager>,
    safe_point_kv_prefix: String,
    keyspace_meta: Option<keyspacepb::KeyspaceMeta>,
}

impl<PdC: PdClient> StoreRuntime<PdC> {
    pub(crate) async fn new(
        pd: Arc<PdC>,
        endpoints: Vec<String>,
        config: &Config,
        safe_point_kv_prefix: String,
        keyspace_meta: Option<keyspacepb::KeyspaceMeta>,
    ) -> Result<Arc<Self>> {
        let cluster_id = pd.cluster_id().await;
        let security = Arc::new(
            config
                .security_manager()
                .map_err(|error| Error::StringError(error.to_string()))?,
        );
        let runtime = Arc::new(Self {
            uuid: format!("tikv-{cluster_id}"),
            cluster_id,
            pd,
            safe_point: Arc::new(TxnSafePointCache::new(0, Instant::now())),
            safe_ts: RwLock::new(SafeTsState::default()),
            provider: RwLock::new(None),
            compatible_loader: AsyncMutex::new(None),
            compatible_mode: AtomicBool::new(false),
            cancellation: Cancellation::default(),
            tasks: AsyncMutex::new(Vec::new()),
            closed: AtomicBool::new(false),
            endpoints,
            security,
            safe_point_kv_prefix,
            keyspace_meta,
        });
        let safe_point = runtime.load_txn_safe_point().await?;
        runtime.safe_point.update(safe_point, Instant::now());
        runtime.start_workers().await;
        Ok(runtime)
    }

    /// [`Self::new`] with the compatible safe-point KV supplied rather than
    /// opened against PD's etcd (client-go `NewKVStore`'s `spkv`).
    pub(crate) async fn new_with_safe_point_kv(
        pd: Arc<PdC>,
        safe_point_kv: Arc<dyn SafePointKv>,
        config: &Config,
        keyspace_meta: Option<keyspacepb::KeyspaceMeta>,
    ) -> Result<Arc<Self>> {
        let cluster_id = pd.cluster_id().await;
        let security = Arc::new(
            config
                .security_manager()
                .map_err(|error| Error::StringError(error.to_string()))?,
        );
        let runtime = Arc::new(Self {
            uuid: format!("tikv-{cluster_id}"),
            cluster_id,
            pd,
            safe_point: Arc::new(TxnSafePointCache::new(0, Instant::now())),
            safe_ts: RwLock::new(SafeTsState::default()),
            provider: RwLock::new(None),
            compatible_loader: AsyncMutex::new(Some(safe_point_kv)),
            compatible_mode: AtomicBool::new(false),
            cancellation: Cancellation::default(),
            tasks: AsyncMutex::new(Vec::new()),
            closed: AtomicBool::new(false),
            endpoints: Vec::new(),
            security,
            safe_point_kv_prefix: String::new(),
            keyspace_meta,
        });
        let safe_point = runtime.load_txn_safe_point().await?;
        runtime.safe_point.update(safe_point, Instant::now());
        runtime.start_workers().await;
        Ok(runtime)
    }

    async fn start_workers(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let cancellation = self.cancellation.clone();
        let safe_point_task = crate::go::spawn_background(async move {
            let mut delay = POLL_TXN_SAFE_POINT_INTERVAL;
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = crate::go::transport::sleep(delay) => {}
                }
                let Some(runtime) = Weak::upgrade(&weak) else {
                    return;
                };
                match runtime.load_txn_safe_point().await {
                    Ok(value) => {
                        runtime.safe_point.update(value, Instant::now());
                        delay = POLL_TXN_SAFE_POINT_INTERVAL;
                    }
                    // `load_txn_safe_point` logs its failure as client-go does.
                    Err(_) => delay = POLL_TXN_SAFE_POINT_QUICK_REPEAT_INTERVAL,
                }
            }
        });

        let weak = Arc::downgrade(self);
        let cancellation = self.cancellation.clone();
        let safe_ts_task = crate::go::spawn_background(async move {
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = crate::go::transport::sleep(SAFE_TS_UPDATE_INTERVAL) => {}
                }
                let Some(runtime) = Weak::upgrade(&weak) else {
                    return;
                };
                if let Err(error) = runtime.refresh_safe_ts().await {
                    log::debug!(error:% = error; "get resolved TS from PD failed");
                }
            }
        });
        self.tasks
            .lock()
            .await
            .extend([safe_point_task, safe_ts_task]);
    }

    async fn loader(&self) -> Result<Arc<dyn SafePointKv>> {
        let mut loader = self.compatible_loader.lock().await;
        if let Some(loader) = loader.as_ref() {
            return Ok(loader.clone());
        }
        let created: Arc<dyn SafePointKv> = Arc::new(
            EtcdSafePointKv::new(
                self.endpoints.clone(),
                self.security.clone(),
                self.safe_point_kv_prefix.clone(),
            )
            .await?,
        );
        *loader = Some(created.clone());
        Ok(created)
    }

    fn compatible_safe_point_path(&self) -> String {
        compatible_safe_point_path(self.keyspace_meta.as_ref())
    }

    async fn load_txn_safe_point(&self) -> Result<u64> {
        load_txn_safe_point_compatibly(
            &self.compatible_mode,
            || async { Ok(self.pd.clone().get_gc_state().await?.txn_safe_point) },
            || async {
                let value = self
                    .loader()
                    .await?
                    .get(&self.compatible_safe_point_path())
                    .await?;
                if value.is_empty() {
                    Ok(0)
                } else {
                    value.parse().map_err(|error| {
                        Error::StringError(format!(
                            "invalid transaction safe point {value:?}: {error}"
                        ))
                    })
                }
            },
        )
        .await
    }

    pub(crate) fn safe_point_cache(&self) -> Arc<TxnSafePointCache> {
        self.safe_point.clone()
    }

    pub(crate) fn uuid(&self) -> &str {
        &self.uuid
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn min_safe_ts(&self, scope: &str) -> u64 {
        self.safe_ts
            .read()
            .expect("safe-TS lock poisoned")
            .scopes
            .get(scope)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn store_safe_ts(&self, store_id: u64) -> Option<u64> {
        self.safe_ts
            .read()
            .expect("safe-TS lock poisoned")
            .stores
            .get(&store_id)
            .copied()
    }

    pub(crate) fn set_store_safe_ts(&self, store_id: u64, safe_ts: u64) {
        self.safe_ts
            .write()
            .expect("safe-TS lock poisoned")
            .set_store(store_id, safe_ts);
    }

    pub(crate) fn set_provider(&self, provider: Option<Arc<dyn ResolvedTsProvider>>) {
        *self.provider.write().expect("resolved-TS lock poisoned") = provider;
    }

    pub(crate) async fn refresh_safe_ts(&self) -> Result<()> {
        let stores = self.pd.all_stores().await?;
        let provider = self
            .provider
            .read()
            .expect("resolved-TS lock poisoned")
            .clone();
        refresh_safe_ts_state(&self.safe_ts, &stores, provider).await
    }

    pub(crate) async fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancellation.cancel();
        for task in self.tasks.lock().await.drain(..) {
            let _ = task.await;
        }
        if let Some(loader) = self.compatible_loader.lock().await.take() {
            let _ = loader.close().await;
        }
    }
}

fn compatible_safe_point_path(meta: Option<&keyspacepb::KeyspaceMeta>) -> String {
    let Some(meta) = meta else {
        return UNIFIED_TXN_SAFE_POINT_PATH.to_owned();
    };
    if !crate::pd::is_keyspace_using_keyspace_level_gc(Some(meta)) {
        return UNIFIED_TXN_SAFE_POINT_PATH.to_owned();
    }
    let id = match meta.keyspace.as_ref() {
        Some(keyspacepb::keyspace_meta::Keyspace::Id(id)) => *id,
        _ => NULL_KEYSPACE_ID,
    };
    KEYSPACE_LEVEL_TXN_SAFE_POINT_PATH.replace("{keyspace_id}", &id.to_string())
}

async fn load_txn_safe_point_compatibly<P, PF, C, CF>(
    compatible_mode: &AtomicBool,
    pd_load: P,
    compatible_load: C,
) -> Result<u64>
where
    P: FnOnce() -> PF,
    PF: Future<Output = Result<u64>>,
    C: FnOnce() -> CF,
    CF: Future<Output = Result<u64>>,
{
    if compatible_mode.load(Ordering::Acquire) {
        log::debug!("GC states API is not available, which is possibly caused by cluster version < 9.0. Txn safe point updating will be fallen back to direct etcd reading.");
    } else {
        match pd_load().await {
            Ok(safe_point) => {
                crate::stats::increment_load_txn_safe_point("ok");
                return Ok(safe_point);
            }
            Err(error) if is_unimplemented_gc_state(&error) => {
                log::warn!(
                    error:% = error;
                    "GC states API is not available, which is possibly caused by cluster version < 9.0. Txn safe point updating will be fallen back to direct etcd reading."
                );
                compatible_mode.store(true, Ordering::Release);
            }
            Err(error) => {
                log::error!(error:% = error; "failed to load current txn safe point from PD");
                crate::stats::increment_load_txn_safe_point("fail");
                return Err(error);
            }
        }
    }
    match compatible_load().await {
        Ok(safe_point) => {
            crate::stats::increment_load_txn_safe_point("ok_compatible");
            Ok(safe_point)
        }
        Err(error) => {
            log::error!(
                error:% = error;
                "failed to load current txn safe point from PD in compatible mode"
            );
            crate::stats::increment_load_txn_safe_point("fail_compatible");
            Err(error)
        }
    }
}

fn is_unimplemented_gc_state(error: &Error) -> bool {
    matches!(error, Error::Unimplemented)
        || matches!(error, Error::GrpcAPI(status) if status.code() == tonic::Code::Unimplemented)
}

async fn refresh_safe_ts_state(
    safe_ts: &RwLock<SafeTsState>,
    stores: &[Store],
    provider: Option<Arc<dyn ResolvedTsProvider>>,
) -> Result<()> {
    let transaction_scope = crate::config::get_txn_scope_from_config();
    refresh_safe_ts_state_for_scope(safe_ts, stores, provider, &transaction_scope).await
}

async fn refresh_safe_ts_state_for_scope(
    safe_ts: &RwLock<SafeTsState>,
    stores: &[Store],
    provider: Option<Arc<dyn ResolvedTsProvider>>,
    transaction_scope: &str,
) -> Result<()> {
    if transaction_scope == oracle::GLOBAL_TXN_SCOPE {
        if let Some(provider) = provider.as_ref() {
            if let Ok((global, _)) = provider.min_resolved_ts(&[]).await {
                if valid_safe_ts(global) {
                    let mut state = safe_ts.write().expect("safe-TS lock poisoned");
                    let previous = state
                        .scopes
                        .get(oracle::GLOBAL_TXN_SCOPE)
                        .copied()
                        .unwrap_or(0);
                    if previous > global {
                        crate::stats::record_safe_ts_update("skip", "cluster", previous);
                    } else {
                        state.set_scope_monotonic(oracle::GLOBAL_TXN_SCOPE, global);
                        crate::stats::record_safe_ts_update("success", "cluster", global);
                    }
                    return Ok(());
                }
            }
        }
    }

    let ids: Vec<_> = stores.iter().map(|store| store.id).collect();
    let pd_values = match provider.as_ref() {
        Some(provider) => provider
            .min_resolved_ts(&ids)
            .await
            .map(|(_, values)| values)
            .unwrap_or_default(),
        None => HashMap::new(),
    };

    let results = futures::future::join_all(stores.iter().map(|store| async {
        let pd_value = pd_values.get(&store.id).copied().unwrap_or(0);
        let value = if valid_safe_ts(pd_value) {
            Ok(pd_value)
        } else {
            request_store_safe_ts(store).await
        };
        (store.id, value)
    }))
    .await;
    {
        let mut state = safe_ts.write().expect("safe-TS lock poisoned");
        for (store_id, value) in results {
            let store = store_id.to_string();
            match value {
                Ok(value) => {
                    let previous = state.stores.get(&store_id).copied().unwrap_or(0);
                    if previous > value {
                        crate::stats::record_safe_ts_update("skip", &store, previous);
                    } else {
                        state.set_store(store_id, value);
                        crate::stats::record_safe_ts_update("success", &store, value);
                    }
                }
                Err(_) => crate::stats::increment_safe_ts_update_failure(&store),
            }
        }
        let mut scopes: HashMap<String, Vec<u64>> = HashMap::new();
        for store in stores {
            scopes
                .entry(oracle::GLOBAL_TXN_SCOPE.to_owned())
                .or_default()
                .push(store.id);
            if let Some(zone) = store.label_value(DC_LABEL_KEY) {
                scopes.entry(zone.to_owned()).or_default().push(store.id);
            }
        }
        for (scope, ids) in scopes {
            state.update_scope_from_stores(&scope, &ids);
        }
    }
    Ok(())
}

impl<PdC: PdClient> Drop for StoreRuntime<PdC> {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

async fn request_store_safe_ts(store: &Store) -> Result<u64> {
    let request = crate::transaction::lowering::new_store_safe_ts_request(Some(
        crate::BoundRange::from((Vec::<u8>::new(), Vec::<u8>::new())),
    ));
    let response = store
        .safe_ts_client
        .dispatch_with_timeout(&request, Some(READ_TIMEOUT_SHORT))
        .await?
        .downcast::<kvrpcpb::StoreSafeTsResponse>()
        .map_err(|_| Error::StringError("invalid StoreSafeTS response type".to_owned()))?;
    Ok(response.safe_ts)
}

pub(crate) fn valid_safe_ts(timestamp: u64) -> bool {
    timestamp != 0 && timestamp != u64::MAX
}

#[async_trait]
trait GcController: Send + Sync {
    async fn advance_transaction_safe_point(&self, target: u64) -> Result<u64>;
    async fn resolve_locks_for_gc(&self, safe_point: u64, concurrency: usize) -> Result<()>;
    async fn advance_gc_safe_point(&self, target: u64) -> Result<u64>;
}

async fn run_gc_controller<C: GcController + ?Sized>(
    controller: &C,
    expected_safe_point: u64,
    concurrency: usize,
) -> Result<u64> {
    if concurrency == 0 {
        return Err(Error::StringError(
            "GC concurrency must be greater than zero".to_owned(),
        ));
    }
    let advanced = controller
        .advance_transaction_safe_point(expected_safe_point)
        .await?;
    let transaction_safe_point = expected_safe_point.min(advanced);
    controller
        .resolve_locks_for_gc(transaction_safe_point, concurrency)
        .await?;
    controller
        .advance_gc_safe_point(transaction_safe_point)
        .await
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SplitRegionMode {
    Legacy,
    ResolveLocks,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SplitRegionOptions {
    scatter: bool,
    mode: SplitRegionMode,
}

const TXN_FILE_SPLIT_OPTIONS: SplitRegionOptions = SplitRegionOptions {
    scatter: false,
    mode: SplitRegionMode::ResolveLocks,
};

enum SplitResponseAction {
    RetryRegion,
    ResolveLocks(Vec<kvrpcpb::LockInfo>),
    Complete(Vec<u64>),
}

fn classify_split_response(
    mut response: kvrpcpb::SplitRegionResponse,
    mode: SplitRegionMode,
) -> Result<SplitResponseAction> {
    if response.region_error.is_some() {
        return Ok(SplitResponseAction::RetryRegion);
    }
    if mode == SplitRegionMode::ResolveLocks && !response.errors.is_empty() {
        let mut locks = Vec::new();
        for key_error in response.errors {
            locks.extend(crate::transaction::extract_locks_from_key_error(
                &key_error,
            )?);
        }
        return Ok(SplitResponseAction::ResolveLocks(locks));
    }
    if !response.regions.is_empty() {
        response.regions.pop();
    }
    Ok(SplitResponseAction::Complete(
        response
            .regions
            .into_iter()
            .map(|region| region.id)
            .collect(),
    ))
}

fn scatter_wait_completed(response: &crate::proto::pdpb::GetOperatorResponse) -> Result<bool> {
    if response.desc.as_slice() != b"scatter-region"
        || response.status != crate::proto::pdpb::OperatorStatus::Running as i32
    {
        return Ok(true);
    }
    if let Some(error) = response
        .header
        .as_ref()
        .and_then(|header| header.error.as_ref())
    {
        return Err(Error::StringError(
            crate::error::PdError {
                error: error.clone(),
            }
            .to_string(),
        ));
    }
    Ok(false)
}

struct SplitBatchOutcome {
    region_ids: Vec<u64>,
    retry_keys: Vec<Vec<u8>>,
    error: Option<Error>,
}

#[async_trait]
trait ConstructionOwner: Sized {
    async fn close_after_construction_error(self);
}

async fn finish_store_construction<T, R>(owner: T, result: Result<R>) -> Result<(T, R)>
where
    T: ConstructionOwner,
{
    match result {
        Ok(runtime) => Ok((owner, runtime)),
        Err(error) => {
            owner.close_after_construction_error().await;
            Err(error)
        }
    }
}

#[async_trait]
trait ClosingComponent: Sized {
    async fn close_component(self) -> Result<()>;
}

async fn close_store_components<R, C>(runtime: R, client: C) -> Result<()>
where
    R: ClosingComponent,
    C: ClosingComponent,
{
    runtime.close_component().await?;
    client.close_component().await
}

impl SplitBatchOutcome {
    fn error(error: Error) -> Self {
        Self {
            region_ids: Vec::new(),
            retry_keys: Vec::new(),
            error: Some(error),
        }
    }
}

async fn retry_split_after_lock_resolution(
    result: crate::transaction::ResolveLocksResult,
    lock_count: usize,
    batch: Vec<Vec<u8>>,
    retry: &mut Backoffer,
) -> SplitBatchOutcome {
    if result.ms_before_expired > 0 {
        let max_sleep_ms = u64::try_from(result.ms_before_expired).unwrap_or(u64::MAX);
        if let Err(error) = retry
            .backoff_with_config_and_max_sleep(
                BO_TXN_LOCK,
                Some(max_sleep_ms),
                format!("split region lockedKeys: {lock_count}"),
            )
            .await
        {
            return SplitBatchOutcome::error(Error::from(error));
        }
    }
    SplitBatchOutcome {
        region_ids: Vec::new(),
        retry_keys: batch,
        error: None,
    }
}

/// Source-exact root store facade. It embeds the native transaction client
/// while adding the lifecycle state owned by client-go's `tikv.KVStore`.
pub struct KvStore<PdC: PdClient = PdRpcClient> {
    inner: crate::transaction::Client<PdC>,
    runtime: Arc<StoreRuntime<PdC>>,
}

impl<PdC: PdClient> Clone for KvStore<PdC> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            runtime: self.runtime.clone(),
        }
    }
}

impl KvStore {
    pub async fn new<S: Into<String>>(pd_endpoints: Vec<S>) -> Result<Self> {
        Self::new_with_config(pd_endpoints, Config::default()).await
    }

    pub async fn new_with_config<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Self> {
        Self::new_with_config_and_safe_point_prefix(pd_endpoints, config, "").await
    }

    /// Constructs a root store with the compatibility etcd namespace selected
    /// by root `txnkv.WithSafePointKVPrefix`.
    pub(crate) async fn new_with_config_and_safe_point_prefix<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
        safe_point_kv_prefix: impl Into<String>,
    ) -> Result<Self> {
        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        let safe_point_kv_prefix = safe_point_kv_prefix.into();
        let inner =
            TransactionClient::new_with_config(pd_endpoints.clone(), config.clone()).await?;
        let pd = inner.pd_client();
        let (inner, runtime) = finish_store_construction(
            inner,
            StoreRuntime::new(
                pd.clone(),
                pd_endpoints,
                &config,
                safe_point_kv_prefix,
                pd.keyspace_meta().cloned(),
            )
            .await,
        )
        .await?;
        inner.attach_safe_point_cache(runtime.safe_point_cache());
        Ok(Self { inner, runtime })
    }

    /// Go `tikv.NewKVStore`: reuse the PD client opened by `TiKVDriver.OpenWithOptions`.
    pub async fn new_with_connected_pd(
        pd: Arc<PdRpcClient>,
        pd_endpoints: Vec<String>,
        config: Config,
    ) -> Result<Self> {
        let inner = TransactionClient::new_with_pd_client(pd.clone(), config.clone()).await?;
        let (inner, runtime) = finish_store_construction(
            inner,
            StoreRuntime::new(pd.clone(), pd_endpoints, &config, String::new(), pd.keyspace_meta().cloned()).await,
        ).await?;
        inner.attach_safe_point_cache(runtime.safe_point_cache());
        Ok(Self { inner, runtime })
    }

    /// Returns the authoritative live region cache used by this store's
    /// request plans, matching client-go's `KVStore.GetRegionCache` surface.
    pub fn region_cache(
        &self,
    ) -> Arc<RegionCache<crate::CodecPdClient<crate::RetryClient<crate::Cluster>>>> {
        self.inner.pd_client().region_cache()
    }

    /// Modern PD GC sequence: advance transaction safe point, resolve locks,
    /// then advance the GC safe point to the actual transaction safe point.
    pub async fn gc(&self, expected_safe_point: u64) -> Result<u64> {
        self.gc_with_concurrency(expected_safe_point, 8).await
    }

    pub async fn gc_with_concurrency(
        &self,
        expected_safe_point: u64,
        concurrency: usize,
    ) -> Result<u64> {
        run_gc_controller(self, expected_safe_point, concurrency).await
    }
}

impl<PdC: PdClient> KvStore<PdC> {
    /// client-go `NewKVStore(uuid, pdClient, spkv, tikvclient)`: a store over
    /// any PD client and the TiKV clients it routes to, such as an
    /// in-process store's, with `safe_point_kv` holding the compatible txn
    /// safe point (client-go's tests pass a mock one, as
    /// `NewTestTiKVStore` does).
    pub async fn new_with_pd_client(
        pd: Arc<PdC>,
        safe_point_kv: Arc<dyn SafePointKv>,
        config: Config,
    ) -> Result<Self> {
        let inner =
            crate::transaction::Client::new_with_pd_client(pd.clone(), config.clone()).await?;
        let keyspace_meta = match config.keyspace.as_deref() {
            Some(name) => Some(
                pd.load_keyspace(&crate::request::build_keyspace_name(name))
                    .await?,
            ),
            None => None,
        };
        let (inner, runtime) = finish_store_construction(
            inner,
            StoreRuntime::new_with_safe_point_kv(pd, safe_point_kv, &config, keyspace_meta).await,
        )
        .await?;
        inner.attach_safe_point_cache(runtime.safe_point_cache());
        Ok(Self { inner, runtime })
    }

    pub fn uuid(&self) -> &str {
        self.runtime.uuid()
    }

    pub fn cluster_id(&self) -> u64 {
        self.runtime.cluster_id()
    }

    /// Go `store.GetCodec().GetKeyspaceMeta`: the metadata loaded at open.
    pub fn keyspace_meta(&self) -> Option<&keyspacepb::KeyspaceMeta> {
        self.runtime.keyspace_meta.as_ref()
    }

    /// Go `pd.IsKeyspaceUsingKeyspaceLevelGC(store.GetCodec().GetKeyspaceMeta())`.
    pub fn is_keyspace_using_keyspace_level_gc(&self) -> bool {
        crate::pd::is_keyspace_using_keyspace_level_gc(self.runtime.keyspace_meta.as_ref())
    }


    /// Returns the PD/routing client owned by this store.
    pub fn pd_client(&self) -> Arc<PdC> {
        self.inner.pd_client()
    }

    /// client-go `SetResourceControlInterceptor`, scoped to this store: every
    /// transaction, snapshot and plan made from the store is charged to
    /// `controller` (`None` removes it). Answers whether the store's PD
    /// client has a slot; a client without one leaves its requests to the
    /// process-wide slot.
    pub fn set_resource_control(
        &self,
        controller: Option<crate::resource_control::ResourceGroupControllerHandle>,
    ) -> bool {
        let pd = self.inner.pd_client();
        match pd.resource_control_slot() {
            Some(slot) => {
                slot.set(controller);
                true
            }
            None => false,
        }
    }

    /// The controller this store's requests are charged to while resource
    /// control is enabled, `None` when the store has none of its own.
    pub fn resource_control(&self) -> Option<crate::resource_control::ResourceGroupControllerHandle> {
        self.inner.pd_client().resource_control()
    }

    /// client-go `KVStore.GetLockResolver()`: the store's lock resolver, over
    /// the resolve context its transactions share.
    pub fn get_lock_resolver(&self) -> crate::transaction::LockResolver {
        crate::transaction::LockResolver::new(self.inner.lock_resolver_context())
    }

    /// client-go `KVStore.GetLockResolver().ResolveLocksWithOpts(bo, opts)`,
    /// as the coprocessor resolves the locks a read meets (`handleLockErr`):
    /// over the store's PD client and keyspace, charging `retry_owner`.
    pub async fn resolve_locks_with_opts(
        &self,
        request_context: &kvrpcpb::Context,
        retry_owner: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
        opts: crate::txnkv::txnlock::ResolveLocksOptions,
    ) -> Result<crate::txnkv::txnlock::ResolveLockResult> {
        self.get_lock_resolver()
            .with_request_context(request_context)
            .resolve_locks_with_opts(
                self.pd_client(),
                self.inner.keyspace(),
                self.inner.keyspace_name(),
                retry_owner,
                opts,
            )
            .await
    }

    /// client-go `KVStore.SendReq(bo, req, regionID, timeout)`: `request` to
    /// the region `region`, through the region sender (replica selection,
    /// send failures and the sender's own region errors retried within
    /// `backoffer`). A region error the caller must handle -- the region split
    /// or moved, or the cache no longer holds it -- comes back as
    /// [`Error::RegionError`], applied to the region cache, for the caller to
    /// locate again; client-go returns it in the response.
    pub async fn send_req<Req>(
        &self,
        backoffer: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
        mut request: Req,
        region: &crate::region::RegionVerId,
        timeout: Duration,
    ) -> Result<Req::Response>
    where
        Req: crate::request::KvRequest + crate::request::RegionPinned,
        Req::Response: crate::store::HasRegionError,
    {
        request.pin_region(region);
        crate::region_request::send_req(
            self.pd_client(),
            self.inner.keyspace(),
            request,
            backoffer,
            timeout,
        )
        .await
    }

    /// client-go `RegionRequestSender.SendReqCtx` from the store:
    /// [`Self::send_req`], with the address of the store that answered.
    pub async fn send_req_ctx<Req>(
        &self,
        backoffer: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
        mut request: Req,
        region: &crate::region::RegionVerId,
        timeout: Duration,
    ) -> Result<(Req::Response, Option<crate::store::StoreAddr>)>
    where
        Req: crate::request::KvRequest + crate::request::RegionPinned,
        Req::Response: crate::store::HasRegionError,
    {
        request.pin_region(region);
        crate::region_request::send_req_ctx(
            self.pd_client(),
            self.inner.keyspace(),
            request,
            backoffer,
            timeout,
        )
        .await
    }

    /// [`Self::send_req_ctx`] recording every physical RPC in `stats`
    /// (client-go `RegionRequestSender.Stats`), with the caller's
    /// `tikvrpc.Request.PredictedReadBytes` resource-control hint.
    pub async fn send_req_ctx_with_stats<Req>(
        &self,
        backoffer: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
        mut request: Req,
        region: &crate::region::RegionVerId,
        timeout: Duration,
        stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
        predicted_read_bytes: u64,
    ) -> Result<(Req::Response, Option<crate::store::StoreAddr>)>
    where
        Req: crate::request::KvRequest + crate::request::RegionPinned,
        Req::Response: crate::store::HasRegionError,
    {
        request.pin_region(region);
        crate::region_request::send_req_ctx_with_stats(
            self.pd_client(),
            self.inner.keyspace(),
            request,
            backoffer,
            timeout,
            stats,
            predicted_read_bytes,
        )
        .await
    }

    /// [`Self::send_req_ctx_with_stats`] on the caller's goroutine.
    pub fn send_req_ctx_with_stats_blocking<Req>(
        &self,
        backoffer: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
        mut request: Req,
        region: &crate::region::RegionVerId,
        timeout: Duration,
        stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
        predicted_read_bytes: u64,
    ) -> Result<(Req::Response, Option<crate::store::StoreAddr>)>
    where
        Req: crate::request::KvRequest + crate::request::RegionPinned,
        Req::Response: crate::store::HasRegionError,
    {
        request.pin_region(region);
        crate::region_request::send_req_ctx_with_stats_blocking(
            self.pd_client(),
            self.inner.keyspace(),
            request,
            backoffer,
            timeout,
            stats,
            predicted_read_bytes,
        )
    }

    /// client-go `KVStore.GetTiKVClient().SendRequest(ctx, addr, req,
    /// timeout)`: one request to the TiKV store at `address`, outside any
    /// region routing (store-level commands such as `UnsafeDestroyRange`).
    /// The response is the request's typed response, boxed.
    pub async fn send_request(
        &self,
        address: &str,
        request: &mut dyn Request,
        timeout: Duration,
    ) -> Result<Box<dyn std::any::Any>> {
        self.send_request_with_store_type(address, request, EndpointType::TiKv, timeout)
            .await
    }

    /// [`Self::send_request`] for a request whose client-go `StoreTp` is
    /// `store_type`, such as copr's TiDB memory-table requests to a peer's
    /// status address.
    ///
    /// The send goes through resource control as client-go's
    /// `interceptedClient.SendRequest` sends it: `OnRequestWait` sets the
    /// request's penalty and (unless set) priority, the response is settled,
    /// and both charge the `RuDetails` of the current trace context
    /// (client-go's `util.RUDetailsCtxKey` value). The settlement is the
    /// non-waiting `OnResponse`, as for dispatched plans: the boxed response
    /// cannot be held across an await of a `Send` future.
    pub async fn send_request_with_store_type(
        &self,
        address: &str,
        request: &mut dyn Request,
        store_type: EndpointType,
        timeout: Duration,
    ) -> Result<Box<dyn std::any::Any>> {
        self.send_request_with_store_type_and_stats(address, request, store_type, timeout, None)
            .await
    }

    /// [`Self::send_request_with_store_type`] recording the physical RPC in
    /// `stats`, as client-go's `RegionRequestSender.SendReqCtx` records a
    /// send to a TiDB's address (`getRPCContext`'s `tikvrpc.TiDB` arm, then
    /// `sendReqToRegion`'s `RecordRPCRuntimeStats` / `RecordRPCErrorStats`).
    pub async fn send_request_with_store_type_and_stats(
        &self,
        address: &str,
        request: &mut dyn Request,
        store_type: EndpointType,
        timeout: Duration,
        stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
    ) -> Result<Box<dyn std::any::Any>> {
        let started_at = std::time::Instant::now();
        let label = request.label();
        let result = self
            .send_request_with_store_type_unrecorded(address, request, store_type, timeout)
            .await;
        if let Some(stats) = &stats {
            if let Some(command) = crate::store::CommandType::from_request_label(label) {
                stats.record_rpc(command, started_at.elapsed());
            }
            if let Err(error) = &result {
                stats.record_error(crate::region_request::request_error_message(Some(error)));
            }
        }
        result
    }

    async fn send_request_with_store_type_unrecorded(
        &self,
        address: &str,
        request: &mut dyn Request,
        store_type: EndpointType,
        timeout: Duration,
    ) -> Result<Box<dyn std::any::Any>> {
        use crate::store::KvClient as _;
        let client =
            PdClient::kv_client_with_store_type(self.pd_client().as_ref(), address, store_type)
                .await?;
        let trace_context = crate::trace::current_trace_context();
        let ru_details = crate::util::ru_details_from_context(&trace_context).cloned();
        let controller = PdClient::resource_control(self.pd_client().as_ref())
            .or_else(|| crate::resource_control::global_controller().map(|handle| (*handle).clone()));
        let selected = controller.as_ref().and_then(|controller| {
            crate::resource_control::select(
                controller,
                &*request,
                0,
                crate::kv::AccessLocationType::Unknown,
                0,
            )
            .map(crate::resource_control::SelectedResourceControl::into_owned_name)
        });
        if let Some(selected) = &selected {
            let admitted = match selected
                .controller
                .try_on_request_wait_sync(&selected.resource_group_name, selected.request)
            {
                Some(res) => res?,
                None => {
                    selected
                        .controller
                        .on_request_wait(&selected.resource_group_name, selected.request)
                        .await?
                }
            };
            request.set_resource_control_penalty(admitted.penalty);
            request.set_resource_control_priority_if_unset(admitted.priority);
            if let Some(ru_details) = &ru_details {
                ru_details.update(&admitted.consumption, admitted.wait_duration);
            }
        }
        // client-go `interceptedClient.SendRequest`: the ctx's interceptor
        // (`interceptor.GetRPCInterceptorFromCtx`) runs around the send.
        let response = match crate::interceptor::get_rpc_interceptor_from_ctx(&trace_context) {
            None => client.dispatch_with_timeout(&*request, Some(timeout)).await?,
            Some(interceptor) => {
                let request: &dyn Request = &*request;
                let client = &client;
                let next: crate::interceptor::RpcNext<'_> = Arc::new(move || {
                    Box::pin(client.dispatch_with_timeout(request, Some(timeout)))
                        as futures::future::BoxFuture<'_, crate::interceptor::RpcDispatchResult>
                });
                interceptor.wrap(address, request, next).await?
            }
        };
        if let Some(selected) = selected {
            let settled = selected.controller.on_response_wait(
                &selected.resource_group_name,
                selected.request,
                crate::resource_control::ResponseInfo::from_dispatch_response(response.as_ref()),
            )?;
            if let Some(ru_details) = &ru_details {
                ru_details.update(&settled.consumption, settled.wait_duration);
            }
        }
        Ok(response)
    }

    pub fn is_closed(&self) -> bool {
        self.runtime.is_closed()
    }

    pub fn check_visibility(&self, start_timestamp: u64) -> Result<()> {
        self.runtime
            .safe_point_cache()
            .check_visibility(start_timestamp)
    }

    #[doc(hidden)]
    pub fn update_txn_safe_point_cache(&self, safe_point: u64, now: Instant) {
        self.runtime.safe_point_cache().update(safe_point, now);
    }

    pub fn get_min_safe_ts(&self, transaction_scope: &str) -> u64 {
        self.runtime.min_safe_ts(transaction_scope)
    }

    #[doc(hidden)]
    pub fn get_store_safe_ts(&self, store_id: u64) -> Option<u64> {
        self.runtime.store_safe_ts(store_id)
    }

    #[doc(hidden)]
    pub fn set_store_safe_ts(&self, store_id: u64, safe_ts: u64) {
        self.runtime.set_store_safe_ts(store_id, safe_ts);
    }

    #[doc(hidden)]
    pub fn set_resolved_ts_provider(&self, provider: Option<Arc<dyn ResolvedTsProvider>>) {
        self.runtime.set_provider(provider);
    }

    #[doc(hidden)]
    pub async fn refresh_safe_ts(&self) -> Result<()> {
        self.runtime.refresh_safe_ts().await
    }

    pub async fn current_all_tso_keyspace_group_min_timestamp(&self) -> Result<Timestamp> {
        self.inner.pd_client().get_min_timestamp().await
    }

    /// Split through TiKV. The tuple preserves client-go's partial region IDs
    /// when a later batch or scatter operation fails.
    pub async fn split_regions(
        &self,
        split_keys: Vec<Vec<u8>>,
        scatter: bool,
        table_id: Option<i64>,
    ) -> (Vec<u64>, Result<()>) {
        self.split_regions_inner(
            split_keys,
            table_id,
            SplitRegionOptions {
                scatter,
                mode: SplitRegionMode::Legacy,
            },
        )
        .await
    }

    /// Transaction-file split mode resolves lock key errors and never scatters.
    pub async fn split_txn_file_regions(&self, split_keys: Vec<Vec<u8>>) -> Result<()> {
        self.split_regions_inner(split_keys, None, TXN_FILE_SPLIT_OPTIONS)
            .await
            .1
    }

    async fn split_regions_inner(
        &self,
        mut pending: Vec<Vec<u8>>,
        table_id: Option<i64>,
        options: SplitRegionOptions,
    ) -> (Vec<u64>, Result<()>) {
        // Go `codecV2.EncodeRequest(CmdSplitRegion)`: the region cache and
        // request plans in this client both operate on physical keys. Encode
        // once before routing; retries retain those same physical keys.
        use crate::request::EncodeKeyspace as _;
        pending = pending.into_iter().map(|key| {
            Key::from(key).encode_keyspace(self.inner.keyspace(), KeyMode::Txn).into()
        }).collect();
        let pd = self.inner.pd_client();
        let mut region_ids = Vec::with_capacity(pending.len());
        let retry_budget = (pending.len() as u64).saturating_mul(20_000).min(120_000);
        let mut retry = Backoffer::new(Cancellation::background(), retry_budget);
        while !pending.is_empty() {
            pending.sort();
            pending.dedup();
            let mut groups = BTreeMap::<u64, (crate::store::RegionStore, Vec<Vec<u8>>)>::new();
            for key in pending.drain(..) {
                let store = match pd.clone().store_for_key(&Key::from(key.clone())).await {
                    Ok(store) => store,
                    Err(error) => return (region_ids, Err(error)),
                };
                if store.region_with_leader.region.start_key == key {
                    continue;
                }
                groups
                    .entry(store.region_with_leader.id())
                    .or_insert_with(|| (store.clone(), Vec::new()))
                    .1
                    .push(key);
            }
            let mut batches = Vec::new();
            for (_, (store, keys)) in groups {
                for batch in split_region_key_batches(keys) {
                    batches.push((store.clone(), batch));
                }
            }
            let mut outcomes = Vec::with_capacity(batches.len());
            if batches.len() == 1 {
                let (store, batch) = batches.pop().expect("one split batch");
                outcomes.push(
                    self.send_split_batch(store, batch, table_id, options, &mut retry)
                        .await,
                );
            } else {
                let mut futures = futures::stream::FuturesUnordered::new();
                for (store, batch) in batches {
                    let (mut child, _cancel) = retry.fork();
                    futures.push(async move {
                        let outcome = self
                            .send_split_batch(store, batch, table_id, options, &mut child)
                            .await;
                        (outcome, child)
                    });
                }
                let mut last_finished = None;
                while let Some((outcome, child)) = futures.next().await {
                    outcomes.push(outcome);
                    last_finished = Some(child);
                }
                if let Some(last_finished) = last_finished.as_ref() {
                    retry.update_using_forked(last_finished);
                }
            }
            let mut retry_keys = Vec::new();
            let mut first_error = None;
            for outcome in outcomes {
                region_ids.extend(outcome.region_ids);
                retry_keys.extend(outcome.retry_keys);
                if first_error.is_none() {
                    first_error = outcome.error;
                }
            }
            if let Some(error) = first_error {
                return (region_ids, Err(error));
            }
            if retry_keys.is_empty() {
                return (region_ids, Ok(()));
            }
            pending = retry_keys;
        }
        (region_ids, Ok(()))
    }

    async fn send_split_batch(
        &self,
        store: crate::store::RegionStore,
        batch: Vec<Vec<u8>>,
        table_id: Option<i64>,
        options: SplitRegionOptions,
        retry: &mut Backoffer,
    ) -> SplitBatchOutcome {
        let pd = self.inner.pd_client();
        let request = crate::transaction::lowering::new_split_region_request(
            batch.iter().cloned().map(Key::from),
            false,
        );
        let response =
            match crate::request::PlanBuilder::new(pd.clone(), self.inner.keyspace(), request)
                .keyspace_name_option(self.inner.keyspace_name())
                .single_region_with_store(store.clone())
                .await
            {
                Ok(plan) => match plan.plan().execute().await {
                    Ok(response) => response,
                    Err(error) => return SplitBatchOutcome::error(error),
                },
                Err(error) => return SplitBatchOutcome::error(error),
            };
        match classify_split_response(response, options.mode) {
            Ok(SplitResponseAction::RetryRegion) => {
                pd.invalidate_region_cache(store.region_with_leader.ver_id())
                    .await;
                if let Err(error) = retry
                    .backoff(BO_REGION_MISS, "split region returned a region error")
                    .await
                {
                    return SplitBatchOutcome::error(Error::from(error));
                }
                SplitBatchOutcome {
                    region_ids: Vec::new(),
                    retry_keys: batch,
                    error: None,
                }
            }
            Ok(SplitResponseAction::ResolveLocks(locks)) => {
                let lock_count = locks.len();
                match self
                    .inner
                    .resolve_locks_once_with_pessimistic_region(
                        locks,
                        Timestamp::from_version(u64::MAX),
                    )
                    .await
                {
                    Ok(result) => {
                        retry_split_after_lock_resolution(result, lock_count, batch, retry).await
                    }
                    Err(error) => SplitBatchOutcome::error(error),
                }
            }
            Ok(SplitResponseAction::Complete(region_ids)) => {
                let mut error = None;
                if options.scatter {
                    for region_id in &region_ids {
                        if let Err(scatter_error) =
                            self.scatter_region(*region_id, table_id, retry).await
                        {
                            let timed_out = matches!(&scatter_error, Error::PdServerTimeout(_));
                            if error.is_none() {
                                error = Some(scatter_error);
                            }
                            if timed_out {
                                break;
                            }
                        }
                    }
                }
                SplitBatchOutcome {
                    region_ids,
                    retry_keys: Vec::new(),
                    error,
                }
            }
            Err(error) => SplitBatchOutcome::error(error),
        }
    }

    async fn scatter_region(
        &self,
        region_id: u64,
        table_id: Option<i64>,
        retry: &mut Backoffer,
    ) -> Result<()> {
        loop {
            match self
                .inner
                .pd_client()
                .scatter_regions(vec![region_id], table_id.map(|id| id.to_string()))
                .await
            {
                Ok(_) => return Ok(()),
                Err(error) => {
                    retry
                        .backoff(BO_PD_RPC, error.to_string())
                        .await
                        .map_err(Error::from)?;
                }
            }
        }
    }

    pub async fn wait_scatter_region_finish(
        &self,
        region_id: u64,
        backoff_milliseconds: i64,
    ) -> Result<()> {
        let budget = if backoff_milliseconds <= 0 {
            120_000
        } else {
            backoff_milliseconds as u64
        };
        let deadline = tokio::time::Instant::now() + Duration::from_millis(budget);
        let mut retry = Backoff::equal_jitter_backoff(100, 2_000, u32::MAX);
        loop {
            if let Ok(response) = self.inner.pd_client().get_operator(region_id).await {
                match scatter_wait_completed(&response) {
                    Ok(true) => return Ok(()),
                    Ok(false) => {}
                    Err(error) => return Err(error),
                }
            }
            let delay = retry.next_delay_duration().unwrap_or_default();
            if tokio::time::Instant::now() + delay >= deadline {
                return Err(crate::error::new_pd_server_timeout(format!(
                    "wait scatter region {region_id} timeout"
                ))
                .into());
            }
            crate::go::transport::sleep(delay).await;
        }
    }

    pub async fn check_region_in_scattering(&self, region_id: u64) -> Result<bool> {
        let mut retry = Backoffer::new(Cancellation::background(), 20_000);
        loop {
            match self.inner.pd_client().get_operator(region_id).await {
                Ok(response) => {
                    return Ok(response.desc.as_slice() == b"scatter-region"
                        && response.status == crate::proto::pdpb::OperatorStatus::Running as i32)
                }
                Err(error) => {
                    if let Err(error) = retry
                        .backoff(BO_REGION_MISS, error.to_string())
                        .await
                        .map_err(Error::from)
                    {
                        // client-go returns `true` with the terminal retry error.
                        // Rust's `Result<bool>` cannot carry a value and error at
                        // once, so preserve the actionable terminal error.
                        return Err(error);
                    }
                }
            }
        }
    }

    pub async fn close(self) -> Result<()> {
        close_store_components(self.runtime, self.inner).await
    }
}

#[async_trait]
impl<PdC: PdClient> ConstructionOwner for crate::transaction::Client<PdC> {
    async fn close_after_construction_error(self) {
        let _ = self.close().await;
    }
}

#[async_trait]
impl<PdC: PdClient> ClosingComponent for Arc<StoreRuntime<PdC>> {
    async fn close_component(self) -> Result<()> {
        self.close().await;
        Ok(())
    }
}

#[async_trait]
impl<PdC: PdClient> ClosingComponent for crate::transaction::Client<PdC> {
    async fn close_component(self) -> Result<()> {
        self.close().await
    }
}

#[async_trait]
impl GcController for KvStore {
    async fn advance_transaction_safe_point(&self, target: u64) -> Result<u64> {
        Ok(self
            .inner
            .pd_client()
            .advance_transaction_safe_point_for_keyspace(NULL_KEYSPACE_ID, target)
            .await?
            .new_txn_safe_point)
    }

    async fn resolve_locks_for_gc(&self, safe_point: u64, concurrency: usize) -> Result<()> {
        self.inner
            .cleanup_locks_with_concurrency(
                Timestamp::from_version(safe_point),
                concurrency,
                GC_SCAN_LOCK_LIMIT,
            )
            .await
    }

    async fn advance_gc_safe_point(&self, target: u64) -> Result<u64> {
        self.inner.pd_client().update_safepoint_value(target).await
    }
}

impl<PdC: PdClient> Deref for KvStore<PdC> {
    type Target = crate::transaction::Client<PdC>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Native root storage contract used by reusable GC/range helpers.
#[async_trait]
pub trait Storage: Send + Sync {
    fn uuid(&self) -> &str;
    fn cluster_id(&self) -> u64;
    fn check_visibility(&self, start_timestamp: u64) -> Result<()>;
    async fn current_timestamp(&self) -> Result<Timestamp>;
}

#[async_trait]
impl<PdC: PdClient> Storage for KvStore<PdC> {
    fn uuid(&self) -> &str {
        self.uuid()
    }

    fn cluster_id(&self) -> u64 {
        self.cluster_id()
    }

    fn check_visibility(&self, start_timestamp: u64) -> Result<()> {
        self.check_visibility(start_timestamp)
    }

    async fn current_timestamp(&self) -> Result<Timestamp> {
        self.inner.current_timestamp().await
    }
}

/// Tokio-backed equivalent of client-go's idle-worker-recycling pool.
pub struct Spool {
    closed: AtomicBool,
}

impl Spool {
    pub fn new(_max_idle_workers: usize, _idle_recycle: Duration) -> Self {
        Self {
            closed: AtomicBool::new(false),
        }
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Submit a synchronous task. The source wrapper always reports success;
    /// closed pools simply decline further work.
    pub fn run(&self, task: crate::async_util::Task) -> Result<()> {
        self.spawn(task);
        Ok(())
    }
}

impl Pool for Spool {
    fn spawn(&self, task: crate::async_util::Task) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        // client-go's gp.Pool starts a new goroutine whenever no idle worker
        // can accept the task. Its size and duration tune only idle-worker
        // retention; neither limits active work nor delays execution. Tokio
        // owns worker reuse, so a detached task is the equivalent boundary.
        crate::go::spawn(async move { task() });
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Mutex as StdMutex;

    use super::*;
    use crate::proto::metapb;

    #[derive(Clone)]
    struct SafeTsMockClient {
        value: u64,
        requests: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Client for SafeTsMockClient {
        async fn dispatch(&self, _request: &dyn Request) -> Result<Box<dyn Any>> {
            self.requests.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(Box::new(kvrpcpb::StoreSafeTsResponse {
                safe_ts: self.value,
            }))
        }
    }

    struct MockResolvedTsProvider {
        global: u64,
        stores: HashMap<u64, u64>,
    }

    #[async_trait]
    impl ResolvedTsProvider for MockResolvedTsProvider {
        async fn min_resolved_ts(&self, store_ids: &[u64]) -> Result<(u64, HashMap<u64, u64>)> {
            if store_ids.is_empty() {
                Ok((self.global, HashMap::new()))
            } else {
                Ok((u64::MAX, self.stores.clone()))
            }
        }
    }

    struct SafeTsStoreFixture {
        store: Store,
        ordinary_requests: Arc<AtomicUsize>,
        safe_ts_requests: Arc<AtomicUsize>,
    }

    struct MockGcController {
        calls: StdMutex<Vec<String>>,
        transaction_safe_point: u64,
        gc_safe_point: u64,
        fail_resolution: bool,
    }

    struct MockConstructionOwner(Arc<AtomicBool>);

    #[async_trait]
    impl ConstructionOwner for MockConstructionOwner {
        async fn close_after_construction_error(self) {
            self.0.store(true, AtomicOrdering::Release);
        }
    }

    struct MockClosingComponent {
        name: &'static str,
        calls: Arc<StdMutex<Vec<&'static str>>>,
    }

    #[async_trait]
    impl ClosingComponent for MockClosingComponent {
        async fn close_component(self) -> Result<()> {
            self.calls.lock().unwrap().push(self.name);
            Ok(())
        }
    }

    #[async_trait]
    impl GcController for MockGcController {
        async fn advance_transaction_safe_point(&self, target: u64) -> Result<u64> {
            self.calls.lock().unwrap().push(format!("txn:{target}"));
            Ok(self.transaction_safe_point)
        }

        async fn resolve_locks_for_gc(&self, safe_point: u64, concurrency: usize) -> Result<()> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("resolve:{safe_point}:{concurrency}"));
            if self.fail_resolution {
                Err(Error::StringError("resolve failed".to_owned()))
            } else {
                Ok(())
            }
        }

        async fn advance_gc_safe_point(&self, target: u64) -> Result<u64> {
            self.calls.lock().unwrap().push(format!("gc:{target}"));
            Ok(self.gc_safe_point)
        }
    }

    fn safe_ts_store(
        id: u64,
        zone: &str,
        endpoint_type: crate::store::EndpointType,
        safe_ts: u64,
    ) -> SafeTsStoreFixture {
        let ordinary_requests = Arc::new(AtomicUsize::new(0));
        let safe_ts_requests = Arc::new(AtomicUsize::new(0));
        let address = format!("store-{id}");
        let peer_address = format!("store-{id}-peer");
        let mut labels = vec![metapb::StoreLabel {
            key: DC_LABEL_KEY.to_owned(),
            value: zone.to_owned(),
        }];
        if endpoint_type == crate::store::EndpointType::TiFlash {
            labels.push(metapb::StoreLabel {
                key: "engine".to_owned(),
                value: "tiflash".to_owned(),
            });
        }
        let metadata = metapb::Store {
            id,
            address: address.clone(),
            peer_address,
            labels,
            ..Default::default()
        };
        let ordinary = Arc::new(SafeTsMockClient {
            value: safe_ts.saturating_add(1_000),
            requests: ordinary_requests.clone(),
        });
        let safe_ts_client = Arc::new(SafeTsMockClient {
            value: safe_ts,
            requests: safe_ts_requests.clone(),
        });
        let mut store = Store::new(ordinary)
            .with_target(address)
            .with_metadata(&metadata);
        if endpoint_type == crate::store::EndpointType::TiFlash {
            store = store.with_safe_ts_client(safe_ts_client);
        } else {
            store.client = safe_ts_client.clone();
            store.safe_ts_client = safe_ts_client;
        }
        SafeTsStoreFixture {
            store,
            ordinary_requests,
            safe_ts_requests,
        }
    }

    async fn refresh_fixture(
        fixtures: &[SafeTsStoreFixture],
        provider: Option<MockResolvedTsProvider>,
    ) -> SafeTsState {
        let stores: Vec<_> = fixtures
            .iter()
            .map(|fixture| fixture.store.clone())
            .collect();
        let state = RwLock::new(SafeTsState::default());
        refresh_safe_ts_state(
            &state,
            &stores,
            provider.map(|provider| Arc::new(provider) as Arc<dyn ResolvedTsProvider>),
        )
        .await
        .unwrap();
        state.into_inner().unwrap()
    }

    #[tokio::test]
    async fn mock_safe_point_kv_close_prefix_and_parser_match_source() {
        let kv = MockSafePointKv::new();
        kv.put("/a/1", "11").await.unwrap();
        kv.put("/a/2", "12").await.unwrap();
        kv.put("/b/1", "21").await.unwrap();
        assert_eq!(kv.get("/a/1").await.unwrap(), "11");
        let values = kv.get_with_prefix("/a/").await.unwrap();
        assert_eq!(values.len(), 2);
        kv.close().await.unwrap();
        assert_eq!(kv.get("/a/1").await.unwrap(), "11");
        save_safe_point(&kv, 42).await.unwrap();
        assert_eq!(load_safe_point(&kv).await.unwrap(), 42);
    }

    #[tokio::test]
    async fn transaction_safe_point_loader_switches_only_on_unimplemented() {
        let compatible_mode = AtomicBool::new(false);
        let fallback_calls = AtomicUsize::new(0);
        let value = load_txn_safe_point_compatibly(
            &compatible_mode,
            || async { Ok(42) },
            || async {
                fallback_calls.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(7)
            },
        )
        .await
        .unwrap();
        assert_eq!(value, 42);
        assert_eq!(fallback_calls.load(AtomicOrdering::SeqCst), 0);
        assert!(!compatible_mode.load(AtomicOrdering::Acquire));

        let value = load_txn_safe_point_compatibly(
            &compatible_mode,
            || async { Err(Error::GrpcAPI(tonic::Status::unimplemented("old PD"))) },
            || async {
                fallback_calls.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(7)
            },
        )
        .await
        .unwrap();
        assert_eq!(value, 7);
        assert!(compatible_mode.load(AtomicOrdering::Acquire));

        let value = load_txn_safe_point_compatibly(
            &compatible_mode,
            || async { panic!("sticky compatible mode must skip PD") },
            || async {
                fallback_calls.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(8)
            },
        )
        .await
        .unwrap();
        assert_eq!(value, 8);
        assert_eq!(fallback_calls.load(AtomicOrdering::SeqCst), 2);

        let modern_mode = AtomicBool::new(false);
        let result = load_txn_safe_point_compatibly(
            &modern_mode,
            || async { Err(Error::StringError("PD unavailable".to_owned())) },
            || async { panic!("ordinary PD errors must not enter compatibility mode") },
        )
        .await;
        assert!(result.is_err());
        assert!(!modern_mode.load(AtomicOrdering::Acquire));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_integration_tests_gc_test_TestLoadTxnSafePointFallback() {
        async fn load(
            index: usize,
            compatible_modes: &[AtomicBool; 3],
            pd_calls: &[AtomicUsize; 3],
            unified_safe_point: &AtomicU64,
            keyspace_safe_point: &AtomicU64,
        ) -> Result<u64> {
            load_txn_safe_point_compatibly(
                &compatible_modes[index],
                || {
                    pd_calls[index].fetch_add(1, AtomicOrdering::SeqCst);
                    async { Err(Error::GrpcAPI(tonic::Status::unimplemented("old PD"))) }
                },
                || {
                    let value = if index < 2 {
                        unified_safe_point.load(AtomicOrdering::SeqCst)
                    } else {
                        keyspace_safe_point.load(AtomicOrdering::SeqCst)
                    };
                    async move { Ok(value) }
                },
            )
            .await
        }

        let compatible_modes = [
            AtomicBool::new(false),
            AtomicBool::new(false),
            AtomicBool::new(false),
        ];
        let pd_calls = [
            AtomicUsize::new(0),
            AtomicUsize::new(0),
            AtomicUsize::new(0),
        ];
        let unified_safe_point = AtomicU64::new(10);
        let keyspace_safe_point = AtomicU64::new(0);

        unified_safe_point.store(11, AtomicOrdering::SeqCst);
        for _ in 0..2 {
            assert_eq!(
                load(
                    0,
                    &compatible_modes,
                    &pd_calls,
                    &unified_safe_point,
                    &keyspace_safe_point,
                )
                .await
                .unwrap(),
                11
            );
            assert_eq!(
                load(
                    1,
                    &compatible_modes,
                    &pd_calls,
                    &unified_safe_point,
                    &keyspace_safe_point,
                )
                .await
                .unwrap(),
                11
            );
            assert!(
                load(
                    2,
                    &compatible_modes,
                    &pd_calls,
                    &unified_safe_point,
                    &keyspace_safe_point,
                )
                .await
                .unwrap()
                    < 11
            );
        }

        keyspace_safe_point.store(12, AtomicOrdering::SeqCst);
        for _ in 0..2 {
            assert_eq!(
                load(
                    2,
                    &compatible_modes,
                    &pd_calls,
                    &unified_safe_point,
                    &keyspace_safe_point,
                )
                .await
                .unwrap(),
                12
            );
            for index in 0..2 {
                assert!(
                    load(
                        index,
                        &compatible_modes,
                        &pd_calls,
                        &unified_safe_point,
                        &keyspace_safe_point,
                    )
                    .await
                    .unwrap()
                        < 12
                );
            }
        }

        assert_eq!(
            pd_calls.map(|calls| calls.load(AtomicOrdering::SeqCst)),
            [1, 1, 1]
        );
        assert!(compatible_modes
            .iter()
            .all(|mode| mode.load(AtomicOrdering::Acquire)));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_integration_tests_gc_test_TestCompatibleTxnSafePointLoaderValueParsing() {
        let kv = MockSafePointKv::new();
        for (value, expected) in [
            ("", Some(0)),
            ("1", Some(1)),
            ("abcde", None),
            ("459579321342754819", Some(459_579_321_342_754_819)),
            ("459579321342754819abcdefg", None),
            ("18446744073709551615", Some(u64::MAX)),
            ("18446744073709551616", None),
        ] {
            kv.put(GC_SAVED_SAFE_POINT, value).await.unwrap();
            let result = load_safe_point(&kv).await;
            match expected {
                Some(expected) => assert_eq!(result.unwrap(), expected, "value {value:?}"),
                None => assert!(result.is_err(), "value {value:?} must be rejected"),
            }
        }
    }

    #[tokio::test]
    async fn gc_uses_actual_transaction_safe_point_and_source_call_order() {
        let controller = MockGcController {
            calls: StdMutex::new(Vec::new()),
            transaction_safe_point: 80,
            gc_safe_point: 79,
            fail_resolution: false,
        };
        assert_eq!(run_gc_controller(&controller, 100, 3).await.unwrap(), 79);
        assert_eq!(
            *controller.calls.lock().unwrap(),
            ["txn:100", "resolve:80:3", "gc:80"]
        );
    }

    #[tokio::test]
    async fn gc_does_not_advance_gc_safe_point_after_resolution_failure() {
        let controller = MockGcController {
            calls: StdMutex::new(Vec::new()),
            transaction_safe_point: 120,
            gc_safe_point: 0,
            fail_resolution: true,
        };
        assert!(run_gc_controller(&controller, 100, 8).await.is_err());
        assert_eq!(
            *controller.calls.lock().unwrap(),
            ["txn:100", "resolve:100:8"]
        );
        let empty = MockGcController {
            calls: StdMutex::new(Vec::new()),
            transaction_safe_point: 100,
            gc_safe_point: 100,
            fail_resolution: false,
        };
        assert!(run_gc_controller(&empty, 100, 0).await.is_err());
        assert!(empty.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestErrorHalfwayInNewKVStore() {
        let closed = Arc::new(AtomicBool::new(false));
        let result = finish_store_construction(
            MockConstructionOwner(closed.clone()),
            Err::<(), _>(Error::StringError(
                "injected constructor failure".to_owned(),
            )),
        )
        .await;
        assert!(result.is_err());
        assert!(closed.load(AtomicOrdering::Acquire));
    }

    #[tokio::test]
    async fn close_stops_runtime_workers_before_the_transport_owner() {
        let calls = Arc::new(StdMutex::new(Vec::new()));
        close_store_components(
            MockClosingComponent {
                name: "runtime",
                calls: calls.clone(),
            },
            MockClosingComponent {
                name: "client",
                calls: calls.clone(),
            },
        )
        .await
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), ["runtime", "client"]);
    }

    #[tokio::test]
    async fn spool_runs_submitted_work_and_declines_work_after_close() {
        let pool = Spool::new(1, Duration::ZERO);
        let completed = Arc::new(AtomicUsize::new(0));
        let task_completed = completed.clone();
        pool.run(Box::new(move || {
            task_completed.fetch_add(1, AtomicOrdering::Release);
        }))
        .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while completed.load(AtomicOrdering::Acquire) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        pool.close();
        let task_completed = completed.clone();
        pool.run(Box::new(move || {
            task_completed.fetch_add(1, AtomicOrdering::Release);
        }))
        .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(completed.load(AtomicOrdering::Acquire), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn source_uncovered_spool_idle_recycle_does_not_delay_or_limit_active_work() {
        let pool = Spool::new(1, Duration::from_secs(60));
        let release = Arc::new((StdMutex::new(false), std::sync::Condvar::new()));
        let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
        let completed = Arc::new(AtomicUsize::new(0));

        for _ in 0..2 {
            let task_release = Arc::clone(&release);
            let task_started = started_tx.clone();
            let task_completed = Arc::clone(&completed);
            pool.run(Box::new(move || {
                task_started.send(()).unwrap();
                let (lock, condition) = &*task_release;
                let mut released = lock.lock().unwrap();
                while !*released {
                    released = condition.wait(released).unwrap();
                }
                task_completed.fetch_add(1, AtomicOrdering::Release);
            }))
            .unwrap();
        }

        let both_started = tokio::time::timeout(Duration::from_secs(2), async {
            started_rx.recv().await.unwrap();
            started_rx.recv().await.unwrap();
        })
        .await;
        let (lock, condition) = &*release;
        *lock.lock().unwrap() = true;
        condition.notify_all();
        both_started.expect("both tasks must start immediately and concurrently");
        tokio::time::timeout(Duration::from_secs(2), async {
            while completed.load(AtomicOrdering::Acquire) != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both tasks must complete without an idle-recycle delay");
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_tikv_kv_test_TestSplitRegionsPreservesLegacyKeyErrorBehavior() {
        let response = kvrpcpb::SplitRegionResponse {
            errors: vec![kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: b"k".to_vec(),
                    lock_version: 1,
                    lock_ttl: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(matches!(
            classify_split_response(response, SplitRegionMode::Legacy).unwrap(),
            SplitResponseAction::Complete(region_ids) if region_ids.is_empty()
        ));
    }

    #[test]
    fn source_uncovered_internal_kvrpc_split_region_consumer_keeps_2049_boundary() {
        let keys = (0_u32..2_050)
            .map(|index| index.to_be_bytes().to_vec())
            .collect::<Vec<_>>();
        let batches = split_region_key_batches(keys);
        assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [2_049, 1]);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestSplitTxnFileRegionsResolvesLockAndRetries() {
        let batch = vec![b"k".to_vec()];
        let response = kvrpcpb::SplitRegionResponse {
            errors: vec![kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: b"k".to_vec(),
                    primary_lock: b"k".to_vec(),
                    lock_version: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let SplitResponseAction::ResolveLocks(locks) =
            classify_split_response(response, SplitRegionMode::ResolveLocks).unwrap()
        else {
            panic!("transaction-file splitting must resolve the returned lock");
        };
        assert_eq!(locks.len(), 1);
        assert_eq!(locks[0].key, b"k");

        let mut retry = Backoffer::new(Cancellation::default(), 1_000);
        let outcome = retry_split_after_lock_resolution(
            crate::transaction::ResolveLocksResult {
                live_locks: Vec::new(),
                ms_before_expired: 0,
                ..Default::default()
            },
            locks.len(),
            batch.clone(),
            &mut retry,
        )
        .await;
        assert!(outcome.error.is_none());
        assert!(outcome.region_ids.is_empty());
        assert_eq!(outcome.retry_keys, batch);

        let completed = classify_split_response(
            kvrpcpb::SplitRegionResponse {
                regions: vec![
                    metapb::Region {
                        id: 1,
                        ..Default::default()
                    },
                    metapb::Region {
                        id: 2,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            SplitRegionMode::ResolveLocks,
        )
        .unwrap();
        assert!(matches!(
            completed,
            SplitResponseAction::Complete(region_ids) if region_ids == [1]
        ));
    }

    #[tokio::test]
    async fn source_split_lock_wait_uses_parent_retry_cancellation() {
        let cancellation = Cancellation::default();
        cancellation.cancel();
        let mut retry = Backoffer::new(cancellation, 20_000);
        let batch = vec![b"k".to_vec()];
        let outcome = retry_split_after_lock_resolution(
            crate::transaction::ResolveLocksResult {
                live_locks: vec![kvrpcpb::LockInfo {
                    key: b"k".to_vec(),
                    ..Default::default()
                }],
                ms_before_expired: 10,
                ..Default::default()
            },
            1,
            batch,
            &mut retry,
        )
        .await;

        assert!(outcome.error.is_some());
        assert!(outcome.retry_keys.is_empty());
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_tikv_kv_test_TestSplitTxnFileRegionsSplitsWithoutScattering() {
        assert!(!std::hint::black_box(TXN_FILE_SPLIT_OPTIONS).scatter);
        assert_eq!(TXN_FILE_SPLIT_OPTIONS.mode, SplitRegionMode::ResolveLocks);
        let action = classify_split_response(
            kvrpcpb::SplitRegionResponse {
                regions: vec![
                    metapb::Region {
                        id: 10,
                        ..Default::default()
                    },
                    metapb::Region {
                        id: 11,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            TXN_FILE_SPLIT_OPTIONS.mode,
        )
        .unwrap();
        assert!(matches!(
            action,
            SplitResponseAction::Complete(region_ids) if region_ids == [10]
        ));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_tikv_kv_test_TestHandleSplitRegionKeyErrorsExpandsSharedLockHolders() {
        let response = kvrpcpb::SplitRegionResponse {
            errors: vec![kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: b"wrapper".to_vec(),
                    lock_type: kvrpcpb::Op::SharedLock as i32,
                    shared_lock_infos: vec![
                        kvrpcpb::LockInfo {
                            key: b"k".to_vec(),
                            lock_version: 1,
                            lock_type: kvrpcpb::Op::PessimisticLock as i32,
                            ..Default::default()
                        },
                        kvrpcpb::LockInfo {
                            key: b"k".to_vec(),
                            lock_version: 1,
                            lock_type: kvrpcpb::Op::Lock as i32,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let SplitResponseAction::ResolveLocks(locks) =
            classify_split_response(response, SplitRegionMode::ResolveLocks).unwrap()
        else {
            panic!("shared holders must be resolved");
        };
        assert_eq!(locks.len(), 2);
        assert_eq!(locks[0].lock_type, kvrpcpb::Op::PessimisticLock as i32);
        assert_eq!(locks[1].lock_type, kvrpcpb::Op::Lock as i32);
    }

    #[test]
    fn split_response_retries_region_errors_and_keeps_only_new_left_regions() {
        assert!(matches!(
            classify_split_response(
                kvrpcpb::SplitRegionResponse {
                    region_error: Some(Default::default()),
                    ..Default::default()
                },
                SplitRegionMode::Legacy,
            )
            .unwrap(),
            SplitResponseAction::RetryRegion
        ));
        let action = classify_split_response(
            kvrpcpb::SplitRegionResponse {
                regions: vec![
                    metapb::Region {
                        id: 11,
                        ..Default::default()
                    },
                    metapb::Region {
                        id: 12,
                        ..Default::default()
                    },
                    metapb::Region {
                        id: 13,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            SplitRegionMode::Legacy,
        )
        .unwrap();
        assert!(matches!(
            action,
            SplitResponseAction::Complete(region_ids) if region_ids == [11, 12]
        ));
    }

    #[test]
    fn source_wait_scatter_region_finish_returns_running_header_error() {
        let response = crate::proto::pdpb::GetOperatorResponse {
            header: Some(crate::proto::pdpb::ResponseHeader {
                error: Some(crate::proto::pdpb::Error {
                    r#type: crate::proto::pdpb::ErrorType::Unknown as i32,
                    message: "operator failed".to_owned(),
                }),
                ..Default::default()
            }),
            desc: b"scatter-region".to_vec(),
            status: crate::proto::pdpb::OperatorStatus::Running as i32,
            ..Default::default()
        };

        let error = scatter_wait_completed(&response).unwrap_err();
        assert!(error.to_string().contains("operator failed"));
    }

    #[test]
    fn visibility_rejects_stale_cache_and_old_transactions() {
        let now = Instant::now();
        let cache = TxnSafePointCache::new(100, now);
        assert!(cache.check_visibility_at(100, now).is_ok());
        assert!(matches!(
            cache.check_visibility_at(99, now),
            Err(Error::TransactionAbortedByGc(_))
        ));
        let stale = now + GC_STATE_CACHE_INTERVAL;
        assert!(matches!(
            cache.check_visibility_at(100, stale),
            Err(Error::PdServerTimeout(_))
        ));
    }

    /// An update is read back whole: its instant (also one before the
    /// cache was made) and its safe point together, never a mix of two
    /// updates, while another thread updates.
    #[test]
    fn safe_point_updates_are_read_whole() {
        let now = Instant::now() + Duration::from_secs(3600);
        let cache = TxnSafePointCache::new(100, now);
        let earlier = now - Duration::from_secs(5);
        cache.update(200, earlier);
        assert_eq!(cache.read(), (200, earlier));
        assert!(cache.check_visibility_at(200, now).is_ok());
        assert!(matches!(
            cache.check_visibility_at(200, earlier + GC_STATE_CACHE_INTERVAL),
            Err(Error::PdServerTimeout(_))
        ));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for k in 0..20_000u64 {
                    cache.update(k, now + Duration::from_nanos(k));
                }
            });
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..20_000 {
                        let (safe_point, updated) = cache.read();
                        if updated >= now {
                            assert_eq!(updated - now, Duration::from_nanos(safe_point));
                        }
                    }
                });
            }
        });
    }

    #[test]
    fn min_safe_ts_ignores_zero_but_not_missing_stores() {
        let mut state = SafeTsState::default();
        state.set_store(1, 100);
        state.set_store(2, 0);
        state.update_scope_from_stores("mixed", &[1, 2]);
        assert_eq!(state.scopes["mixed"], 100);
        state.update_scope_from_stores("missing", &[1, 3]);
        assert_eq!(state.scopes["missing"], 0);
        state.update_scope_from_stores("zeros", &[2]);
        assert_eq!(state.scopes["zeros"], 0);
        state.set_store(1, u64::MAX);
        assert_eq!(state.stores[&1], 100);
        state.set_scope("drop", 100);
        state.set_scope("drop", 0);
        assert_eq!(state.scopes["drop"], 0, "store-derived scope can fall");
        state.set_scope_monotonic("pd", 100);
        state.set_scope_monotonic("pd", 90);
        assert_eq!(state.scopes["pd"], 100, "PD global scope is monotonic");
    }

    #[test]
    fn source_test_probe_set_safe_ts_overwrites_lower_value() {
        let mut state = SafeTsState::default();
        state.set_store(1, 100);
        state.set_store(1, 90);
        assert_eq!(state.stores[&1], 90);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestMinSafeTsFromStores() {
        let tikv = safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 100);
        let tiflash = safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 80);
        let fixtures = [tikv, tiflash];
        let state = refresh_fixture(&fixtures, None).await;
        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 80);
        assert_eq!(state.scopes["z1"], 100);
        assert_eq!(state.scopes["z2"], 80);
        assert_eq!(state.stores[&1], 100);
        assert_eq!(state.stores[&2], 80);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(fixtures[1].safe_ts_requests.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(
            fixtures[1].ordinary_requests.load(AtomicOrdering::SeqCst),
            0
        );
    }

    #[tokio::test]
    async fn source_safe_ts_updater_still_skips_regression() {
        let fixtures = [safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 90)];
        let state = RwLock::new(SafeTsState::default());
        state.write().unwrap().set_store(1, 100);

        refresh_safe_ts_state(&state, &[fixtures[0].store.clone()], None)
            .await
            .unwrap();

        assert_eq!(state.read().unwrap().stores[&1], 100);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestMinSafeTsFromStoresWithAllZeros() {
        let fixtures = [
            safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 0),
            safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 0),
        ];
        let _first_state = refresh_fixture(&fixtures, None).await;
        let state = refresh_fixture(&fixtures, None).await;
        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 0);
        assert_eq!(
            fixtures
                .iter()
                .map(|fixture| fixture.safe_ts_requests.load(AtomicOrdering::SeqCst))
                .sum::<usize>(),
            4
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestMinSafeTsFromStoresWithSomeZeros() {
        let fixtures = [
            safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 100),
            safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 0),
        ];
        let _first_state = refresh_fixture(&fixtures, None).await;
        let state = refresh_fixture(&fixtures, None).await;
        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 100);
        assert_eq!(
            fixtures
                .iter()
                .map(|fixture| fixture.safe_ts_requests.load(AtomicOrdering::SeqCst))
                .sum::<usize>(),
            4
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestMinSafeTsFromPD() {
        let fixtures = [
            safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 100),
            safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 80),
        ];
        let state = refresh_fixture(
            &fixtures,
            Some(MockResolvedTsProvider {
                global: 90,
                stores: HashMap::new(),
            }),
        )
        .await;
        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 90);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(fixtures[1].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
    }

    #[tokio::test]
    async fn source_uncovered_local_txn_scope_skips_pd_global_safe_ts_shortcut() {
        let fixtures = [
            safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 100),
            safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 80),
        ];
        let stores = fixtures
            .iter()
            .map(|fixture| fixture.store.clone())
            .collect::<Vec<_>>();
        let state = RwLock::new(SafeTsState::default());
        refresh_safe_ts_state_for_scope(
            &state,
            &stores,
            Some(Arc::new(MockResolvedTsProvider {
                global: 90,
                stores: HashMap::from([(1, 101), (2, 102)]),
            }) as Arc<dyn ResolvedTsProvider>),
            "z1",
        )
        .await
        .unwrap();
        let state = state.into_inner().unwrap();

        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 101);
        assert_eq!(state.scopes["z1"], 101);
        assert_eq!(state.scopes["z2"], 102);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(fixtures[1].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_integration_tests_pd_api_test_TestGetStoresMinResolvedTS() {
        let fixtures = [safe_ts_store(
            1,
            "testDC",
            crate::store::EndpointType::TiKv,
            150,
        )];

        let state = refresh_fixture(
            &fixtures,
            Some(MockResolvedTsProvider {
                global: 100,
                stores: HashMap::new(),
            }),
        )
        .await;

        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 100);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_integration_tests_pd_api_test_TestDCLabelClusterMinResolvedTS() {
        let fixtures = [safe_ts_store(
            1,
            "testDC",
            crate::store::EndpointType::TiKv,
            150,
        )];
        let stores = [fixtures[0].store.clone()];
        let state = RwLock::new(SafeTsState::default());

        refresh_safe_ts_state(
            &state,
            &stores,
            Some(Arc::new(MockResolvedTsProvider {
                global: 100,
                stores: HashMap::new(),
            })),
        )
        .await
        .unwrap();
        assert_eq!(state.read().unwrap().scopes[oracle::GLOBAL_TXN_SCOPE], 100);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);

        refresh_safe_ts_state(
            &state,
            &stores,
            Some(Arc::new(MockResolvedTsProvider {
                global: 0,
                stores: HashMap::new(),
            })),
        )
        .await
        .unwrap();
        assert_eq!(state.read().unwrap().scopes["testDC"], 150);
        assert!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst) >= 1);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_integration_tests_pd_api_test_TestInitClusterMinResolvedTSZero() {
        let state = RwLock::new(SafeTsState::default());
        let zero_fixture = safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 0);
        refresh_safe_ts_state(
            &state,
            &[zero_fixture.store],
            Some(Arc::new(MockResolvedTsProvider {
                global: 0,
                stores: HashMap::new(),
            })),
        )
        .await
        .unwrap();
        assert_eq!(state.read().unwrap().scopes[oracle::GLOBAL_TXN_SCOPE], 0);

        let pd_fixture = safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 150);
        refresh_safe_ts_state(
            &state,
            &[pd_fixture.store],
            Some(Arc::new(MockResolvedTsProvider {
                global: 100,
                stores: HashMap::new(),
            })),
        )
        .await
        .unwrap();
        assert_eq!(state.read().unwrap().scopes[oracle::GLOBAL_TXN_SCOPE], 100);
        assert_eq!(pd_fixture.safe_ts_requests.load(AtomicOrdering::SeqCst), 0);

        let fallback_fixture = safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 150);
        refresh_safe_ts_state(
            &state,
            &[fallback_fixture.store],
            Some(Arc::new(MockResolvedTsProvider {
                global: 0,
                stores: HashMap::new(),
            })),
        )
        .await
        .unwrap();
        assert_eq!(state.read().unwrap().scopes[oracle::GLOBAL_TXN_SCOPE], 150);
        assert!(
            fallback_fixture
                .safe_ts_requests
                .load(AtomicOrdering::SeqCst)
                >= 1
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestMinSafeTsFromPDByStores() {
        let fixtures = [
            safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 100),
            safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 80),
        ];
        let state = refresh_fixture(
            &fixtures,
            Some(MockResolvedTsProvider {
                global: u64::MAX,
                stores: HashMap::from([(1, 101), (2, 102)]),
            }),
        )
        .await;
        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 101);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(fixtures[1].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestMinSafeTsFromMixed1() {
        let fixtures = [
            safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 100),
            safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 80),
        ];
        let state = refresh_fixture(
            &fixtures,
            Some(MockResolvedTsProvider {
                global: u64::MAX,
                stores: HashMap::from([(1, 10), (2, 0)]),
            }),
        )
        .await;
        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 10);
        assert_eq!(state.scopes["z1"], 10);
        assert_eq!(state.scopes["z2"], 80);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(fixtures[1].safe_ts_requests.load(AtomicOrdering::SeqCst), 1);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestMinSafeTsFromMixed2() {
        let fixtures = [
            safe_ts_store(1, "z1", crate::store::EndpointType::TiKv, 100),
            safe_ts_store(2, "z2", crate::store::EndpointType::TiFlash, 80),
        ];
        let state = refresh_fixture(
            &fixtures,
            Some(MockResolvedTsProvider {
                global: u64::MAX,
                stores: HashMap::from([(1, u64::MAX), (2, 10)]),
            }),
        )
        .await;
        assert_eq!(state.scopes[oracle::GLOBAL_TXN_SCOPE], 10);
        assert_eq!(state.scopes["z1"], 100);
        assert_eq!(state.scopes["z2"], 10);
        assert_eq!(fixtures[0].safe_ts_requests.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(fixtures[1].safe_ts_requests.load(AtomicOrdering::SeqCst), 0);
    }

    #[test]
    fn compatible_keyspace_path_and_prefix_end_are_exact() {
        assert_eq!(prefix_end(b"abc"), b"abd");
        assert_eq!(prefix_end(&[0xff]), vec![0]);
        assert_eq!(UNIFIED_TXN_SAFE_POINT_PATH, GC_SAVED_SAFE_POINT);
        assert_eq!(
            compatible_safe_point_path(None),
            UNIFIED_TXN_SAFE_POINT_PATH
        );
        let unified = keyspacepb::KeyspaceMeta {
            keyspace: Some(keyspacepb::keyspace_meta::Keyspace::Id(7)),
            ..Default::default()
        };
        assert_eq!(
            compatible_safe_point_path(Some(&unified)),
            UNIFIED_TXN_SAFE_POINT_PATH
        );
        let mut keyspace_level = unified;
        keyspace_level
            .config
            .insert("gc_management_type".to_owned(), "keyspace_level".to_owned());
        assert_eq!(
            compatible_safe_point_path(Some(&keyspace_level)),
            "/keyspaces/tidb/7/tidb/store/gcworker/saved_safe_point"
        );
    }

    #[test]
    fn source_uncovered_compatible_safe_point_path_accepts_legacy_v2_metadata() {
        let legacy = keyspacepb::KeyspaceMeta {
            keyspace: Some(keyspacepb::keyspace_meta::Keyspace::Id(9)),
            config: HashMap::from([("safe_point_version".to_owned(), "v2".to_owned())]),
            ..Default::default()
        };
        assert_eq!(
            compatible_safe_point_path(Some(&legacy)),
            "/keyspaces/tidb/9/tidb/store/gcworker/saved_safe_point"
        );

        let explicit_unified = keyspacepb::KeyspaceMeta {
            config: HashMap::from([
                ("safe_point_version".to_owned(), "v2".to_owned()),
                ("gc_management_type".to_owned(), "unified".to_owned()),
            ]),
            ..legacy
        };
        assert_eq!(
            compatible_safe_point_path(Some(&explicit_unified)),
            UNIFIED_TXN_SAFE_POINT_PATH
        );
    }

    #[test]
    fn pipelined_option_helpers_match_root_source_defaults() {
        assert_eq!(
            default_pipelined_txn_options(),
            PipelinedTxnOptions {
                enable: true,
                flush_concurrency: 128,
                resolve_lock_concurrency: 8,
                write_throttle_ratio: 0.0,
            }
        );
        assert_eq!(
            pipelined_txn_options(17, 5, 0.25),
            PipelinedTxnOptions {
                enable: true,
                flush_concurrency: 17,
                resolve_lock_concurrency: 5,
                write_throttle_ratio: 0.25,
            }
        );
    }

    /// client-go's coprocessor resolves a lock it meets with
    /// `store.GetLockResolver().ResolveLocksWithOpts`: an abandoned lock past
    /// its TTL is rolled back, and the read then sees no value.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_stores_lock_resolver_rolls_back_an_expired_lock() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        let (store_id, _, _) = crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let store = KvStore::new_with_pd_client(
            Arc::new(pd),
            Arc::new(MockSafePointKv::new()),
            Config::default(),
        )
        .await
        .unwrap();
        let region = store
            .pd_client()
            .region_for_key(&Key::from(b"k".to_vec()))
            .await
            .unwrap();
        let context = kvrpcpb::Context {
            region_id: region.region.id,
            region_epoch: region.region.region_epoch.clone(),
            peer: region.leader.clone(),
            ..Default::default()
        };
        let start_ts = store.current_timestamp().await.unwrap().version();
        let mut prewrite = kvrpcpb::PrewriteRequest {
            context: Some(context.clone()),
            mutations: vec![kvrpcpb::Mutation {
                op: kvrpcpb::Op::Put as i32,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                ..Default::default()
            }],
            primary_lock: b"k".to_vec(),
            start_version: start_ts,
            lock_ttl: 1,
            ..Default::default()
        };
        store
            .send_request(
                &format!("store{store_id}"),
                &mut prewrite,
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        let caller_start_ts = store.current_timestamp().await.unwrap().version();
        let owner = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
            crate::async_util::Cancellation::default(),
            5_000,
        )));
        let result = store
            .resolve_locks_with_opts(
                &context,
                owner,
                crate::txnkv::txnlock::ResolveLocksOptions {
                    caller_start_ts,
                    locks: vec![kvrpcpb::LockInfo {
                        key: b"k".to_vec(),
                        primary_lock: b"k".to_vec(),
                        lock_version: start_ts,
                        lock_ttl: 1,
                        ..Default::default()
                    }],
                    for_read: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.ttl, 0);
        let mut reader = store.begin_optimistic().await.unwrap();
        assert_eq!(reader.get(b"k".to_vec()).await.unwrap(), None);
        reader.rollback().await.unwrap();
    }

    /// client-go `KVStore.SendReq`: a request addressed to a region by its
    /// version reaches that region; once the region splits, the old version
    /// is no longer the cache's, and the caller gets the pseudo epoch mismatch
    /// to locate again (`doGCForRegion` over a split region).
    #[tokio::test]
    async fn send_req_addresses_a_region_by_its_version() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let store = KvStore::new_with_pd_client(
            Arc::new(pd),
            Arc::new(MockSafePointKv::new()),
            Config::default(),
        )
        .await
        .unwrap();
        let backoffer = || {
            Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                crate::async_util::Cancellation::default(),
                1_000,
            )))
        };
        let gc = || kvrpcpb::GcRequest {
            safe_point: 1,
            ..Default::default()
        };

        let region = store
            .pd_client()
            .region_for_key(&Key::from(b"k".to_vec()))
            .await
            .unwrap()
            .ver_id();
        let (response, address) = store
            .send_req_ctx(backoffer(), gc(), &region, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(response.region_error.is_none() && response.error.is_none());
        // client-go `rpcCtx.Addr`: the store that answered.
        assert_eq!(address.as_deref(), Some("store1"));

        let stale = crate::region::RegionVerId {
            ver: region.ver + 1,
            ..region
        };
        let error = store
            .send_req(backoffer(), gc(), &stale, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::RegionError(e) if e.epoch_not_match.is_some()),
            "{error:?}"
        );
    }

    /// client-go checks the store's txn safe point after a snapshot read
    /// returns (`KVSnapshot.Get`: `s.get(...)`, then `s.store.CheckVisibility`),
    /// so a read below the safe point is sent and then aborted by GC.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_transaction_checks_visibility_after_its_read() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let store = KvStore::new_with_pd_client(
            Arc::new(pd),
            Arc::new(MockSafePointKv::new()),
            Config::default(),
        )
        .await
        .unwrap();

        let mut transaction = store.begin_optimistic().await.unwrap();
        let stats = Arc::new(crate::SnapshotRuntimeStats::new());
        transaction.set_snapshot_runtime_stats(Some(stats.clone()));
        store.update_txn_safe_point_cache(
            transaction.start_timestamp().version() + 1,
            Instant::now(),
        );

        let error = transaction.get(b"k".to_vec()).await.unwrap_err();
        assert!(
            matches!(error, Error::TransactionAbortedByGc(_)),
            "{error:?}"
        );
        assert_eq!(stats.rpc_count(crate::SnapshotRpcCommand::Get), 1);
        transaction.rollback().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_over_any_pd_client_runs_transactions_and_store_requests() {
        // client-go `NewTestTiKVStore` builds a KVStore over a mock PD client,
        // a mock TiKV client and a mock safe-point KV; this is the same store
        // over client-rust's mocktikv.
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        let (store_id, _, _) = crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let store = KvStore::new_with_pd_client(
            Arc::new(pd),
            Arc::new(MockSafePointKv::new()),
            Config::default(),
        )
        .await
        .unwrap();

        let mut writer = store.begin_optimistic().await.unwrap();
        writer.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        writer.commit().await.unwrap();

        // A request sent to the store's address outside region routing, as
        // the GC worker sends store-level commands.
        let region = store
            .pd_client()
            .region_for_key(&Key::from(b"k".to_vec()))
            .await
            .unwrap();
        let mut request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                region_id: region.region.id,
                region_epoch: region.region.region_epoch.clone(),
                peer: region.leader.clone(),
                ..Default::default()
            }),
            key: b"k".to_vec(),
            version: store.current_timestamp().await.unwrap().version(),
            ..Default::default()
        };
        let response = store
            .send_request(
                &format!("store{store_id}"),
                &mut request,
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        let response = response.downcast::<kvrpcpb::GetResponse>().unwrap();
        assert_eq!(response.value, b"v".to_vec());
        assert!(!response.not_found);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn a_store_request_goes_through_resource_control_and_charges_the_context_ru() {
        // client-go `interceptedClient.SendRequest`: a request sent outside
        // region routing still waits on the resource group, carries the
        // penalty and priority, and charges the ctx's RUDetails.
        struct RecordingController {
            groups: Arc<StdMutex<Vec<String>>>,
        }
        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for RecordingController {
            async fn on_request_wait(
                &self,
                resource_group_name: &str,
                _request: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                self.groups
                    .lock()
                    .unwrap()
                    .push(resource_group_name.to_owned());
                Ok(crate::resource_control::RequestWaitResult {
                    consumption: crate::proto::resource_manager::Consumption {
                        r_r_u: 2.0,
                        ..Default::default()
                    },
                    wait_duration: Duration::from_millis(7),
                    priority: 9,
                    ..Default::default()
                })
            }

            fn on_response_wait(
                &self,
                _resource_group_name: &str,
                _request: crate::resource_control::RequestInfo,
                _response: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                Ok(crate::resource_control::ResponseWaitResult {
                    consumption: crate::proto::resource_manager::Consumption {
                        r_r_u: 3.0,
                        ..Default::default()
                    },
                    wait_duration: Duration::ZERO,
                })
            }
        }

        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        let (store_id, _, _) = crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let store = KvStore::new_with_pd_client(
            Arc::new(pd),
            Arc::new(MockSafePointKv::new()),
            Config::default(),
        )
        .await
        .unwrap();
        let region = store
            .pd_client()
            .region_for_key(&Key::from(b"k".to_vec()))
            .await
            .unwrap();
        let mut request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                region_id: region.region.id,
                region_epoch: region.region.region_epoch.clone(),
                peer: region.leader.clone(),
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "rg1".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            key: b"k".to_vec(),
            version: store.current_timestamp().await.unwrap().version(),
            ..Default::default()
        };

        let groups = Arc::new(StdMutex::new(Vec::new()));
        crate::set_resource_control_interceptor(Arc::new(RecordingController {
            groups: Arc::clone(&groups),
        }));
        crate::enable_resource_control();
        let ru_details = Arc::new(crate::RuDetails::new());
        let context = crate::util::context_with_ru_details(
            &crate::trace::current_trace_context(),
            Arc::clone(&ru_details),
        );
        let result = crate::trace::with_trace_context(
            context,
            store.send_request(
                &format!("store{store_id}"),
                &mut request,
                Duration::from_secs(5),
            ),
        )
        .await;
        crate::disable_resource_control();
        crate::unset_resource_control_interceptor();

        result.unwrap();
        assert_eq!(*groups.lock().unwrap(), vec!["rg1".to_owned()]);
        let control = request
            .context
            .as_ref()
            .and_then(|context| context.resource_control_context.as_ref())
            .unwrap();
        assert_eq!(control.override_priority, 9);
        assert_eq!(ru_details.read_ru(), 5.0);
        assert_eq!(ru_details.ru_wait_duration(), Duration::from_millis(7));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn send_req_ctx_with_stats_carries_the_predicted_read_bytes_hint() {
        // client-go `tikvrpc.Request.PredictedReadBytes` -> `MakeRequestInfo`:
        // resource control sees the caller's read-size hint for a read.
        struct RecordingController {
            predicted: Arc<StdMutex<Vec<u64>>>,
        }
        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for RecordingController {
            async fn on_request_wait(
                &self,
                _resource_group_name: &str,
                request: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                self.predicted.lock().unwrap().push(request.predicted_read_bytes());
                // Refuse admission: the request never reaches the mock
                // store, which does not serve coprocessor reads.
                Err(Error::StringError("recorded".to_owned()))
            }

            fn on_response_wait(
                &self,
                _resource_group_name: &str,
                _request: crate::resource_control::RequestInfo,
                _response: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                Ok(crate::resource_control::ResponseWaitResult::default())
            }
        }

        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let store = KvStore::new_with_pd_client(
            Arc::new(pd),
            Arc::new(MockSafePointKv::new()),
            Config::default(),
        )
        .await
        .unwrap();
        let region = store
            .pd_client()
            .region_for_key(&Key::from(b"k".to_vec()))
            .await
            .unwrap();
        let region_id = region.ver_id();
        let request = crate::proto::coprocessor::Request {
            context: Some(kvrpcpb::Context {
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "rg1".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            tp: 103,
            ..Default::default()
        };
        let predicted = Arc::new(StdMutex::new(Vec::new()));
        crate::set_resource_control_interceptor(Arc::new(RecordingController {
            predicted: Arc::clone(&predicted),
        }));
        crate::enable_resource_control();
        let backoffer = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
            crate::async_util::Cancellation::default(),
            1_000,
        )));
        let result = store
            .send_req_ctx_with_stats(backoffer, request, &region_id, Duration::from_secs(5), None, 4096)
            .await;
        crate::disable_resource_control();
        crate::unset_resource_control_interceptor();
        assert!(result.is_err(), "admission was refused");
        assert_eq!(*predicted.lock().unwrap(), [4096]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn each_store_charges_its_own_resource_control() {
        // client-go's `interceptedClient` reads one process-wide
        // `ResourceControlInterceptor`; a store with its own controller (one
        // keyspace of a multi-keyspace process) charges that one instead, on
        // the plan path (`send_req_ctx`) and the store path (`send_request`)
        // alike, under the same process switch.
        struct Named {
            name: &'static str,
            asked: Arc<StdMutex<Vec<&'static str>>>,
        }
        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for Named {
            async fn on_request_wait(
                &self,
                _resource_group_name: &str,
                _request: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                self.asked.lock().unwrap().push(self.name);
                // Refuse admission: the request never reaches the mock store.
                Err(Error::StringError("recorded".to_owned()))
            }

            fn on_response_wait(
                &self,
                _resource_group_name: &str,
                _request: crate::resource_control::RequestInfo,
                _response: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                Ok(crate::resource_control::ResponseWaitResult::default())
            }
        }
        let asked = Arc::new(StdMutex::new(Vec::new()));
        let controller = |name| -> crate::ResourceGroupControllerHandle {
            Arc::new(Named { name, asked: Arc::clone(&asked) })
        };
        let control_context = || kvrpcpb::ResourceControlContext {
            resource_group_name: "rg1".to_owned(),
            ..Default::default()
        };

        let mut stores = Vec::new();
        for _ in 0..2 {
            let (client, cluster, pd) =
                crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
            let (store_id, _, _) = crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
            let store = KvStore::new_with_pd_client(
                Arc::new(pd),
                Arc::new(MockSafePointKv::new()),
                Config::default(),
            )
            .await
            .unwrap();
            stores.push((client, store, store_id));
        }
        assert!(stores[0].1.set_resource_control(Some(controller("a"))));
        assert!(stores[1].1.set_resource_control(Some(controller("b"))));
        crate::set_resource_control_interceptor(controller("global"));

        /// Sends a coprocessor request through a plan (unless `direct_only`)
        /// and a get straight to the store; answers which succeeded.
        async fn send_both(
            store: &KvStore<crate::mock::mocktikv::MockPdClient>,
            store_id: u64,
            context: kvrpcpb::ResourceControlContext,
            direct_only: bool,
        ) -> (bool, bool) {
            let region = store
                .pd_client()
                .region_for_key(&Key::from(b"k".to_vec()))
                .await
                .unwrap();
            let cop = crate::proto::coprocessor::Request {
                context: Some(kvrpcpb::Context {
                    resource_control_context: Some(context.clone()),
                    ..Default::default()
                }),
                tp: 103,
                ..Default::default()
            };
            let backoffer = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                crate::async_util::Cancellation::default(),
                1_000,
            )));
            let planned = if direct_only {
                Ok(())
            } else {
                store
                    .send_req_ctx_with_stats(backoffer, cop, &region.ver_id(), Duration::from_secs(5), None, 0)
                    .await
                    .map(|_| ())
            };
            let mut get = kvrpcpb::GetRequest {
                context: Some(kvrpcpb::Context {
                    region_id: region.region.id,
                    region_epoch: region.region.region_epoch.clone(),
                    peer: region.leader.clone(),
                    resource_control_context: Some(context),
                    ..Default::default()
                }),
                key: b"k".to_vec(),
                version: store.current_timestamp().await.unwrap().version(),
                ..Default::default()
            };
            let direct = store
                .send_request(&format!("store{store_id}"), &mut get, Duration::from_secs(5))
                .await;
            (planned.is_ok(), direct.is_ok())
        }

        crate::enable_resource_control();
        for (_, store, store_id) in &stores {
            assert_eq!(send_both(store, *store_id, control_context(), false).await, (false, false));
        }
        assert_eq!(*asked.lock().unwrap(), ["a", "a", "b", "b"]);

        // A store whose controller is removed falls back to the global one;
        // the other keeps its own.
        asked.lock().unwrap().clear();
        assert!(stores[0].1.set_resource_control(None));
        for (_, store, store_id) in &stores {
            send_both(store, *store_id, control_context(), false).await;
        }
        assert_eq!(*asked.lock().unwrap(), ["global", "global", "b", "b"]);

        // The process switch governs a store's own controller too.
        asked.lock().unwrap().clear();
        crate::disable_resource_control();
        let (_, store, store_id) = &stores[1];
        assert!(send_both(store, *store_id, control_context(), true).await.1, "an uncharged get is served");
        crate::unset_resource_control_interceptor();
        assert!(asked.lock().unwrap().is_empty());
    }
}
