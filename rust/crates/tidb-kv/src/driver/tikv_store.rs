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

//! client-go's `*tikv.KVStore` as TiDB holds it (Go `pkg/store/driver`'s
//! `tikvStore` embeds it; Go's `store/copr` and `store/gcworker` use it
//! directly): the node's one client-rust store, with the runtime its
//! background work -- the txn safe point updater -- runs on. The GC worker,
//! region splitting and the read path's safe-point check share it, as Go's
//! share the one `KVStore`. It also holds the node's one PD HTTP client (Go
//! `KVStore.GetPDHTTPClient`), which every PD HTTP API user reaches through
//! it.

use tikv_client::request::NULL_KEYSPACE_ID;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tikv_client::pd_http;
use tikv_client::tikv::KvStore;
pub use tikv_client::tikv::{StoreCacheRefreshBusy, StoreCacheStatus};
use tikv_client::{IoRuntime, PdClient, PdRpcClient};

use crate::gc_state::StoreVisibility;

mod scopes;

/// Go PD client `pbToGCState` without the barriers: a scope's keyspace ID
/// (`GetKeyspaceId`, 0 for another scope kind), `NullKeyspaceID` without one.
pub fn pb_to_gc_state(pb: &tikv_client::proto::pdpb::GcState) -> GcState {
    let keyspace_id = match pb.keyspace_scope.as_ref().map(|scope| scope.keyspace.as_ref()) {
        Some(Some(tikv_client::proto::pdpb::keyspace_scope::Keyspace::KeyspaceId(id))) => *id,
        Some(_) => 0,
        None => NULL_KEYSPACE_ID,
    };
    GcState {
        keyspace_id,
        is_keyspace_level_gc: pb.is_keyspace_level_gc,
        txn_safe_point: pb.txn_safe_point,
        gc_safe_point: pb.gc_safe_point,
    }
}


/// Go PD client `gc.GCState` without its GC barriers (which Go keeps
/// unexported, so `json.Marshal` shows only these fields).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GcState {
    /// Go `KeyspaceID`.
    pub keyspace_id: u32,
    /// Go `IsKeyspaceLevelGC`: whether the keyspace collects garbage by itself.
    pub is_keyspace_level_gc: bool,
    /// Go `TxnSafePoint`.
    pub txn_safe_point: u64,
    /// Go `GCSafePoint`.
    pub gc_safe_point: u64,
}

/// Go `tikvStore`'s `*tikv.KVStore`, over any client-rust PD client: a real
/// cluster's, or the embedded store's.
pub struct TikvStore<PdC: PdClient = PdRpcClient> {
    /// The process's I/O runtime the store's client runs on.
    io: IoRuntime,
    store: KvStore<PdC>,
    authority_id: u64,
    /// Go `KVStore.pdHttpClient`: the node's one PD HTTP client, absent for
    /// an embedded store, which has no PD server (Go's mockstore has none
    /// either).
    pd_http_client: Option<pd_http::Client>,
    /// Go `tikvStore.metaServiceInfo`: set when the driver opens the store,
    /// built on first use otherwise.
    meta_service_info: Arc<OnceLock<tidb_metaservice::Info>>,
}

/// Go `pd.Client` of a store's PD client as `pkg/metaservice` reads it.
struct MetaServicePd<'a> {
    io: &'a IoRuntime,
    pd: &'a PdRpcClient,
}

impl tidb_metaservice::etcd::PdClient for MetaServicePd<'_> {
    fn get_all_members(&self) -> Result<Vec<Vec<String>>, String> {
        self.io.block_on(self.pd.get_all_members())
            .map(|response| response.members.into_iter().map(|member| member.client_urls).collect())
            .map_err(|error| error.to_string())
    }
}

/// Go `store/driver.mc`: one storage authority per cluster and keyspace.
static STORE_CACHE: std::sync::LazyLock<tidb_goruntime::sync::Mutex<std::collections::BTreeMap<String, TikvStore>>> =
    std::sync::LazyLock::new(|| tidb_goruntime::sync::Mutex::new(std::collections::BTreeMap::new()));

/// Go `driver.ListCachedStores`: the fully initialized, registered TiKV
/// stores as they are now. One of them can close after this returns.
pub fn list_cached_stores() -> Vec<TikvStore> {
    STORE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner).values().cloned().collect()
}

/// Go `tikvhandler`'s `regionCacheStore`: a store whose region cache can
/// move the regions that work on one TiKV store to their new leaders.
pub trait RegionCacheStore: Send + Sync {
    /// client-go `KVStore.GetStoreCacheStatus`.
    fn get_store_cache_status(&self, store_id: u64) -> StoreCacheStatus;
    /// client-go `KVStore.StartRefreshStoreCache`.
    fn start_refresh_store_cache(&self, store_id: u64) -> StoreCacheStatus;
    /// client-go `KVStore.ResetStoreCacheRefresh`.
    fn reset_store_cache_refresh(&self, store_id: u64) -> Result<(), StoreCacheRefreshBusy>;
    /// client-go `KVStore.GetClusterID`.
    fn get_cluster_id(&self) -> u64;
    /// Go `tikvStore.GetKeyspace`.
    fn get_keyspace(&self) -> &str;
}

impl<PdC: PdClient> RegionCacheStore for TikvStore<PdC> {
    fn get_store_cache_status(&self, store_id: u64) -> StoreCacheStatus {
        self.store.get_store_cache_status(store_id)
    }

    fn start_refresh_store_cache(&self, store_id: u64) -> StoreCacheStatus {
        self.store.start_refresh_store_cache(store_id)
    }

    fn reset_store_cache_refresh(&self, store_id: u64) -> Result<(), StoreCacheRefreshBusy> {
        self.store.reset_store_cache_refresh(store_id)
    }

    fn get_cluster_id(&self) -> u64 {
        self.cluster_id()
    }

    fn get_keyspace(&self) -> &str {
        Self::get_keyspace(self)
    }
}

/// Go `storeCache.keyspaceLocks` (f40c81944cc): each keyspace name's
/// lifecycle lock and its holders and waiters.
static KEYSPACE_LOCKS: std::sync::LazyLock<tidb_goruntime::sync::Mutex<std::collections::HashMap<String, (Arc<KeyspaceLock>, usize)>>> =
    std::sync::LazyLock::new(Default::default);

/// Go `keyspaceLock`.
#[derive(Default)]
struct KeyspaceLock {
    held: tidb_goruntime::sync::Mutex<bool>,
    released: tidb_goruntime::sync::Condvar,
}

/// A held [`lock_keyspace`]; dropping it unlocks.
pub(crate) struct KeyspaceLockGuard {
    name: String,
    lock: Arc<KeyspaceLock>,
}

/// Go `storeCache.lockKeyspace`: serializes initialization and teardown for
/// a keyspace name. Cache UUIDs include the name, so endpoint aliases also
/// share this lifecycle lock. Equal names in different clusters are
/// conservatively serialized.
pub(crate) fn lock_keyspace(name: &str) -> KeyspaceLockGuard {
    let lock = {
        let mut locks = KEYSPACE_LOCKS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = locks.entry(name.to_owned()).or_insert_with(|| (Arc::default(), 0));
        entry.1 += 1;
        Arc::clone(&entry.0)
    };
    // Never wait for a keyspace while holding the cache mutex.
    let mut held = lock.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    while *held {
        held = lock.released.wait(held).unwrap_or_else(std::sync::PoisonError::into_inner);
    }
    *held = true;
    drop(held);
    KeyspaceLockGuard { name: name.to_owned(), lock }
}

impl Drop for KeyspaceLockGuard {
    fn drop(&mut self) {
        *self.lock.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = false;
        self.lock.released.notify_one();
        let mut locks = KEYSPACE_LOCKS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = locks.get_mut(&self.name) {
            entry.1 -= 1;
            if entry.1 == 0 {
                locks.remove(&self.name);
            }
        }
    }
}

static NEXT_AUTHORITY_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn next_authority_id() -> u64 {
    NEXT_AUTHORITY_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

impl<PdC: PdClient> Clone for TikvStore<PdC> {
    fn clone(&self) -> Self {
        Self {
            io: self.io.clone(),
            store: self.store.clone(),
            authority_id: self.authority_id,
            pd_http_client: self.pd_http_client.clone(),
            meta_service_info: Arc::clone(&self.meta_service_info),
        }
    }
}

impl<PdC: PdClient> std::fmt::Debug for TikvStore<PdC> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TikvStore")
            .field("uuid", &self.store.uuid())
            .finish_non_exhaustive()
    }
}

/// A client goroutine's stack ([`tikv_client::go`]): its futures live on the
/// heap; this is reserved address space, committed as touched.
const CLIENT_GOROUTINE_STACK_BYTES: usize = 1024 * 1024;

/// The process's I/O runtime handle ([`IoRuntime`]) for the existing callers
/// that take one: [`store_runtime`], wrapped. It is not a second pool. The
/// TiKV sockets, HTTP/2 connections and batch loops run on the Go scheduler
/// (one shared poller), and this runtime only hosts PD, store discovery,
/// SDKs and other Tokio clients, for every keyspace the process opens. It
/// lives in a static and is never dropped, so a store or transaction
/// released on one of its threads never drops the runtime it runs on. A
/// store is given it when it is built ([`TikvStore::connect_with_io`]) and
/// hands it on to the clients built over the store ([`TikvStore::io_runtime`]).
pub fn process_io_runtime() -> Result<IoRuntime, String> {
    static RUNTIME: OnceLock<Result<IoRuntime, String>> = OnceLock::new();
    RUNTIME.get_or_init(|| store_runtime().map(IoRuntime::from_runtime)).clone()
}

/// Background runtime for store discovery, SDKs and other Tokio clients.
/// The TiKV socket, HTTP/2 connection and batch loops use the Go scheduler.
/// The first call installs the client's hooks, the request scopes first, so
/// they are in place before any client starts.
pub fn store_runtime() -> Result<Arc<tokio::runtime::Runtime>, String> {
    static RUNTIME: OnceLock<Result<Arc<tokio::runtime::Runtime>, String>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            // A request's scopes (trace context, interceptors, RU, the
            // background cancellation) belong to the running goroutine,
            // resolved on every visit: a synchronous wait can switch stacks
            // within one poll.
            scopes::install();
            warn_ignored_io_runtime_workers();
            // The client's synchronous reads and writes wait in place on a
            // goroutine, in no tokio runtime: the client's waits use the
            // goroutine timers, the tasks it starts go to its task runtime,
            // and the few operations that need tokio's reactor enter it
            // themselves (`tikv_client::go::in_task_runtime`). Entering here
            // counted on the runtime's handle, which every connection
            // shares, for each call and again whenever a worker switched
            // between a goroutine inside the runtime and one outside it.
            tikv_client::set_blocking_bridge(tikv_client::BlockingBridge {
                applies: tidb_goruntime::proc::is_goroutine,
                // Generic I/O futures can use Tokio timers and tasks. The scheduler
                // restores their runtime on resume, including parks inside a poll.
                run_in: |handle, future| tidb_goruntime::proc::block_on_in(handle, future),
                run: |future| tidb_goruntime::proc::block_on(future),
            });
            // The client's synchronous scopes (Go's ctx values) live on the
            // goroutine that carries the call, not on the worker's thread.
            tidb_goruntime::goroutine_local! {
                static CLIENT_SCOPES: tikv_client::go::ScopeCells = tikv_client::go::ScopeCells::default();
            }
            tikv_client::go::set_goroutine_scopes(|| CLIENT_SCOPES.with(std::ptr::from_ref));
            tidb_grpc_transport::install();
            // Batch requests from the same SQL worker together. The pool
            // is local to the caller, while all sockets share one poller.
            tikv_client::connection_thread::set_pool_per_thread(1);
            // TEMPORARY (this sync only; multi-keyspace step 3 revisits it):
            // a multi-keyspace process keeps each store's shared pool and
            // opens no per-worker pools. See `set_worker_pools_gate`.
            tikv_client::connection_thread::set_worker_pools_gate(|| !tidb_keyspace::is_multi_keyspace_mode());
            // No local reactor hook is installed, so the per-reactor TSO
            // path stays off in both modes.
            // While the workers are saturated their requests share one
            // batch queue per store, as Go's goroutines always do.
            tikv_client::connection_thread::set_saturation_signal(tidb_goruntime::proc::saturated);
            // Keep session callbacks on goroutine stacks. Only Send transport
            // futures are eligible for stealing after their first poll.
            tikv_client::go::set_spawner(tikv_client::go::Spawner {
                applies: tidb_goruntime::proc::is_goroutine,
                // Nobody joins a client goroutine: no result slot is built.
                spawn: |job| {
                    let started = tidb_goruntime::proc::go_detached(CLIENT_GOROUTINE_STACK_BYTES, move || {
                        tidb_goruntime::proc::block_on(job);
                    });
                    if let Err(error) = started {
                        panic!("start a client goroutine: {error}");
                    }
                },
                spawn_local: |job| {
                    if let Err(error) =
                        tidb_goruntime::proc::spawn_local_detached(CLIENT_GOROUTINE_STACK_BYTES, move || {
                            tidb_goruntime::proc::block_on(job);
                        })
                    {
                        panic!("start a client goroutine: {error}");
                    }
                },
                gosched: tidb_goruntime::proc::yield_now,
                sleep: tidb_goruntime::proc::sleep_on_worker,
            });
            // pd-client's goroutines (its TSO dispatcher and streams, the
            // router, its gRPC connections) are transport tasks of the
            // workers, as Go's goroutines share the Ps with everything
            // else: a request readies the dispatcher on the caller's own
            // worker and a reply is handled where its socket is polled. On
            // tokio's threads each request and each reply woke a sleeping
            // thread (3-5 of a write transaction's voluntary context
            // switches came from those two threads).
            // They need no tokio runtime: PD's connections are this
            // transport's (their timers are the workers'), and what they
            // spawn are goroutines.
            tikv_client::pd_home::set_home(|job| tidb_goruntime::proc::spawn_io_shared(job));
            let runtime = tidb_goruntime::proc::background_runtime().map_err(|error| error.to_string())?;
            tikv_client::go::set_task_runtime(|| {
                tidb_goruntime::proc::background_runtime().expect("the store runtime").handle().clone()
            });
            Ok(runtime)
        })
        .clone()
}

/// The environment variable that used to size a dedicated I/O runtime. That
/// runtime is gone: TiKV I/O runs on the Go scheduler, and
/// [`store_runtime`] is the goroutine runtime's fixed background runtime.
/// The variable is ignored, with a warning when it is set.
pub const STORE_RUNTIME_WORKERS_ENV: &str = "TIDB_IO_RUNTIME_WORKERS";

fn warn_ignored_io_runtime_workers() {
    if let Ok(value) = std::env::var(STORE_RUNTIME_WORKERS_ENV) {
        tidb_logutil::bg_logger().warn(
            "TIDB_IO_RUNTIME_WORKERS is ignored: TiKV I/O runs on the goroutine scheduler",
            &[tidb_log::Field::new("value", tidb_log::Value::Str(value))],
        );
    }
}

/// Go pdhttp's `defaultTimeout`.
const PD_HTTP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// PD's HTTP API over [`tidb_go_http`] (Go pdhttp's default client).
struct GoHttpTransport(tidb_go_http::Client);

fn pd_http_transport(tls: Option<rustls::ClientConfig>) -> Result<GoHttpTransport, String> {
    pd_http_transport_from(tls, |key| std::env::var(key).ok())
}

/// [`pd_http_transport`] over the environment `getenv` reads: Go clones its
/// default transport for TLS too, so the environment's proxy applies.
fn pd_http_transport_from(
    tls: Option<rustls::ClientConfig>,
    getenv: impl Fn(&str) -> Option<String>,
) -> Result<GoHttpTransport, String> {
    let builder = tidb_go_http::ClientBuilder::new().timeout(PD_HTTP_TIMEOUT).proxy_from(getenv)?;
    builder.cluster_tls(tls).build().map(GoHttpTransport)
}

#[async_trait::async_trait]
impl pd_http::RoundTripper for GoHttpTransport {
    async fn round_trip(&self, request: pd_http::HttpRequest) -> tikv_client::Result<pd_http::HttpResponse> {
        let response = self
            .0
            .execute(request.method.clone(), &request.url, request.headers.clone(), request.body.clone().into(), None)
            .await
            .map_err(|error| tikv_client::Error::StringError(error.to_string()))?;
        let (status, headers) = (response.status(), response.headers().clone());
        let body = response.bytes().map_err(|error| tikv_client::Error::StringError(error.to_string()))?;
        Ok(pd_http::HttpResponse {
            status_code: status.as_u16(),
            status: status.to_string(),
            headers,
            body: body.to_vec(),
            request,
        })
    }
}

impl TikvStore {
    /// Go `tikv.NewKVStore` over the cluster whose PD answers at
    /// `pd_endpoints`: like client-go, it fails when the txn safe point
    /// cannot be loaded.
    ///
    /// The store gets the node's PD HTTP client as Go's `TiKVDriver.Open`
    /// gives it one: `tikv.WithPDHTTPClient("tikv-driver", ...,
    /// pdhttp.WithTLSConfig(tlsConfig), pdhttp.WithMetrics(...))`, which is
    /// `pdhttp.NewClientWithServiceDiscovery` over the store's PD client's
    /// service discovery, so a request follows PD's current leader.
    /// `WithMetrics` is not passed: Go's `metrics.PDAPIRequestCounter` and
    /// `PDAPIExecutionHistogram` are ported in `tidb-server` on a different
    /// `prometheus` major version than client-rust's, so the client records
    /// no PD API metrics.
    pub fn connect(pd_endpoints: Vec<String>, config: tikv_client::Config) -> Result<Self, String> {
        Self::connect_with_io(pd_endpoints, config, process_io_runtime()?)
    }

    /// [`Self::connect`] with the clients on `io`, the process's I/O runtime.
    pub fn connect_with_io(
        pd_endpoints: Vec<String>,
        config: tikv_client::Config,
        io: IoRuntime,
    ) -> Result<Self, String> {
        // Go `TiKVDriver.OpenWithOptions` (f40c81944cc) serializes cache
        // lookup and store creation per keyspace; error cleanup completes
        // before another open can acquire the lock.
        let _keyspace = lock_keyspace(config.keyspace.as_deref().unwrap_or(""));
        let tls_config = config.security.to_tls_config().map_err(|error| error.to_string())?;
        let pd = io.block_on(async {
            match config.keyspace.as_ref() {
                Some(name) => PdRpcClient::connect_with_keyspace(&pd_endpoints, config.clone(), tikv_client::request::KeyMode::Txn, name.clone()).await,
                None => PdRpcClient::connect(&pd_endpoints, config.clone(), true).await,
            }
        }).map_err(|error| error.to_string())?;
        let uuid = format!("tikv-{}/{}", io.block_on(pd.cluster_id()), config.keyspace.as_deref().unwrap_or(""));
        let cached = STORE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&uuid).cloned();
        if let Some(cached) = cached {
            io.block_on(pd.close());
            return Ok(cached);
        }
        // Go `newSafePointKV`: the safe point KV dials the keyspace's meta
        // service group (`tikv.NewEtcdSafePointKV(groupAddrs, tlsConfig)`),
        // which is PD's own members unless the keyspace has a dedicated one.
        let (meta_service_info, group_addrs) = tidb_metaservice::etcd::get_info_and_group_addrs(
            Some(&MetaServicePd { io: &io, pd: &pd }),
            pd.keyspace_meta(),
        )
        .map_err(|error| error.to_string())?;
        let store = io.block_on(KvStore::new_with_connected_pd(Arc::new(pd), group_addrs, config))
            .map_err(|error| error.to_string())?;
        // Go pdhttp's default `&http.Client{Timeout: defaultTimeout}` (a bare
        // TLS transport with the cluster CA, else `DefaultTransport`), as a
        // goroutine client: no tokio runtime behind PD's HTTP API.
        let http = pd_http_transport(tls_config)?;
        let opts = vec![
            pd_http::with_http_client(pd_http::HttpClient::with_transport(Arc::new(http))),
            pd_http::with_metrics(
                tidb_metrics::server::PD_API_REQUEST_TOTAL.clone(),
                tidb_metrics::server::PD_API_EXECUTION_DURATION.clone(),
            ),
        ];
        let pd_http_client = pd_http::new_client_with_service_discovery(
            "tikv-driver",
            store.pd_client().get_service_discovery(),
            opts,
        )
        .map_err(|error| error.to_string())?;
        let mut store = Self::with_io(io, store);
        store.pd_http_client = Some(pd_http_client);
        let _ = store.meta_service_info.set(meta_service_info);
        STORE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(uuid, store.clone());
        Ok(store)
    }

    /// Go `kvstore.GetSystemStorage().Close()`: closes the process's SYSTEM
    /// store, if one is open. The process calls it once, after every keyspace.
    pub fn close_system() -> Result<(), String> {
        let system = STORE_CACHE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .find(|store| store.get_keyspace() == "SYSTEM")
            .cloned();
        system.map_or(Ok(()), |store| store.close())
    }

    /// Go `tikvStore.EtcdAddrs` returns the etcd-compatible metadata endpoints
    /// for the current keyspace. (Go's `ldflagGetEtcdAddrsFromConfig` test
    /// build, which answers the configured path instead, has no counterpart.)
    ///
    /// # Errors
    ///
    /// [`Self::get_meta_service_info`]'s, annotated as Go's.
    pub fn etcd_addrs(&self) -> Result<Vec<String>, String> {
        let meta_service_info =
            self.get_meta_service_info().map_err(|error| format!("get meta service info: {error}"))?;
        Ok(meta_service_info.group_addrs().to_vec())
    }

    /// Go `tikvStore.GetPDAddrs` returns PD addresses for PD-aware callers.
    ///
    /// # Errors
    ///
    /// `metaservice.GetPDAddrs`'s.
    pub fn get_pd_addrs(&self) -> Result<Vec<String>, String> {
        let pd = self.store.pd_client();
        tidb_metaservice::etcd::get_pd_addrs(Some(&MetaServicePd { io: &self.io, pd: &pd }), false)
            .map_err(|error| error.to_string())
    }

    /// Go `tikvStore.getMetaServiceInfo` returns the cached or lazily built
    /// keyspace meta service info.
    fn get_meta_service_info(&self) -> Result<tidb_metaservice::Info, String> {
        if let Some(meta_service_info) = self.meta_service_info.get() {
            return Ok(meta_service_info.clone());
        }
        let pd = self.store.pd_client();
        let meta_service_info = tidb_metaservice::etcd::fetch_info(
            Some(&MetaServicePd { io: &self.io, pd: &pd }),
            self.store.keyspace_meta(),
        )
        .map_err(|error| format!("build meta service info: {error}"))?;
        Ok(self.meta_service_info.get_or_init(|| meta_service_info).clone())
    }

    /// [`Self::connect`] with the TLS settings the node's other cluster
    /// clients use.
    pub fn connect_with_security(
        pd_endpoints: Vec<String>,
        security: &tidb_pd_client::ClusterSecurity,
    ) -> Result<Self, String> {
        Self::connect(pd_endpoints, cluster_security(security))
    }
}

/// Go `config.Security.ClusterSecurity()` as client-rust takes it: the
/// stored client configuration (Go `tikvcfg.GetGlobalConfig`) with its PD
/// timeout and the cluster TLS files `security` names.
#[must_use]
pub fn cluster_security(security: &tidb_pd_client::ClusterSecurity) -> tikv_client::Config {
    let config = tikv_client::Config::clone(&tikv_client::config::get_global_config());
    // Go `opt.WithCustomTimeoutOption(d.pdConfig.PDServerTimeout * time.Second)`.
    let pd_timeout = std::time::Duration::from_secs(config.pd_client.pd_server_timeout);
    let config = config.with_timeout(pd_timeout);
    if security.is_tls_enabled() {
        config.with_security(
            security.ca_path(),
            security.cert_path(),
            security.key_path(),
        )
    } else {
        config
    }
}

impl<PdC: PdClient> tidb_keyspace::KeyspaceCodec for TikvStore<PdC> {
    /// Go `tikvStore.GetCodec().GetAPIVersion`.
    fn is_api_v1(&self) -> bool {
        self.store.keyspace().api_version() == tikv_client::proto::kvrpcpb::ApiVersion::V1
    }
    /// Go `tikvStore.GetCodec().GetKeyspaceID`.
    fn keyspace_id(&self) -> u32 { self.store.keyspace().context_keyspace_id().unwrap_or(NULL_KEYSPACE_ID) }
}

impl<PdC: PdClient> TikvStore<PdC> {
    /// Go `tikvStore.GetKeyspace`: the store identity, independent of config changes.
    pub fn get_keyspace(&self) -> &str { self.store.keyspace_name().unwrap_or("") }

    /// A node store over a client-rust store already built on `runtime`.
    #[must_use]
    pub fn new(runtime: Arc<tokio::runtime::Runtime>, store: KvStore<PdC>) -> Self {
        Self::with_io(IoRuntime::from_runtime(runtime), store)
    }

    /// A node store over a client-rust store already built on `io`.
    #[must_use]
    pub fn with_io(io: IoRuntime, store: KvStore<PdC>) -> Self {
        Self {
            io,
            store,
            authority_id: next_authority_id(),
            pd_http_client: None,
            meta_service_info: Arc::default(),
        }
    }

    /// Go `tikvStore.Close` (f40c81944cc): under the keyspace's lifecycle
    /// lock, retire the cached authority -- a stale store never unregisters
    /// its replacement -- then close its clients. Cached stores can have
    /// multiple owners, so Close is idempotent.
    pub fn close(&self) -> Result<(), String> {
        let _keyspace = lock_keyspace(self.get_keyspace());
        if self.store.is_closed() {
            return Ok(());
        }
        STORE_CACHE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|_, store| store.authority_id != self.authority_id);
        self.block_on(self.store.clone().close()).map_err(|error| error.to_string())
    }

    /// The PD cluster the store serves, as PD names it.
    #[must_use]
    pub fn cluster_id(&self) -> u64 {
        self.store.cluster_id()
    }

    /// Go `KVStore.GetPDHTTPClient`: the node's PD HTTP client, `None` for a
    /// store [`Self::connect`] did not build (the embedded store has no PD
    /// server). Its requests are async; synchronous callers run them with
    /// [`Self::block_on`] or [`block_on_store_runtime`].
    #[must_use]
    pub fn pd_http_client(&self) -> Option<pd_http::Client> {
        self.pd_http_client.clone()
    }

    /// Go `KVStore.GetMinSafeTS(txnScope)`.
    pub fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.store.get_min_safe_ts(txn_scope)
    }

    /// Go `store.GetOracle().GetStaleTimestamp(ctx, oracle.GlobalTxnScope,
    /// 0)`: the oracle's estimate of now from its last PD timestamp.
    pub fn get_stale_timestamp(&self) -> Result<u64, String> {
        let oracle = self.store.get_oracle();
        self.block_on(async move {
            oracle
                .get_stale_timestamp(tikv_client::oracle::GLOBAL_TXN_SCOPE, 0)
                .await
                .map_err(|error| error.to_string())
        })
    }

    /// Go `store.GetOracle().SetExternalTimestamp` with `Some`, and
    /// `GetExternalTimestamp` with `None`.
    pub fn external_timestamp(&self, value: Option<u64>) -> Result<u64, String> {
        let oracle = self.store.get_oracle();
        self.block_on(async move {
            match value {
                Some(timestamp) => oracle
                    .set_external_timestamp(timestamp)
                    .await
                    .map(|()| timestamp),
                None => oracle.get_external_timestamp().await,
            }
            .map_err(|error| error.to_string())
        })
    }

    /// PD's GC safe point for the store's keyspace (Go reads it from the GC
    /// state the store's PD client answers).
    pub fn gc_safe_point(&self) -> Result<u64, String> {
        let pd = self.store.pd_client();
        self.block_on(async move { pd.get_gc_state().await })
            .map(|state| state.gc_safe_point)
            .map_err(|error| error.to_string())
    }

    /// Go `GetGCStatesClient(keyspaceID).GetGCState`'s `pbToGCState`: the
    /// keyspace (Go `NullKeyspaceID` without a scope), the transaction safe
    /// point and the GC safe point.
    pub fn get_gc_state(&self) -> Result<GcState, String> {
        let pd = self.store.pd_client();
        let state = self
            .block_on(async move { pd.get_gc_state().await })
            .map_err(|error| error.to_string())?;
        Ok(pb_to_gc_state(&state))
    }

    /// The TiKV stores' client addresses, as the store's region cache reads
    /// them through PD.
    pub fn store_addresses(&self) -> Result<Vec<String>, String> {
        let pd = self.store.pd_client();
        let stores = self
            .block_on(async move { pd.all_stores().await })
            .map_err(|error| error.to_string())?;
        Ok(stores
            .into_iter()
            .filter(|store| store.endpoint_type == tikv_client::tikv::EndpointType::TiKv)
            .map(|store| store.target)
            .collect())
    }

    /// Go `infoschema.GetTiFlashStoreCount`: the stores PD lists whose type
    /// (`tikvrpc.GetStoreTypeByMeta`) is TiFlash.
    pub fn get_tiflash_store_count(&self) -> Result<u64, String> {
        #[cfg(feature = "failpoints")]
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount").is_some_and(|val| val.bool()) {
            return Ok(10);
        }
        let pd = self.store.pd_client();
        let stores = self
            .block_on(async move { pd.all_stores().await })
            .map_err(|error| error.to_string())?;
        Ok(stores
            .into_iter()
            .filter(|store| store.endpoint_type == tikv_client::tikv::EndpointType::TiFlash)
            .count() as u64)
    }

    /// The store's identity in this process: transactions opened over it
    /// carry it, so a receipt names the store that committed it.
    #[must_use]
    pub const fn authority_id(&self) -> u64 {
        self.authority_id
    }

    /// The runtime the store's calls block on.
    #[must_use]
    pub fn runtime(&self) -> &Arc<tokio::runtime::Runtime> {
        self.io.runtime()
    }

    /// The I/O runtime the store's client runs on, for the clients built
    /// over the store (etcd, diagnostics), so the process has one.
    #[must_use]
    pub fn io_runtime(&self) -> &IoRuntime {
        &self.io
    }

    /// client-go's `*tikv.KVStore`.
    #[must_use]
    pub fn store(&self) -> &KvStore<PdC> {
        &self.store
    }

    /// Go `RegionCache.PDClient().GetAllStores(ctx)`, with
    /// `opt.WithExcludeTombstone()` when `exclude_tombstone`.
    ///
    /// # Errors
    /// PD's error.
    pub fn get_all_stores(&self, exclude_tombstone: bool) -> tikv_client::Result<Vec<tikv_client::proto::metapb::Store>> {
        let pd = self.store.pd_client();
        let mut stores = self.block_on(async move { pd.get_all_stores().await })?;
        if exclude_tombstone {
            stores.retain(|store| store.state != tikv_client::proto::metapb::StoreState::Tombstone as i32);
        }
        Ok(stores)
    }

    /// Runs `operation` on the store's runtime from synchronous code -- the
    /// coprocessor's worker threads, the session's statement thread --
    /// through [`IoRuntime::block_on`]: the caller parks and the reply wakes
    /// it.
    ///
    /// The calling thread's span is the operation's Go `ctx` span: under a
    /// traced statement the client spans it opens report under it
    /// ([`crate::rpc::trace::with_span_ctx`]).
    #[inline(never)]
    pub fn block_on<F>(&self, operation: F) -> F::Output
    where
        F: std::future::Future + Send,
        F::Output: Send,
    {
        let span = tidb_tracing::current_span();
        self.io.block_on(crate::rpc::trace::with_span_ctx(span, operation))
    }

    /// [`Self::block_on`] for an operation that is the client's own (a call
    /// into `tikv_client`): on a goroutine it is polled in place in no
    /// tokio runtime, which the client does not need.
    #[inline(always)]
    pub fn block_on_client<F>(&self, operation: F) -> F::Output
    where
        F: std::future::Future + Send,
        F::Output: Send,
    {
        if tidb_goruntime::proc::is_goroutine() {
            return block_on_goroutine(operation);
        }
        self.block_on(operation)
    }

    /// client-go `KVStore.CheckVisibility`.
    pub fn check_visibility(&self, start_ts: u64) -> Result<(), tikv_client::Error> {
        self.store.check_visibility(start_ts)
    }

    /// The check as the transactions opened over this store hold it; holding
    /// it keeps the store, and so its txn safe point updater, alive.
    #[must_use]
    pub fn visibility(&self) -> StoreVisibility {
        let store = self.clone();
        Arc::new(move |start_ts| store.check_visibility(start_ts))
    }

    /// Go `tikvStore.GetLockWaits`: every TiKV store's lock-wait entries,
    /// each store asked once through the store's TiKV client with Go's 30s
    /// timeout. A store that fails to answer is skipped, as Go logs and
    /// moves on.
    pub fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        const LOCK_WAIT_INFO_TIMEOUT: Duration = Duration::from_secs(30);
        // A TiKV answers with every keyspace's waits, their keys encoded
        // with their keyspace's prefix. An API-v2 store keeps its own
        // keyspace's, decoded (client-go's codec decodes this response),
        // and drops the rest: another keyspace's waits are not this
        // store's to show (multi-keyspace design §6.8).
        let codec = match self.store.keyspace().context_keyspace_id() {
            Some(id) if self.store.keyspace().api_version() == tikv_client::proto::kvrpcpb::ApiVersion::V2 => Some(
                tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, id)
                    .map_err(|error| error.to_string())?,
            ),
            _ => None,
        };
        let own_entries = |entries| own_lock_waits(codec.as_ref(), entries);
        self.block_on(async {
            let stores = self
                .store
                .pd_client()
                .all_stores()
                .await
                .map_err(|error| error.to_string())?;
            let mut result = Vec::new();
            for store in stores {
                if store.endpoint_type != tikv_client::tikv::EndpointType::TiKv {
                    continue;
                }
                let mut request = tikv_client::proto::kvrpcpb::GetLockWaitInfoRequest::default();
                let response = match self
                    .store
                    .send_request(&store.target, &mut request, LOCK_WAIT_INFO_TIMEOUT)
                    .await
                {
                    Ok(response) => response,
                    Err(error) => {
                        tidb_logutil::bg_logger().warn(
                            "query lock wait info failed",
                            &[tidb_log::Field::new(
                                "error",
                                tidb_log::Value::Str(error.to_string()),
                            )],
                        );
                        continue;
                    }
                };
                match response.downcast::<tikv_client::proto::kvrpcpb::GetLockWaitInfoResponse>() {
                    Ok(response) => result.extend(own_entries(response.entries)),
                    Err(_) => tidb_logutil::bg_logger()
                        .warn("lock wait info from store is nil", &[]),
                }
            }
            Ok(result)
        })
    }

    /// Go `TiFlashSystemTableRetriever.dataForTiFlashSystemTables`'s request:
    /// a `tikvrpc.CmdGetTiFlashSystemTable` (`StoreTp: tikvrpc.TiFlash`) to
    /// the store at `address`, answering the response's JSON `Data`.
    pub fn get_tiflash_system_table(&self, address: &str, sql: &str, timeout: Duration) -> Result<Vec<u8>, String> {
        self.block_on(async {
            let mut request = tikv_client::proto::kvrpcpb::TiFlashSystemTableRequest { sql: sql.to_owned() };
            let response = self
                .store
                .send_request_with_store_type(
                    address,
                    &mut request,
                    tikv_client::tikv::EndpointType::TiFlash,
                    timeout,
                )
                .await
                .map_err(|error| error.to_string())?;
            match response.downcast::<tikv_client::proto::kvrpcpb::TiFlashSystemTableResponse>() {
                Ok(response) => Ok(response.data.to_vec()),
                Err(_) => Err("Unexpected response type: <nil>".to_owned()),
            }
        })
    }

    /// Go `CompactTableTiFlashExec`'s request: a `tikvrpc.CmdCompact`
    /// (`StoreTp: tikvrpc.TiFlash`) to the store at `address`, which
    /// client-go's `setAPICtx` marks with the store's API version and
    /// keyspace.
    pub fn compact(
        &self,
        ctx: &tidb_gocontext::Context,
        address: &str,
        mut request: tikv_client::proto::kvrpcpb::CompactRequest,
        timeout: Duration,
    ) -> Result<tikv_client::proto::kvrpcpb::CompactResponse, tikv_client::Error> {
        use tikv_client::tikv::Request as _;
        let keyspace = self.store.keyspace();
        request.set_api_version(keyspace.api_version());
        request.set_keyspace_id(keyspace.context_keyspace_id());
        let send = async {
            let response = self
                .store
                .send_request_with_store_type(
                    address,
                    &mut request,
                    tikv_client::tikv::EndpointType::TiFlash,
                    timeout,
                )
                .await?;
            response
                .downcast()
                .map(|response| *response)
                .map_err(|_| tikv_client::Error::from(tikv_client::error::ERR_BODY_MISSING))
        };
        self.block_on(ctx.under(send)).map_err(|ended| match ended {
            tidb_gocontext::CtxError::Canceled => tikv_client::Error::ContextCanceled,
            tidb_gocontext::CtxError::DeadlineExceeded => tikv_client::Error::ContextDeadlineExceeded,
        })?
    }

    /// Go `domain.setLowResolutionTSOUpdateInterval`:
    /// `store.GetOracle().SetLowResolutionTimestampUpdateInterval`.
    pub fn set_low_resolution_timestamp_update_interval(
        &self,
        interval: std::time::Duration,
    ) -> Result<(), String> {
        self.store
            .get_oracle()
            .set_low_resolution_timestamp_update_interval(interval)
            .map_err(|error| error.to_string())
    }

    /// Go `oracle.GetLowResolutionTimestampAsync`: the oracle's cached last
    /// timestamp, refreshed every `tidb_low_resolution_tso_update_interval`.
    pub fn get_low_resolution_timestamp_async(&self) -> StoreTimestampFuture {
        let option = tikv_client::oracle::OracleOption {
            txn_scope: tikv_client::oracle::GLOBAL_TXN_SCOPE.into(),
        };
        StoreTimestampFuture {
            io: self.io.clone(),
            future: tikv_client::transaction::in_runtime_unless_goroutine(self.runtime(), || {
                self.store.get_oracle().get_low_resolution_timestamp_async(&option)
            }),
        }
    }

    /// Go `KVStore.CurrentTimestamp(oracle.GlobalTxnScope)`, the timestamp
    /// `KVStore.Begin` takes when given no start timestamp:
    /// `getTimestampWithRetry` on a `TsoMaxBackoff` Backoffer, waited for on
    /// the caller.
    pub fn current_timestamp(&self) -> Result<u64, String> {
        self.block_on(self.store.current_timestamp())
            .map(|timestamp| tikv_client::TimestampExt::version(&timestamp))
            .map_err(|error| error.to_string())
    }

    /// Go `store.GetOracle().GetTimestampAsync(ctx, &oracle.Option{TxnScope:
    /// oracle.GlobalTxnScope})`: a timestamp request dispatched now on the
    /// store's oracle, waited for by [`StoreTimestampFuture::wait`].
    pub fn get_timestamp_async(&self) -> StoreTimestampFuture {
        let option = tikv_client::oracle::OracleOption {
            txn_scope: tikv_client::oracle::GLOBAL_TXN_SCOPE.into(),
        };
        // The request is handed to the TSO dispatcher here, whose locks may
        // park a goroutine: it holds no runtime guard.
        StoreTimestampFuture {
            io: self.io.clone(),
            future: tikv_client::transaction::in_runtime_unless_goroutine(self.runtime(), || {
                self.store.get_oracle().get_timestamp_async(&option)
            }),
        }
    }

    /// Go `KVStore.GetLockResolver().Resolving()`: the locks this store's
    /// transactions are resolving now.
    pub fn resolving_locks(&self) -> Vec<tikv_client::transaction::ResolvingLock> {
        self.block_on(self.store.get_lock_resolver().resolving_locks())
    }
}

/// Go `oracle.Future` from the store's oracle.
pub struct StoreTimestampFuture {
    io: IoRuntime,
    future: Box<dyn tikv_client::oracle::TimestampFuture>,
}

impl StoreTimestampFuture {
    /// Go `oracle.Future.Wait`.
    pub fn wait(self) -> Result<u64, String> {
        let Self { io, future } = self;
        io.block_on(async move {
            future.wait().await.map_err(|error| error.to_string())
        })
    }
}

/// [`TikvStore::block_on`] on the process's store runtime, for components
/// that hold only the store's PD HTTP client: its connections are pooled on
/// the runtime that opened them, so every request runs on the one runtime
/// that is never dropped.
pub fn block_on_store_runtime<F>(operation: F) -> Result<F::Output, String>
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    Ok(process_io_runtime()?.block_on(operation))
}

/// Runs one PD HTTP request from synchronous code on the store runtime its
/// client's connections live on; a failure is Go's plain error text.
pub fn block_on_pd<T, F>(request: F) -> Result<T, String>
where
    F: std::future::Future<Output = tikv_client::Result<T>> + Send,
    T: Send,
{
    block_on_store_runtime(request)?.map_err(|error| error.to_string())
}

/// Go `servicediscovery.NewMockServiceDiscovery`: a fixed member list, none
/// of them the leader, whose membership checks do nothing.
struct MockServiceDiscovery {
    clients: Vec<pd_http::ServiceClient>,
}

#[async_trait::async_trait]
impl pd_http::ServiceDiscovery for MockServiceDiscovery {
    async fn get_all_service_clients(&self) -> Vec<pd_http::ServiceClient> {
        self.clients.clone()
    }

    fn schedule_check_member_changed(&self) {}

    async fn close(&self) {}
}

/// Go pdhttp's `newClientWithMockServiceDiscovery`: a PD HTTP client over
/// the fixed member URLs `pd_addrs` (with scheme), for tests that serve PD's
/// HTTP API from a fake server. Its requests run on the store runtime
/// ([`block_on_store_runtime`]) like the node's client's.
pub fn new_pd_http_client_with_mock_service_discovery(
    source: &str,
    pd_addrs: &[String],
    opts: Vec<pd_http::ClientOption>,
) -> Result<pd_http::Client, String> {
    let sd = Arc::new(MockServiceDiscovery {
        clients: pd_addrs
            .iter()
            .map(|url| pd_http::ServiceClient::new(url.clone(), false))
            .collect(),
    });
    pd_http::new_client_with_service_discovery(source, sd, opts).map_err(|error| error.to_string())
}

/// [`TikvStore::block_on_client`] on a goroutine: its own frame, so the
/// caller's holds only one of the two waits' futures.
#[inline(never)]
fn block_on_goroutine<F: std::future::Future>(operation: F) -> F::Output {
    let span = tidb_tracing::current_span();
    tidb_goruntime::proc::block_on(crate::rpc::trace::with_span_ctx(span, operation))
}

/// The lock waits of an API-v2 store's keyspace among `entries` (every
/// keyspace's, as a TiKV answers), their keys decoded by `codec`; every
/// entry for an API-v1 store (`None`).
fn own_lock_waits(
    codec: Option<&tikv_client::request::ApiV2Codec>,
    entries: Vec<tidb_proto::KvrpcWaitForEntry>,
) -> Vec<tidb_proto::KvrpcWaitForEntry> {
    let Some(codec) = codec else {
        return entries;
    };
    entries
        .into_iter()
        .filter_map(|mut entry| {
            if entry.key.is_empty() {
                return None;
            }
            entry.key = codec.decode_key(&entry.key).ok()?;
            Some(entry)
        })
        .collect()
}

#[cfg(test)]
mod lock_wait_tests {
    use super::*;
    use tikv_client::request::{ApiV2Codec, KeyMode};

    /// Design §6.8: a TiKV answers `GetLockWaitInfo` with every keyspace's
    /// waits; a keyspace's store keeps its own, decoded, and never another
    /// keyspace's, even with the same raw key.
    #[test]
    fn a_keyspace_store_keeps_only_its_own_lock_waits() {
        let (a, b) = (ApiV2Codec::new(KeyMode::Txn, 1).unwrap(), ApiV2Codec::new(KeyMode::Txn, 2).unwrap());
        let entry = |codec: &ApiV2Codec, txn: u64| tidb_proto::KvrpcWaitForEntry {
            txn,
            wait_for_txn: txn + 1,
            key: codec.encode_key(b"t\x80\x00\x00\x00\x00\x00\x00\x64_r1"),
            ..Default::default()
        };
        let entries = vec![entry(&a, 10), entry(&b, 20), entry(&a, 30)];
        let own = own_lock_waits(Some(&a), entries.clone());
        assert_eq!(own.iter().map(|entry| entry.txn).collect::<Vec<_>>(), [10, 30]);
        assert_eq!(own[0].key, b"t\x80\x00\x00\x00\x00\x00\x00\x64_r1", "decoded");
        assert_eq!(own_lock_waits(Some(&b), entries.clone()).iter().map(|entry| entry.txn).collect::<Vec<_>>(), [20]);
        assert_eq!(own_lock_waits(None, entries).len(), 3, "an API-v1 store keeps every entry");
    }
}

#[cfg(test)]
mod goroutine_wait_tests {
    use std::time::Duration;

    use tikv_client::IoRuntime;

    fn io() -> IoRuntime {
        super::store_runtime().unwrap();
        IoRuntime::new(2, "io-goroutine-test").unwrap()
    }

    /// On a goroutine the operation is polled in place with the store
    /// runtime entered: what it spawns lands there, and the goroutine (not
    /// its worker thread) waits.
    #[test]
    fn a_goroutine_waits_on_the_store_runtime_in_place() {
        let io = io();
        let on_goroutine = io.clone();
        let value = tidb_goruntime::proc::spawn(1 << 20, move || {
            on_goroutine.block_on(async {
                tokio::spawn(async {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    41
                })
                .await
                .unwrap()
                    + 1
            })
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(value, 42);
    }

    /// Each synchronous wait of the client suspends the goroutine: what it
    /// waits for comes from another goroutine of the same worker, which a
    /// parked worker would never run.
    #[test]
    fn a_waiting_goroutine_leaves_its_worker_to_the_others() {
        type Wait = fn(&IoRuntime, tokio::sync::oneshot::Receiver<i32>) -> i32;
        let waits: [(&str, Wait); 3] = [
            ("IoRuntime::block_on", |io, answer| io.block_on(answer).unwrap()),
            ("io_runtime::block_on", |io, answer| tikv_client::io_runtime::block_on(io.handle(), answer).unwrap()),
            ("io_runtime::wait", |io, answer| tikv_client::io_runtime::wait(io.handle(), answer).unwrap()),
        ];
        let io = io();
        for (name, wait) in waits {
            let on_goroutine = io.clone();
            let (done, finished) = std::sync::mpsc::channel();
            tidb_goruntime::proc::spawn(1 << 20, move || {
                let (reply, answer) = tokio::sync::oneshot::channel();
                let _other = tidb_goruntime::proc::spawn_local(1 << 20, move || reply.send(7).unwrap()).unwrap();
                done.send(wait(&on_goroutine, answer)).unwrap();
            })
            .unwrap();
            assert_eq!(finished.recv_timeout(Duration::from_secs(5)), Ok(7), "{name} parked the worker");
        }
    }
}

#[cfg(test)]
mod goroutine_scope_tests {
    use std::time::Duration;

    /// Go's `ctx` is the call's: a goroutine that parks inside a scoped
    /// client future (the synchronous client-go stack under a shard's or a
    /// commit's trace scope) keeps that scope to itself. A tokio task-local
    /// left it in the worker thread's slot, where the next goroutine on that
    /// worker read it as its own and every commit wrapped another layer
    /// around it.
    #[test]
    fn a_parked_goroutine_keeps_its_client_scope_from_the_workers_other_goroutines() {
        super::store_runtime().unwrap();
        let seen = tidb_goruntime::proc::spawn(1 << 20, || {
            let reader = tidb_goruntime::proc::spawn_local(1 << 20, || {
                tidb_goruntime::proc::sleep(Duration::from_millis(20));
                tikv_client::trace::current_trace_context().trace_id().map(<[u8]>::to_vec)
            })
            .unwrap();
            let scoped = tikv_client::trace::TraceContext::new().with_trace_id(b"scoped".to_vec());
            let inside = tidb_goruntime::proc::block_on(tikv_client::trace::with_trace_context(scoped, async {
                tidb_goruntime::proc::sleep(Duration::from_millis(100));
                tikv_client::trace::current_trace_context().trace_id().map(<[u8]>::to_vec)
            }));
            (reader.join().unwrap(), inside)
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(seen, (None, Some(b"scoped".to_vec())));
    }
}

#[cfg(test)]
mod gc_state_tests {
    use super::*;
    use tikv_client::proto::pdpb;

    /// Go `pbToGCState`: no scope is `NullKeyspaceID`, a scope's ID is kept.
    #[test]
    fn pb_to_gc_state_takes_the_scope_keyspace_like_go() {
        let mut pb = pdpb::GcState { txn_safe_point: 7, gc_safe_point: 5, ..Default::default() };
        assert_eq!(
            pb_to_gc_state(&pb),
            GcState { keyspace_id: NULL_KEYSPACE_ID, is_keyspace_level_gc: false, txn_safe_point: 7, gc_safe_point: 5 }
        );
        pb.keyspace_scope = Some(pdpb::KeyspaceScope { keyspace: Some(pdpb::keyspace_scope::Keyspace::KeyspaceId(3)) });
        assert_eq!(pb_to_gc_state(&pb).keyspace_id, 3);
        pb.keyspace_scope = Some(pdpb::KeyspaceScope { keyspace: None });
        assert_eq!(pb_to_gc_state(&pb).keyspace_id, 0);
    }
}

#[cfg(test)]
mod keyspace_lock_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    /// Go `TestOpenWithOptionsConcurrentKeyspaces`' lifecycle lock
    /// (f40c81944cc): one keyspace's open or close does not wait for
    /// another's, while two of the same keyspace serialize, and the lock
    /// leaves no entry behind.
    #[test]
    fn keyspace_lifecycle_lock_serializes_only_the_same_name() {
        let held = lock_keyspace("ks_a");
        // Another keyspace acquires at once.
        let other = std::thread::spawn(|| drop(lock_keyspace("ks_b")));
        other.join().unwrap();
        // The same keyspace waits for the holder.
        let acquired = Arc::new(AtomicBool::new(false));
        let waiter = {
            let acquired = Arc::clone(&acquired);
            std::thread::spawn(move || {
                let _guard = lock_keyspace("ks_a");
                acquired.store(true, Ordering::SeqCst);
            })
        };
        tidb_goruntime::proc::sleep(Duration::from_millis(100));
        assert!(!acquired.load(Ordering::SeqCst), "the same keyspace must wait");
        drop(held);
        waiter.join().unwrap();
        assert!(acquired.load(Ordering::SeqCst));
        let locks = KEYSPACE_LOCKS.lock().unwrap();
        assert!(!locks.contains_key("ks_a") && !locks.contains_key("ks_b"));
    }
}

#[cfg(test)]
mod io_runtime_tests {
    use std::future::Future;

    use tikv_client::IoRuntime;

    /// A caller outside any runtime, one on a worker of another
    /// multi-thread runtime and one on a current-thread runtime all wait
    /// for a reply sent by a task on the I/O runtime.
    #[test]
    fn every_kind_of_caller_waits_for_a_reply_from_the_io_runtime() {
        let io = IoRuntime::new(1, "io-test").unwrap();
        let ask = |io: &IoRuntime| {
            let (reply, answer) = tokio::sync::oneshot::channel();
            io.handle().spawn(async move { reply.send(7).unwrap() });
            io.block_on(answer).unwrap()
        };
        assert_eq!(ask(&io), 7);
        let other = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let from_worker = io.clone();
        assert_eq!(
            other.block_on(async move { tokio::spawn(async move { ask(&from_worker) }).await.unwrap() }),
            7
        );
        let current = tokio::runtime::Builder::new_current_thread().build().unwrap();
        assert_eq!(current.block_on(async { ask(&io) }), 7);
        assert_eq!(io, io.clone());
    }

    /// A worker of a one-worker multi-thread runtime that waits on a
    /// current-thread I/O runtime keeps its runtime running: the future it
    /// waits for awaits a task scheduled back on that runtime, and the task
    /// still runs (the worker is handed back with `block_in_place`, as the
    /// callers did before the I/O runtime).
    #[test]
    fn a_runtime_worker_waiting_on_a_current_thread_runtime_lets_its_own_tasks_run() {
        let current = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let io = IoRuntime::from_runtime(std::sync::Arc::new(current));
        // The test thread keeps the I/O runtime: it is never dropped on a
        // worker.
        let kept = io.clone();
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let caller = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let back = caller.handle().clone();
            let answer = caller.block_on(async move {
                tokio::spawn(async move {
                    io.block_on(async move { back.spawn(async { 7 }).await.unwrap() })
                })
                .await
                .unwrap()
            });
            let _ = done.send(answer);
            // A worker still blocked must not hold up the test's end.
            caller.shutdown_background();
        });
        assert_eq!(
            finished.recv_timeout(std::time::Duration::from_millis(400)),
            Ok(7),
            "the waiting worker held up its runtime's other tasks"
        );
        drop(kept);
    }

    /// `TikvStore::new` takes the runtime a store was built on, which tests
    /// build current-thread, and the pipelined helpers hold the handle of
    /// the runtime their client was built in. Only `Runtime::block_on`
    /// drives a current-thread runtime's timers: a caller that waits on one
    /// from an ordinary thread, or from a worker of another runtime, still
    /// sees a timer fire.
    #[test]
    fn a_wait_on_a_current_thread_runtime_drives_its_timers() {
        let current = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let io = IoRuntime::from_runtime(std::sync::Arc::new(current));
        let timer = || async {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            7
        };
        let within = |what: &str, call: Box<dyn FnOnce() -> i32 + Send>| {
            let (done, finished) = std::sync::mpsc::channel();
            std::thread::spawn(move || done.send(call()).unwrap());
            assert_eq!(
                finished.recv_timeout(std::time::Duration::from_secs(2)),
                Ok(7),
                "{what}: a 10 ms timer did not fire"
            );
        };
        let from_thread = io.clone();
        within("IoRuntime::block_on", Box::new(move || from_thread.block_on(timer())));
        let handle = io.handle().clone();
        within("io_runtime::wait", Box::new(move || tikv_client::io_runtime::wait(&handle, timer())));
        let handle = io.handle().clone();
        within(
            "io_runtime::block_on",
            Box::new(move || tikv_client::io_runtime::block_on(&handle, timer())),
        );
        let other = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let from_worker = io.clone();
        within(
            "IoRuntime::block_on on another runtime's worker",
            Box::new(move || {
                other.block_on(async move { tokio::spawn(async move { from_worker.block_on(timer()) }).await.unwrap() })
            }),
        );
    }

    /// A caller outside any runtime polls with the I/O runtime's handle
    /// current (its timers and spawns work), is woken by every reply over
    /// many waits, and a wait nested in a poll does not take the outer
    /// wait's wake-up.
    #[test]
    fn a_waiting_caller_uses_the_runtime_and_is_woken_by_each_reply() {
        let io = IoRuntime::new(2, "io-test").unwrap();
        for round in 0..2000u32 {
            let answer = io.block_on(async move {
                let (reply, answer) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    if round % 100 == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    reply.send(round).unwrap()
                });
                answer.await.unwrap()
            });
            assert_eq!(answer, round);
        }
        // The outer future registers for its reply, which comes while a wait
        // nested in the same poll is parked; the outer poll then returns
        // pending, so only the outer reply's wake-up can end the outer wait.
        let (done, finished) = std::sync::mpsc::channel();
        let outer_io = io.clone();
        std::thread::spawn(move || {
            let (outer_reply, mut outer_answer) = tokio::sync::oneshot::channel::<u32>();
            let mut outer_reply = Some(outer_reply);
            let nested = outer_io.clone();
            let got = tikv_client::io_runtime::wait(
                outer_io.handle(),
                std::future::poll_fn(move |cx| {
                    let polled = std::pin::Pin::new(&mut outer_answer).poll(cx).map(Result::unwrap);
                    if let Some(outer_reply) = outer_reply.take() {
                        assert!(polled.is_pending());
                        let (inner_reply, inner_answer) = tokio::sync::oneshot::channel::<u32>();
                        nested.handle().spawn(async move {
                            outer_reply.send(1).unwrap();
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            inner_reply.send(2).unwrap();
                        });
                        assert_eq!(tikv_client::io_runtime::wait(nested.handle(), inner_answer).unwrap(), 2);
                        return std::task::Poll::Pending;
                    }
                    polled
                }),
            );
            done.send(got).unwrap();
        });
        let got = finished.recv_timeout(std::time::Duration::from_secs(10));
        assert_eq!(got, Ok(1), "the outer wait missed its wake-up");
    }
}

#[cfg(test)]
mod cluster_tls_tests {
    /// Go `config.Security.ToTLSConfig` loads the client key pair of a
    /// mutual-TLS cluster. This workspace links rustls with two crypto
    /// providers (ring and aws-lc-rs), so a rustls builder with no installed
    /// default panics: the key-pair check must install the client's one.
    #[test]
    fn cluster_mutual_tls_key_pair_loads() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../tidb-pd-client/testdata/tls");
        let security = tikv_client::config::Security::new(
            format!("{dir}/ca.crt"),
            format!("{dir}/client.crt"),
            format!("{dir}/client.key"),
            Vec::new(),
        );
        assert!(security.to_tls_config().expect("the key pair loads").is_some());
    }
}

#[cfg(test)]
mod pd_http_transport_tests {
    use std::io::{BufRead, BufReader};

    /// Go `pd.WithTLSConfig` clones `http.DefaultTransport`, so PD requests
    /// take the environment's proxy with cluster TLS too.
    #[test]
    fn a_tls_pd_request_goes_through_the_proxy() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy = format!("http://{}", listener.local_addr().unwrap());
        let seen = std::thread::spawn(move || {
            let mut line = String::new();
            BufReader::new(listener.accept().unwrap().0).read_line(&mut line).unwrap();
            line
        });
        let ca = concat!(env!("CARGO_MANIFEST_DIR"), "/../../third_party/tikv-client-rs/tests/fixtures/config-cert.pem");
        let tls = tikv_client::tls::to_tls_config(ca.as_ref(), None).unwrap();
        let transport =
            super::pd_http_transport_from(Some(tls), |key| (key == "HTTPS_PROXY").then(|| proxy.clone())).unwrap();
        transport.0.get("https://pd.example:2379/pd/api/v1/version").send().unwrap_err();
        assert_eq!(seen.join().unwrap().trim_end(), "CONNECT pd.example:2379 HTTP/1.1");
    }
}
