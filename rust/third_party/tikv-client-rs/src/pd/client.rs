// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use futures::prelude::*;
use futures::stream::BoxStream;
use tokio::sync::{watch, Mutex};

use crate::compat::stream_fn;
use crate::kv::{ReplicaReadConfig, ReplicaReadType};
use crate::locate::ReplicaFlowsType;
use crate::locate::{MixedReplicaSelection, ReplicaSelectorState, RouteRequest};
use crate::pd::codec::{CodecPdClient, PdRegionCodec};
use crate::pd::retry::RetryClientTrait;
use crate::pd::Cluster;
use crate::pd::RetryClient;
use crate::proto::errorpb;
use crate::proto::keyspacepb;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::pdpb;
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::region_cache::{RegionCache, StoreLiveness};
use crate::request::{
    build_keyspace_name, keyspace_from_pd_meta, keyspace_id_from_pd_meta, KeyMode, Keyspace,
};
use crate::retry::RetryBackoffer;
use crate::store::KvConnect;
use crate::store::RegionStore;
use crate::store::TikvConnect;
use crate::store::{KvClient, Store};
use gostd::time::parse_duration as parse_go_duration;
use crate::BoundRange;
use crate::Config;
use crate::Key;
use crate::Result;
use crate::SecurityManager;
use crate::Timestamp;

/// How many times a located region that left the cache before it was
/// routed is located again.
const ROUTE_CACHE_MISS_RETRIES: usize = 8;

/// What became of a NotLeader reply's leader (client-go
/// `replicaSelector.updateLeader`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeaderUpdate {
    /// The cached region keeps its leader, or is no longer valid.
    Ignored,
    /// The leader's store failed since the region was cached: it is the
    /// region's leader, but this request does not go to it.
    OnFailedStore,
    Updated,
}

/// The PdClient handles all the encoding stuff.
///
/// Raw APIs does not require encoding/decoding at all.
/// All keys in all places (client, PD, TiKV) are in the same encoding (here called "raw format").
///
/// Transactional APIs are a bit complicated.
/// We need encode and decode keys when we communicate with PD, but not with TiKV.
/// We encode keys before sending requests to PD, and decode keys in the response from PD.
/// That's all we need to do with encoding.
///
///  client -encoded-> PD, PD -encoded-> client
///  client -raw-> TiKV, TiKV -raw-> client
///
/// The reason for the behavior is that in transaction mode, TiKV encode keys for MVCC.
/// In raw mode, TiKV doesn't encode them.
/// TiKV tells PD using its internal representation, whatever the encoding is.
/// So if we use transactional APIs, keys in PD are encoded and PD does not know about the encoding stuff.
#[async_trait]
pub trait PdClient: Send + Sync + 'static {
    type KvClient: KvClient + Send + Sync + 'static;

    /// In transactional API, `region` is decoded (keys in raw format).
    async fn map_region_to_store(&self, region: RegionWithLeader) -> Result<RegionStore>;

    /// Resolves a region using the source replica-read policy. Custom clients
    /// retain ordinary leader routing until they implement cache-backed
    /// selection themselves.
    ///
    /// A plain `Future`, not an `#[async_trait]` method: every request is
    /// routed through it, and a boxed future per call was an allocation
    /// client-go's direct call does not make (this and [`Self::region_for_key`]).
    fn map_region_to_store_with_replica(
        &self,
        region: RegionWithLeader,
        _config: &ReplicaReadConfig,
        _selector_state: &ReplicaSelectorState,
        _request: RouteRequest<'_>,
    ) -> impl Future<Output = Result<RegionStore>> + Send {
        self.map_region_to_store(region)
    }

    /// In transactional API, the key and returned region are both decoded (keys in raw format).
    fn region_for_key(&self, key: &Key) -> impl Future<Output = Result<RegionWithLeader>> + Send;

    /// The region of `key` if the region cache answers without a load;
    /// `None` when only [`Self::region_for_key`] can (a miss, or a cached
    /// region due for a reload). A client without a cache has none.
    fn cached_region_for_key(&self, key: &Key) -> Option<RegionWithLeader> {
        let _ = key;
        None
    }

    /// client-go `RegionCache.GetCachedRegionWithRLock`: the region as cached
    /// under exactly this version. A client without a cache has none.
    fn cached_region(&self, ver_id: &RegionVerId) -> Option<RegionWithLeader> {
        let _ = ver_id;
        None
    }

    /// [`Self::region_for_key`] on the caller's goroutine (client-go
    /// `LocateKey`, a plain call): a cached region answers without a wait.
    fn region_for_key_blocking(&self, key: &Key) -> Result<RegionWithLeader> {
        crate::go::block_on(self.region_for_key(key))
    }

    /// [`Self::group_keys_by_region`] on the caller's goroutine (client-go
    /// `GroupSortedMutationsByRegion`, a region-cache walk): the keys, in
    /// order, grouped by the region holding them. Like the stream, it ends
    /// at the first lookup that fails.
    fn group_keys_by_region_blocking<K, K2>(
        &self,
        keys: impl Iterator<Item = K>,
    ) -> Vec<Result<(Vec<K2>, RegionWithLeader)>>
    where
        K: AsRef<Key> + Into<K2>,
    {
        // Most requests stay in one region.
        let mut groups = Vec::with_capacity(1);
        let mut keys = keys.peekable();
        while let Some(key) = keys.next() {
            let region = match self.region_for_key_blocking(key.as_ref()) {
                Ok(region) => region,
                Err(error) => {
                    groups.push(Err(error));
                    break;
                }
            };
            let expected = if groups.is_empty() { keys.size_hint().0 } else { 0 };
            let mut grouped = Vec::with_capacity(1 + expected);
            grouped.push(key.into());
            while let Some(key) = keys.next_if(|key| region.contains(key.as_ref())) {
                grouped.push(key.into());
            }
            groups.push(Ok((grouped, region)));
        }
        groups
    }

    /// Locate the region using an inclusive end key, matching client-go's
    /// `LocateEndKey` reverse-scan routing semantics.
    async fn region_for_end_key(&self, _key: &Key) -> Result<RegionWithLeader> {
        Err(crate::Error::StringError(
            "PD end-key region lookup is not supported by this client".to_owned(),
        ))
    }

    /// In transactional API, the returned region is decoded (keys in raw format)
    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader>;

    /// Loads a bounded consecutive sequence of regions beginning at `key`.
    /// The default is source-compatible for custom PD clients, while
    /// `PdRpcClient` overrides it with PD's one-RPC ScanRegions path.
    async fn batch_load_regions_from_key(
        &self,
        key: &Key,
        count: usize,
        _backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        let mut next = key.clone();
        let mut regions = Vec::with_capacity(count);
        while regions.len() < count {
            let region = self.region_for_key(&next).await?;
            let end = region.end_key();
            if !end.is_empty() && end <= next {
                return Err(crate::Error::StringError(
                    "PD returned a region that does not advance batch loading".to_owned(),
                ));
            }
            regions.push(region);
            if end.is_empty() {
                break;
            }
            next = end;
        }
        if regions.is_empty() {
            return Err(crate::Error::StringError(
                "PD returned no region while batch loading regions from key".to_owned(),
            ));
        }
        Ok(regions)
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp>;

    /// pd-client `GetTSAsync(ctx).Wait()`: unlike [`Self::get_timestamp`]'s
    /// `GetTS`, it reissues a request only after a leader change or a closed
    /// TSO stream.
    async fn get_timestamp_async(self: Arc<Self>) -> Result<Timestamp> {
        self.get_timestamp().await
    }

    /// Split regions at logical keys for large-transaction write spreading.
    async fn split_regions(
        self: Arc<Self>,
        _split_keys: Vec<Vec<u8>>,
        _retry_limit: u64,
    ) -> Result<Vec<u64>> {
        Err(crate::Error::Unimplemented)
    }

    /// PD cluster identifier retained by the connected client.
    ///
    /// Mock and custom PD implementations that do not model PD membership may
    /// retain the source-compatible default of zero.
    async fn cluster_id(&self) -> u64 {
        0
    }

    async fn get_min_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        Err(crate::Error::StringError(
            "PD minimum timestamp is not supported by this client".to_owned(),
        ))
    }

    async fn set_external_timestamp(self: Arc<Self>, _timestamp: u64) -> Result<()> {
        Err(crate::Error::StringError(
            "PD external timestamp is not supported by this client".to_owned(),
        ))
    }

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        Err(crate::Error::StringError(
            "PD external timestamp is not supported by this client".to_owned(),
        ))
    }

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<bool>;

    async fn update_safepoint_value(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `UpdateServiceGCSafePoint`: sets (or, with a zero TTL,
    /// removes) one service's safe point and answers the minimal one; a
    /// keyspace client uses `UpdateServiceSafePointV2`.
    async fn update_service_gc_safe_point(
        self: Arc<Self>,
        _service_id: &str,
        _ttl: i64,
        _safe_point: u64,
    ) -> Result<u64> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `GetAllKeyspaces`: up to `limit` keyspaces from `start_id`.
    async fn get_all_keyspaces(
        &self,
        _start_id: u32,
        _limit: u32,
    ) -> Result<Vec<keyspacepb::KeyspaceMeta>> {
        Err(crate::Error::Unimplemented)
    }

    /// Modern PD GC-state API used by root `tikv` visibility checks.
    async fn get_gc_state(self: Arc<Self>) -> Result<pdpb::GcState> {
        Err(crate::Error::Unimplemented)
    }

    async fn advance_transaction_safe_point(
        self: Arc<Self>,
        _target: u64,
    ) -> Result<pdpb::AdvanceTxnSafePointResponse> {
        Err(crate::Error::Unimplemented)
    }

    async fn advance_gc_safe_point(
        self: Arc<Self>,
        _target: u64,
    ) -> Result<pdpb::AdvanceGcSafePointResponse> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `GetGCStatesClient(keyspaceID).SetGCBarrier` for the
    /// keyspace `keyspace_id`, which need not be the client's: the barrier
    /// PD set.
    async fn set_keyspace_gc_barrier(
        self: Arc<Self>,
        _keyspace_id: u32,
        _barrier_id: &str,
        _barrier_ts: u64,
        _ttl: Duration,
    ) -> Result<pdpb::GcBarrierInfo> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `GetGCStatesClient(keyspaceID).DeleteGCBarrier` for the
    /// keyspace `keyspace_id`, which need not be the client's.
    async fn delete_keyspace_gc_barrier(self: Arc<Self>, _keyspace_id: u32, _barrier_id: &str) -> Result<()> {
        Err(crate::Error::Unimplemented)
    }

    async fn scatter_regions(
        self: Arc<Self>,
        _region_ids: Vec<u64>,
        _group: Option<String>,
    ) -> Result<pdpb::ScatterRegionResponse> {
        Err(crate::Error::Unimplemented)
    }

    async fn get_operator(self: Arc<Self>, _region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `GetRegion(key)` answered by PD, not the region cache, with
    /// the pending and down peers; `None` when PD has no such region.
    async fn pd_get_region(self: Arc<Self>, _key: Vec<u8>) -> Result<Option<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `GetRegionByID` answered by PD, not the region cache.
    async fn pd_get_region_by_id(self: Arc<Self>, _region_id: u64) -> Result<Option<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `ScanRegions(start, end, limit)` answered by PD.
    async fn pd_scan_regions(
        self: Arc<Self>,
        _start_key: Vec<u8>,
        _end_key: Vec<u8>,
        _limit: usize,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `BatchScanRegions(ranges, limit, opts...)` answered by PD; a
    /// zero `limit` is unlimited.
    async fn pd_batch_scan_regions(
        self: Arc<Self>,
        _ranges: Vec<pdpb::KeyRange>,
        _limit: usize,
        _options: crate::pd::retry::RegionScanOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    /// client-go `RegionCache.ListRegionIDsInKeyRange(bo, startKey, endKey)`:
    /// the region holding `end_key` is listed too.
    async fn list_region_ids_in_key_range(&self, _start_key: Key, _end_key: Key) -> Result<Vec<RegionId>> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `GetStore(id)` answered by PD; `None` for an unknown store.
    async fn pd_get_store(self: Arc<Self>, _store_id: u64) -> Result<Option<metapb::Store>> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `ScatterRegions(ids, opt.WithSkipStoreLimit())`.
    async fn pd_scatter_regions_skip_store_limit(
        self: Arc<Self>,
        _region_ids: Vec<u64>,
    ) -> Result<pdpb::ScatterRegionResponse> {
        Err(crate::Error::Unimplemented)
    }

    /// pd-client `ScatterRegion(regionID)`.
    async fn pd_scatter_region(self: Arc<Self>, _region_id: u64) -> Result<pdpb::ScatterRegionResponse> {
        Err(crate::Error::Unimplemented)
    }

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta>;

    /// client-go `pd.Client.Close` for the transaction client's owner: joins
    /// the client's workers and retires its connections. Clients without
    /// background work need not override it.
    async fn close(&self) {}

    /// The TiKV client of the store at `address`, as client-go's
    /// `KVStore.GetTiKVClient()` reaches a store by address outside region
    /// routing (store-level commands). Clients without such a pool refuse.
    async fn kv_client(&self, _address: &str) -> Result<Self::KvClient> {
        Err(crate::Error::Unimplemented)
    }

    /// [`Self::kv_client`] for a request bound to a store of `store_type`,
    /// as client-go's `tikvrpc.Request.StoreTp` travels with the request.
    async fn kv_client_with_store_type(
        &self,
        address: &str,
        _store_type: crate::store::EndpointType,
    ) -> Result<Self::KvClient> {
        self.kv_client(address).await
    }

    /// client-go `RegionCache.GetTiFlashComputeStores`: the cluster's TiFlash
    /// compute stores, from the region cache's own list. Clients without a
    /// region cache refuse.
    async fn get_tiflash_compute_stores(&self) -> Result<Vec<metapb::Store>> {
        Err(crate::Error::Unimplemented)
    }

    /// client-go `RegionCache.InvalidateTiFlashComputeStores`: the next
    /// [`Self::get_tiflash_compute_stores`] reloads the list from PD.
    fn invalidate_tiflash_compute_stores(&self) {}

    /// client-go `RegionCache.OnSendFailForTiFlash(bo, store, region, prev,
    /// scheduleReload, err, ...)`: a send to `store_id` for the region failed,
    /// so the region's next TiFlash read goes to its next TiFlash peer.
    /// `previous_peer_count` is `len(prev.Peers)`. Clients without a region
    /// cache have nothing to switch.
    async fn on_send_fail_for_tiflash(
        &self,
        _ver_id: &RegionVerId,
        _store_id: StoreId,
        _previous_peer_count: usize,
        _schedule_reload: bool,
        _error: Option<&str>,
        _skip_switch_peer_log: bool,
    ) {
    }

    /// client-go `RegionCache.GetTiFlashRPCContext(bo, id, loadBalance,
    /// labelFilter)`: the TiFlash peer and store a batch task for `region`
    /// goes to, or why the region has none. Clients without a region cache
    /// refuse.
    async fn get_tiflash_rpc_context(
        &self,
        _region: &RegionWithLeader,
        _load_balance: bool,
        _filter: crate::region_cache::TiFlashLabelFilter,
    ) -> Result<
        std::result::Result<
            (metapb::Peer, metapb::Store),
            crate::region_cache::TiFlashRpcContextUnavailableDetail,
        >,
    > {
        Err(crate::Error::Unimplemented)
    }

    /// client-go `RegionCache.GetAllValidTiFlashStores(id, currentStore,
    /// labelFilter)`: the region's usable TiFlash stores, `current_store`
    /// first, and those whose peer is not pending.
    async fn get_all_valid_tiflash_stores(
        &self,
        _ver_id: &RegionVerId,
        current_store: StoreId,
        _filter: crate::region_cache::TiFlashLabelFilter,
    ) -> (Vec<StoreId>, Vec<StoreId>) {
        (vec![current_store], Vec::new())
    }

    /// client-go `RegionCache.GetTiFlashStores(labelFilter)`.
    fn get_tiflash_stores(
        &self,
        _filter: crate::region_cache::TiFlashLabelFilter,
    ) -> Vec<metapb::Store> {
        Vec::new()
    }

    /// client-go `RegionCache.LoadRegionsInKeyRange(bo, startKey, endKey)`:
    /// every region in `[start_key, end_key)`, freshly loaded from PD. Clients
    /// without a region cache refuse.
    async fn load_regions_in_key_range(
        &self,
        _start_key: Key,
        _end_key: Key,
        _backoffer: &mut crate::retry::RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    /// client-go `RegionCache.LocateKeyRange(bo, startKey, endKey)`: the
    /// leader-bearing regions covering `[start_key, end_key)`. Clients
    /// without a region cache refuse.
    async fn locate_key_range(
        &self,
        _start_key: Key,
        _end_key: Key,
        _backoffer: &mut crate::retry::RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    /// client-go `RegionCache.BatchLoadRegionsWithKeyRange(bo, startKey,
    /// endKey, count)`: at most `count` consecutive regions from `start_key`,
    /// freshly loaded from PD. Clients without a region cache refuse.
    async fn batch_load_regions_with_key_range(
        &self,
        _start_key: Key,
        _end_key: Key,
        _count: usize,
        _backoffer: &mut crate::retry::RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    /// client-go `RegionCache.GetStoresByType(typ)`; `None` for a client
    /// without a region cache (Go's failed `tikv.Storage` assertion).
    fn get_stores_by_type(
        &self,
        _endpoint_type: crate::store::EndpointType,
    ) -> Option<Vec<metapb::Store>> {
        None
    }

    /// Loads metadata using client-go's canonical default keyspace name.
    async fn get_keyspace_meta(&self, name: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.load_keyspace(&build_keyspace_name(name)).await
    }

    /// Loads the canonical keyspace name and returns its legacy numeric ID.
    /// Disabled keyspaces and API V3 identities are rejected exactly as by
    /// client-go's `internal/locate.GetKeyspaceID`.
    async fn get_keyspace_id(&self, name: &str) -> Result<u32> {
        let meta = self.get_keyspace_meta(name).await?;
        keyspace_id_from_pd_meta(name, &meta)
    }

    /// In transactional API, `key` is in raw format
    async fn store_for_key(self: Arc<Self>, key: &Key) -> Result<RegionStore> {
        // A split may replace the located region before it is routed
        // (source `LocateKey` then `GetRPCContext` returning nil): locate
        // again rather than fail.
        let mut attempts = 0;
        loop {
            let region = self.region_for_key(key).await?;
            let ver_id = region.ver_id();
            match self.map_region_to_store(region).await {
                Err(crate::Error::EntryNotFoundInRegionCache)
                    if attempts < ROUTE_CACHE_MISS_RETRIES =>
                {
                    attempts += 1;
                    self.invalidate_region_cache(ver_id).await;
                }
                result => return result,
            }
        }
    }

    async fn store_for_id(self: Arc<Self>, id: RegionId) -> Result<RegionStore> {
        let mut attempts = 0;
        loop {
            let region = self.region_for_id(id).await?;
            let ver_id = region.ver_id();
            match self.map_region_to_store(region).await {
                Err(crate::Error::EntryNotFoundInRegionCache)
                    if attempts < ROUTE_CACHE_MISS_RETRIES =>
                {
                    attempts += 1;
                    self.invalidate_region_cache(ver_id).await;
                }
                result => return result,
            }
        }
    }

    async fn all_stores(&self) -> Result<Vec<Store>>;

    /// client-go `RegionCache.GetAllStores`: the resolved TiKV and TiFlash
    /// stores of the region cache, without asking PD. A client without a
    /// store cache answers [`Self::all_stores`].
    async fn cached_data_stores(&self) -> Result<Vec<Store>> {
        self.all_stores().await
    }

    /// pd-client `GetAllStores`: every store PD knows, as PD reports it --
    /// tombstones and every engine included -- where [`Self::all_stores`]
    /// answers clients for the stores requests can reach.
    async fn get_all_stores(&self) -> Result<Vec<metapb::Store>> {
        Err(crate::Error::Unimplemented)
    }

    /// client-go `RegionCache.PDClient().BatchScanRegions(ctx, ranges, limit,
    /// opts...)`: the regions PD itself reports, through the cache's key
    /// codec but not its cached regions. A zero `limit` is Go's `-1`.
    async fn batch_scan_regions(
        &self,
        _ranges: Vec<pdpb::KeyRange>,
        _limit: usize,
        _options: crate::pd::retry::RegionScanOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(crate::Error::Unimplemented)
    }

    fn group_keys_by_region<K, K2>(
        &self,
        keys: impl Iterator<Item = K> + Send + Sync + 'static,
    ) -> BoxStream<'_, Result<(Vec<K2>, RegionWithLeader)>>
    where
        K: AsRef<Key> + Into<K2> + Send + Sync + 'static,
        K2: Send + Sync + 'static,
    {
        let keys = keys.peekable();
        stream_fn(keys, move |mut keys| {
            let this = self;
            async move {
                if let Some(key) = keys.next() {
                    let region = this.region_for_key(key.as_ref()).await?;
                    let mut grouped = vec![key.into()];
                    while let Some(key) = keys.peek() {
                        if !region.contains(key.as_ref()) {
                            break;
                        }
                        grouped.push(keys.next().unwrap().into());
                    }
                    Ok(Some((keys, (grouped, region))))
                } else {
                    Ok(None)
                }
            }
        })
        .boxed()
    }

    /// Returns a Stream which iterates over the contexts for each region covered by range.
    fn regions_for_range(&self, range: BoundRange) -> BoxStream<'_, Result<RegionWithLeader>> {
        let (start_key, end_key) = range.into_keys();
        stream_fn(Some(start_key), move |start_key| {
            let end_key = end_key.clone();
            let this = self;
            async move {
                let start_key = match start_key {
                    None => return Ok(None),
                    Some(sk) => sk,
                };

                let region = this.region_for_key(&start_key).await?;
                let region_end = region.end_key();
                if end_key
                    .map(|x| x <= region_end && !x.is_empty())
                    .unwrap_or(false)
                    || region_end.is_empty()
                {
                    return Ok(Some((None, region)));
                }
                Ok(Some((Some(region_end), region)))
            }
        })
        .boxed()
    }

    /// Returns a Stream which iterates over the contexts for ranges in the same region.
    fn group_ranges_by_region(
        &self,
        mut ranges: Vec<kvrpcpb::KeyRange>,
    ) -> BoxStream<'_, Result<(Vec<kvrpcpb::KeyRange>, RegionWithLeader)>> {
        ranges.reverse();
        stream_fn(Some(ranges), move |ranges| {
            let this = self;
            async move {
                let mut ranges = match ranges {
                    None => return Ok(None),
                    Some(r) => r,
                };

                if let Some(range) = ranges.pop() {
                    let start_key: Key = range.start_key.clone().into();
                    let end_key: Key = range.end_key.clone().into();
                    let region = this.region_for_key(&start_key).await?;
                    let region_start = region.start_key();
                    let region_end = region.end_key();
                    let mut grouped = vec![];
                    if !region_end.is_empty() && (end_key > region_end || end_key.is_empty()) {
                        grouped.push(make_key_range(start_key.into(), region_end.clone().into()));
                        ranges.push(make_key_range(region_end.into(), end_key.into()));
                        return Ok(Some((Some(ranges), (grouped, region))));
                    }
                    grouped.push(range);

                    while let Some(range) = ranges.pop() {
                        let start_key: Key = range.start_key.clone().into();
                        let end_key: Key = range.end_key.clone().into();
                        if start_key < region_start || start_key > region_end {
                            ranges.push(range);
                            break;
                        }
                        if !region_end.is_empty() && (end_key > region_end || end_key.is_empty()) {
                            grouped
                                .push(make_key_range(start_key.into(), region_end.clone().into()));
                            ranges.push(make_key_range(region_end.into(), end_key.into()));
                            return Ok(Some((Some(ranges), (grouped, region))));
                        }
                        grouped.push(range);
                    }
                    Ok(Some((Some(ranges), (grouped, region))))
                } else {
                    Ok(None)
                }
            }
        })
        .boxed()
    }

    /// client-go `replicaSelector.updateLeader`: makes `leader` the cached
    /// region's leader. A leader on a store that is not reachable is left for
    /// a later reply; a peer the region does not have invalidates it.
    async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<LeaderUpdate>;

    /// client-go `replicaSelector.onSendSuccess`: a peer that was not the
    /// cached leader served a leader read, so it is the leader.
    async fn switch_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) {
        let _ = self.update_leader(ver_id, leader).await;
    }

    /// Installs region metadata carried by TiKV's `EpochNotMatch` response.
    ///
    /// Custom PD clients that do not own a region cache can retain the
    /// no-op default. The concrete PD client preserves client-go's cache
    /// refresh path by inserting every replacement region before the next
    /// routing attempt.
    async fn update_region_cache(&self, _regions: Vec<RegionWithLeader>) -> Result<()> {
        Ok(())
    }

    /// Refreshes cached bucket metadata from TiKV's
    /// `BucketVersionNotMatch` response. Custom clients without a region
    /// cache retain the source-compatible no-op default.
    async fn update_buckets(&self, _ver_id: RegionVerId, _version: u64, _keys: Vec<Vec<u8>>) {}

    /// client-go `RegionCache.UpdateBucketsIfNeeded`: a response advertised
    /// buckets newer than the request's, so the region is reloaded in the
    /// background. Clients without a region cache ignore it.
    fn update_buckets_if_needed(
        &self,
        _ver_id: RegionVerId,
        _request_version: u64,
        _latest_version: u64,
    ) {
    }

    /// Records TiKV's estimated server queue delay. Custom PD clients that
    /// do not own a region/store cache retain a no-op default.
    fn record_server_load(&self, _store_id: StoreId, _estimated_wait_ms: u32) {}

    /// client-go `Store.EstimatedWaitTime`: how long a request sent to the
    /// store now would wait in its queue. A client without a store cache
    /// knows of no wait.
    fn store_estimated_wait(&self, _store_id: StoreId) -> Duration {
        Duration::ZERO
    }

    /// client-go `RegionCache.LocateRegionByIDFromPD`: the region as PD has it
    /// now, the region cache neither read nor changed.
    async fn region_for_id_from_pd(&self, id: RegionId) -> Result<RegionWithLeader> {
        self.region_for_id(id).await
    }

    /// Remembers the physical proxy that successfully forwarded a logical
    /// leader request. Custom clients without a region cache retain a no-op.
    async fn record_forwarding_proxy(&self, _ver_id: RegionVerId, _store_id: StoreId) {}

    /// Handles a TiKV transport failure after a physical route has been
    /// selected. Returning `true` retains the legacy generic cache eviction;
    /// the concrete PD client checks source store liveness and keeps the
    /// region snapshot so its selector can choose another replica.
    async fn on_send_failure(self: Arc<Self>, _route: Option<&RegionStore>) -> bool {
        true
    }

    async fn invalidate_region_cache(&self, ver_id: RegionVerId);

    /// The refresh of this client's region cache for `store`; `None` for a
    /// client without one.
    fn store_cache_refresher(
        &self,
        _store: crate::tikv::RefreshedStore,
    ) -> Option<Box<dyn crate::tikv::StoreCacheRefresh>> {
        None
    }

    /// Source `InvalidateCachedRegionWithReason`.
    async fn invalidate_cached_region_with_reason(
        &self,
        ver_id: RegionVerId,
        _reason: crate::region_cache::InvalidReason,
    ) {
        self.invalidate_region_cache(ver_id).await;
    }

    async fn invalidate_store_cache(&self, store_id: StoreId);

    /// Closes an address only if its cached connection generation is no newer
    /// than `version`. This prevents an old in-flight request from evicting a
    /// reconnect that has already replaced its pool.
    async fn close_kv_client_addr_ver(&self, _address: &str, _version: u64) {}
}

struct CachedKvClient<C> {
    client: C,
    shared: Arc<dyn KvClient + Send + Sync>,
    version: u64,
}

struct StoreHealthFeedbackRequester<KvC: KvConnect + Clone + Send + Sync + 'static> {
    kv_connect: KvC,
    kv_client_cache: Arc<crossbeam_utils::sync::ShardedLock<crate::util::fx_hash::FxHashMap<String, CachedKvClient<KvC::KvClient>>>>,
    kv_client_versions: Arc<std::sync::RwLock<HashMap<String, u64>>>,
    kv_client_lifecycle: Arc<Mutex<()>>,
    kv_client_closed: Arc<AtomicBool>,
    event_listener: Arc<dyn crate::store::ClientEventListener>,
}

/// client-go `RPCClient.recycleIdleConnArray` for one address: removes the
/// cached pool when its batch loop retired it as idle, and closes it.
fn recycle_idle_kv_client<C: KvClient>(
    cache: &crossbeam_utils::sync::ShardedLock<crate::util::fx_hash::FxHashMap<String, CachedKvClient<C>>>,
    address: &str,
) {
    let retired = {
        let mut cache = cache.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        match cache.get(address) {
            Some(cached) if !cached.client.is_live() => {
                cache.remove(address)
            }
            _ => None,
        }
    };
    if let Some(retired) = retired {
        retired.client.close();
    }
}

impl<KvC: KvConnect + Clone + Send + Sync + 'static> StoreHealthFeedbackRequester<KvC> {
    async fn kv_client(&self, address: &str) -> Result<KvC::KvClient> {
        if self.kv_client_closed.load(Ordering::Acquire) {
            return Err(crate::Error::StringError("rpc client is closed".to_owned()));
        }
        if let Some(cached) = self
            .kv_client_cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(address)
        {
            if cached.client.is_live() {
                return Ok(cached.client.clone());
            }
        }
        let _lifecycle = self.kv_client_lifecycle.lock().await;
        if self.kv_client_closed.load(Ordering::Acquire) {
            return Err(crate::Error::StringError("rpc client is closed".to_owned()));
        }
        if let Some(cached) = self
            .kv_client_cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(address)
        {
            if cached.client.is_live() {
                return Ok(cached.client.clone());
            }
        }
        // client-go `recycleIdleConnArray`: an idle pool is closed by its
        // version (`CloseAddrVer`) and the request gets a new one.
        recycle_idle_kv_client(&self.kv_client_cache, address);
        let client = self.kv_connect.connect(address).await?;
        let version = {
            let mut versions = self
                .kv_client_versions
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let version = versions.get(address).copied().unwrap_or(0).wrapping_add(1);
            versions.insert(address.to_owned(), version);
            version
        };
        let client = client.with_connection_info(address.to_owned(), version);
        client.set_event_listener(self.event_listener.clone());
        let shared: Arc<dyn KvClient + Send + Sync> = Arc::new(client.clone());
        self.kv_client_cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                address.to_owned(),
                CachedKvClient {
                    client: client.clone(),
                    shared,
                    version,
                },
            );
        Ok(client)
    }

    async fn request(&self, address: &str) -> Result<()> {
        let client = self.kv_client(address).await?;
        let response = client
            .dispatch_with_timeout(
                &kvrpcpb::GetHealthFeedbackRequest::default(),
                Some(Duration::from_secs(2)),
            )
            .await?
            .downcast::<kvrpcpb::GetHealthFeedbackResponse>()
            .map_err(|_| {
                crate::Error::StringError(
                    "GetHealthFeedback returned an unexpected response type".to_owned(),
                )
            })?;
        if let Some(region_error) = response.region_error {
            return Err(crate::Error::RegionError(region_error));
        }
        Ok(())
    }
}

/// Cache and transport capabilities for the shared source replica selector.
/// Embedding clients provide canonical store facts; the native sender retains
/// the one request's attempt/error state and owns every routing decision.
/// Native `async fn`s, not `#[async_trait]`: every request routes through
/// these, and a boxed future per call was an allocation per layer (client-go
/// calls the selector's functions directly). The one implementation is
/// concrete, so its futures are `Send` where it is used.
#[doc(hidden)]
#[allow(async_fn_in_trait)]
pub trait ReplicaRouting: PdClient {
    fn forwarding_enabled(&self) -> bool;
    async fn get_store_by_id(&self, id: StoreId) -> Result<()>;
    fn store_liveness(&self, id: StoreId) -> Option<StoreLiveness>;
    fn store_epoch_is_stale(&self, region: &RegionVerId, id: StoreId) -> bool;
    /// Takes over the cached region's current leader, and answers whether
    /// that region is still valid (client-go `Region.isValid`).
    fn refresh_region(&self, region: &mut RegionWithLeader) -> bool;
    /// client-go `storeBlamesRequestGroup`.
    fn store_blames(&self, id: StoreId, resource_group: &str) -> bool;
    /// The leader store as the replica selector reads it: loaded if
    /// unresolved, then `(liveness, epoch_stale)`.
    async fn leader_store_state(
        &self,
        region: &RegionVerId,
        id: StoreId,
    ) -> Result<(Option<StoreLiveness>, bool)> {
        self.get_store_by_id(id).await?;
        Ok((self.store_liveness(id), self.store_epoch_is_stale(region, id)))
    }
    fn estimated_store_wait(&self, id: StoreId) -> Option<Duration>;
    async fn select_mixed_replica(
        &self,
        region: &RegionWithLeader,
        labels: &[metapb::StoreLabel],
        stores: &[u64],
        state: &ReplicaSelectorState,
        selection: MixedReplicaSelection,
    ) -> Result<Option<metapb::Peer>>;
    async fn select_idle_replica(
        &self,
        region: &RegionWithLeader,
        labels: &[metapb::StoreLabel],
        stores: &[u64],
        state: &ReplicaSelectorState,
        busy_threshold: Duration,
    ) -> Result<Option<metapb::Peer>> {
        self.select_mixed_replica(
            region,
            labels,
            stores,
            state,
            MixedReplicaSelection {
                read_type: ReplicaReadType::Follower,
                leader_only: false,
                prefer_leader: false,
                labels_requested: !labels.is_empty(),
                busy_threshold,
            },
        )
        .await
    }
    async fn proxy_for_unavailable_leader(
        &self,
        region: &RegionWithLeader,
        state: &ReplicaSelectorState,
    ) -> Result<Option<metapb::Peer>>;
    async fn map_region_to_route(
        &self,
        region: RegionWithLeader,
        target: metapb::Peer,
        proxy: Option<metapb::Peer>,
    ) -> Result<RegionStore>;
    fn record_store_replica_flow(&self, id: StoreId, destination: ReplicaFlowsType);

    /// client-go `ReplicaSelectLeaderWithProxyStrategy`: while the leader's
    /// store cannot be reached, its requests go through another replica's
    /// store. `None` when the leader needs no proxy, or answered that it is
    /// not the leader.
    async fn route_leader_through_proxy(
        &self,
        region: &RegionWithLeader,
        leader: &metapb::Peer,
        leader_liveness: Option<StoreLiveness>,
        selector_state: &ReplicaSelectorState,
    ) -> Result<Option<RegionStore>> {
        if !self.forwarding_enabled() {
            return Ok(None);
        }
        let Some(proxy) = self.proxy_for_unavailable_leader(region, selector_state).await? else {
            return if source_forwarding_exhausted(leader_liveness, selector_state, leader.id) {
                Err(selector_exhausted_error())
            } else {
                Ok(None)
            };
        };
        // client-go `buildRPCContext`: a proxied leader's store may have
        // failed since the region was cached.
        if self.store_epoch_is_stale(&region.ver_id(), leader.store_id) {
            crate::stats::increment_replica_selector_failure("stale_store");
            self.invalidate_region_cache(region.ver_id()).await;
            return Err(no_candidate_error());
        }
        self.map_region_to_route(region.clone(), leader.clone(), Some(proxy))
            .await
            .map(|route| Some(route.with_source_leader_read()))
    }

    async fn route_leader(
        &self,
        region: RegionWithLeader,
        selector_state: &ReplicaSelectorState,
    ) -> Result<RegionStore> {
        let leader = region
            .leader
            .clone()
            .ok_or_else(|| crate::Error::LeaderNotFound {
                region: region.ver_id(),
            })?;
        let (leader_liveness, _) = self
            .leader_store_state(&region.ver_id(), leader.store_id)
            .await?;
        if let Some(route) = self
            .route_leader_through_proxy(&region, &leader, leader_liveness, selector_state)
            .await?
        {
            return Ok(route);
        }
        self.map_region_to_route(region, leader, None)
            .await
            .map(RegionStore::with_source_leader_read)
    }

    /// client-go `newReplicaSelector` + `next`: reads the request's
    /// replica-read settings and selector state where they are.
    async fn route_replica(
        &self,
        mut region: RegionWithLeader,
        config: &ReplicaReadConfig,
        selector_state: &ReplicaSelectorState,
        request: RouteRequest<'_>,
    ) -> Result<RegionStore> {
        // The NextGen build disables replica routing on its own copy; the
        // classic build reads the request's settings unchanged.
        let config = if cfg!(feature = "nextgen") {
            std::borrow::Cow::Owned(config.clone().for_source_build())
        } else {
            std::borrow::Cow::Borrowed(config)
        };
        let busy_threshold_ms = if selector_state.busy_threshold_disabled() {
            0
        } else {
            config.busy_threshold_ms
        };
        let first_attempt = selector_state.total_attempts() == 0;
        if !self.refresh_region(&mut region) && !selector_state.region_invalidated_for_retry() {
            // Another request, or this one's last reply, found the region out
            // of date: TiKV would only answer `EpochNotMatch`.
            if !first_attempt {
                crate::stats::increment_replica_selector_failure("invalid");
            }
            return Err(no_candidate_error());
        }
        let (leader_liveness, leader_epoch_stale) = match region.leader.as_ref() {
            Some(leader) => {
                self.leader_store_state(&region.ver_id(), leader.store_id)
                    .await?
            }
            None => (None, false),
        };
        let leader_available =
            !leader_epoch_stale && leader_liveness == Some(StoreLiveness::Reachable);
        // client-go `replicaReadType`: a reply that sent the request to the
        // leader replaces the request's own read type.
        let reads_leader = selector_state.reads_leader()
            || (matches!(config.read_type, ReplicaReadType::Leader) && !config.stale_read);
        // client-go `tryOverloadedLeader`: a leader overloaded by this
        // request's own resource group serves its reads itself. A follower
        // read would come back to it as a ReadIndex anyway.
        if request.is_read && !config.stale_read && first_attempt && leader_available {
            if let Some(leader) = region
                .leader
                .clone()
                .filter(|leader| self.store_blames(leader.store_id, request.resource_group))
            {
                crate::stats::increment_noisy_tenant_leader_pinned();
                return self.map_region_to_route(region, leader, None).await.map(|route| {
                    let route = route.with_busy_threshold_disabled();
                    if reads_leader {
                        route.with_source_leader_read()
                    } else {
                        route
                    }
                });
            }
        }
        if reads_leader {
            // The request's own flags, which only the first attempt and a
            // read timeout set (`nextForReplicaReadLeader`).
            let stale_read = config.stale_read && selector_state.leader_retry_is_stale_read();
            let prefers_leader = matches!(config.read_type, ReplicaReadType::PreferLeader)
                && !selector_state.request_is_leader_read();
            let with_request_flags = |route: RegionStore| {
                route
                    .with_busy_threshold(busy_threshold_ms)
                    .with_stale_read(stale_read)
                    .with_prefer_leader_slow_score(prefers_leader)
            };
            if let Some(leader) = region.leader.as_ref() {
                if let Some(route) = self
                    .route_leader_through_proxy(&region, leader, leader_liveness, selector_state)
                    .await?
                {
                    return Ok(with_request_flags(route));
                }
            }
            if let Some(leader) = region.leader.clone().filter(|leader| {
                source_leader_needs_mixed_fallback(
                    leader_epoch_stale,
                    leader_liveness,
                    &selector_state,
                    leader.id,
                )
            }) {
                // `ReplicaSelectMixedStrategy`: any replica this request has
                // not tried, the leader too while its store is not known to
                // be down, or the leader alone for a leader-only read.
                if let Some(peer) = self
                    .select_mixed_replica(
                        &region,
                        &[],
                        &[],
                        selector_state,
                        MixedReplicaSelection {
                            read_type: ReplicaReadType::Follower,
                            leader_only: config.leader_only,
                            prefer_leader: false,
                            labels_requested: false,
                            busy_threshold: Duration::ZERO,
                        },
                    )
                    .await?
                {
                    let route = with_request_flags(self.map_region_to_route(region, peer, None).await?);
                    return Ok(if source_leader_fallback_uses_replica_read(selector_state, leader.id) {
                        // A caller-configured read deadline switches the
                        // source retry to a genuine follower read.
                        route.with_stale_read(false)
                    } else {
                        // Otherwise the replica is asked as the leader: it is
                        // a probe, not a replica read.
                        route.with_force_leader_read()
                    });
                }
                // A leader that was skipped only for the busy-leader probe
                // gets another chance once no other replica is left.
                // Reloading the unchanged region from PD would only resume
                // hammering the same cached leader.
                if source_can_restore_suspect_leader(
                    selector_state,
                    leader.id,
                    leader_epoch_stale,
                    leader_liveness,
                ) {
                    return self.map_region_to_route(region, leader, None).await.map(|route| {
                        with_request_flags(route.with_source_leader_read()).with_restored_suspect_leader()
                    });
                }
                if !selector_state.has_deadline_exceeded() {
                    self.invalidate_region_cache(region.ver_id()).await;
                }
                return Err(selector_exhausted_error());
            }
            if request.is_read && busy_threshold_ms != 0 {
                // The leader's store was resolved by `leader_store_state` above.
                if let Some(leader) = region.leader.clone() {
                    let busy_threshold = Duration::from_millis(u64::from(busy_threshold_ms));
                    if selector_state.is_server_busy(leader.id)
                        || self.estimated_store_wait(leader.store_id) > Some(busy_threshold)
                    {
                        if let Some(follower) = self
                            .select_idle_replica(
                                &region,
                                &[],
                                &[],
                                &selector_state,
                                busy_threshold,
                            )
                            .await?
                        {
                            return self
                                .map_region_to_route(region, follower, None)
                                .await
                                .map(|route| with_request_flags(route).with_idle_replica_read());
                        }
                        return self
                            .map_region_to_route(region, leader, None)
                            .await
                            .map(|route| {
                                with_request_flags(route.with_source_leader_read())
                                    .with_busy_threshold(0)
                                    .with_busy_threshold_disabled()
                            });
                    }
                }
            }
            return match region.leader.clone() {
                Some(leader) => self
                    .map_region_to_route(region, leader, None)
                    .await
                    .map(|route| with_request_flags(route.with_source_leader_read())),
                None => Err(crate::Error::LeaderNotFound {
                    region: region.ver_id(),
                }),
            };
        }
        let read_type = if config.stale_read {
            ReplicaReadType::Mixed
        } else {
            config.read_type
        };
        // client-go's second stale-read attempt probes an untried leader with
        // an ordinary leader read before returning to mixed selection.
        if config.stale_read {
            if let Some(leader) = region
                .leader
                .clone()
                .filter(|leader| {
                    leader_available
                        && selector_state.is_leader_candidate(leader.id)
                        && selector_state.should_probe_stale_leader(leader.id)
                })
            {
                return self
                    .map_region_to_route(region, leader, None)
                    .await
                    .map(|route| route.with_busy_threshold(busy_threshold_ms));
            }
        }
        let peer = self
            .select_mixed_replica(
                &region,
                &config.labels,
                &config.stores,
                &selector_state,
                MixedReplicaSelection {
                    read_type,
                    leader_only: config.leader_only,
                    prefer_leader: config.effective_prefer_leader(),
                    labels_requested: !config.labels.is_empty(),
                    busy_threshold: Duration::ZERO,
                },
            )
            .await?
            .ok_or_else(selector_exhausted_error);
        let peer = match peer {
            Ok(peer) => peer,
            Err(error) => {
                if !selector_state.has_deadline_exceeded() {
                    self.invalidate_region_cache(region.ver_id()).await;
                }
                return Err(error);
            }
        };
        let stale_read = config.stale_read
            && !region
                .leader
                .as_ref()
                .is_some_and(|leader| selector_state.should_retry_stale_as_replica(leader.id));
        if config.effective_prefer_leader() {
            let destination = if region
                .leader
                .as_ref()
                .is_some_and(|leader| leader.id == peer.id)
            {
                ReplicaFlowsType::ToLeader
            } else {
                ReplicaFlowsType::ToFollower
            };
            self.record_store_replica_flow(peer.store_id, destination);
        }
        Ok(self
            .map_region_to_route(region, peer, None)
            .await?
            .with_stale_read(stale_read)
            .with_busy_threshold(busy_threshold_ms)
            .with_prefer_leader_slow_score(matches!(
                config.read_type,
                ReplicaReadType::PreferLeader
            )))
    }
}

impl<KvC, P> ReplicaRouting for PdRpcClient<KvC, P>
where
    KvC: KvConnect + Send + Sync + 'static,
    P: RetryClientTrait + Send + Sync + 'static,
{
    fn forwarding_enabled(&self) -> bool {
        self.enable_forwarding
    }
    async fn get_store_by_id(&self, id: StoreId) -> Result<()> {
        self.region_cache.shared_store_by_id(id).await.map(|_| ())
    }
    fn store_liveness(&self, id: StoreId) -> Option<StoreLiveness> {
        self.region_cache.store_liveness(id)
    }
    fn store_epoch_is_stale(&self, region: &RegionVerId, id: StoreId) -> bool {
        self.region_cache.store_epoch_is_stale(region, id)
    }
    fn refresh_region(&self, region: &mut RegionWithLeader) -> bool {
        self.region_cache.refresh_region(region).0
    }
    fn store_blames(&self, id: StoreId, resource_group: &str) -> bool {
        self.region_cache.store_blames(id, resource_group)
    }
    async fn leader_store_state(
        &self,
        region: &RegionVerId,
        id: StoreId,
    ) -> Result<(Option<StoreLiveness>, bool)> {
        self.region_cache.leader_store_state(region, id).await
    }
    fn estimated_store_wait(&self, id: StoreId) -> Option<Duration> {
        self.region_cache.estimated_store_wait(id)
    }
    async fn select_mixed_replica(
        &self,
        region: &RegionWithLeader,
        labels: &[metapb::StoreLabel],
        stores: &[u64],
        state: &ReplicaSelectorState,
        selection: MixedReplicaSelection,
    ) -> Result<Option<metapb::Peer>> {
        // Follower and mixed selection is off the leader route every write
        // takes: behind one box, its future is not part of every route's.
        Box::pin(self.region_cache.select_mixed_replica(region, labels, stores, state, selection))
            .await
    }
    async fn proxy_for_unavailable_leader(
        &self,
        region: &RegionWithLeader,
        state: &ReplicaSelectorState,
    ) -> Result<Option<metapb::Peer>> {
        // Forwarding is off the common route: behind one box (see above).
        Box::pin(self.region_cache.proxy_for_unavailable_leader(region, state)).await
    }
    async fn map_region_to_route(
        &self,
        region: RegionWithLeader,
        target: metapb::Peer,
        proxy: Option<metapb::Peer>,
    ) -> Result<RegionStore> {
        PdRpcClient::map_region_to_route(self, region, target, proxy).await
    }
    fn record_store_replica_flow(&self, id: StoreId, destination: ReplicaFlowsType) {
        self.region_cache.record_store_replica_flow(id, destination);
    }
}

/// This client converts requests for the logical TiKV cluster into requests
/// for a single TiKV store using PD and internal logic.
pub struct PdRpcClient<
    KvC: KvConnect + Send + Sync + 'static = TikvConnect,
    P = RetryClient<Cluster>,
> {
    pd: Arc<P>,
    kv_connect: KvC,
    kv_client_cache: Arc<crossbeam_utils::sync::ShardedLock<crate::util::fx_hash::FxHashMap<String, CachedKvClient<KvC::KvClient>>>>,
    kv_client_versions: Arc<std::sync::RwLock<HashMap<String, u64>>>,
    kv_client_lifecycle: Arc<Mutex<()>>,
    kv_client_closed: Arc<AtomicBool>,
    close_complete: tokio::sync::OnceCell<()>,
    keyspace_meta: Option<keyspacepb::KeyspaceMeta>,
    enable_forwarding: bool,
    zone_label: String,
    security_mgr: Arc<SecurityManager>,
    region_cache: Arc<RegionCache<CodecPdClient<P>>>,
}

const HEALTH_SERVING: i32 = 1;
const HEALTH_UNKNOWN: i32 = 0;
const HEALTH_SERVICE_UNKNOWN: i32 = 3;
const STORE_RE_RESOLVE_INTERVAL: Duration = Duration::from_secs(30);
static STORE_LIVENESS_TIMEOUT_NANOS: AtomicU64 = AtomicU64::new(1_000_000_000);
static STORE_LIVENESS_FLIGHTS: LazyLock<
    Mutex<HashMap<String, watch::Receiver<Option<StoreLiveness>>>>,
> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Sets the process-wide timeout for probing a TiKV store after a send
/// failure. Existing clients observe the new value on their next probe,
/// matching client-go's `SetStoreLivenessTimeout` contract.
pub fn set_store_liveness_timeout(timeout: Duration) {
    STORE_LIVENESS_TIMEOUT_NANOS.store(
        timeout.as_nanos().min(u128::from(u64::MAX)) as u64,
        Ordering::Release,
    );
}

/// Returns the current process-wide TiKV store-liveness probe timeout.
pub fn get_store_liveness_timeout() -> Duration {
    Duration::from_nanos(STORE_LIVENESS_TIMEOUT_NANOS.load(Ordering::Acquire))
}

fn source_health_status_liveness(status: i32) -> StoreLiveness {
    match status {
        HEALTH_SERVING => StoreLiveness::Reachable,
        HEALTH_UNKNOWN | HEALTH_SERVICE_UNKNOWN => StoreLiveness::Unknown,
        _ => StoreLiveness::Unreachable,
    }
}

/// client-go `invokeKVStatusAPI`.
async fn probe_store_liveness(
    security_mgr: Arc<SecurityManager>,
    target: String,
    timeout: Duration,
) -> StoreLiveness {
    let started = gostd::time::Instant::now();
    let liveness = invoke_kv_status_api(security_mgr, &target, timeout).await;
    crate::stats::observe_kv_status(&target, liveness == StoreLiveness::Reachable, started.elapsed());
    liveness
}

async fn invoke_kv_status_api(
    security_mgr: Arc<SecurityManager>,
    target: &str,
    timeout: Duration,
) -> StoreLiveness {
    let request = async {
        let channel = match security_mgr.connect(target, |channel| channel).await {
            Ok(channel) => channel,
            Err(error) => {
                log::info!(
                    store = target,
                    error:% = error;
                    "[health check] create grpc connection failed"
                );
                return StoreLiveness::Unreachable;
            }
        };
        let status = match crate::pd::service_discovery::health_check(channel, timeout).await {
            Ok(status) => status,
            Err(error) => {
                log::info!(
                    store = target,
                    error:% = crate::Error::from(error);
                    "[health check] check health error"
                );
                return StoreLiveness::Unreachable;
            }
        };
        let liveness = source_health_status_liveness(status);
        match liveness {
            StoreLiveness::Unknown => {
                log::info!(store = target; "[health check] check health returns unknown")
            }
            StoreLiveness::Unreachable => log::info!(
                status = health_serving_status_name(status);
                "[health check] service not serving"
            ),
            StoreLiveness::Reachable => {}
        }
        liveness
    };
    match crate::go::transport::timeout(timeout, request).await {
        Ok(liveness) => liveness,
        Err(_) => {
            log::info!(
                store = target,
                error = "context deadline exceeded";
                "[health check] check health error"
            );
            StoreLiveness::Unreachable
        }
    }
}

/// Go `healthpb.HealthCheckResponse_ServingStatus.String()`.
fn health_serving_status_name(status: i32) -> String {
    match status {
        0 => "UNKNOWN".to_owned(),
        1 => "SERVING".to_owned(),
        2 => "NOT_SERVING".to_owned(),
        3 => "SERVICE_UNKNOWN".to_owned(),
        status => status.to_string(),
    }
}

async fn request_store_liveness_singleflight<F, Fut>(target: String, probe: F) -> StoreLiveness
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = StoreLiveness> + Send + 'static,
{
    let mut receiver = {
        let mut flights = STORE_LIVENESS_FLIGHTS.lock().await;
        if let Some(receiver) = flights.get(&target) {
            receiver.clone()
        } else {
            let (sender, receiver) = watch::channel(None);
            flights.insert(target.clone(), receiver.clone());
            let flight_target = target.clone();
            crate::go::spawn(async move {
                let liveness = probe().await;
                let _ = sender.send(Some(liveness));
                STORE_LIVENESS_FLIGHTS.lock().await.remove(&flight_target);
            });
            receiver
        }
    };
    loop {
        if let Some(liveness) = *receiver.borrow() {
            return liveness;
        }
        if receiver.changed().await.is_err() {
            return StoreLiveness::Unknown;
        }
    }
}

/// `store-liveness-timeout`, which bounds a health probe's connection and
/// check: Go `time.ParseDuration`. A negative one has expired already.
fn configured_store_liveness_timeout(value: &str) -> Result<Duration> {
    let nanos = parse_go_duration(value).map_err(|error| {
        crate::Error::StringError(format!("invalid store-liveness-timeout: {error}"))
    })?;
    Ok(Duration::from_nanos(u64::try_from(nanos).unwrap_or(0)))
}

impl<KvC, P> PdRpcClient<KvC, P>
where
    KvC: KvConnect + Send + Sync + 'static,
    P: RetryClientTrait + Send + Sync + 'static,
{
    /// The clients of `pb_stores`.
    async fn store_clients(&self, pb_stores: Vec<metapb::Store>) -> Result<Vec<Store>> {
        let mut stores = Vec::with_capacity(pb_stores.len());
        for store in pb_stores {
            let client = self.kv_client(&store.address).await?;
            client.set_event_listener(self.region_cache.client_event_listener());
            let mut target = Store::new(Arc::new(client))
                .with_target(store.address.clone())
                .with_metadata(&store);
            if target.endpoint_type == crate::store::EndpointType::TiFlash
                && !target.peer_address.is_empty()
                && target.peer_address != target.target
            {
                let safe_ts_client = self.kv_client(&target.peer_address).await?;
                safe_ts_client.set_event_listener(self.region_cache.client_event_listener());
                target = target.with_safe_ts_client(Arc::new(safe_ts_client));
            }
            stores.push(target);
        }
        Ok(stores)
    }

    /// Returns the live region cache shared by this client's request plans.
    /// Existing and future requests observe mutations through the returned
    /// `Arc`, matching client-go's `KVStore.GetRegionCache` ownership.
    pub fn region_cache(&self) -> Arc<RegionCache<CodecPdClient<P>>> {
        self.region_cache.clone()
    }

    /// Returns the cached shared trait-object client for `address`.
    /// Every cached `PdRpcClient` connection attaches the region-cache event
    /// listener once on dial (mirroring client-go `NewKVStore`).
    async fn shared_kv_client_with_listener(
        &self,
        address: &str,
    ) -> Result<Arc<dyn KvClient + Send + Sync>> {
        if self.kv_client_closed.load(Ordering::Acquire) {
            return Err(crate::Error::StringError("rpc client is closed".to_owned()));
        }
        if let Some(cached) = self.cached_kv_client(address) {
            return Ok(cached);
        }
        // A dial is the cold path: behind one box, its future is not part of
        // every routed request's.
        Box::pin(self.kv_client_with_store_type_entry(address, crate::store::EndpointType::TiKv))
            .await
            .map(|(_, shared)| shared)
    }

    /// The live client cached for `address` (client-go `getConnPool`'s map
    /// hit), `None` when it must be dialled again.
    fn cached_kv_client(&self, address: &str) -> Option<Arc<dyn KvClient + Send + Sync>> {
        let cache = self
            .kv_client_cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cached = cache.get(address)?;
        (cached.client.is_live()).then(|| Arc::clone(&cached.shared))
    }

    /// The route to `target_peer` through `physical` (the target itself, or a
    /// forwarding proxy), as client-go fills an `RPCContext`.
    #[allow(clippy::too_many_arguments)]
    fn route_through(
        region: RegionWithLeader,
        kv_client: Arc<dyn KvClient + Send + Sync>,
        target_peer: metapb::Peer,
        target: crate::region_cache::RouteTarget,
        physical_store_id: StoreId,
        physical_endpoint_type: crate::store::EndpointType,
        physical_address: crate::store::StoreAddr,
        forwarded_host: Option<crate::store::StoreAddr>,
    ) -> RegionStore {
        let mut route = RegionStore::new(region, kv_client)
            .with_target(physical_address)
            .with_physical_store(physical_store_id, physical_endpoint_type)
            .with_target_peer(target_peer)
            .with_access_index(target.access_index)
            .with_resource_control_access_location_type(target.access_location)
            .with_store_token_count(target.token_count);
        if let Some(health_status) = target.health_status {
            route = route.with_health_status(health_status);
        }
        if let Some(forwarded_host) = forwarded_host {
            route = route.with_forwarded_host(forwarded_host);
        }
        route
    }

    /// client-go `getRPCContext` for `tikvrpc.TiFlash`: the region's next
    /// TiFlash peer, or the region's miss where it has none. Write nodes are
    /// skipped: with disaggregated TiFlash the caller finds its own stores.
    async fn route_tiflash(&self, region: RegionWithLeader) -> Result<RegionStore> {
        let filter = crate::region_cache::TiFlashLabelFilter::NoWriteNode;
        match self.region_cache.get_tiflash_rpc_context(&region, true, filter).await? {
            Ok((peer, store)) => {
                self.map_region_to_route_with_target_store(region, peer, Arc::new(store), None)
                    .await
            }
            Err(_unavailable) => Err(crate::Error::EntryNotFoundInRegionCache),
        }
    }

    /// client-go `RegionCache.GetTiKVRPCContext` for the route almost every
    /// request takes: the cached region's leader, its store resolved and
    /// reachable, its connection open, all read without waiting. It is
    /// [`ReplicaRouting::route_replica`]'s answer for the inputs it accepts,
    /// and gives `region` back for every other input, which `route_replica`
    /// then routes. It accepts only inputs on which `route_replica` reaches
    /// its final leader branch (or its forced-leader branch) and
    /// builds the route without a proxy:
    /// - forwarding disabled;
    /// - a leader read, not stale (after NextGen's `for_source_build`), so not
    ///   the stale/mixed/follower selection below the leader branch;
    /// - a leader peer whose store the cache has resolved (the
    ///   `leader_store_state` it would load is the one read here);
    /// - unless the forced-leader branch applies (it routes to the leader
    ///   before any other check), none of the leader branch's detours: the
    ///   mixed fallback (`source_leader_needs_mixed_fallback`), a busy
    ///   leader under a read's busy threshold (`is_server_busy` or an
    ///   estimated wait above it, the busy branch's own test; a leader that
    ///   is not busy falls through it to the leader) and the busy-leader
    ///   probe (`!leader_only && should_probe_busy_leader`);
    /// - the leader store and its connection cached (`route_target`'s and
    ///   `shared_kv_client_with_listener`'s cache hits).
    pub(crate) fn cached_leader_route(
        &self,
        mut region: RegionWithLeader,
        config: &ReplicaReadConfig,
        selector_state: &ReplicaSelectorState,
        request: RouteRequest<'_>,
    ) -> std::result::Result<RegionStore, RegionWithLeader> {
        let (read_type, stale_read, configured_busy_threshold_ms) = if cfg!(feature = "nextgen") {
            (ReplicaReadType::Leader, false, 0)
        } else {
            (config.read_type, config.stale_read, config.busy_threshold_ms)
        };
        if self.enable_forwarding
            || !(selector_state.reads_leader()
                || (matches!(read_type, ReplicaReadType::Leader) && !stale_read))
            || self.kv_client_closed.load(Ordering::Acquire)
        {
            return Err(region);
        }
        let (true, leader_epoch) = self.region_cache.refresh_region(&mut region) else {
            return Err(region);
        };
        let Some(leader) = region.leader.as_ref() else {
            return Err(region);
        };
        let busy_threshold_ms = if selector_state.busy_threshold_disabled() {
            0
        } else {
            configured_busy_threshold_ms
        };
        let Some(Ok((leader_liveness, leader_epoch_stale))) =
            self.region_cache.cached_store_state(leader.store_id, leader_epoch)
        else {
            return Err(region);
        };
        if source_leader_needs_mixed_fallback(
            leader_epoch_stale,
            leader_liveness,
            selector_state,
            leader.id,
        ) || (request.is_read
            && busy_threshold_ms != 0
            && (selector_state.is_server_busy(leader.id)
                || self.region_cache.estimated_store_wait(leader.store_id)
                    > Some(Duration::from_millis(u64::from(busy_threshold_ms)))))
            || (!config.leader_only && selector_state.should_probe_busy_leader(leader.id))
        {
            return Err(region);
        }
        let Some(Ok(target)) =
            self.region_cache.cached_route_target(&region, leader, &self.zone_label)
        else {
            return Err(region);
        };
        let Some(kv_client) = self.cached_kv_client(&target.address) else {
            return Err(region);
        };
        // A leader overloaded by this request's own group: `route_replica`
        // steers the first attempt.
        if request.is_read
            && target.health_status.is_some_and(|health| health.blames(request.resource_group))
            && !stale_read
            && selector_state.total_attempts() == 0
        {
            return Err(region);
        }
        let leader = leader.clone();
        let (store_id, endpoint_type, address) =
            (target.store_id, target.endpoint_type, target.address.clone());
        Ok(Self::route_through(
            region,
            kv_client,
            leader,
            target,
            store_id,
            endpoint_type,
            address,
            None,
        )
        .with_source_leader_read()
        .with_stale_read(stale_read && selector_state.leader_retry_is_stale_read())
        .with_prefer_leader_slow_score(
            matches!(read_type, ReplicaReadType::PreferLeader)
                && !selector_state.request_is_leader_read(),
        )
        .with_busy_threshold(busy_threshold_ms))
    }

    /// Builds the physical route selected by `internal/locate` state.
    ///
    /// The request context always names `target_peer`. If `proxy_peer` is
    /// present, the connection instead targets that proxy and carries the
    /// logical target address in forwarding metadata, exactly as client-go's
    /// `RPCContext` does.
    pub(crate) async fn map_region_to_route(
        &self,
        region: RegionWithLeader,
        target_peer: metapb::Peer,
        proxy_peer: Option<metapb::Peer>,
    ) -> Result<RegionStore> {
        let target = self
            .region_cache
            .route_target(&region, &target_peer, &self.zone_label)
            .await?;
        self.map_region_to_route_with_target_parts(region, target_peer, target, proxy_peer)
            .await
    }

    async fn map_region_to_route_with_target_store(
        &self,
        region: RegionWithLeader,
        target_peer: metapb::Peer,
        target_store: Arc<metapb::Store>,
        proxy_peer: Option<metapb::Peer>,
    ) -> Result<RegionStore> {
        let target =
            self.region_cache
                .route_target_of(&region, &target_peer, &target_store, &self.zone_label);
        self.map_region_to_route_with_target_parts(region, target_peer, target, proxy_peer)
            .await
    }

    async fn map_region_to_route_with_target_parts(
        &self,
        region: RegionWithLeader,
        target_peer: metapb::Peer,
        target: crate::region_cache::RouteTarget,
        proxy_peer: Option<metapb::Peer>,
    ) -> Result<RegionStore> {
        // A forwarded request is sent to the proxy, carrying the target's
        // address as its forwarding host (client-go `RPCContext.ProxyAddr`).
        let (physical_store_id, physical_endpoint_type, physical_address, forwarded_host) =
            match proxy_peer {
                Some(proxy_peer) => {
                    let proxy = self
                        .region_cache
                        .shared_store_by_id(proxy_peer.store_id)
                        .await?;
                    (
                        proxy.id,
                        crate::store::EndpointType::from_store(&proxy),
                        crate::store::StoreAddr::new(&proxy.address),
                        Some(target.address.clone()),
                    )
                }
                None => (target.store_id, target.endpoint_type, target.address.clone(), None),
            };
        let kv_client = self
            .shared_kv_client_with_listener(&physical_address)
            .await?;
        Ok(Self::route_through(
            region,
            kv_client,
            target_peer,
            target,
            physical_store_id,
            physical_endpoint_type,
            physical_address,
            forwarded_host,
        ))
    }

    async fn request_store_liveness(&self, route: &RegionStore) -> StoreLiveness {
        if route.physical_endpoint_type != crate::store::EndpointType::TiKv
            || route.target.is_empty()
        {
            return StoreLiveness::Unknown;
        }
        let Some(physical_store_id) = route.physical_store_id else {
            return StoreLiveness::Unknown;
        };
        if self.region_cache.store_resolve_state(physical_store_id)
            != Some(crate::region_cache::StoreResolveState::Resolved)
        {
            return StoreLiveness::Unknown;
        }
        let timeout = get_store_liveness_timeout();
        if timeout.is_zero() {
            return StoreLiveness::Unreachable;
        }
        let target = route.target.to_string();
        let probe_target = target.clone();
        let security_mgr = self.security_mgr.clone();
        request_store_liveness_singleflight(target, move || {
            probe_store_liveness(security_mgr, probe_target, timeout)
        })
        .await
    }

    fn start_store_health_check_loop(self: Arc<Self>, store_id: StoreId, route: RegionStore) {
        let client = Arc::downgrade(&self);
        let cache = self.region_cache.clone();
        let spawned = cache.spawn_background_task(move |cancellation| async move {
            let mut route = route;
            let mut last_resolve = std::time::Instant::now();
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => {
                        if let Some(client) = client.upgrade() {
                            client.region_cache.finish_store_health_check(store_id);
                        }
                        return;
                    }
                    _ = crate::go::transport::sleep(Duration::from_secs(1)) => {}
                }
                let Some(client) = client.upgrade() else {
                    return;
                };
                if client.kv_client_closed.load(Ordering::Acquire) {
                    client.region_cache.finish_store_health_check(store_id);
                    return;
                }
                if last_resolve.elapsed() > STORE_RE_RESOLVE_INTERVAL {
                    last_resolve = std::time::Instant::now();
                    match client.region_cache.refresh_store_by_id(store_id).await {
                        Ok(Some(store)) => {
                            let endpoint_type = crate::store::EndpointType::from_store(&store);
                            route.target = store.address.into();
                            route.physical_endpoint_type = endpoint_type;
                        }
                        Ok(None) => {
                            let state = client
                                .region_cache
                                .store_resolve_state(store_id)
                                .map_or_else(|| "unresolved".to_owned(), |state| state.to_string());
                            log::info!(
                                storeID = store_id,
                                addr = route.target.as_str(),
                                state = state.as_str();
                                "[health check] store is invalid(tombstone or removed), stop checking"
                            );
                            client.region_cache.finish_store_health_check(store_id);
                            return;
                        }
                        Err(error) => log::warn!(
                            error:% = error;
                            "[health check] failed to re-resolve unhealthy store"
                        ),
                    }
                }
                let liveness = client.request_store_liveness(&route).await;
                client.region_cache.set_store_liveness(store_id, liveness);
                if liveness == StoreLiveness::Reachable {
                    log::info!(storeID = store_id; "[health check] store became reachable");
                    client.region_cache.finish_store_health_check(store_id);
                    return;
                }
            }
        });
        if !spawned {
            self.region_cache.finish_store_health_check(store_id);
        }
    }
}

#[async_trait]
impl<KvC, P> PdClient for PdRpcClient<KvC, P>
where
    KvC: KvConnect + Send + Sync + 'static,
    P: RetryClientTrait + Send + Sync + 'static,
{
    type KvClient = KvC::KvClient;

    fn store_cache_refresher(
        &self,
        store: crate::tikv::RefreshedStore,
    ) -> Option<Box<dyn crate::tikv::StoreCacheRefresh>> {
        Some(Box::new(crate::tikv::StoreCacheRefresher::new(self.region_cache(), store)))
    }

    async fn split_regions(
        self: Arc<Self>,
        split_keys: Vec<Vec<u8>>,
        retry_limit: u64,
    ) -> Result<Vec<u64>> {
        Ok(self
            .region_cache
            .split_regions(split_keys, retry_limit)
            .await?
            .regions_id)
    }

    async fn map_region_to_store(&self, region: RegionWithLeader) -> Result<RegionStore> {
        self.route_leader(region, &ReplicaSelectorState::default())
            .await
    }

    async fn on_send_failure(self: Arc<Self>, route: Option<&RegionStore>) -> bool {
        let Some(route) = route else {
            return true;
        };
        crate::stats::count_region_cache_operation("send_fail", true);
        let Some(store_id) = route.physical_store_id else {
            return true;
        };
        if route.physical_endpoint_type == crate::store::EndpointType::TiFlash {
            self.region_cache
                .on_send_fail_for_tiflash(
                    &route.region_with_leader.ver_id(),
                    store_id,
                    route.region_with_leader.region.peers.len(),
                    false,
                    Some("send request fail"),
                    true,
                )
                .await;
            return false;
        }
        let liveness = self.request_store_liveness(route).await;
        self.region_cache.set_store_liveness(store_id, liveness);
        let tikv_replica_count = self
            .region_cache
            .tikv_replica_count(&route.region_with_leader);
        if source_should_invalidate_store_after_send_failure(
            self.enable_forwarding,
            liveness,
            route,
            tikv_replica_count,
        ) {
            self.region_cache
                .invalidate_store_epoch_for_region(&route.region_with_leader.ver_id(), store_id)
                .await;
        }
        if liveness != StoreLiveness::Reachable
            && route.physical_endpoint_type != crate::store::EndpointType::TiKv
        {
            log::info!(
                storeID = store_id,
                addr = route.target.as_str();
                "[health check] skip running health check loop for non-tikv store"
            );
        }
        if liveness != StoreLiveness::Reachable
            && route.physical_endpoint_type == crate::store::EndpointType::TiKv
            && self.region_cache.begin_store_health_check(store_id)
        {
            self.clone()
                .start_store_health_check_loop(store_id, route.clone());
        }
        // `replicaSelector.onSendFailure` preserves the region snapshot. Its
        // per-request attempts and the resulting liveness state choose the
        // next candidate; evicting the entire region here is Rust-only
        // behavior that discards that source selector state.
        false
    }

    fn map_region_to_store_with_replica(
        &self,
        region: RegionWithLeader,
        config: &ReplicaReadConfig,
        selector_state: &ReplicaSelectorState,
        request: RouteRequest<'_>,
    ) -> impl Future<Output = Result<RegionStore>> + Send {
        if request.endpoint_type == crate::store::EndpointType::TiFlash {
            return futures::future::Either::Right(futures::future::Either::Right(Box::pin(
                self.route_tiflash(region),
            )));
        }
        // The leader route every write and most reads take is a plain
        // function (client-go `GetTiKVRPCContext`); any other route is
        // `route_replica`'s, boxed: its state (the replica selection, the
        // store and client lookups) held inline cost every statement 2.6 KB
        // of stack, where client-go's selector lives on the heap.
        match self.cached_leader_route(region, config, selector_state, request) {
            Ok(route) => futures::future::Either::Left(std::future::ready(Ok(route))),
            Err(region) => {
                futures::future::Either::Right(futures::future::Either::Left(Box::pin(self.route_replica(
                    region,
                    config,
                    selector_state,
                    request,
                ))))
            }
        }
    }

    fn region_for_key(&self, key: &Key) -> impl Future<Output = Result<RegionWithLeader>> + Send {
        self.region_cache.get_region_by_key(key)
    }

    fn region_for_key_blocking(&self, key: &Key) -> Result<RegionWithLeader> {
        self.region_cache.get_region_by_key_blocking(key)
    }

    fn cached_region_for_key(&self, key: &Key) -> Option<RegionWithLeader> {
        self.region_cache.get_cached_region_by_key(key)
    }

    fn cached_region(&self, ver_id: &RegionVerId) -> Option<RegionWithLeader> {
        self.region_cache.cached_region(ver_id)
    }

    async fn region_for_end_key(&self, key: &Key) -> Result<RegionWithLeader> {
        self.region_cache.get_region_by_end_key(key).await
    }

    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        self.region_cache.get_region_by_id(id).await
    }

    async fn batch_load_regions_from_key(
        &self,
        key: &Key,
        count: usize,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        self.region_cache
            .batch_load_regions_from_key(key.clone(), count, backoffer)
            .await
    }

    async fn get_all_stores(&self) -> Result<Vec<metapb::Store>> {
        self.pd.clone().get_all_stores().await
    }

    async fn batch_scan_regions(
        &self,
        ranges: Vec<pdpb::KeyRange>,
        limit: usize,
        options: crate::pd::retry::RegionScanOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        self.region_cache
            .pd_client()
            .batch_scan_regions(ranges, limit, options)
            .await
    }

    async fn all_stores(&self) -> Result<Vec<Store>> {
        let pb_stores = self.region_cache.read_through_all_stores().await?;
        self.store_clients(pb_stores).await
    }

    async fn cached_data_stores(&self) -> Result<Vec<Store>> {
        self.store_clients(self.region_cache.cached_data_stores()).await
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        self.pd.clone().get_timestamp().await
    }

    // Written out: forwarding needs no future of its own.
    fn get_timestamp_async<'async_trait>(
        self: Arc<Self>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Timestamp>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        Arc::clone(&self.pd).get_timestamp_async()
    }

    async fn cluster_id(&self) -> u64 {
        self.pd.cluster_id().await
    }

    async fn get_min_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        self.pd.clone().get_min_timestamp().await
    }

    async fn set_external_timestamp(self: Arc<Self>, timestamp: u64) -> Result<()> {
        self.pd.clone().set_external_timestamp(timestamp).await
    }

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        self.pd.clone().get_external_timestamp().await
    }

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<bool> {
        self.pd.clone().update_safepoint(safepoint).await
    }

    /// pd-client `UpdateGCSafePoint`: a keyspace client updates its own
    /// keyspace's safe point (`UpdateGCSafePointV2`).
    async fn update_safepoint_value(self: Arc<Self>, safepoint: u64) -> Result<u64> {
        let keyspace_id = self.gc_keyspace_id()?;
        if keyspace_id != crate::request::NULL_KEYSPACE_ID {
            return self
                .pd
                .clone()
                .update_gc_safe_point_v2(keyspace_id, safepoint)
                .await;
        }
        self.pd.clone().update_safepoint_value(safepoint).await
    }

    async fn update_service_gc_safe_point(
        self: Arc<Self>,
        service_id: &str,
        ttl: i64,
        safe_point: u64,
    ) -> Result<u64> {
        let keyspace_id = self.gc_keyspace_id()?;
        if keyspace_id != crate::request::NULL_KEYSPACE_ID {
            return self
                .pd
                .clone()
                .update_service_safe_point_v2(keyspace_id, service_id.to_owned(), ttl, safe_point)
                .await;
        }
        self.pd
            .clone()
            .update_service_gc_safe_point(service_id.to_owned(), ttl, safe_point)
            .await
    }

    async fn get_all_keyspaces(
        &self,
        start_id: u32,
        limit: u32,
    ) -> Result<Vec<keyspacepb::KeyspaceMeta>> {
        self.pd.get_all_keyspaces(start_id, limit).await
    }

    async fn get_gc_state(self: Arc<Self>) -> Result<pdpb::GcState> {
        self.pd
            .clone()
            .get_gc_state(self.gc_keyspace_id()?)
            .await?
            .gc_state
            .ok_or_else(|| {
                crate::Error::StringError("PD GetGCState response has no state".to_owned())
            })
    }

    async fn advance_transaction_safe_point(
        self: Arc<Self>,
        target: u64,
    ) -> Result<pdpb::AdvanceTxnSafePointResponse> {
        self.pd
            .clone()
            .advance_txn_safe_point(self.gc_keyspace_id()?, target)
            .await
    }

    async fn advance_gc_safe_point(
        self: Arc<Self>,
        target: u64,
    ) -> Result<pdpb::AdvanceGcSafePointResponse> {
        self.pd
            .clone()
            .advance_gc_safe_point(self.gc_keyspace_id()?, target)
            .await
    }

    async fn set_keyspace_gc_barrier(
        self: Arc<Self>,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: Duration,
    ) -> Result<pdpb::GcBarrierInfo> {
        let ttl_seconds = round_up_duration_to_seconds(ttl);
        self.pd
            .clone()
            .set_gc_barrier(keyspace_id, barrier_id.to_owned(), barrier_ts, ttl_seconds)
            .await?
            .new_barrier_info
            .ok_or_else(|| {
                crate::Error::StringError("PD SetGCBarrier response has no barrier".to_owned())
            })
    }

    async fn delete_keyspace_gc_barrier(self: Arc<Self>, keyspace_id: u32, barrier_id: &str) -> Result<()> {
        self.pd
            .clone()
            .delete_gc_barrier(keyspace_id, barrier_id.to_owned())
            .await
            .map(|_| ())
    }

    async fn scatter_regions(
        self: Arc<Self>,
        region_ids: Vec<u64>,
        group: Option<String>,
    ) -> Result<pdpb::ScatterRegionResponse> {
        self.pd
            .clone()
            .scatter_regions(region_ids, group.unwrap_or_default())
            .await
    }

    async fn get_operator(self: Arc<Self>, region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        self.pd.clone().get_operator(region_id).await
    }

    async fn pd_get_region(self: Arc<Self>, key: Vec<u8>) -> Result<Option<RegionWithLeader>> {
        match self.pd.clone().get_region(key).await {
            Ok(region) => Ok(Some(region)),
            Err(crate::Error::RegionForKeyNotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn pd_get_region_by_id(self: Arc<Self>, region_id: u64) -> Result<Option<RegionWithLeader>> {
        match self.pd.clone().get_region_by_id(region_id).await {
            Ok(region) => Ok(Some(region)),
            Err(crate::Error::RegionNotFoundInResponse { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn pd_scan_regions(
        self: Arc<Self>,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: usize,
    ) -> Result<Vec<RegionWithLeader>> {
        self.pd.clone().scan_regions(start_key, end_key, limit, Default::default()).await
    }

    async fn pd_batch_scan_regions(
        self: Arc<Self>,
        ranges: Vec<pdpb::KeyRange>,
        limit: usize,
        options: crate::pd::retry::RegionScanOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        self.pd.clone().batch_scan_regions(ranges, limit, options).await
    }

    async fn list_region_ids_in_key_range(&self, start_key: Key, end_key: Key) -> Result<Vec<RegionId>> {
        self.region_cache.list_region_ids_in_key_range(start_key, end_key).await
    }

    async fn pd_get_store(self: Arc<Self>, store_id: u64) -> Result<Option<metapb::Store>> {
        self.pd.clone().get_store(store_id).await
    }

    async fn pd_scatter_regions_skip_store_limit(
        self: Arc<Self>,
        region_ids: Vec<u64>,
    ) -> Result<pdpb::ScatterRegionResponse> {
        self.pd.clone().scatter_regions_skip_store_limit(region_ids).await
    }

    async fn pd_scatter_region(self: Arc<Self>, region_id: u64) -> Result<pdpb::ScatterRegionResponse> {
        self.pd.clone().scatter_region(region_id).await
    }

    async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<LeaderUpdate> {
        self.region_cache.update_leader(ver_id, leader).await
    }

    async fn switch_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) {
        self.region_cache.switch_leader(&ver_id, leader);
    }

    async fn update_region_cache(&self, regions: Vec<RegionWithLeader>) -> Result<()> {
        for region in regions {
            let region = self.region_cache.prepare_region_from_pd(region).await?;
            self.region_cache.add_region(region).await;
        }
        Ok(())
    }

    async fn update_buckets(&self, ver_id: RegionVerId, version: u64, keys: Vec<Vec<u8>>) {
        self.region_cache
            .update_buckets(ver_id, version, keys)
            .await;
    }

    fn update_buckets_if_needed(
        &self,
        ver_id: RegionVerId,
        request_version: u64,
        latest_version: u64,
    ) {
        self.region_cache
            .update_buckets_if_needed(ver_id, request_version, latest_version);
    }

    fn record_server_load(&self, store_id: StoreId, estimated_wait_ms: u32) {
        self.region_cache
            .record_server_load(store_id, estimated_wait_ms);
    }

    fn store_estimated_wait(&self, store_id: StoreId) -> Duration {
        self.region_cache.estimated_store_wait(store_id).unwrap_or_default()
    }

    async fn region_for_id_from_pd(&self, id: RegionId) -> Result<RegionWithLeader> {
        self.region_cache.load_region_by_id_from_pd(id).await
    }

    async fn record_forwarding_proxy(&self, ver_id: RegionVerId, store_id: StoreId) {
        self.region_cache
            .set_region_proxy_store(&ver_id, Some(store_id))
            .await;
    }

    async fn invalidate_region_cache(&self, ver_id: RegionVerId) {
        self.region_cache.invalidate_region_cache(ver_id).await
    }

    async fn invalidate_cached_region_with_reason(
        &self,
        ver_id: RegionVerId,
        reason: crate::region_cache::InvalidReason,
    ) {
        self.region_cache
            .invalidate_cached_region_with_reason(ver_id, reason)
            .await
    }

    async fn invalidate_store_cache(&self, store_id: StoreId) {
        let store = self.region_cache.invalidate_store_cache(store_id).await;
        if let Some(store) = store {
            self.close_cached_kv_client_addr_ver(&store.address, u64::MAX)
                .await;
        }
    }

    async fn close_kv_client_addr_ver(&self, address: &str, version: u64) {
        self.close_cached_kv_client_addr_ver(address, version).await;
    }

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.pd.load_keyspace(keyspace).await
    }

    async fn close(&self) {
        PdRpcClient::close(self).await;
    }

    async fn kv_client(&self, address: &str) -> Result<KvC::KvClient> {
        PdRpcClient::kv_client(self, address).await
    }

    async fn kv_client_with_store_type(
        &self,
        address: &str,
        store_type: crate::store::EndpointType,
    ) -> Result<KvC::KvClient> {
        PdRpcClient::kv_client_with_store_type(self, address, store_type).await
    }

    async fn get_tiflash_compute_stores(&self) -> Result<Vec<metapb::Store>> {
        self.region_cache.get_tiflash_compute_stores().await
    }

    fn invalidate_tiflash_compute_stores(&self) {
        self.region_cache.invalidate_tiflash_compute_stores();
    }

    async fn on_send_fail_for_tiflash(
        &self,
        ver_id: &RegionVerId,
        store_id: StoreId,
        previous_peer_count: usize,
        schedule_reload: bool,
        error: Option<&str>,
        skip_switch_peer_log: bool,
    ) {
        // The coprocessor's `OnSendFailForBatchRegions` counts each region.
        crate::stats::count_region_cache_operation("send_fail", true);
        self.region_cache
            .on_send_fail_for_tiflash(
                ver_id,
                store_id,
                previous_peer_count,
                schedule_reload,
                error,
                skip_switch_peer_log,
            )
            .await;
    }

    async fn get_tiflash_rpc_context(
        &self,
        region: &RegionWithLeader,
        load_balance: bool,
        filter: crate::region_cache::TiFlashLabelFilter,
    ) -> Result<
        std::result::Result<
            (metapb::Peer, metapb::Store),
            crate::region_cache::TiFlashRpcContextUnavailableDetail,
        >,
    > {
        self.region_cache
            .get_tiflash_rpc_context(region, load_balance, filter)
            .await
    }

    async fn get_all_valid_tiflash_stores(
        &self,
        ver_id: &RegionVerId,
        current_store: StoreId,
        filter: crate::region_cache::TiFlashLabelFilter,
    ) -> (Vec<StoreId>, Vec<StoreId>) {
        self.region_cache
            .get_all_valid_tiflash_stores(ver_id, current_store, filter)
            .await
    }

    fn get_tiflash_stores(
        &self,
        filter: crate::region_cache::TiFlashLabelFilter,
    ) -> Vec<metapb::Store> {
        self.region_cache.get_tiflash_stores(filter)
    }

    async fn load_regions_in_key_range(
        &self,
        start_key: Key,
        end_key: Key,
        backoffer: &mut crate::retry::RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        self.region_cache
            .load_regions_in_key_range(start_key, end_key, backoffer)
            .await
    }

    async fn locate_key_range(
        &self,
        start_key: Key,
        end_key: Key,
        backoffer: &mut crate::retry::RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        self.region_cache
            .locate_key_range(start_key, end_key, backoffer)
            .await
    }

    async fn batch_load_regions_with_key_range(
        &self,
        start_key: Key,
        end_key: Key,
        count: usize,
        backoffer: &mut crate::retry::RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        self.region_cache
            .batch_load_regions_with_key_range(start_key, end_key, count, backoffer)
            .await
    }

    fn get_stores_by_type(
        &self,
        endpoint_type: crate::store::EndpointType,
    ) -> Option<Vec<metapb::Store>> {
        Some(self.region_cache.cached_stores_by_type(endpoint_type))
    }
}

impl PdRpcClient<TikvConnect, Cluster> {
    pub async fn connect(
        pd_endpoints: &[String],
        config: Config,
        enable_codec: bool,
    ) -> Result<PdRpcClient> {
        let mode = if enable_codec {
            KeyMode::Txn
        } else {
            KeyMode::Raw
        };
        Self::connect_with_codec_config(pd_endpoints, config, PdCodecConfig::V1(mode)).await
    }

    pub async fn connect_with_keyspace(
        pd_endpoints: &[String],
        config: Config,
        mode: KeyMode,
        keyspace_name: String,
    ) -> Result<PdRpcClient> {
        Self::connect_with_codec_config(
            pd_endpoints,
            config,
            PdCodecConfig::V2 {
                mode,
                keyspace_name,
            },
        )
        .await
    }

    async fn connect_with_codec_config(
        pd_endpoints: &[String],
        config: Config,
        codec_config: PdCodecConfig,
    ) -> Result<PdRpcClient> {
        let enable_preload = config.enable_preload;
        let regions_refresh_interval = config.regions_refresh_interval;
        let stores_refresh_interval = config.stores_refresh_interval;
        let initial_keyspace_name = match &codec_config {
            PdCodecConfig::V1(_) => None,
            PdCodecConfig::V2 { keyspace_name, .. } => Some(build_keyspace_name(keyspace_name)),
        };
        let client = PdRpcClient::new_with_codec_resolver(
            config.clone(),
            |security_mgr| TikvConnect::from_config(security_mgr, &config),
            |security_mgr| async move {
                let mut options = super::opt::Options::new();
                options.timeout = config.timeout;
                options.enable_forwarding = config.enable_forwarding;
                RetryClient::connect_with_options(
                    pd_endpoints,
                    security_mgr,
                    options,
                    initial_keyspace_name.as_deref(),
                )
                .await
            },
            move |pd| async move {
                match codec_config {
                    PdCodecConfig::V1(mode) => Ok((PdRegionCodec::v1(mode), None)),
                    PdCodecConfig::V2 {
                        mode,
                        keyspace_name: _,
                    } => {
                        let meta = pd.initial_keyspace().cloned().ok_or_else(|| {
                            crate::internal_err!("V2 PD initialization omitted keyspace metadata")
                        })?;
                        let keyspace_id = match keyspace_from_pd_meta(&meta)? {
                            Keyspace::Enable { keyspace_id } => keyspace_id,
                            _ => {
                                unreachable!("PD metadata always constructs a numeric V2 keyspace")
                            }
                        };
                        Ok((PdRegionCodec::v2(mode, keyspace_id)?, Some(meta)))
                    }
                }
            },
        )
        .await?;
        client
            .start_region_cache_workers(
                enable_preload,
                regions_refresh_interval,
                stores_refresh_interval,
            )
            .await;
        Ok(client)
    }
}

#[derive(Clone, Debug)]
enum PdCodecConfig {
    V1(KeyMode),
    V2 {
        mode: KeyMode,
        keyspace_name: String,
    },
}

impl<KvC: KvConnect + Send + Sync + 'static> PdRpcClient<KvC, RetryClient<Cluster>> {
    /// Go `pd.Client.GetServiceDiscovery`: this client's PD membership, the
    /// leader first, for `pd_http::new_client_with_service_discovery`.
    pub fn get_service_discovery(&self) -> Arc<dyn crate::pd::http::ServiceDiscovery> {
        self.pd.get_service_discovery()
    }
}

impl<KvC: KvConnect + Send + Sync + 'static, P> PdRpcClient<KvC, P> {
    pub(crate) async fn advance_transaction_safe_point_for_keyspace(
        &self,
        keyspace_id: u32,
        target: u64,
    ) -> Result<pdpb::AdvanceTxnSafePointResponse>
    where
        P: Send + Sync + 'static,
        P: RetryClientTrait,
    {
        self.pd
            .clone()
            .advance_txn_safe_point(keyspace_id, target)
            .await
    }

    /// pd-client `GetAllMembers` (Go `store.GetPDClient().GetAllMembers`).
    pub async fn get_all_members(&self) -> Result<pdpb::GetMembersResponse>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.pd.clone().get_all_members().await
    }

    /// pd-client `StoreGlobalConfig`.
    pub async fn store_global_config(
        &self,
        config_path: String,
        changes: Vec<pdpb::GlobalConfigItem>,
    ) -> Result<()>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.pd
            .clone()
            .store_global_config(config_path, changes)
            .await
    }

    /// pd-client `ListResourceGroups` within this client's keyspace.
    pub async fn list_resource_groups(
        &self,
        with_ru_stats: bool,
    ) -> Result<Vec<crate::proto::resource_manager::ResourceGroup>>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        let keyspace_id = self.gc_keyspace_id()?;
        self.pd
            .clone()
            .list_resource_groups(keyspace_id, with_ru_stats)
            .await
    }

    /// pd-client `AddResourceGroup` within this client's keyspace.
    pub async fn add_resource_group(
        &self,
        group: crate::proto::resource_manager::ResourceGroup,
    ) -> Result<String>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        let keyspace_id = self.gc_keyspace_id()?;
        self.pd
            .clone()
            .put_resource_group(keyspace_id, group, true)
            .await
    }

    /// pd-client `ModifyResourceGroup` within this client's keyspace.
    pub async fn modify_resource_group(
        &self,
        group: crate::proto::resource_manager::ResourceGroup,
    ) -> Result<String>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        let keyspace_id = self.gc_keyspace_id()?;
        self.pd
            .clone()
            .put_resource_group(keyspace_id, group, false)
            .await
    }

    /// pd-client `DeleteResourceGroup` within this client's keyspace.
    pub async fn delete_resource_group(&self, name: &str) -> Result<String>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        let keyspace_id = self.gc_keyspace_id()?;
        self.pd
            .clone()
            .delete_resource_group(keyspace_id, name.to_owned())
            .await
    }

    /// pd-client `GetResourceGroup` within this client's keyspace; `None`
    /// when PD answers without a group.
    pub async fn get_resource_group(
        &self,
        name: &str,
        with_ru_stats: bool,
    ) -> Result<Option<crate::proto::resource_manager::ResourceGroup>>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        let keyspace_id = self.gc_keyspace_id()?;
        self.pd
            .clone()
            .get_resource_group(keyspace_id, name.to_owned(), with_ru_stats)
            .await
    }

    /// pd-client `AcquireTokenBuckets` over the resource manager token stream.
    pub async fn acquire_token_buckets(
        &self,
        request: crate::proto::resource_manager::TokenBucketsRequest,
    ) -> Result<Vec<crate::proto::resource_manager::TokenBucketResponse>>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.pd.clone().acquire_token_buckets(request).await
    }

    /// pd-client `LoadResourceGroups`: every resource group stored under this
    /// client's keyspace settings prefix, and the meta storage revision.
    /// Values that do not decode are skipped.
    pub async fn load_resource_groups(
        &self,
    ) -> Result<(Vec<crate::proto::resource_manager::ResourceGroup>, i64)>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        use prost::Message as _;
        let prefix = super::resource_manager_client::group_settings_path_prefix_bytes(
            self.gc_keyspace_id()?,
        );
        let resp = self
            .meta_storage_get(&prefix, &[super::opt::with_prefix()])
            .await?;
        let header = resp.header.clone().unwrap_or_default();
        if let Some(error) = header.error {
            return Err(crate::Error::StringError(error.message));
        }
        let groups = resp
            .kvs
            .iter()
            .filter_map(|item| {
                crate::proto::resource_manager::ResourceGroup::decode(item.value.as_slice()).ok()
            })
            .collect();
        Ok((groups, header.revision))
    }

    /// pd-client meta storage `Get`.
    pub async fn meta_storage_get(
        &self,
        key: &[u8],
        opts: &[super::opt::MetaStorageOption],
    ) -> Result<crate::proto::meta_storagepb::GetResponse>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.pd
            .clone()
            .meta_storage_get(super::meta_storage_client::get_request(key, opts))
            .await
    }

    /// pd-client meta storage `Put`.
    pub async fn meta_storage_put(
        &self,
        key: &[u8],
        value: &[u8],
        opts: &[super::opt::MetaStorageOption],
    ) -> Result<crate::proto::meta_storagepb::PutResponse>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.pd
            .clone()
            .meta_storage_put(super::meta_storage_client::put_request(key, value, opts))
            .await
    }

    /// pd-client meta storage `Watch`; the channel closes when the watch
    /// stream ends or the receiver is dropped.
    pub async fn meta_storage_watch(
        &self,
        key: &[u8],
        opts: &[super::opt::MetaStorageOption],
    ) -> Result<tokio::sync::mpsc::Receiver<super::metastorage::WatchResponse>>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.pd
            .clone()
            .meta_storage_watch(super::meta_storage_client::watch_request(key, opts))
            .await
    }

    /// The PD client's options (pd-client `UpdateOption`): TSO follower
    /// proxy, batch wait, RPC concurrency, follower handle.
    pub fn pd_options(&self) -> Option<std::sync::Arc<super::opt::Options>>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.pd.options()
    }

    fn gc_keyspace_id(&self) -> Result<u32> {
        match self.keyspace_meta.as_ref() {
            Some(meta) => match keyspace_from_pd_meta(meta)? {
                Keyspace::Enable { keyspace_id } => Ok(keyspace_id),
                _ => Ok(crate::request::NULL_KEYSPACE_ID),
            },
            None => Ok(crate::request::NULL_KEYSPACE_ID),
        }
    }

    async fn close_cached_kv_client_addr_ver(&self, address: &str, version: u64) {
        let _lifecycle = self.kv_client_lifecycle.lock().await;
        let retired = {
            let mut cache = self
                .kv_client_cache
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match cache.get(address) {
                Some(cached) if cached.version <= version => cache.remove(address),
                _ => None,
            }
        };
        if let Some(retired) = retired {
            retired.client.close();
        }
    }

    pub async fn new<PdFut, MakeKvC, MakePd>(
        config: Config,
        kv_connect: MakeKvC,
        pd: MakePd,
        enable_codec: bool,
    ) -> Result<PdRpcClient<KvC, P>>
    where
        P: Send + Sync + 'static,
        PdFut: Future<Output = Result<P>>,
        MakeKvC: FnOnce(Arc<SecurityManager>) -> KvC,
        MakePd: FnOnce(Arc<SecurityManager>) -> PdFut,
    {
        let mode = if enable_codec {
            KeyMode::Txn
        } else {
            KeyMode::Raw
        };
        let client = Self::new_with_codec_resolver(config, kv_connect, pd, move |_| async move {
            Ok((PdRegionCodec::v1(mode), None))
        })
        .await?;
        client.region_cache.start_background_gc();
        Ok(client)
    }

    /// client-go `tikv.NewKVStore`'s client half over a PD client the caller
    /// already holds -- an embedded store's or a mock's -- with the TiKV
    /// clients `kv_connect` opens: the region cache, store clients and routing
    /// are this client's own, whatever answers PD. With `config.keyspace` the
    /// codec is that keyspace's API V2 one, loaded from `pd`, as client-go's
    /// `NewCodecPDClientWithKeyspace`; without, API V1.
    pub async fn new_with_pd_client(
        config: Config,
        kv_connect: KvC,
        pd: Arc<P>,
        enable_codec: bool,
    ) -> Result<PdRpcClient<KvC, P>>
    where
        KvC: Clone,
        P: RetryClientTrait + Send + Sync + 'static,
    {
        let (enable_preload, regions_refresh_interval, stores_refresh_interval) = (
            config.enable_preload,
            config.regions_refresh_interval,
            config.stores_refresh_interval,
        );
        let mode = if enable_codec {
            KeyMode::Txn
        } else {
            KeyMode::Raw
        };
        let keyspace_name = config.keyspace.as_deref().map(build_keyspace_name);
        let security_mgr = Self::configured_security(&config)?;
        let client = Self::assemble(
            config,
            security_mgr,
            |_| kv_connect,
            pd,
            move |pd| async move {
                let Some(name) = keyspace_name else {
                    return Ok((PdRegionCodec::v1(mode), None));
                };
                let meta = pd.load_keyspace(&name).await?;
                let keyspace_id = match keyspace_from_pd_meta(&meta)? {
                    Keyspace::Enable { keyspace_id } => keyspace_id,
                    _ => unreachable!("PD metadata always constructs a numeric V2 keyspace"),
                };
                Ok((PdRegionCodec::v2(mode, keyspace_id)?, Some(meta)))
            },
        )
        .await?;
        client
            .start_region_cache_workers(
                enable_preload,
                regions_refresh_interval,
                stores_refresh_interval,
            )
            .await;
        Ok(client)
    }

    /// client-go `NewRegionCache`'s background work, which `NewKVStore`
    /// starts whatever PD client it is given: the optional preload, the
    /// region refresh (or cache GC), store health feedback and store
    /// maintenance.
    async fn start_region_cache_workers(
        &self,
        enable_preload: bool,
        regions_refresh_interval: u64,
        stores_refresh_interval: u64,
    ) where
        KvC: Clone,
        P: RetryClientTrait + Send + Sync + 'static,
    {
        if enable_preload {
            let mut backoffer =
                RetryBackoffer::new(crate::async_util::Cancellation::background(), 20_000);
            log::info!("preload region index start");
            if let Err(error) = self.region_cache.refresh_region_index(&mut backoffer).await {
                log::error!(error:% = error; "refresh region index failed");
            }
            log::info!("preload region index finish");
        }
        if regions_refresh_interval > 0 {
            self.region_cache
                .start_background_refresh(Duration::from_secs(regions_refresh_interval));
        } else {
            self.region_cache.start_background_gc();
        }
        let health_feedback_requester = Arc::new(StoreHealthFeedbackRequester {
            kv_connect: self.kv_connect.clone(),
            kv_client_cache: self.kv_client_cache.clone(),
            kv_client_versions: self.kv_client_versions.clone(),
            kv_client_lifecycle: self.kv_client_lifecycle.clone(),
            kv_client_closed: self.kv_client_closed.clone(),
            event_listener: self.region_cache.client_event_listener(),
        });
        self.region_cache
            .set_health_feedback_callback(Arc::new(move |address| {
                let requester = health_feedback_requester.clone();
                Box::pin(async move { requester.request(&address).await })
            }));
        self.region_cache
            .start_background_store_maintenance(Duration::from_secs(stores_refresh_interval));
    }

    fn configured_security(config: &Config) -> Result<Arc<SecurityManager>> {
        let security_mgr = Arc::new(
            config
                .security_manager()
                .map_err(|error| crate::Error::StringError(error.to_string()))?,
        );
        set_store_liveness_timeout(configured_store_liveness_timeout(
            &config.tikv_client.store_liveness_timeout,
        )?);
        Ok(security_mgr)
    }

    async fn new_with_codec_resolver<PdFut, CodecFut, MakeKvC, MakePd, ResolveCodec>(
        config: Config,
        kv_connect: MakeKvC,
        pd: MakePd,
        resolve_codec: ResolveCodec,
    ) -> Result<PdRpcClient<KvC, P>>
    where
        P: Send + Sync + 'static,
        PdFut: Future<Output = Result<P>>,
        CodecFut: Future<Output = Result<(PdRegionCodec, Option<keyspacepb::KeyspaceMeta>)>>,
        MakeKvC: FnOnce(Arc<SecurityManager>) -> KvC,
        MakePd: FnOnce(Arc<SecurityManager>) -> PdFut,
        ResolveCodec: FnOnce(Arc<P>) -> CodecFut,
    {
        let security_mgr = Self::configured_security(&config)?;
        let pd = Arc::new(pd(security_mgr.clone()).await?);
        Self::assemble(config, security_mgr, kv_connect, pd, resolve_codec).await
    }

    async fn assemble<CodecFut, MakeKvC, ResolveCodec>(
        config: Config,
        security_mgr: Arc<SecurityManager>,
        kv_connect: MakeKvC,
        pd: Arc<P>,
        resolve_codec: ResolveCodec,
    ) -> Result<PdRpcClient<KvC, P>>
    where
        P: Send + Sync + 'static,
        CodecFut: Future<Output = Result<(PdRegionCodec, Option<keyspacepb::KeyspaceMeta>)>>,
        MakeKvC: FnOnce(Arc<SecurityManager>) -> KvC,
        ResolveCodec: FnOnce(Arc<P>) -> CodecFut,
    {
        let (region_codec, keyspace_meta) = resolve_codec(pd.clone()).await?;
        let kv_connect = kv_connect(security_mgr.clone());
        let kv_connect = match &region_codec {
            PdRegionCodec::V1(_) => kv_connect,
            PdRegionCodec::V2(codec) => kv_connect.with_keyspace_id(codec.keyspace_id()),
        };
        let kv_client_cache = Default::default();
        let kv_client_versions = Default::default();
        let kv_client_lifecycle = Default::default();
        let kv_client_closed = Default::default();
        crate::kv::STORE_LIMIT.store(config.tikv_client.store_limit, Ordering::Relaxed);
        let codec_pd = Arc::new(CodecPdClient::new(pd.clone(), region_codec));
        let region_cache = Arc::new(RegionCache::new(codec_pd).with_keyspace(
            keyspace_meta
                .as_ref()
                .map_or_else(String::new, |meta| meta.name.clone()),
        ));
        let client = PdRpcClient {
            pd: pd.clone(),
            kv_client_cache,
            kv_client_versions,
            kv_client_lifecycle,
            kv_client_closed,
            close_complete: tokio::sync::OnceCell::new(),
            kv_connect,
            keyspace_meta,
            enable_forwarding: config.enable_forwarding,
            zone_label: config.zone_label,
            security_mgr,
            region_cache,
        };
        Ok(client)
    }

    /// client-go `codec.GetKeyspaceMeta()` of the PD client's codec: the
    /// keyspace this client was connected for, `None` for API V1.
    pub fn keyspace_meta(&self) -> Option<&keyspacepb::KeyspaceMeta> {
        self.keyspace_meta.as_ref()
    }

    pub(crate) async fn kv_client(&self, address: &str) -> Result<KvC::KvClient>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.kv_client_with_store_type(address, crate::store::EndpointType::TiKv)
            .await
    }

    /// The cached client for `address`, dialled for `store_type` on a miss.
    pub(crate) async fn kv_client_with_store_type(
        &self,
        address: &str,
        store_type: crate::store::EndpointType,
    ) -> Result<KvC::KvClient>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        self.kv_client_with_store_type_entry(address, store_type)
            .await
            .map(|(client, _)| client)
    }

    async fn kv_client_with_store_type_entry(
        &self,
        address: &str,
        store_type: crate::store::EndpointType,
    ) -> Result<(KvC::KvClient, Arc<dyn KvClient + Send + Sync>)>
    where
        P: RetryClientTrait + Send + Sync + 'static,
    {
        if self.kv_client_closed.load(Ordering::Acquire) {
            return Err(crate::Error::StringError("rpc client is closed".to_owned()));
        }
        if let Some(cached) = self
            .kv_client_cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(address)
        {
            if cached.client.is_live() {
                return Ok((cached.client.clone(), Arc::clone(&cached.shared)));
            }
        }
        let _lifecycle = self.kv_client_lifecycle.lock().await;
        if self.kv_client_closed.load(Ordering::Acquire) {
            return Err(crate::Error::StringError("rpc client is closed".to_owned()));
        }
        if let Some(cached) = self
            .kv_client_cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(address)
        {
            if cached.client.is_live() {
                return Ok((cached.client.clone(), Arc::clone(&cached.shared)));
            }
        }
        // client-go `recycleIdleConnArray`: an idle pool is closed by its
        // version (`CloseAddrVer`) and the request gets a new one.
        recycle_idle_kv_client(&self.kv_client_cache, address);
        let client = self
            .kv_connect
            .connect_with_store_type(address, store_type)
            .await?;
        let version = {
            let mut versions = self
                .kv_client_versions
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let version = versions.get(address).copied().unwrap_or(0).wrapping_add(1);
            versions.insert(address.to_owned(), version);
            version
        };
        let client = client.with_connection_info(address.to_owned(), version);
        // Mirror client-go `NewKVStore`: every connection dialed by the store
        // attaches the region-cache event listener once on dial so a caller
        // dialing via `kv_client()` before routed requests never leaves the
        // cached entry without health-feedback callbacks.
        client.set_event_listener(self.region_cache.client_event_listener());
        let shared: Arc<dyn KvClient + Send + Sync> = Arc::new(client.clone());
        self.kv_client_cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                address.to_owned(),
                CachedKvClient {
                    client: client.clone(),
                    shared: Arc::clone(&shared),
                    version,
                },
            );
        Ok((client, shared))
    }

    #[cfg(test)]
    async fn invalidate_kv_client_cache(&self, address: &str) {
        self.close_cached_kv_client_addr_ver(address, u64::MAX)
            .await;
    }

    /// Joins region-cache work, retires TiKV clients, then closes PD/TSO, as in
    /// client-go KVStore.Close. Every caller waits for the same completed close.
    pub async fn close(&self)
    where
        P: Send + Sync + 'static,
        P: RetryClientTrait,
    {
        self.kv_client_closed.store(true, Ordering::Release);
        self.close_complete
            .get_or_init(|| async {
                self.region_cache.close_background_task().await;
                {
                    let _lifecycle = self.kv_client_lifecycle.lock().await;
                    let retired = self
                        .kv_client_cache
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .drain()
                        .map(|(_, cached)| cached.client)
                        .collect::<Vec<_>>();
                    for client in retired {
                        client.close();
                    }
                }
                self.pd.close().await;
            })
            .await;
    }
}

/// `ReplicaSelectLeaderStrategy` gives a healthy cached leader one send. Once
/// that replica is exhausted, `nextForReplicaReadLeader` falls through to the
/// mixed strategy and probes a follower with leader-read context. A hintless
/// NotLeader reaches the same fallback after its scheduling backoff.
fn source_leader_falls_back_to_follower(
    selector_state: &ReplicaSelectorState,
    leader_peer_id: u64,
) -> bool {
    !selector_state.is_leader_selectable(leader_peer_id)
}

fn source_leader_needs_mixed_fallback(
    leader_epoch_stale: bool,
    leader_liveness: Option<StoreLiveness>,
    selector_state: &ReplicaSelectorState,
    leader_peer_id: u64,
) -> bool {
    leader_epoch_stale
        || leader_liveness != Some(StoreLiveness::Reachable)
        || source_leader_falls_back_to_follower(selector_state, leader_peer_id)
}

fn source_can_restore_suspect_leader(
    selector_state: &ReplicaSelectorState,
    leader_peer_id: u64,
    leader_epoch_stale: bool,
    leader_liveness: Option<StoreLiveness>,
) -> bool {
    selector_state.should_probe_busy_leader(leader_peer_id)
        && selector_state.is_leader_candidate(leader_peer_id)
        && !leader_epoch_stale
        && leader_liveness == Some(StoreLiveness::Reachable)
}

fn source_forwarding_exhausted(
    leader_liveness: Option<StoreLiveness>,
    selector_state: &ReplicaSelectorState,
    leader_peer_id: u64,
) -> bool {
    leader_liveness != Some(StoreLiveness::Reachable)
        && !selector_state.has_no_leader(leader_peer_id)
}

fn source_should_invalidate_store_after_send_failure(
    forwarding_enabled: bool,
    liveness: StoreLiveness,
    route: &RegionStore,
    tikv_replica_count: usize,
) -> bool {
    if liveness == StoreLiveness::Reachable {
        return false;
    }
    let direct_cached_leader = route.source_leader_read
        && route.forwarded_host.is_empty()
        && route
            .target_peer
            .as_ref()
            .zip(route.region_with_leader.leader.as_ref())
            .is_some_and(|(target, leader)| {
                target.id == leader.id
                    && route.physical_store_id == Some(target.store_id)
                    && route.physical_endpoint_type == crate::store::EndpointType::TiKv
            });
    let can_retry_with_proxy = forwarding_enabled
        && liveness == StoreLiveness::Unreachable
        && direct_cached_leader
        && tikv_replica_count > 1;
    !can_retry_with_proxy
}

fn source_leader_fallback_uses_replica_read(
    selector_state: &ReplicaSelectorState,
    leader_peer_id: u64,
) -> bool {
    selector_state.deadline_exceeded(leader_peer_id)
}

/// client-go `replicaSelector.next` with no replica left to try.
fn selector_exhausted_error() -> crate::Error {
    crate::stats::increment_replica_selector_failure("exhausted");
    no_candidate_error()
}

/// client-go `SendReqCtx` with no RPC context: the request is answered
/// `EpochNotMatch` without being sent, and its caller splits it again.
pub(crate) fn no_candidate_error() -> crate::Error {
    crate::Error::RegionError(Box::new(errorpb::Error {
        epoch_not_match: Some(errorpb::EpochNotMatch::default()),
        ..Default::default()
    }))
}

fn make_key_range(start_key: Vec<u8>, end_key: Vec<u8>) -> kvrpcpb::KeyRange {
    let mut key_range = kvrpcpb::KeyRange::default();
    key_range.start_key = start_key;
    key_range.end_key = end_key;
    key_range
}

/// pd-client `roundUpDurationToSeconds`: whole seconds, rounded up; Go's
/// longest duration means "never expires".
pub(crate) fn round_up_duration_to_seconds(d: Duration) -> i64 {
    if d.as_nanos() >= i64::MAX as u128 {
        return i64::MAX;
    }
    d.as_secs() as i64 + i64::from(d.subsec_nanos() != 0)
}

#[cfg(test)]
mod duration_tests {
    use super::*;

    /// pd-client `roundUpDurationToSeconds`.
    #[test]
    fn a_barriers_ttl_is_rounded_up_to_seconds() {
        for (ttl, seconds) in [
            (Duration::ZERO, 0),
            (Duration::from_nanos(1), 1),
            (Duration::from_millis(500), 1),
            (Duration::from_secs(1), 1),
            (Duration::from_millis(1001), 2),
            (Duration::from_nanos(i64::MAX as u64), i64::MAX),
            (Duration::MAX, i64::MAX),
        ] {
            assert_eq!(round_up_duration_to_seconds(ttl), seconds, "{ttl:?}");
        }
    }
}

#[cfg(test)]
mod access_path_tests;

#[cfg(test)]
pub mod test {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use futures::executor;
    use futures::executor::block_on;

    use super::*;
    use crate::mock::*;

    // Pool-only tests have no PD worker. Keep their adapter explicit now that
    // public close also closes the PD owner.
    #[async_trait]
    impl RetryClientTrait for RetryClient<MockCluster> {
        async fn cluster_id(&self) -> u64 {
            0
        }

        async fn get_region(self: Arc<Self>, _: Vec<u8>) -> Result<RegionWithLeader> {
            unreachable!("pool-only fixture")
        }
        async fn get_prev_region(self: Arc<Self>, _: Vec<u8>) -> Result<RegionWithLeader> {
            unreachable!("pool-only fixture")
        }
        async fn get_region_by_id(self: Arc<Self>, _: RegionId) -> Result<RegionWithLeader> {
            unreachable!("pool-only fixture")
        }
        async fn get_store(self: Arc<Self>, _: StoreId) -> Result<Option<metapb::Store>> {
            unreachable!("pool-only fixture")
        }
        async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
            unreachable!("pool-only fixture")
        }
        async fn get_timestamp(self: Arc<Self>) -> Result<pdpb::Timestamp> {
            unreachable!("pool-only fixture")
        }
        async fn update_safepoint(self: Arc<Self>, _: u64) -> Result<bool> {
            unreachable!("pool-only fixture")
        }
        async fn load_keyspace(&self, _: &str) -> Result<keyspacepb::KeyspaceMeta> {
            unreachable!("pool-only fixture")
        }
    }
    use crate::pd::RetryClient;
    use crate::store::{KvClient, KvConnect, Request};
    use crate::Config;

    #[test]
    fn source_exhausted_or_hintless_leader_falls_back_to_a_follower_probe() {
        let mut selector_state = ReplicaSelectorState::default();
        assert!(!source_leader_falls_back_to_follower(&selector_state, 11));

        for _ in 0..9 {
            selector_state.record_attempt(11);
        }
        assert!(!source_leader_falls_back_to_follower(&selector_state, 11));
        selector_state.record_attempt(11);
        assert!(source_leader_falls_back_to_follower(&selector_state, 11));

        let mut hintless = ReplicaSelectorState::default();
        hintless.mark_no_leader(11);
        assert!(source_leader_falls_back_to_follower(&hintless, 11));
        assert!(!source_leader_falls_back_to_follower(&hintless, 12));

        let mut deadline = ReplicaSelectorState::default();
        deadline.record_attempt(11);
        deadline.mark_deadline_exceeded(11);
        assert!(source_leader_falls_back_to_follower(&deadline, 11));
        assert!(source_leader_fallback_uses_replica_read(&deadline, 11));
        assert!(!source_leader_fallback_uses_replica_read(&hintless, 11));
    }

    #[test]
    fn source_unavailable_leader_uses_mixed_selection() {
        let state = ReplicaSelectorState::default();
        assert!(!source_leader_needs_mixed_fallback(
            false,
            Some(StoreLiveness::Reachable),
            &state,
            11,
        ));
        for liveness in [
            None,
            Some(StoreLiveness::Unknown),
            Some(StoreLiveness::Unreachable),
        ] {
            assert!(source_leader_needs_mixed_fallback(
                false, liveness, &state, 11,
            ));
        }
        assert!(source_leader_needs_mixed_fallback(
            true,
            Some(StoreLiveness::Reachable),
            &state,
            11,
        ));
    }

    #[test]
    fn source_busy_probe_restores_only_an_eligible_reachable_leader() {
        let mut selector_state = ReplicaSelectorState::default();
        selector_state.record_attempt(11);
        selector_state.record_attempt(11);
        selector_state.record_busy_leader(11);
        selector_state.record_busy_leader(11);

        assert!(source_leader_falls_back_to_follower(&selector_state, 11));
        assert!(source_can_restore_suspect_leader(
            &selector_state,
            11,
            false,
            Some(StoreLiveness::Reachable),
        ));
        assert!(!source_can_restore_suspect_leader(
            &selector_state,
            11,
            true,
            Some(StoreLiveness::Reachable),
        ));
        assert!(!source_can_restore_suspect_leader(
            &selector_state,
            11,
            false,
            Some(StoreLiveness::Unreachable),
        ));
        assert!(!source_can_restore_suspect_leader(
            &selector_state,
            12,
            false,
            Some(StoreLiveness::Reachable),
        ));

        selector_state.mark_deadline_exceeded(11);
        assert!(!source_can_restore_suspect_leader(
            &selector_state,
            11,
            false,
            Some(StoreLiveness::Reachable),
        ));
    }

    #[test]
    fn source_forwarding_exhausts_only_after_every_unavailable_leader_proxy() {
        let clean = ReplicaSelectorState::default();
        for liveness in [
            None,
            Some(StoreLiveness::Unknown),
            Some(StoreLiveness::Unreachable),
        ] {
            assert!(source_forwarding_exhausted(liveness, &clean, 11));
        }
        assert!(!source_forwarding_exhausted(Some(StoreLiveness::Reachable), &clean, 11));

        let mut hintless = ReplicaSelectorState::default();
        hintless.mark_no_leader(11);
        assert!(!source_forwarding_exhausted(Some(StoreLiveness::Unreachable), &hintless, 11));
    }

    #[test]
    fn source_direct_unreachable_leader_preserves_store_epoch_for_forwarding() {
        let leader = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let follower = metapb::Peer {
            id: 12,
            store_id: 2,
            ..Default::default()
        };
        let mut region = RegionWithLeader::default();
        region.region.id = 1;
        region.region.peers = vec![leader.clone(), follower.clone()];
        region.leader = Some(leader.clone());
        let direct_leader = RegionStore::new(region, Arc::new(MockKvClient::default()))
            .with_target_peer(leader.clone())
            .with_physical_store(leader.store_id, crate::store::EndpointType::TiKv)
            .with_source_leader_read();

        assert!(!source_should_invalidate_store_after_send_failure(
            true,
            StoreLiveness::Unreachable,
            &direct_leader,
            2,
        ));
        for (forwarding, liveness, route, replicas) in [
            (false, StoreLiveness::Unreachable, direct_leader.clone(), 2),
            (true, StoreLiveness::Unknown, direct_leader.clone(), 2),
            (true, StoreLiveness::Unreachable, direct_leader.clone(), 1),
            (
                true,
                StoreLiveness::Unreachable,
                direct_leader.clone().with_forwarded_host("leader-address"),
                2,
            ),
            (
                true,
                StoreLiveness::Unreachable,
                direct_leader.clone().with_target_peer(follower),
                2,
            ),
        ] {
            assert!(source_should_invalidate_store_after_send_failure(
                forwarding, liveness, &route, replicas,
            ));
        }
    }

    #[test]
    fn source_health_check_status_and_duration_mapping() {
        assert_eq!(
            source_health_status_liveness(HEALTH_SERVING),
            StoreLiveness::Reachable
        );
        assert_eq!(
            source_health_status_liveness(HEALTH_UNKNOWN),
            StoreLiveness::Unknown
        );
        assert_eq!(
            source_health_status_liveness(HEALTH_SERVICE_UNKNOWN),
            StoreLiveness::Unknown
        );
        assert_eq!(source_health_status_liveness(2), StoreLiveness::Unreachable);
    }

    #[test]
    fn source_store_liveness_timeout_is_process_wide_and_dynamic() {
        let original = get_store_liveness_timeout();
        set_store_liveness_timeout(Duration::from_millis(275));
        assert_eq!(get_store_liveness_timeout(), Duration::from_millis(275));
        set_store_liveness_timeout(Duration::ZERO);
        assert_eq!(get_store_liveness_timeout(), Duration::ZERO);
        set_store_liveness_timeout(original);
    }

    #[test]
    fn a_store_liveness_timeout_is_a_go_duration() {
        for (value, timeout) in [
            ("1.5s", Duration::from_millis(1_500)),
            ("1m30s", Duration::from_secs(90)),
            ("0s", Duration::ZERO),
            ("-1s", Duration::ZERO),
        ] {
            assert_eq!(configured_store_liveness_timeout(value).unwrap(), timeout, "{value}");
        }
        for value in ["bad", " 1s", "1"] {
            assert!(configured_store_liveness_timeout(value).is_err(), "{value}");
        }
    }

    #[tokio::test]
    async fn source_store_liveness_requests_are_singleflight_by_address() {
        let probes = Arc::new(AtomicUsize::new(0));
        let first_probes = probes.clone();
        let second_probes = probes.clone();
        let target = "singleflight-store-address".to_owned();
        let first = request_store_liveness_singleflight(target.clone(), move || async move {
            first_probes.fetch_add(1, Ordering::SeqCst);
            crate::go::transport::sleep(Duration::from_millis(10)).await;
            StoreLiveness::Reachable
        });
        let second = request_store_liveness_singleflight(target, move || async move {
            second_probes.fetch_add(1, Ordering::SeqCst);
            StoreLiveness::Unreachable
        });
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first, StoreLiveness::Reachable);
        assert_eq!(second, StoreLiveness::Reachable);
        assert_eq!(probes.load(Ordering::SeqCst), 1);
    }

    /// client-go `invokeKVStatusAPI`'s deferred metrics.
    #[tokio::test]
    async fn a_store_status_probe_records_its_result() {
        let target = "127.0.0.1:1";
        let now = || {
            (
                crate::stats::metric_now("TiKVStatusCounter", &["ok"]).0,
                crate::stats::metric_now("TiKVStatusCounter", &["err"]).0,
                crate::stats::metric_now("TiKVStatusDuration", &[target]).0,
            )
        };
        let before = now();
        let liveness = probe_store_liveness(
            Arc::new(SecurityManager::default()),
            target.to_owned(),
            Duration::from_secs(1),
        )
        .await;
        assert_ne!(liveness, StoreLiveness::Reachable);
        let after = now();
        assert_eq!((after.0 - before.0, after.1 - before.1, after.2 - before.2), (0.0, 1.0, 1.0));
    }

    /// client-go `replicaSelector.next` without a replica left.
    #[test]
    fn an_exhausted_replica_selector_is_counted() {
        let exhausted = || crate::stats::metric_now("TiKVReplicaSelectorFailureCounter", &["exhausted"]).0;
        let before = exhausted();
        let _ = selector_exhausted_error();
        assert_eq!(exhausted() - before, 1.0);
    }

    #[tokio::test]
    async fn low_level_store_health_check_awaits_channel_readiness() {
        let channel = tonic::transport::Channel::from_static("http://127.0.0.1:1").connect_lazy();
        let result = crate::go::transport::timeout(
            Duration::from_secs(2),
            crate::pd::service_discovery::health_check(channel, Duration::from_secs(1)),
        )
        .await
        .expect("an unavailable local endpoint must fail promptly");

        assert!(result.is_err());
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_pd_codec_TestGetKeyspaceIDRejectsV3Identity() {
        let client = MockPdClient::default();
        client.set_keyspace_meta(keyspacepb::KeyspaceMeta {
            state: keyspacepb::KeyspaceState::Enabled as i32,
            keyspace: Some(keyspacepb::keyspace_meta::Keyspace::KeyspaceIdentity(
                crate::proto::apipb::KeyspaceIdentity {
                    namespace_id: 1,
                    keyspace_id: 2,
                },
            )),
            ..Default::default()
        });

        assert_eq!(
            client.get_keyspace_id("").await.unwrap_err().to_string(),
            "keyspace  uses an API V3 keyspace identity, which is not supported"
        );
        assert_eq!(client.loaded_keyspaces(), ["DEFAULT"]);
    }

    #[tokio::test]
    async fn test_kv_client_caching() {
        let client = block_on(pd_rpc_client());

        let kv1 = client.kv_client("foo").await.unwrap();
        let kv2 = client.kv_client("bar").await.unwrap();
        let kv3 = client.kv_client("bar").await.unwrap();
        assert!(kv1.addr != kv2.addr);
        assert_eq!(kv2.addr, kv3.addr);
    }

    #[tokio::test]
    async fn test_kv_client_attaches_event_listener_even_when_dialed_before_routed_lookup() {
        #[derive(Clone)]
        struct ListenerTrackingKvClient {
            inner: MockKvClient,
            listener_sets: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvClient for ListenerTrackingKvClient {
            async fn dispatch(&self, req: &dyn Request) -> Result<Box<dyn std::any::Any>> {
                self.inner.dispatch(req).await
            }

            async fn dispatch_with_timeout(
                &self,
                req: &dyn Request,
                timeout: Option<Duration>,
            ) -> Result<Box<dyn std::any::Any>> {
                self.inner.dispatch_with_timeout(req, timeout).await
            }

            fn set_event_listener(&self, _listener: Arc<dyn crate::store::ClientEventListener>) {
                self.listener_sets.fetch_add(1, Ordering::SeqCst);
            }
        }

        #[derive(Clone)]
        struct ListenerTrackingConnect {
            listener_sets: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for ListenerTrackingConnect {
            type KvClient = ListenerTrackingKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                let mut inner = MockKvClient::default();
                inner.addr = address.to_owned();
                Ok(ListenerTrackingKvClient {
                    inner,
                    listener_sets: Arc::clone(&self.listener_sets),
                })
            }
        }

        let listener_sets = Arc::new(AtomicUsize::new(0));
        let listener_sets_clone = Arc::clone(&listener_sets);
        let client = PdRpcClient::new(
            Config::default(),
            move |_| ListenerTrackingConnect {
                listener_sets: Arc::clone(&listener_sets_clone),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        // Dial first via `kv_client`, then hit the cache via `shared_kv_client_with_listener`.
        let _direct = client.kv_client("store-1").await.unwrap();
        assert_eq!(listener_sets.load(Ordering::SeqCst), 1);

        let _shared = client
            .shared_kv_client_with_listener("store-1")
            .await
            .unwrap();
        assert_eq!(
            listener_sets.load(Ordering::SeqCst),
            1,
            "listener must be attached once on dial and reused on cache hit"
        );
    }

    #[tokio::test]
    async fn test_kv_client_cache_hits_lazily() {
        #[derive(Clone)]
        struct CountingConnect {
            connects: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for CountingConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                self.connects.fetch_add(1, Ordering::SeqCst);
                let mut client = MockKvClient::default();
                client.addr = address.to_owned();
                Ok(client)
            }
        }

        let connects = Arc::new(AtomicUsize::new(0));
        let connects_clone = connects.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| CountingConnect {
                connects: connects_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        let kv1 = client.kv_client("foo").await.unwrap();
        let kv2 = client.kv_client("foo").await.unwrap();
        assert_eq!(kv1.addr, "foo");
        assert_eq!(kv2.addr, "foo");
        assert_eq!(connects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_kv_client_dials_with_the_requests_store_type() {
        #[derive(Clone)]
        struct TypedConnect {
            dialled: Arc<std::sync::Mutex<Vec<crate::store::EndpointType>>>,
        }

        #[async_trait]
        impl KvConnect for TypedConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                self.connect_with_store_type(address, crate::store::EndpointType::TiKv)
                    .await
            }

            async fn connect_with_store_type(
                &self,
                address: &str,
                store_type: crate::store::EndpointType,
            ) -> Result<Self::KvClient> {
                self.dialled.lock().unwrap().push(store_type);
                let mut client = MockKvClient::default();
                client.addr = address.to_owned();
                Ok(client)
            }
        }

        let dialled = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dialled_clone = dialled.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| TypedConnect {
                dialled: dialled_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        let peer = PdClient::kv_client_with_store_type(
            &client,
            "tidb-1:10080",
            crate::store::EndpointType::TiDb,
        )
        .await
        .unwrap();
        let store = PdClient::kv_client(&client, "tikv-1").await.unwrap();
        assert_eq!(peer.addr, "tidb-1:10080");
        assert_eq!(store.addr, "tikv-1");
        assert_eq!(
            *dialled.lock().unwrap(),
            vec![
                crate::store::EndpointType::TiDb,
                crate::store::EndpointType::TiKv
            ]
        );
    }

    #[tokio::test]
    async fn test_kv_client_cache_reconnects_after_invalidation() {
        #[derive(Clone)]
        struct CountingConnect {
            connects: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for CountingConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                self.connects.fetch_add(1, Ordering::SeqCst);
                let mut client = MockKvClient::default();
                client.addr = address.to_owned();
                Ok(client)
            }
        }

        let connects = Arc::new(AtomicUsize::new(0));
        let connects_clone = connects.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| CountingConnect {
                connects: connects_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        let kv1 = client.kv_client("foo").await.unwrap();
        client.invalidate_kv_client_cache("foo").await;
        let kv2 = client.kv_client("foo").await.unwrap();
        assert_eq!(kv1.addr, "foo");
        assert_eq!(kv2.addr, "foo");
        assert_eq!(connects.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn source_close_addr_ver_does_not_evict_a_newer_cached_client() {
        #[derive(Clone)]
        struct CountingConnect {
            connects: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for CountingConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                self.connects.fetch_add(1, Ordering::SeqCst);
                let mut client = MockKvClient::default();
                client.addr = address.to_owned();
                Ok(client)
            }
        }

        let connects = Arc::new(AtomicUsize::new(0));
        let connects_clone = connects.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| CountingConnect {
                connects: connects_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        client.kv_client("foo").await.unwrap();
        let first_version = client.kv_client_cache.read().unwrap()["foo"].version;
        client
            .close_cached_kv_client_addr_ver("foo", first_version)
            .await;
        client.kv_client("foo").await.unwrap();
        let second_version = client.kv_client_cache.read().unwrap()["foo"].version;

        assert_eq!(second_version, first_version.wrapping_add(1));
        client
            .close_cached_kv_client_addr_ver("foo", first_version)
            .await;
        assert_eq!(
            client.kv_client_cache.read().unwrap()["foo"].version,
            second_version
        );
        assert_eq!(connects.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn source_idle_pool_is_recycled_by_the_next_lookup() {
        // client-go `getConnPool` never hands out an idle pool;
        // `recycleIdleConnArray` closes it by version and the next request
        // dials a new one.
        #[derive(Clone)]
        struct IdleAwareClient {
            idle: Arc<AtomicBool>,
            closed: Arc<AtomicBool>,
        }

        #[async_trait]
        impl KvClient for IdleAwareClient {
            async fn dispatch(&self, _req: &dyn Request) -> Result<Box<dyn std::any::Any>> {
                unreachable!("the test only looks connections up")
            }

            fn close(&self) {
                self.closed.store(true, Ordering::SeqCst);
            }

            fn is_idle(&self) -> bool {
                self.idle.load(Ordering::SeqCst)
            }
        }

        #[derive(Clone)]
        struct IdleAwareConnect {
            dialed: Arc<std::sync::Mutex<Vec<IdleAwareClient>>>,
        }

        #[async_trait]
        impl KvConnect for IdleAwareConnect {
            type KvClient = IdleAwareClient;

            async fn connect(&self, _address: &str) -> Result<Self::KvClient> {
                let client = IdleAwareClient {
                    idle: Arc::new(AtomicBool::new(false)),
                    closed: Arc::new(AtomicBool::new(false)),
                };
                self.dialed.lock().unwrap().push(client.clone());
                Ok(client)
            }
        }

        let dialed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let connect_dialed = dialed.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| IdleAwareConnect {
                dialed: connect_dialed.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        client.kv_client("foo").await.unwrap();
        client.kv_client("foo").await.unwrap();
        assert_eq!(dialed.lock().unwrap().len(), 1, "an active pool is reused");
        let first_version = client.kv_client_cache.read().unwrap()["foo"].version;

        let first = dialed.lock().unwrap()[0].clone();
        first.idle.store(true, Ordering::SeqCst);
        let second = client.kv_client("foo").await.unwrap();
        assert_eq!(dialed.lock().unwrap().len(), 2, "an idle pool is replaced");
        assert!(
            first.closed.load(Ordering::SeqCst),
            "the idle pool is closed"
        );
        assert!(!second.is_idle());
        assert_eq!(
            client.kv_client_cache.read().unwrap()["foo"].version,
            first_version.wrapping_add(1)
        );
    }

    #[tokio::test]
    async fn source_pool_creation_is_singleflight_per_client() {
        #[derive(Clone)]
        struct DelayedConnect {
            connects: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for DelayedConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                self.connects.fetch_add(1, Ordering::SeqCst);
                crate::go::transport::sleep(Duration::from_millis(20)).await;
                let mut client = MockKvClient::default();
                client.addr = address.to_owned();
                Ok(client)
            }
        }

        let connects = Arc::new(AtomicUsize::new(0));
        let connects_clone = connects.clone();
        let client = Arc::new(
            PdRpcClient::new(
                Config::default(),
                move |_| DelayedConnect {
                    connects: connects_clone.clone(),
                },
                |sm| async move {
                    Ok(RetryClient::new_with_cluster(
                        sm,
                        Config::default().timeout,
                        MockCluster,
                    ))
                },
                false,
            )
            .await
            .unwrap(),
        );

        let (first, second) = tokio::join!(client.kv_client("foo"), client.kv_client("foo"));
        assert_eq!(first.unwrap().addr, "foo");
        assert_eq!(second.unwrap().addr, "foo");
        assert_eq!(connects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn source_test_concurrent_close_conn_panic() {
        #[derive(Clone)]
        struct ClosingClient {
            closes: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvClient for ClosingClient {
            async fn dispatch(&self, _request: &dyn Request) -> Result<Box<dyn std::any::Any>> {
                unreachable!("this lifecycle test never dispatches")
            }

            fn close(&self) {
                self.closes.fetch_add(1, Ordering::SeqCst);
            }
        }

        #[derive(Clone)]
        struct ClosingConnect {
            connects: Arc<AtomicUsize>,
            closes: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for ClosingConnect {
            type KvClient = ClosingClient;

            async fn connect(&self, _address: &str) -> Result<Self::KvClient> {
                self.connects.fetch_add(1, Ordering::SeqCst);
                Ok(ClosingClient {
                    closes: self.closes.clone(),
                })
            }
        }

        let connects = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let connects_clone = connects.clone();
        let closes_clone = closes.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| ClosingConnect {
                connects: connects_clone.clone(),
                closes: closes_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        client.kv_client("store-a").await.unwrap();
        client.kv_client("store-b").await.unwrap();
        let store_a_version = client.kv_client_cache.read().unwrap()["store-a"].version;
        tokio::join!(
            client.close(),
            client.close_cached_kv_client_addr_ver("store-a", store_a_version)
        );
        client.close().await;

        assert_eq!(connects.load(Ordering::SeqCst), 2);
        assert_eq!(closes.load(Ordering::SeqCst), 2);
        assert!(matches!(
            client.kv_client("store-a").await,
            Err(crate::Error::StringError(message)) if message == "rpc client is closed"
        ));
    }

    #[tokio::test]
    async fn source_test_get_conn_after_close() {
        #[derive(Clone)]
        struct ClosingClient {
            closed: Arc<AtomicBool>,
        }

        #[async_trait]
        impl KvClient for ClosingClient {
            async fn dispatch(&self, _request: &dyn Request) -> Result<Box<dyn std::any::Any>> {
                unreachable!("this lifecycle test never dispatches")
            }

            fn close(&self) {
                self.closed.store(true, Ordering::SeqCst);
            }
        }

        #[derive(Clone)]
        struct ClosingConnect {
            closed: Arc<AtomicBool>,
        }

        #[async_trait]
        impl KvConnect for ClosingConnect {
            type KvClient = ClosingClient;

            async fn connect(&self, _address: &str) -> Result<Self::KvClient> {
                Ok(ClosingClient {
                    closed: self.closed.clone(),
                })
            }
        }

        let closed = Arc::new(AtomicBool::new(false));
        let closed_by_connect = closed.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| ClosingConnect {
                closed: closed_by_connect.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        client.kv_client("127.0.0.1:6379").await.unwrap();
        let version = client.kv_client_cache.read().unwrap()["127.0.0.1:6379"].version;
        client
            .close_cached_kv_client_addr_ver("127.0.0.1:6379", version)
            .await;

        assert!(closed.load(Ordering::SeqCst));
        assert!(!client
            .kv_client_cache
            .read()
            .unwrap()
            .contains_key("127.0.0.1:6379"));
        client.close().await;
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_tikv_kv_test_TestKVStoreCloseCheckRegionCacheClosedBeforePDClose() {
        #[derive(Clone)]
        struct OrderCheckingClient {
            cache_closed: Arc<AtomicBool>,
            closes: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvClient for OrderCheckingClient {
            async fn dispatch(&self, _request: &dyn Request) -> Result<Box<dyn std::any::Any>> {
                unreachable!("this close-order test never dispatches")
            }

            fn close(&self) {
                assert!(
                    self.cache_closed.load(Ordering::SeqCst),
                    "region cache must be closed before retiring TiKV clients"
                );
                self.closes.fetch_add(1, Ordering::SeqCst);
            }
        }

        #[derive(Clone)]
        struct OrderCheckingConnect {
            cache_closed: Arc<AtomicBool>,
            closes: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for OrderCheckingConnect {
            type KvClient = OrderCheckingClient;

            async fn connect(&self, _address: &str) -> Result<Self::KvClient> {
                Ok(OrderCheckingClient {
                    cache_closed: self.cache_closed.clone(),
                    closes: self.closes.clone(),
                })
            }
        }

        let cache_closed = Arc::new(AtomicBool::new(false));
        let closes = Arc::new(AtomicUsize::new(0));
        let connect_cache_closed = cache_closed.clone();
        let connect_closes = closes.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| OrderCheckingConnect {
                cache_closed: connect_cache_closed.clone(),
                closes: connect_closes.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        let background_cache_closed = cache_closed.clone();
        assert!(client
            .region_cache
            .spawn_background_task(move |cancellation| async move {
                cancellation.cancelled().await;
                background_cache_closed.store(true, Ordering::SeqCst);
            }));
        client.kv_client("store-a").await.unwrap();

        client.close().await;

        assert!(cache_closed.load(Ordering::SeqCst));
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_group_keys_by_region() {
        let client = MockPdClient::default();

        // FIXME This only works if the keys are in order of regions. Not sure if
        // that is a reasonable constraint.
        let tasks: Vec<Key> = vec![
            vec![1].into(),
            vec![2].into(),
            vec![3].into(),
            vec![5, 2].into(),
            vec![12].into(),
            vec![11, 4].into(),
        ];

        let client = Arc::new(client);
        let stream = client.group_keys_by_region(tasks.into_iter());
        let mut stream = executor::block_on_stream(stream);

        let result: Vec<Key> = stream.next().unwrap().unwrap().0;
        assert_eq!(
            result,
            vec![
                vec![1].into(),
                vec![2].into(),
                vec![3].into(),
                vec![5, 2].into()
            ]
        );
        assert_eq!(
            stream.next().unwrap().unwrap().0,
            vec![vec![12].into(), vec![11, 4].into()]
        );
        assert!(stream.next().is_none());
    }

    #[test]
    fn test_regions_for_range() {
        let client = Arc::new(MockPdClient::default());
        let k1: Key = vec![1].into();
        let k2: Key = vec![5, 2].into();
        let k3: Key = vec![11, 4].into();
        let range1 = (k1, k2.clone()).into();
        let mut stream = executor::block_on_stream(client.regions_for_range(range1));
        assert_eq!(stream.next().unwrap().unwrap().id(), 1);
        assert!(stream.next().is_none());

        let range2 = (k2, k3).into();
        let mut stream = executor::block_on_stream(client.regions_for_range(range2));
        assert_eq!(stream.next().unwrap().unwrap().id(), 1);
        assert_eq!(stream.next().unwrap().unwrap().id(), 2);
        assert!(stream.next().is_none());
    }

    #[test]
    fn test_group_ranges_by_region() {
        let client = Arc::new(MockPdClient::default());
        let k1 = vec![1];
        let k2 = vec![5, 2];
        let k3 = vec![11, 4];
        let k4 = vec![16, 4];
        let k5 = vec![250, 251];
        let k6 = vec![255, 251];
        let k_split = vec![10];
        let range1 = make_key_range(k1.clone(), k2.clone());
        let range2 = make_key_range(k1.clone(), k3.clone());
        let range3 = make_key_range(k2.clone(), k4.clone());
        let ranges = vec![range1, range2, range3];

        let mut stream = executor::block_on_stream(client.group_ranges_by_region(ranges));
        let ranges1 = stream.next().unwrap().unwrap();
        let ranges2 = stream.next().unwrap().unwrap();
        let ranges3 = stream.next().unwrap().unwrap();
        let ranges4 = stream.next().unwrap().unwrap();

        assert_eq!(ranges1.1.id(), 1);
        assert_eq!(
            ranges1.0,
            vec![
                make_key_range(k1.clone(), k2.clone()),
                make_key_range(k1.clone(), k_split.clone()),
            ]
        );
        assert_eq!(ranges2.1.id(), 2);
        assert_eq!(ranges2.0, vec![make_key_range(k_split.clone(), k3.clone())]);
        assert_eq!(ranges3.1.id(), 1);
        assert_eq!(ranges3.0, vec![make_key_range(k2.clone(), k_split.clone())]);
        assert_eq!(ranges4.1.id(), 2);
        assert_eq!(ranges4.0, vec![make_key_range(k_split, k4.clone())]);
        assert!(stream.next().is_none());

        let range1 = make_key_range(k1.clone(), k2.clone());
        let range2 = make_key_range(k3.clone(), k4.clone());
        let range3 = make_key_range(k5.clone(), k6.clone());
        let ranges = vec![range1, range2, range3];
        stream = executor::block_on_stream(client.group_ranges_by_region(ranges));
        let ranges1 = stream.next().unwrap().unwrap();
        let ranges2 = stream.next().unwrap().unwrap();
        let ranges3 = stream.next().unwrap().unwrap();
        assert_eq!(ranges1.1.id(), 1);
        assert_eq!(ranges1.0, vec![make_key_range(k1, k2)]);
        assert_eq!(ranges2.1.id(), 2);
        assert_eq!(ranges2.0, vec![make_key_range(k3, k4)]);
        assert_eq!(ranges3.1.id(), 3);
        assert_eq!(ranges3.0, vec![make_key_range(k5, k6)]);
    }
    /// client-go `invokeKVStatusAPI` logs why a store is not reachable.
    #[tokio::test]
    async fn store_liveness_probe_logs_client_gos_health_check_lines() {
        crate::logutil::test_capture::install();
        let target = "127.0.0.1:1".to_owned();
        let liveness = super::probe_store_liveness(
            Arc::new(crate::SecurityManager::default()),
            target.clone(),
            Duration::from_millis(500),
        )
        .await;
        assert_eq!(liveness, StoreLiveness::Unreachable);
        assert!(
            crate::logutil::test_capture::any(|line| line.starts_with("INFO [health check] ")
                && line.contains(&format!(" store={target} error="))),
            "{:?}",
            crate::logutil::test_capture::lines()
        );
        assert_eq!(super::health_serving_status_name(2), "NOT_SERVING");
    }
}
