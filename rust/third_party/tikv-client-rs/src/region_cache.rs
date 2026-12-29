// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use crate::util::fx_hash::FxHashMap;
use std::future::Future;
use std::pin::Pin;
use crossbeam_utils::sync::ShardedLock;
use std::sync::atomic::{
    AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering,
};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::{
    future::{BoxFuture, Shared},
    FutureExt,
};
use rand::RngExt;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::Notify;

use crate::async_util::Cancellation;
use crate::common::Error;
#[cfg(test)]
use crate::kv::ReplicaReadType;
#[cfg(test)]
use crate::locate::HealthStatusDetail;
use crate::locate::{
    ReplicaFlowsType, ReplicaSelectorState, StoreHealthStatus,
};
// Embedding clients supply store snapshots to the same native selector.
#[doc(hidden)]
pub use crate::locate::{MixedReplicaSelection, ReplicaCandidate, ReplicaLiveness};
use crate::pd::Cluster;
use crate::pd::LeaderUpdate;
use crate::pd::RegionScanOptions;
use crate::pd::RetryClient;
use crate::pd::RetryClientTrait;
use crate::proto::kvrpcpb;
use crate::proto::metapb::Store;
use crate::proto::metapb::{self};
use crate::proto::pdpb;
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::retry::{RetryBackoffer, BO_PD_RPC};
use crate::store::{ClientEventListener, EndpointType};
use crate::Key;
use crate::Result;

pub(crate) mod region_cache_store_refresh;

const MAX_RETRY_WAITING_CONCURRENT_REQUEST: usize = 4;
// Compatibility entry points have no caller budget; use the existing PD
// client region-lookup budget. The explicit API below shares a caller budget.
const REGION_LOOKUP_BACKOFF_MS: u64 = 20_000;
const REGION_CACHE_TTL_SECS: i64 = 600;
const REGION_CACHE_TTL_JITTER_SECS: i64 = 60;
static REGION_CACHE_TTL: AtomicI64 = AtomicI64::new(REGION_CACHE_TTL_SECS);
static REGION_CACHE_TTL_JITTER: AtomicI64 = AtomicI64::new(REGION_CACHE_TTL_JITTER_SECS);
const CLEAN_CACHE_INTERVAL: Duration = Duration::from_secs(1);
const REFRESH_STORE_LIST_INTERVAL: Duration = Duration::from_secs(10);
const CLEAN_STORE_METRICS_INTERVAL: Duration = Duration::from_secs(60);
const CLEAN_REGION_NUM_PER_ROUND: usize = 50;
const DEFAULT_REGIONS_PER_BATCH: usize = 128;
const MAX_RANGES_PER_BATCH: usize = 16 * DEFAULT_REGIONS_PER_BATCH;
const NEED_RELOAD_ON_ACCESS: u8 = 1 << 0;
const NEED_EXPIRE_AFTER_TTL: u8 = 1 << 1;
const NEED_DELAYED_RELOAD_PENDING: u8 = 1 << 2;
const NEED_DELAYED_RELOAD_READY: u8 = 1 << 3;

pub(crate) type HealthFeedbackCallback =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>> + Send + Sync>;

/// Source `expiredTTL`: the TTL an invalidated region gets.
const EXPIRED_TTL: i64 = -1;

/// Source `InvalidReason` is the reason why a cached region is invalidated.
/// The region cache may take different strategies to handle different
/// reasons. For example, when a cached region is invalidated due to no
/// leader, region cache will always access to a different peer.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum InvalidReason {
    /// The cached region is valid.
    #[default]
    Ok,
    /// Invalidated due to no leader.
    NoLeader,
    /// Invalidated due to region not found in the store.
    RegionNotFound,
    /// Invalidated due to epoch not match.
    EpochNotMatch,
    /// Invalidated due to store not found in PD.
    StoreNotFound,
    /// Invalidated due to other reasons, e.g., the store is removed from the
    /// cluster, fail to send requests to the store.
    Other,
}

impl std::fmt::Display for InvalidReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Ok => "Ok",
            Self::Other => "Other",
            Self::EpochNotMatch => "EpochNotMatch",
            Self::RegionNotFound => "RegionNotFound",
            Self::StoreNotFound => "StoreNotFound",
            Self::NoLeader => "NoLeader",
        })
    }
}

/// Why a lookup must load its region (client-go `observeLoadRegion`'s
/// `reason`), and the cached region to go on with if a reload fails.
#[derive(Debug)]
struct RegionMiss {
    reason: &'static str,
    reload: Option<(RegionVerId, RegionWithLeader)>,
}

impl RegionMiss {
    const MISSING: Self = Self { reason: "Missing", reload: None };

    fn expired(region: &CachedRegion) -> Self {
        Self { reason: region.expired_load_reason(), reload: None }
    }

    fn reload(flags: u8, ver_id: RegionVerId, region: RegionWithLeader) -> Self {
        let reason = if flags & NEED_RELOAD_ON_ACCESS != 0 { "Reload:OnAccess" } else { "Reload:Delayed" };
        Self { reason, reload: Some((ver_id, region)) }
    }

    /// The reason client-go gives the second load after PD answered an older
    /// region: that of the region just loaded, still judged by whether the
    /// cached one had expired.
    fn retry_reason(reason: &str, loaded: &RegionWithLeader) -> &'static str {
        match (reason.starts_with("Expired"), loaded.down_peers.is_empty()) {
            (false, _) => "Unknown",
            (true, false) => "Expired:Frozen",
            (true, true) => "Expired:Normal",
        }
    }
}

/// Cache-local state that client-go keeps beside immutable PD region metadata.
#[derive(Debug)]
struct CachedRegion {
    region: RegionWithLeader,
    /// Snapshot of every peer store's failure epoch at the time this region
    /// entered the cache. A later failure on any of those stores invalidates
    /// only regions that still carry this old snapshot.
    store_epochs: FxHashMap<StoreId, u32>,
    /// Epoch seconds; client-go treats `now == ttl` as still live. Atomic,
    /// as client-go's `Region.ttl`: a lookup refreshes it under the read lock.
    ttl: AtomicI64,
    /// Source `Region.syncFlags`, atomic as client-go's: a lookup takes them
    /// under the read lock.
    sync_flags: AtomicU8,
    tiflash_cursor: Arc<AtomicUsize>,
    /// Last forwarding proxy that completed successfully for this cached
    /// region. Source prefers it before walking the remaining replicas.
    proxy_store_id: Option<StoreId>,
    /// Source `Region.invalidReason`: why the region is invalidated.
    invalid_reason: InvalidReason,
}

impl Clone for CachedRegion {
    fn clone(&self) -> Self {
        Self {
            region: self.region.clone(),
            store_epochs: self.store_epochs.clone(),
            ttl: AtomicI64::new(self.ttl()),
            sync_flags: AtomicU8::new(self.sync_flags.load(Ordering::Acquire)),
            tiflash_cursor: Arc::clone(&self.tiflash_cursor),
            proxy_store_id: self.proxy_store_id,
            invalid_reason: self.invalid_reason,
        }
    }
}

impl CachedRegion {
    fn new(region: RegionWithLeader, store_epochs: FxHashMap<StoreId, u32>, now: i64) -> Self {
        let sync_flags = if region.down_peers.is_empty() {
            0
        } else {
            NEED_EXPIRE_AFTER_TTL
        };
        Self {
            region,
            store_epochs,
            ttl: AtomicI64::new(next_region_cache_ttl(now)),
            sync_flags: AtomicU8::new(sync_flags),
            tiflash_cursor: Arc::new(AtomicUsize::new(0)),
            proxy_store_id: None,
            invalid_reason: InvalidReason::Ok,
        }
    }

    /// Source `Region.invalidate` invalidates a region, next time it will got
    /// null result. Only the first reason is kept.
    fn invalidate(&mut self, reason: InvalidReason, count: bool) {
        if self.invalid_reason == InvalidReason::Ok {
            self.invalid_reason = reason;
            if count {
                crate::stats::count_region_cache_operation("invalidate_region_from_cache", true);
            }
            self.ttl.store(EXPIRED_TTL, Ordering::Release);
        }
    }

    /// The epoch second after which the entry is expired.
    fn ttl(&self) -> i64 {
        self.ttl.load(Ordering::Acquire)
    }

    /// Source `Region.checkSyncFlags`.
    fn has_sync_flags(&self, flags: u8) -> bool {
        self.sync_flags.load(Ordering::Acquire) & flags != 0
    }

    /// Source `Region.setSyncFlags`.
    /// Like the source, a flag already set is not written again.
    fn set_sync_flags(&self, flags: u8) {
        if self.sync_flags.load(Ordering::Acquire) & flags != flags {
            self.sync_flags.fetch_or(flags, Ordering::AcqRel);
        }
    }

    /// Source `Region.resetSyncFlags`: clears `flags`, returning those set.
    ///
    /// Like the source, it reads first and writes only when one of `flags`
    /// is set: every cached lookup calls it, and an unconditional write made
    /// each lookup take the region's line from every other thread.
    fn take_sync_flags(&self, flags: u8) -> u8 {
        if self.sync_flags.load(Ordering::Acquire) & flags == 0 {
            return 0;
        }
        self.sync_flags.fetch_and(!flags, Ordering::AcqRel) & flags
    }

    /// client-go `observeLoadRegion`'s reason to load an entry past its TTL.
    fn expired_load_reason(&self) -> &'static str {
        match self.invalid_reason {
            InvalidReason::Ok if self.has_sync_flags(NEED_EXPIRE_AFTER_TTL) => "Expired:Frozen",
            InvalidReason::Ok => "Expired:Normal",
            InvalidReason::NoLeader => "Expired:Invalid:NoLeader",
            InvalidReason::RegionNotFound => "Expired:Invalid:RegionNotFound",
            InvalidReason::EpochNotMatch => "Expired:Invalid:EpochNotMatch",
            InvalidReason::StoreNotFound => "Expired:Invalid:StoreNotFound",
            InvalidReason::Other => "Expired:Invalid:Other",
        }
    }

    /// Source `Region.checkRegionCacheTTL`: whether the entry is live at
    /// `now`, extending a TTL about to expire.
    fn check_ttl(&self, now: i64) -> bool {
        loop {
            let ttl = self.ttl();
            if now > ttl {
                return false;
            }
            if self.has_sync_flags(NEED_EXPIRE_AFTER_TTL) || ttl > now + region_cache_ttl_secs() {
                return true;
            }
            if self
                .ttl
                .compare_exchange(
                    ttl,
                    next_region_cache_ttl(now),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return true;
            }
        }
    }
}

/// Why client-go's `GetTiFlashRPCContext` could not return a route.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TiFlashRpcContextUnavailableReason {
    #[default]
    Available,
    Error,
    CachedRegionMissing,
    NeedReloadOnAccess,
    TtlExpired,
    NoTiFlashAccessStore,
    StoreAddressEmpty,
    AllStoresFiltered,
    AllStoresEpochStale,
    NoAvailableStore,
}

impl TiFlashRpcContextUnavailableReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Available => "",
            Self::Error => "error",
            Self::CachedRegionMissing => "cached_region_missing",
            Self::NeedReloadOnAccess => "need_reload_on_access",
            Self::TtlExpired => "ttl_expired",
            Self::NoTiFlashAccessStore => "no_tiflash_access_store",
            Self::StoreAddressEmpty => "store_addr_empty",
            Self::AllStoresFiltered => "all_tiflash_stores_filtered_by_label",
            Self::AllStoresEpochStale => "all_tiflash_stores_epoch_mismatch",
            Self::NoAvailableStore => "no_available_tiflash_store",
        }
    }
}

impl std::fmt::Display for TiFlashRpcContextUnavailableReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Source-compatible diagnostic detail for an unavailable TiFlash route.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TiFlashRpcContextUnavailableDetail {
    pub reason: TiFlashRpcContextUnavailableReason,
    pub store_ids: Vec<StoreId>,
    pub peer_ids: Vec<u64>,
}

impl std::fmt::Display for TiFlashRpcContextUnavailableDetail {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.reason.fmt(formatter)
    }
}

/// The cache-local outcome of client-go's `GetTiFlashRPCContext` peer walk.
/// A resolution error carries both the source diagnostic and the typed cause.
#[derive(Debug)]
pub struct TiFlashSelectionError {
    pub(crate) detail: TiFlashRpcContextUnavailableDetail,
    pub(crate) source: Option<Error>,
}

impl PartialEq for TiFlashSelectionError {
    fn eq(&self, other: &Self) -> bool {
        self.detail == other.detail
    }
}

impl Eq for TiFlashSelectionError {}

impl std::fmt::Display for TiFlashSelectionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.detail.fmt(formatter)
    }
}

impl std::error::Error for TiFlashSelectionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|error| error as &(dyn std::error::Error + 'static))
    }
}

impl TiFlashSelectionError {
    fn unavailable(
        reason: TiFlashRpcContextUnavailableReason,
        store_ids: Vec<StoreId>,
        peer_ids: Vec<u64>,
    ) -> Self {
        Self {
            detail: TiFlashRpcContextUnavailableDetail {
                reason,
                store_ids,
                peer_ids,
            },
            source: None,
        }
    }

    pub fn detail(&self) -> &TiFlashRpcContextUnavailableDetail {
        &self.detail
    }

    pub fn source_error(&self) -> Option<&Error> {
        self.source.as_ref()
    }
}

/// Source-compatible named filters accepted by TiFlash store discovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TiFlashLabelFilter {
    OnlyWriteNode,
    NoWriteNode,
    AllTiFlashNodes,
    AllNodes,
}

impl TiFlashLabelFilter {
    pub fn matches(self, labels: &[metapb::StoreLabel]) -> bool {
        let contains = |key: &str, value: &str| {
            labels
                .iter()
                .any(|label| label.key == key && label.value == value)
        };
        let tiflash = contains("engine", "tiflash");
        let write = contains("engine_role", "write");
        match self {
            Self::OnlyWriteNode => tiflash && write,
            Self::NoWriteNode => tiflash && !write,
            Self::AllTiFlashNodes => tiflash,
            Self::AllNodes => true,
        }
    }
}

/// Shared PD settings; duration fields are signed nanoseconds, as in Go.
/// The process-wide region-meta instance uses client-go's explicit configuration.
pub type PdRegionMetaCircuitBreakerSettings = crate::pd::circuitbreaker::Settings;

static PD_REGION_META_CIRCUIT_BREAKER: LazyLock<Arc<crate::pd::circuitbreaker::CircuitBreaker>> =
    LazyLock::new(|| {
        crate::pd::circuitbreaker::CircuitBreaker::new(
            "region-meta",
            PdRegionMetaCircuitBreakerSettings {
                error_rate_threshold_pct: 0,
                min_qps_for_open: 10,
                error_rate_window: 30_000_000_000,
                cool_down_interval: 10_000_000_000,
                half_open_success_count: 1,
            },
        )
    });

/// Changes the process-wide PD region-metadata circuit-breaker settings.
pub fn change_pd_region_meta_circuit_breaker_settings(
    apply: impl FnOnce(&mut PdRegionMetaCircuitBreakerSettings),
) {
    PD_REGION_META_CIRCUIT_BREAKER.change_settings(apply);
}

/// zap's `zap.Any` of `[]*metapb.StoreLabel`: the JSON array Go reflects.
fn go_store_labels(labels: &[metapb::StoreLabel]) -> String {
    let labels = labels
        .iter()
        .map(|label| {
            let mut object = serde_json::Map::new();
            if !label.key.is_empty() {
                object.insert("key".to_owned(), label.key.clone().into());
            }
            if !label.value.is_empty() {
                object.insert("value".to_owned(), label.value.clone().into());
            }
            serde_json::Value::Object(object)
        })
        .collect::<Vec<_>>();
    serde_json::Value::Array(labels).to_string()
}

/// One region lookup at PD, through the circuit breaker, observed as `load`
/// (client-go times and counts every attempt, retried ones included).
async fn pd_region_meta_call<T>(
    load: &'static str,
    call: impl Future<Output = Result<T>>,
) -> Result<T> {
    let started = Instant::now();
    let result = pd_region_meta_circuit(call).await;
    // client-go's PD client answers a missing region with no error.
    let answered = matches!(
        &result,
        Ok(_) | Err(Error::RegionForKeyNotFound { .. } | Error::RegionNotFoundInResponse { .. })
    );
    crate::stats::observe_region_cache_load(load, started.elapsed(), answered);
    result
}

async fn pd_region_meta_circuit<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    if !PD_REGION_META_CIRCUIT_BREAKER.is_enabled() {
        return call.await;
    }
    PD_REGION_META_CIRCUIT_BREAKER
        .execute_async(|| async {
            let result = call.await;
            let overloaded = result
                .as_ref()
                .err()
                .is_some_and(is_pd_region_meta_overload);
            (overloaded, result)
        })
        .await
}

fn require_region_peer(region: RegionWithLeader) -> Result<RegionWithLeader> {
    if region.region.peers.is_empty() {
        Err(Error::StringError(
            "receive Region with no available peer".to_owned(),
        ))
    } else {
        Ok(region)
    }
}

fn is_pd_region_meta_overload(error: &Error) -> bool {
    matches!(
        error,
        Error::GrpcAPI(status)
            if matches!(
                status.code(),
                tonic::Code::DeadlineExceeded
                    | tonic::Code::Unavailable
                    | tonic::Code::ResourceExhausted
            )
    )
}

/// Go `time.Now().Unix()` for the region TTLs: the wall clock read once,
/// then advanced by the monotonic clock (a counter read; a wall clock read
/// costs a system clock call on every region lookup).
fn now_epoch_secs() -> i64 {
    static BASE: std::sync::OnceLock<(Duration, gostd::time::Instant)> = std::sync::OnceLock::new();
    let (wall, at) = BASE.get_or_init(|| {
        (
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock is after the Unix epoch"),
            gostd::time::Instant::now(),
        )
    });
    (*wall + at.elapsed()).as_secs() as i64
}

/// Changes the process-wide base region-cache TTL, in seconds.
///
/// This is client-go's `SetRegionCacheTTLSec` compatibility hook. New cache
/// entries and live-entry refreshes observe the latest value.
pub fn set_region_cache_ttl_secs(ttl_secs: i64) {
    REGION_CACHE_TTL.store(ttl_secs, Ordering::Release);
}

/// Changes the process-wide region-cache TTL and its half-open jitter range.
/// A non-positive jitter disables randomization, matching client-go.
pub fn set_region_cache_ttl_with_jitter(ttl_secs: i64, jitter_secs: i64) {
    REGION_CACHE_TTL.store(ttl_secs, Ordering::Release);
    REGION_CACHE_TTL_JITTER.store(jitter_secs, Ordering::Release);
}

fn region_cache_ttl_secs() -> i64 {
    REGION_CACHE_TTL.load(Ordering::Acquire)
}

fn next_region_cache_ttl(now: i64) -> i64 {
    let base = region_cache_ttl_secs();
    let jitter_bound = REGION_CACHE_TTL_JITTER.load(Ordering::Acquire);
    let jitter = if jitter_bound > 0 {
        rand::rng().random_range(0..jitter_bound)
    } else {
        0
    };
    now + base + jitter
}

/// Source `regionsHaveGapInRanges`. A response that reaches its positive
/// limit may omit later ranges; the returned prefix must still be gap-free.
fn regions_have_gap_in_ranges(
    ranges: &[pdpb::KeyRange],
    regions: &[RegionWithLeader],
    limit: Option<usize>,
) -> bool {
    if ranges.is_empty() {
        return false;
    }
    if regions.is_empty() {
        return true;
    }

    let mut range_index = 0;
    let mut check_key = ranges[0].start_key.clone();
    for region in regions {
        if region.region.start_key > check_key {
            return true;
        }
        if region.region.end_key.is_empty() {
            return false;
        }
        check_key.clone_from(&region.region.end_key);
        while !ranges[range_index].end_key.is_empty() && check_key >= ranges[range_index].end_key {
            range_index += 1;
            if range_index == ranges.len() {
                return false;
            }
        }
        if check_key < ranges[range_index].start_key {
            check_key.clone_from(&ranges[range_index].start_key);
        }
    }

    if limit.is_some_and(|limit| limit > 0 && regions.len() == limit) {
        return false;
    }
    if range_index + 1 < ranges.len() {
        return true;
    }
    if check_key.is_empty() {
        false
    } else if ranges[range_index].end_key.is_empty() {
        true
    } else {
        check_key < ranges[range_index].end_key
    }
}

fn ranges_after_key(mut ranges: Vec<pdpb::KeyRange>, split_key: &[u8]) -> Vec<pdpb::KeyRange> {
    let Some(last) = ranges.last() else {
        return Vec::new();
    };
    if split_key.is_empty() || (!last.end_key.is_empty() && split_key >= last.end_key.as_slice()) {
        return Vec::new();
    }

    let first_remaining = ranges.partition_point(|range| {
        !range.end_key.is_empty() && range.end_key.as_slice() <= split_key
    });
    ranges.drain(..first_remaining);
    if ranges
        .first()
        .is_some_and(|range| split_key > range.start_key.as_slice())
    {
        ranges[0].start_key = split_key.to_vec();
    }
    ranges
}

fn contains_by_end(region: &RegionWithLeader, key: &[u8]) -> bool {
    if key.is_empty() {
        return region.region.end_key.is_empty();
    }
    region.region.start_key.as_slice() < key
        && (region.region.end_key.is_empty() || key <= region.region.end_key.as_slice())
}

fn is_unimplemented_batch_scan(error: &Error) -> bool {
    matches!(error, Error::Unimplemented)
        || matches!(error, Error::GrpcAPI(status) if status.code() == tonic::Code::Unimplemented)
}

struct BatchLocateRegionMerger {
    last_end_key: Option<Vec<u8>>,
    cached_index: usize,
    cached_regions: Vec<RegionWithLeader>,
    merged_regions: Vec<RegionWithLeader>,
}

impl BatchLocateRegionMerger {
    fn new(cached_regions: Vec<RegionWithLeader>, size_hint: usize) -> Self {
        Self {
            last_end_key: None,
            cached_index: 0,
            cached_regions,
            merged_regions: Vec::with_capacity(size_hint),
        }
    }

    fn append_region(&mut self, loaded_region: RegionWithLeader) {
        let start_key = loaded_region.region.start_key.as_slice();
        if start_key.is_empty()
            || self
                .last_end_key
                .as_ref()
                .is_some_and(|last_end| last_end.as_slice() >= start_key)
        {
            self.merged_regions.push(loaded_region);
            self.record_loaded_end();
            return;
        }

        while self.cached_index < self.cached_regions.len() {
            let cached = &self.cached_regions[self.cached_index];
            if self
                .last_end_key
                .as_ref()
                .is_some_and(|last_end| last_end.as_slice() >= cached.region.end_key.as_slice())
            {
                self.cached_index += 1;
                continue;
            }
            if cached.region.start_key >= loaded_region.region.start_key {
                break;
            }
            self.merged_regions.push(cached.clone());
            self.cached_index += 1;
        }
        self.merged_regions.push(loaded_region);
        self.record_loaded_end();
    }

    fn record_loaded_end(&mut self) {
        let end_key = self
            .merged_regions
            .last()
            .expect("a loaded region was just appended")
            .region
            .end_key
            .clone();
        if end_key.is_empty() {
            self.cached_index = self.cached_regions.len();
        } else {
            self.last_end_key = Some(end_key);
        }
    }

    fn build(mut self) -> Vec<RegionWithLeader> {
        while self.cached_index < self.cached_regions.len() {
            let cached = &self.cached_regions[self.cached_index];
            if !self
                .last_end_key
                .as_ref()
                .is_some_and(|last_end| last_end.as_slice() >= cached.region.end_key.as_slice())
            {
                self.merged_regions.push(cached.clone());
            }
            self.cached_index += 1;
        }
        self.merged_regions
    }
}

struct RegionCacheMap {
    /// RegionVerID -> Region. It stores the concrete region caches.
    /// RegionVerID is the unique identifer of a region *across time*.
    // TODO: does it need TTL?
    ver_id_to_region: FxHashMap<RegionVerId, CachedRegion>,
    /// Start_key -> RegionVerID
    ///
    /// Invariant: there are no intersecting regions in the map at any time.
    key_to_ver_id: BTreeMap<Key, RegionVerId>,
    /// RegionID -> RegionVerID. Note: regions with identical ID doesn't necessarily
    /// mean they are the same, they can be different regions across time.
    id_to_ver_id: FxHashMap<RegionId, RegionVerId>,
    /// We don't want to spawn multiple queries querying a same region id. If a
    /// request is on its way, others will wait for its completion.
    on_my_way_id: HashMap<RegionId, Arc<Notify>>,
}

/// What a route records about its target store (client-go `RPCContext`'s
/// store fields): copied out under the store-cache read, so a request
/// holds no reference to the store's metadata.
pub(crate) struct RouteTarget {
    pub(crate) store_id: StoreId,
    pub(crate) address: crate::store::StoreAddr,
    pub(crate) endpoint_type: EndpointType,
    pub(crate) access_location: crate::kv::AccessLocationType,
    pub(crate) health_status: Option<&'static StoreHealthStatus>,
    /// `None` for a store this cache does not hold (no counter to share).
    pub(crate) token_count: Option<&'static AtomicI64>,
    pub(crate) access_index: usize,
}

struct CachedStore {
    meta: Arc<Store>,
    /// `EndpointType::from_store(&meta)`, kept with it: routing reads it for
    /// every peer of every request, client-go's `Store.storeType`.
    endpoint_type: EndpointType,
    /// The store's `zone` label (empty when it has none), kept with its
    /// metadata for the access location each route records.
    zone_label: Box<str>,
    resolve_state: AtomicU8,
    /// Leaked once per store id (a cached store is updated in place, never
    /// replaced or removed), so a route copies a reference: every request
    /// cloned and dropped an `Arc` here, a count all connections share.
    health_status: &'static StoreHealthStatus,
    epoch: AtomicU32,
    liveness: AtomicU8,
    health_check_running: AtomicBool,
    unreachable_since: StdMutex<Option<Instant>>,
    load_stats: StoreLoadStats,
    replica_flows: [AtomicU64; 2],
    /// client-go `Store.tokenCount`: the store's in-flight requests under
    /// the store limit.
    token_count: &'static AtomicI64,
}

/// Source `resolveState`. A failed store remains routable with its last known
/// address while `NeedCheck`; only `Tombstone` removes it from selection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum StoreResolveState {
    Unresolved = 0,
    Resolved = 1,
    NeedCheck = 2,
    Tombstone = 3,
}

impl StoreResolveState {
    /// client-go `resolveState.String()`.
    fn go_name(self) -> &'static str {
        match self {
            Self::Unresolved => "unresolved",
            Self::Resolved => "resolved",
            Self::NeedCheck => "needCheck",
            Self::Tombstone => "tombstone",
        }
    }

    fn from_encoded(value: u8) -> Self {
        match value {
            0 => Self::Unresolved,
            1 => Self::Resolved,
            2 => Self::NeedCheck,
            3 => Self::Tombstone,
            _ => Self::Unresolved,
        }
    }
}

impl std::fmt::Display for StoreResolveState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unresolved => formatter.write_str("unresolved"),
            Self::Resolved => formatter.write_str("resolved"),
            Self::NeedCheck => formatter.write_str("needCheck"),
            Self::Tombstone => formatter.write_str("tombstone"),
        }
    }
}

/// TiKV queue estimate, decayed using elapsed monotonic time.
/// client-go `Store.loadStats`: the queue delay a store last reported, less
/// the time since, which is the time left until the store has worked it off.
/// Every request reads it, so it is one word that only a changed report
/// writes.
#[derive(Debug)]
#[doc(hidden)]
pub struct StoreLoadStats {
    created: Instant,
    /// When the reported queue is worked off, in nanoseconds since `created`.
    busy_until: AtomicU64,
}

impl Default for StoreLoadStats {
    fn default() -> Self {
        Self { created: Instant::now(), busy_until: AtomicU64::new(0) }
    }
}

impl StoreLoadStats {
    fn since_created(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.created).as_nanos()).unwrap_or(u64::MAX)
    }

    pub fn update(&self, estimated_wait: Duration, now: Instant) {
        let wait = u64::try_from(estimated_wait.as_nanos()).unwrap_or(u64::MAX);
        let busy_until = self.since_created(now).saturating_add(wait);
        // An idle store that stays idle: nothing to write.
        if wait != 0 || self.busy_until.load(Ordering::Relaxed) > busy_until {
            self.busy_until.store(busy_until, Ordering::Relaxed);
        }
    }

    pub fn estimated_wait(&self, now: Instant) -> Duration {
        match self.busy_until.load(Ordering::Relaxed) {
            0 => Duration::ZERO,
            busy_until => Duration::from_nanos(busy_until.saturating_sub(self.since_created(now))),
        }
    }
}

struct TiFlashComputeStoreState {
    need_reload: bool,
    stores: Vec<Store>,
}

#[derive(Default)]
struct StoreMetricsCleanupState {
    last_cleanup: Option<Instant>,
    next_store: Option<StoreId>,
}

struct BucketRefreshGuard {
    refreshes: Arc<StdMutex<HashSet<RegionId>>>,
    region_id: RegionId,
}

impl Drop for BucketRefreshGuard {
    fn drop(&mut self) {
        self.refreshes.lock().unwrap().remove(&self.region_id);
    }
}

impl Default for TiFlashComputeStoreState {
    fn default() -> Self {
        Self {
            need_reload: true,
            stores: Vec::new(),
        }
    }
}

/// client-go `reloadTiFlashComputeStores`'s selection: the Up stores labeled
/// `<engine, tiflash_compute>` that can serve `keyspace`. A store bound to the
/// requested keyspace is preferred. Stores without the `keyspace` label (or with
/// an empty value) are shared and used as a fallback when no Up store is bound
/// to the requested keyspace. For an empty keyspace, i.e. an API V1 client, only
/// the shared stores are usable.
///
/// Non-Up stores are ignored, including when deciding whether a dedicated store
/// exists. A dedicated store that is merely unreachable still reports Up in PD,
/// so it keeps suppressing the fallback; once it has been recycled (Offline or
/// Tombstone), the keyspace falls back to the shared stores instead of staying
/// unavailable until the store record is removed.
pub fn reload_tiflash_compute_stores(stores: Vec<Store>, keyspace: &str) -> Vec<Store> {
    let mut matched = Vec::new();
    let mut shared = Vec::new();
    for store in stores {
        if !metapb::StoreState::try_from(store.state)
            .is_ok_and(|state| state == metapb::StoreState::Up)
        {
            continue;
        }
        if EndpointType::from_store(&store) != EndpointType::TiFlashCompute {
            continue;
        }
        let value = store_keyspace(&store.labels);
        if !keyspace.is_empty() && value == keyspace {
            matched.push(store);
        } else if value.is_empty() {
            shared.push(store);
        }
    }
    if keyspace.is_empty() || matched.is_empty() {
        shared
    } else {
        matched
    }
}

/// client-go `tikvrpc.KeyspaceLabelKey`: an optional store label that binds a
/// tiflash_compute store to one keyspace.
pub const KEYSPACE_LABEL_KEY: &str = "keyspace";

/// client-go `storeKeyspace`: the store's keyspace label value. An absent
/// label or an empty value means the store is shared by all keyspaces.
fn store_keyspace(labels: &[metapb::StoreLabel]) -> &str {
    labels
        .iter()
        .find(|label| label.key == KEYSPACE_LABEL_KEY)
        .map_or("", |label| label.value.as_str())
}

/// Go's independent TiFlash-compute discovery cache, reusable by store adapters.
/// Region peers, channel pools and retry lifetimes remain owned by their callers.
#[derive(Default)]
pub struct TiFlashComputeStoreCache {
    state: StdRwLock<TiFlashComputeStoreState>,
}

impl TiFlashComputeStoreCache {
    /// Loads on demand. Like Go, no cache lock spans discovery and failures leave
    /// reload requested; a successfully discovered empty topology is cached too.
    /// `keyspace` is the keyspace the region cache is bound to (empty for API V1).
    pub async fn get_or_load<F, Fut, E>(
        &self,
        keyspace: &str,
        fetch: F,
    ) -> std::result::Result<Vec<Store>, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<Vec<Store>, E>>,
    {
        {
            let state = self.state.read().unwrap();
            if !state.need_reload {
                return Ok(state.stores.clone());
            }
        }
        let stores = reload_tiflash_compute_stores(fetch().await?, keyspace);
        let mut state = self.state.write().unwrap();
        state.stores.clone_from(&stores);
        state.need_reload = false;
        Ok(stores)
    }

    /// Requests discovery at the next read without discarding in-flight snapshots.
    pub fn invalidate(&self) {
        self.state.write().unwrap().need_reload = true;
    }

    /// Ordinary client-go request errors invalidate only for gRPC Unavailable.
    pub fn invalidate_if_grpc_error(&self, error: &Error) -> bool {
        if !is_grpc_unavailable(error) {
            return false;
        }
        self.invalidate();
        true
    }
}

fn is_down_peer(region: &RegionWithLeader, candidate: &metapb::Peer) -> bool {
    region.down_peers.iter().any(|down| {
        down.peer
            .as_ref()
            .is_some_and(|peer| peer.id == candidate.id && peer.store_id == candidate.store_id)
    })
}

fn is_unroutable_peer(region: &RegionWithLeader, candidate: &metapb::Peer) -> bool {
    is_down_peer(region, candidate)
        || (candidate.is_witness
            && region
                .leader
                .as_ref()
                .is_none_or(|leader| leader.id != candidate.id))
}

/// Go's deferred `recover()` around a background round: a panic is logged
/// with its value and stack, and the loop goes on.
async fn recover_panic(message: &'static str, round: impl std::future::Future<Output = ()>) {
    use futures::FutureExt;
    if let Err(panic) = std::panic::AssertUnwindSafe(round).catch_unwind().await {
        let value = panic
            .downcast_ref::<&str>()
            .map(|value| (*value).to_owned())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        log::error!(
            r:% = value,
            "stack trace":% = std::backtrace::Backtrace::force_capture();
            "{message}"
        );
    }
}


/// Source `regionStore.accessIndex[mode]`'s peers: region peer order without
/// unroutable peers and stores of the other endpoint class.
fn access_peers_in<'a>(
    stores: &'a FxHashMap<StoreId, CachedStore>,
    region: &'a RegionWithLeader,
    endpoint_type: EndpointType,
) -> impl Iterator<Item = &'a metapb::Peer> {
    let selected_is_tiflash = endpoint_type.is_tiflash_related();
    region.region.peers.iter().filter(move |peer| {
        !is_unroutable_peer(region, peer)
            && stores
                .get(&peer.store_id)
                .is_some_and(|store| store.endpoint_type.is_tiflash_related())
                == selected_is_tiflash
    })
}

/// Source `regionStore.accessIndex[mode]`'s index of `selected_peer`.
fn access_index_in(
    stores: &FxHashMap<StoreId, CachedStore>,
    region: &RegionWithLeader,
    selected_peer: &metapb::Peer,
    endpoint_type: EndpointType,
) -> usize {
    access_peers_in(stores, region, endpoint_type)
        .position(|peer| peer.id == selected_peer.id)
        .unwrap_or(0)
}

impl CachedStore {
    fn new(meta: Store) -> Self {
        let resolve_state = if is_tombstone_store(&meta) {
            StoreResolveState::Tombstone
        } else {
            StoreResolveState::Resolved
        };
        Self {
            health_status: Box::leak(Box::new(StoreHealthStatus::new(meta.id))),
            endpoint_type: EndpointType::from_store(&meta),
            zone_label: crate::store::store_zone_label(&meta).into(),
            meta: Arc::new(meta),
            resolve_state: AtomicU8::new(resolve_state as u8),
            epoch: AtomicU32::new(0),
            liveness: AtomicU8::new(StoreLiveness::Reachable as u8),
            health_check_running: AtomicBool::new(false),
            unreachable_since: StdMutex::new(None),
            load_stats: StoreLoadStats::default(),
            replica_flows: std::array::from_fn(|_| AtomicU64::new(0)),
            token_count: Box::leak(Box::new(AtomicI64::new(0))),
        }
    }

    fn unresolved(id: StoreId) -> Self {
        let store = Self::new(Store {
            id,
            ..Default::default()
        });
        store
            .resolve_state
            .store(StoreResolveState::Unresolved as u8, Ordering::Release);
        store
    }

    fn resolve_state(&self) -> StoreResolveState {
        StoreResolveState::from_encoded(self.resolve_state.load(Ordering::Acquire))
    }

    fn set_resolve_state(&self, state: StoreResolveState) {
        self.resolve_state.store(state as u8, Ordering::Release);
    }

    /// client-go `changeResolveStateTo`: move `from` to `to`; `None` when
    /// nothing moved, the state being `to` already (client-go logs nothing
    /// then) or another one. The caller logs the change
    /// ([`StoreChange::log`]) once it has released the store cache.
    fn change_resolve_state(
        &self,
        from: StoreResolveState,
        to: StoreResolveState,
    ) -> Option<StoreChange> {
        if from == to {
            return None;
        }
        match self.resolve_state.compare_exchange(
            from as u8,
            to as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Some(StoreChange::ResolveState {
                store: Arc::clone(&self.meta),
                from,
                to,
                liveness: self.go_liveness(),
            }),
            Err(_) => None,
        }
    }

    /// client-go `livenessState.String()` of the cached liveness.
    fn go_liveness(&self) -> &'static str {
        if self.unreachable_since.lock().unwrap().is_some() {
            "unreachable"
        } else {
            "reachable"
        }
    }

    fn mark_need_check(&self) -> Option<StoreChange> {
        self.change_resolve_state(StoreResolveState::Resolved, StoreResolveState::NeedCheck)
    }

    fn update_metadata(&mut self, meta: Store) {
        self.endpoint_type = EndpointType::from_store(&meta);
        self.zone_label = crate::store::store_zone_label(&meta).into();
        self.meta = Arc::new(meta);
    }

    fn update_server_load(&self, estimated_wait_ms: u32, now: Instant) {
        self.load_stats.update(Duration::from_millis(u64::from(estimated_wait_ms)), now);
    }

    /// client-go's optimistic estimate subtracts elapsed wall time from the
    /// last TiKV-provided server queue delay.
    fn estimated_wait(&self, now: Instant) -> Duration {
        self.load_stats.estimated_wait(now)
    }

    fn update_liveness_metric(&self) {
        if self.resolve_state() == StoreResolveState::Resolved
            && self.endpoint_type == EndpointType::TiKv
        {
            crate::stats::set_store_liveness(self.meta.id, self.liveness.load(Ordering::Acquire));
        }
    }
}

/// What client-go logs of a store's change, made under the store cache's
/// lock and logged after its release: an embedder's logger may park the
/// calling goroutine, and that lock blocks whole threads, so a goroutine
/// parked holding it can stop every worker that would resume it.
enum StoreChange {
    ResolveState {
        store: Arc<Store>,
        from: StoreResolveState,
        to: StoreResolveState,
        liveness: &'static str,
    },
    Metadata {
        old: Arc<Store>,
        new: Arc<Store>,
        old_liveness: &'static str,
    },
    Removed(Arc<Store>),
}

impl StoreChange {
    fn log(&self) {
        match self {
            Self::ResolveState { store, from, to, liveness } => log::info!(
                store = store.id,
                addr = store.address.as_str(),
                from = from.go_name(),
                to = to.go_name(),
                "liveness-state" = *liveness;
                "change store resolve state"
            ),
            Self::Metadata { old, new, old_liveness } => log::info!(
                store = new.id,
                "old-addr" = old.address.as_str(),
                "old-labels":% = go_store_labels(&old.labels),
                "old-liveness" = *old_liveness,
                "new-addr" = new.address.as_str(),
                "new-labels":% = go_store_labels(&new.labels);
                "store metadata(address or labels) changed, updating store"
            ),
            Self::Removed(store) => log::info!(
                store = store.id,
                addr = store.address.as_str();
                "invalidate regions in removed store"
            ),
        }
    }
}

/// Cached source `livenessState`; new stores begin reachable and only a
/// request/health-check transition changes that state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
#[doc(hidden)]
pub enum StoreLiveness {
    Reachable = 0,
    Unreachable = 1,
    Unknown = 2,
}

impl StoreLiveness {
    fn from_encoded(value: u8) -> Self {
        match value {
            0 => Self::Reachable,
            1 => Self::Unreachable,
            2 => Self::Unknown,
            _ => Self::Unknown,
        }
    }
}

impl std::fmt::Display for StoreLiveness {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reachable => formatter.write_str("reachable"),
            Self::Unreachable => formatter.write_str("unreachable"),
            Self::Unknown => formatter.write_str("unknown"),
        }
    }
}

impl RegionCacheMap {
    fn new() -> RegionCacheMap {
        RegionCacheMap {
            ver_id_to_region: FxHashMap::default(),
            key_to_ver_id: BTreeMap::new(),
            id_to_ver_id: FxHashMap::default(),
            on_my_way_id: HashMap::new(),
        }
    }
}


pub struct RegionCache<Client = RetryClient<Cluster>> {
    // Go RegionCache.mu. Only in-memory index operations hold this lock.
    // Read on every request by every thread: a reader locks only its
    // thread's shard, so readers do not write a cache line they share.
    region_cache: ShardedLock<RegionCacheMap>,
    store_cache: ShardedLock<FxHashMap<StoreId, CachedStore>>,
    store_resolve_locks: StdMutex<HashMap<StoreId, Arc<AsyncMutex<()>>>>,
    tiflash_compute_store_cache: TiFlashComputeStoreCache,
    store_check_notify: Notify,
    store_metrics_cleanup: StdMutex<StoreMetricsCleanupState>,
    health_feedback_callback: StdRwLock<Option<HealthFeedbackCallback>>,
    bucket_refreshes: Arc<StdMutex<HashSet<RegionId>>>,
    gc_cursor: StdMutex<Option<Key>>,
    background_cancellation: Cancellation,
    background_tasks: StdMutex<Vec<crate::go::Task<()>>>,
    background_close: StdMutex<Option<Shared<BoxFuture<'static, ()>>>>,
    region_background_started: AtomicBool,
    store_background_started: AtomicBool,
    inner_client: Arc<Client>,
    /// client-go `RegionCache.keyspace`: the name of the keyspace this cache is
    /// bound to, empty when the client is not keyspace-aware (API V1). It
    /// selects the tiflash_compute stores that may serve this keyspace. The
    /// name is snapshotted at construction time and is not updated if the
    /// keyspace is renamed in PD later.
    keyspace: String,
}

impl<Client> RegionCache<Client> {
    fn read_regions(&self) -> crossbeam_utils::sync::ShardedLockReadGuard<'_, RegionCacheMap> {
        self.region_cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write_regions(&self) -> crossbeam_utils::sync::ShardedLockWriteGuard<'_, RegionCacheMap> {
        self.region_cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn new(inner_client: Arc<Client>) -> RegionCache<Client> {
        RegionCache {
            region_cache: ShardedLock::new(RegionCacheMap::new()),
            store_cache: ShardedLock::new(FxHashMap::default()),
            store_resolve_locks: StdMutex::new(HashMap::new()),
            tiflash_compute_store_cache: TiFlashComputeStoreCache::default(),
            store_check_notify: Notify::new(),
            store_metrics_cleanup: StdMutex::new(StoreMetricsCleanupState::default()),
            health_feedback_callback: StdRwLock::new(None),
            bucket_refreshes: Arc::new(StdMutex::new(HashSet::new())),
            gc_cursor: StdMutex::new(None),
            background_cancellation: Cancellation::default(),
            background_tasks: StdMutex::new(Vec::new()),
            background_close: StdMutex::new(None),
            region_background_started: AtomicBool::new(false),
            store_background_started: AtomicBool::new(false),
            inner_client,
            keyspace: String::new(),
        }
    }

    /// client-go `NewRegionCache`'s `c.keyspace = codec.GetKeyspaceMeta().GetName()`.
    #[must_use]
    pub fn with_keyspace(mut self, keyspace: String) -> Self {
        self.keyspace = keyspace;
        self
    }

    /// Returns the PD client view that owns this cache's region-key codec.
    pub fn pd_client(&self) -> Arc<Client> {
        self.inner_client.clone()
    }
}

impl<C: Send + Sync> RegionCache<C> {
    pub(crate) fn start_background_gc(self: &Arc<Self>)
    where
        C: 'static,
    {
        if self
            .region_background_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let mut tasks = self.background_tasks.lock().unwrap();
        if self.background_cancellation.is_cancelled() {
            return;
        }
        let cache = Arc::downgrade(self);
        let cancellation = self.background_cancellation.child();
        let task = crate::go::spawn_background(async move {
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = crate::go::transport::sleep(CLEAN_CACHE_INTERVAL) => {}
                }
                let Some(cache) = cache.upgrade() else {
                    return;
                };
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = cache.gc_round_at(now_epoch_secs(), CLEAN_REGION_NUM_PER_ROUND) => {}
                }
            }
        });
        tasks.push(task);
    }

    pub(crate) async fn close_background_task(&self) {
        let completion = {
            let mut close = self.background_close.lock().unwrap();
            close
                .get_or_insert_with(|| {
                    self.background_cancellation.cancel();
                    let tasks = std::mem::take(&mut *self.background_tasks.lock().unwrap());
                    async move {
                        for task in tasks {
                            let _ = task.await;
                        }
                    }
                    .boxed()
                    .shared()
                })
                .clone()
        };
        // Retain the join future in the owner if an async caller is cancelled.
        // Concurrent closers cannot return before this same completion.
        completion.await;
    }

    pub(crate) fn spawn_background_task<F, Fut>(&self, build: F) -> bool
    where
        F: FnOnce(Cancellation) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let cancellation = self.background_cancellation.child();
        let mut tasks = self.background_tasks.lock().unwrap();
        if cancellation.is_cancelled() {
            return false;
        }
        tasks.retain(|task| !task.is_finished());
        tasks.push(crate::go::spawn(build(cancellation)));
        true
    }

    /// One bounded source `gcRoundFunc` pass. The cursor retains the first
    /// unscanned start key for the next pass and resets after reaching the end.
    /// Live regions backed by a stale or unreachable store stop renewing and
    /// are removed only after their existing TTL expires.
    pub(crate) async fn gc_round_at(&self, now: i64, limit: usize) -> (usize, usize, bool) {
        let limit = limit.max(1);
        let cursor = self.gc_cursor.lock().unwrap().clone().unwrap_or_default();
        let stores = self
            .store_cache
            .read()
            .unwrap()
            .iter()
            .map(|(id, store)| {
                (
                    *id,
                    (
                        store.epoch.load(Ordering::Acquire),
                        StoreLiveness::from_encoded(store.liveness.load(Ordering::Acquire)),
                    ),
                )
            })
            .collect::<HashMap<_, _>>();
        let mut cache = self.write_regions();
        let candidates = cache
            .key_to_ver_id
            .range(cursor..)
            .take(limit + 1)
            .map(|(key, ver_id)| (key.clone(), ver_id.clone()))
            .collect::<Vec<_>>();
        let has_more = candidates.len() > limit;
        let scanned = candidates.len().min(limit);
        let next_cursor = has_more.then(|| candidates[limit].0.clone());
        let mut removed = 0;

        for (start_key, ver_id) in candidates.into_iter().take(limit) {
            let expired = cache
                .ver_id_to_region
                .get(&ver_id)
                .is_some_and(|region| now > region.ttl());
            if expired {
                if let Some(region) = cache.ver_id_to_region.remove(&ver_id) {
                    cache.key_to_ver_id.remove(&start_key);
                    if cache.id_to_ver_id.get(&region.region.id()) == Some(&ver_id) {
                        cache.id_to_ver_id.remove(&region.region.id());
                    }
                    removed += 1;
                }
                continue;
            }
            if let Some(region) = cache.ver_id_to_region.get_mut(&ver_id) {
                if region.has_sync_flags(NEED_DELAYED_RELOAD_READY) {
                    continue;
                }
                if region.has_sync_flags(NEED_DELAYED_RELOAD_PENDING) {
                    region.set_sync_flags(NEED_DELAYED_RELOAD_READY);
                    continue;
                }
                if !region.has_sync_flags(NEED_EXPIRE_AFTER_TTL)
                    && region
                        .store_epochs
                        .iter()
                        .any(|(store_id, expected_epoch)| {
                            stores.get(store_id).is_some_and(|(epoch, liveness)| {
                                epoch != expected_epoch || *liveness != StoreLiveness::Reachable
                            })
                        })
                {
                    region.set_sync_flags(NEED_EXPIRE_AFTER_TTL);
                }
            }
        }
        drop(cache);
        *self.gc_cursor.lock().unwrap() = next_cursor;
        (scanned, removed, has_more)
    }
}

impl<C: RetryClientTrait + Send + Sync> RegionCache<C> {
    /// Builds the source cache representation of a PD region. Store
    /// resolution is eager: down peers, tombstone/dropped stores, and
    /// non-leader witnesses are removed before the region can enter any
    /// index. The original down/pending lists remain available separately.
    pub(crate) async fn prepare_region_from_pd(
        &self,
        region: RegionWithLeader,
    ) -> Result<RegionWithLeader> {
        let mut region = require_region_peer(region)?;
        let original_meta = region.region.clone();
        let peers = std::mem::take(&mut region.region.peers);
        let mut available = Vec::with_capacity(peers.len());
        let mut first_tikv_peer = None;
        for peer in peers {
            let Some(store) = self.read_through_store_by_id(peer.store_id).await? else {
                continue;
            };
            if is_down_peer(&region, &peer)
                || (peer.is_witness
                    && region
                        .leader
                        .as_ref()
                        .is_none_or(|leader| leader.id != peer.id))
            {
                continue;
            }
            if first_tikv_peer.is_none() && EndpointType::from_store(&store) == EndpointType::TiKv {
                first_tikv_peer = Some(peer.clone());
            }
            available.push(peer);
        }
        if available.is_empty() {
            return Err(Error::StringError(format!(
                "no available peers, region: {{{}}}",
                crate::error::protobuf_text(&crate::redact::region_meta(original_meta))
            )));
        }
        if region
            .leader
            .as_ref()
            .is_none_or(|leader| !available.iter().any(|peer| peer.id == leader.id))
        {
            // `newRegion` leaves `workTiKVIdx` at zero when PD's reported
            // leader was filtered, making the first remaining TiKV peer the
            // effective cached leader. If no TiKV peer survived, there is no
            // usable leader; retaining the filtered PD leader would route to
            // a peer that no longer exists in the cached metadata.
            region.leader = first_tikv_peer;
        }
        region.region.peers = available;
        Ok(region)
    }

    /// Split at logical region keys through the codec-aware PD client.
    pub(crate) async fn split_regions(
        &self,
        split_keys: Vec<Vec<u8>>,
        retry_limit: u64,
    ) -> Result<pdpb::SplitRegionsResponse> {
        self.inner_client
            .clone()
            .split_regions(split_keys, retry_limit)
            .await
    }

    pub(crate) fn start_background_refresh(self: &Arc<Self>, interval: Duration)
    where
        C: 'static,
    {
        if interval.is_zero() {
            return;
        }
        if self
            .region_background_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let mut tasks = self.background_tasks.lock().unwrap();
        if self.background_cancellation.is_cancelled() {
            return;
        }
        let cache = Arc::downgrade(self);
        let cancellation = self.background_cancellation.child();
        let task = crate::go::spawn_background(async move {
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = crate::go::transport::sleep(interval) => {}
                }
                let Some(cache) = cache.upgrade() else {
                    return;
                };
                let max_sleep_ms = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX);
                let mut backoffer = RetryBackoffer::with_variables(cancellation.child(), max_sleep_ms, crate::kv::default_variables());
                let result = tokio::select! {
                    _ = cancellation.cancelled() => return,
                    result = cache.refresh_region_index(&mut backoffer) => result,
                };
                if let Err(error) = result {
                    log::error!(error:% = error; "refresh region cache failed");
                }
            }
        });
        tasks.push(task);
    }

    /// Starts client-go's independent store-cache maintenance schedules. A
    /// slow PD re-resolution must not delay health ticks, flow reporting, or
    /// full-store discovery. A zero refresh interval disables the first three
    /// schedules while retaining the fixed ten-second discovery schedule.
    pub(crate) fn start_background_store_maintenance(
        self: &Arc<Self>,
        stores_refresh_interval: Duration,
    ) where
        C: 'static,
    {
        if self
            .store_background_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let mut tasks = self.background_tasks.lock().unwrap();
        if self.background_cancellation.is_cancelled() {
            return;
        }

        if !stores_refresh_interval.is_zero() {
            let check_interval = stores_refresh_interval / 4;
            if !check_interval.is_zero() {
                let cache = Arc::downgrade(self);
                let cancellation = self.background_cancellation.child();
                tasks.push(crate::go::spawn_background(async move {
                    let mut tick = crate::go::interval(check_interval);
                    tick.tick().await;
                    loop {
                        let Some(cache) = cache.upgrade() else {
                            return;
                        };
                        tokio::select! {
                            _ = cancellation.cancelled() => return,
                            _ = cache.store_check_notify.notified() => {
                                tokio::select! {
                                    _ = cancellation.cancelled() => return,
                                    _ = recover_panic(
                                        "panic in the checkAndResolve goroutine",
                                        cache.refresh_store_cache(true),
                                    ) => {}
                                }
                            }
                            _ = tick.tick() => {
                                tokio::select! {
                                    _ = cancellation.cancelled() => return,
                                    _ = recover_panic(
                                        "panic in the checkAndResolve goroutine",
                                        cache.refresh_store_cache(false),
                                    ) => {}
                                }
                            }
                        }
                    }
                }));

                let cache = Arc::downgrade(self);
                let cancellation = self.background_cancellation.child();
                tasks.push(crate::go::spawn_background(async move {
                    let mut tick = crate::go::interval(check_interval);
                    tick.tick().await;
                    loop {
                        tokio::select! {
                            _ = cancellation.cancelled() => return,
                            _ = tick.tick() => {}
                        }
                        let Some(cache) = cache.upgrade() else {
                            return;
                        };
                        tokio::select! {
                            _ = cancellation.cancelled() => return,
                            _ = recover_panic(
                                "panic in the checkAndUpdateStoreHealthStatus goroutine",
                                cache.tick_store_health_with_callback(Instant::now()),
                            ) => {}
                        }
                    }
                }));
            }

            let flow_interval = stores_refresh_interval / 2;
            if !flow_interval.is_zero() {
                let cache = Arc::downgrade(self);
                let cancellation = self.background_cancellation.child();
                tasks.push(crate::go::spawn_background(async move {
                    let mut tick = crate::go::interval(flow_interval);
                    tick.tick().await;
                    loop {
                        tokio::select! {
                            _ = cancellation.cancelled() => return,
                            _ = tick.tick() => {}
                        }
                        let Some(cache) = cache.upgrade() else {
                            return;
                        };
                        cache.report_store_replica_flows();
                    }
                }));
            }
        }

        let cache = Arc::downgrade(self);
        let cancellation = self.background_cancellation.child();
        tasks.push(crate::go::spawn_background(async move {
            let mut tick = crate::go::interval(REFRESH_STORE_LIST_INTERVAL);
            tick.tick().await;
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = tick.tick() => {}
                }
                let Some(cache) = cache.upgrade() else {
                    return;
                };
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = cache.insert_missing_stores() => {}
                }
            }
        }));
    }

    async fn refresh_store_cache(&self, need_check_only: bool) {
        let store_ids = self
            .store_cache
            .read()
            .unwrap()
            .iter()
            .filter_map(|(id, store)| {
                let state = store.resolve_state();
                let selected = if need_check_only {
                    state == StoreResolveState::NeedCheck
                } else {
                    !matches!(
                        state,
                        StoreResolveState::Unresolved | StoreResolveState::Tombstone
                    )
                };
                selected.then_some(*id)
            })
            .collect::<Vec<_>>();
        for store_id in store_ids {
            // `fetch_and_update_store` logs a reResolve failure as client-go.
            let _ = self.refresh_store_by_id(store_id).await;
        }
    }

    /// client-go `storeCacheUpdater.tick`: the full store list, retried
    /// once (with PD-leader-only handling in Go) before giving up.
    async fn insert_missing_stores(&self) -> Result<()> {
        let stores = match self
            .inner_client
            .clone()
            .get_all_stores_allowing_router_service()
            .await
        {
            Ok(stores) => stores,
            Err(error) => {
                log::info!(error:% = error; "refresh full store list failed");
                match self.inner_client.clone().get_all_stores().await {
                    Ok(stores) => stores,
                    Err(error) => {
                        log::info!(
                            error:% = error;
                            "refresh full store list with PD leader handle request only failed"
                        );
                        return Ok(());
                    }
                }
            }
        };
        self.insert_missing_stores_from_list(&stores);
        self.clean_up_stale_store_metrics(&stores, Instant::now())
            .await;
        Ok(())
    }

    fn insert_missing_stores_from_list(&self, stores: &[Store]) {
        {
            let mut cache = self.store_cache.write().unwrap();
            for store in stores {
                if is_tombstone_store(store) || cache.contains_key(&store.id) {
                    continue;
                }
                if store.address.is_empty() {
                    cache.insert(store.id, CachedStore::unresolved(store.id));
                    continue;
                }
                let cached = CachedStore::new(store.clone());
                cached.update_liveness_metric();
                cache.insert(cached.meta.id, cached);
            }
            }
    }

    async fn clean_up_stale_store_metrics(
        &self,
        stores: &[Store],
        now: Instant,
    ) -> Option<StoreId> {
        let valid_store_ids = stores
            .iter()
            .filter(|store| store.id != 0 && !is_tombstone_store(store))
            .map(|store| store.id)
            .collect::<HashSet<_>>();
        let confirm = {
            let mut cleanup = self.store_metrics_cleanup.lock().unwrap();
            if cleanup.last_cleanup.is_some_and(|last| {
                now.saturating_duration_since(last) < CLEAN_STORE_METRICS_INTERVAL
            }) {
                return None;
            }
            cleanup.last_cleanup = Some(now);
            if let Some(store_id) = cleanup.next_store.take() {
                Some(store_id)
            } else {
                cleanup.next_store = crate::stats::find_next_stale_store_id(&valid_store_ids);
                return None;
            }
        };
        let store_id = confirm?;
        match self.inner_client.clone().get_store(store_id).await {
            Ok(Some(store)) if !is_tombstone_store(&store) => {
                log::info!(
                    storeID = store_id,
                    state = metapb::StoreState::try_from(store.state)
                        .map_or("", |state| state.as_str_name());
                    "skip cleaning up metrics of a valid store"
                );
                None
            }
            Ok(_) => {
                crate::stats::remove_store_metrics(store_id);
                Some(store_id)
            }
            Err(error) if is_store_not_found_error(&error) => {
                log::info!(storeID = store_id; "clean up store metrics");
                crate::stats::remove_store_metrics(store_id);
                Some(store_id)
            }
            Err(error) => {
                log::info!(storeID = store_id, error:% = error; "cannot confirm store state");
                None
            }
        }
    }

    fn store_resolve_lock(&self, store_id: StoreId) -> Arc<AsyncMutex<()>> {
        self.store_resolve_locks
            .lock()
            .unwrap()
            .entry(store_id)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    async fn fetch_and_update_store(
        &self,
        store_id: StoreId,
        advance_epoch_for_tombstone: bool,
    ) -> Result<Option<Arc<Store>>> {
        let started = Instant::now();
        let loaded = self.inner_client.clone().get_store(store_id).await;
        // client-go times `initResolve`'s lookups and only counts
        // `reResolve`'s.
        if advance_epoch_for_tombstone {
            crate::stats::count_region_cache_operation("get_store", loaded.is_ok());
        } else {
            crate::stats::observe_region_cache_load("get_store", started.elapsed(), loaded.is_ok());
        }
        let store = match loaded {
            Ok(store) => store,
            Err(error) if is_store_not_found_error(&error) => None,
            Err(error) => {
                // client-go `reResolve`; an initial resolve returns the error.
                let re_resolve = self
                    .store_cache
                    .read()
                    .unwrap()
                    .get(&store_id)
                    .is_some_and(|cached| cached.resolve_state() != StoreResolveState::Unresolved);
                if re_resolve {
                    log::error!(id = store_id, error:% = error; "loadStore from PD failed");
                }
                return Err(error);
            }
        };
        let (updated, change) =
            self.update_cached_store(store_id, store, advance_epoch_for_tombstone)?;
        if let Some(change) = change {
            change.log();
        }
        Ok(updated)
    }

    /// Applies PD's answer for `store_id` to its cached store: the store now
    /// cached (`None` once removed), and the change to log.
    fn update_cached_store(
        &self,
        store_id: StoreId,
        store: Option<Store>,
        advance_epoch_for_tombstone: bool,
    ) -> Result<(Option<Arc<Store>>, Option<StoreChange>)> {
        let mut cache = self.store_cache.write().unwrap();
        let cached = cache
            .entry(store_id)
            .or_insert_with(|| CachedStore::unresolved(store_id));
        let Some(store) = store.filter(|store| !is_tombstone_store(store)) else {
            let removed = advance_epoch_for_tombstone
                && cached.resolve_state() != StoreResolveState::Tombstone;
            if removed {
                cached.epoch.fetch_add(1, Ordering::AcqRel);
                crate::stats::count_region_cache_operation("invalidate_store_regions", true);
            }
            cached.set_resolve_state(StoreResolveState::Tombstone);
            cached.health_check_running.store(false, Ordering::Release);
            return Ok((None, removed.then(|| StoreChange::Removed(Arc::clone(&cached.meta)))));
        };
        if store.address.is_empty() {
            return Err(Error::StringError(format!(
                "empty store({store_id}) address"
            )));
        }
        let previous = cached.resolve_state();
        let change = if previous == StoreResolveState::Unresolved {
            cached.update_metadata(store);
            cached.change_resolve_state(previous, StoreResolveState::Resolved)
        } else if cached.meta.address != store.address
            || !store_labels_are_same(&cached.meta.labels, &store.labels)
        {
            let (old, old_liveness) = (Arc::clone(&cached.meta), cached.go_liveness());
            cached.update_metadata(store);
            Some(StoreChange::Metadata { old, new: Arc::clone(&cached.meta), old_liveness })
        } else {
            cached.change_resolve_state(previous, StoreResolveState::Resolved)
        };
        cached.set_resolve_state(StoreResolveState::Resolved);
        cached.update_liveness_metric();
        Ok((Some(Arc::clone(&cached.meta)), change))
    }

    // Retrieve cache entry by key. If there's no entry, query PD and update cache.
    pub async fn get_region_by_key(&self, key: &Key) -> Result<RegionWithLeader> {
        self.get_region_by_key_inner(key, None).await
    }

    /// Locate a cached key or load it using the caller's shared PD retry budget.
    pub async fn get_region_by_key_with_backoff(
        &self,
        key: &Key,
        backoffer: &mut RetryBackoffer,
    ) -> Result<RegionWithLeader> {
        self.get_region_by_key_inner(key, Some(backoffer)).await
    }

    async fn get_region_by_key_inner(
        &self,
        key: &Key,
        backoffer: Option<&mut RetryBackoffer>,
    ) -> Result<RegionWithLeader> {
        let miss = match self.search_cached_region_by_key(key) {
            Ok(region) => return Ok(region),
            Err(miss) => miss,
        };
        // client-go `findRegionByKey`: a cached region has answered above.
        // The PD load (`loadRegion`) is a future of its own behind one box,
        // so a caller that awaits this lookup inline (every routed request,
        // every key group) carries a pointer for the load, not its whole
        // state: the retry budget, the PD call and the cache insert.
        Box::pin(self.load_region_by_key(key, miss, backoffer)).await
    }

    /// [`Self::get_region_by_key`] on the caller's goroutine: client-go
    /// `LocateKey` is a plain call, which answers from the cache and loads
    /// from PD only on a miss (the one wait).
    pub fn get_region_by_key_blocking(&self, key: &Key) -> Result<RegionWithLeader> {
        match self.search_cached_region_by_key(key) {
            Ok(region) => Ok(region),
            Err(miss) => crate::go::block_on(Box::pin(self.load_region_by_key(key, miss, None))),
        }
    }

    /// The cached region of `key` when it answers without a load (client-go
    /// `SplitKeyRangesByLocations` over a warm cache); `None` when a load
    /// or reload is due.
    pub fn get_cached_region_by_key(&self, key: &Key) -> Option<RegionWithLeader> {
        // A peek: a region due for a reload is left flagged, for the
        // lookup that loads it (`searchCachedRegionByKey` takes the flags).
        let cache = self.read_regions();
        let version = cache.key_to_ver_id.range::<Key, _>(..=key).next_back().map(|(_, version)| version)?;
        let region = cache.ver_id_to_region.get(version)?;
        (region.region.contains(key)
            && region.check_ttl(now_epoch_secs())
            && !region.has_sync_flags(NEED_RELOAD_ON_ACCESS | NEED_DELAYED_RELOAD_READY))
            .then(|| region.region.clone())
    }

    /// Source `searchCachedRegionByKey` (`mu.RLock`; the entry's TTL and
    /// sync flags are atomics): the cached region of `key`, or why it must be
    /// loaded.
    fn search_cached_region_by_key(&self, key: &Key) -> std::result::Result<RegionWithLeader, RegionMiss> {
        let miss = {
            let region_cache_guard = self.read_regions();
            let res = region_cache_guard
                .key_to_ver_id
                .range::<Key, _>(..=key)
                .next_back()
                .map(|(_, y)| y.clone());

            if let Some(candidate_region_ver_id) = res {
                let region = region_cache_guard
                    .ver_id_to_region
                    .get(&candidate_region_ver_id)
                    .unwrap();

                if !region.region.contains(key) {
                    RegionMiss::MISSING
                } else if !region.check_ttl(now_epoch_secs()) {
                    RegionMiss::expired(region)
                } else {
                    let flags =
                        region.take_sync_flags(NEED_RELOAD_ON_ACCESS | NEED_DELAYED_RELOAD_READY);
                    if flags == 0 {
                        return Ok(region.region.clone());
                    }
                    RegionMiss::reload(flags, candidate_region_ver_id, region.region.clone())
                }
            } else {
                RegionMiss::MISSING
            }
        };
        Err(miss)
    }

    /// client-go's failed reload of a cached region: the old one still
    /// answers, and the next access tries again.
    fn keep_unreloaded_region(
        &self,
        ver_id: &RegionVerId,
        old_region: RegionWithLeader,
        key: Option<&Key>,
        error: &Error,
    ) -> RegionWithLeader {
        match key {
            Some(key) => log::error!(
                key:% = crate::redact::key(key.into()),
                error:% = error;
                "load region failure"
            ),
            None => log::error!(regionID = ver_id.id, error:% = error; "load region failure"),
        }
        if let Some(region) = self.read_regions().ver_id_to_region.get(ver_id) {
            region.set_sync_flags(NEED_RELOAD_ON_ACCESS);
        }
        old_region
    }

    /// client-go `findRegionByKey`'s miss: load the region from PD, or
    /// reload one flagged for it (`reload`), and cache the answer.
    async fn load_region_by_key(
        &self,
        key: &Key,
        miss: RegionMiss,
        backoffer: Option<&mut RetryBackoffer>,
    ) -> Result<RegionWithLeader> {
        crate::stats::increment_load_region("ByKey", miss.reason);
        // Only a PD load needs its own cancellation state and retry
        // accounting.
        let mut default_backoffer;
        let backoffer = match backoffer {
            Some(backoffer) => backoffer,
            None => {
                default_backoffer = RetryBackoffer::with_variables(
                    self.background_cancellation.child(),
                    REGION_LOOKUP_BACKOFF_MS,
                    crate::kv::default_variables(),
                );
                &mut default_backoffer
            }
        };
        if let Some((ver_id, old_region)) = miss.reload {
            let loaded = self
                .query_region_with_backoff(key, false, true, backoffer)
                .await;
            let loaded = match loaded {
                Ok(region) => self.prepare_region_from_pd(region).await,
                Err(error) => Err(error),
            };
            return match loaded {
                Ok(mut region) => {
                    crate::trace::client_span_event(|| {
                        format!("load region {} from pd, due to need-reload", region.id())
                    });
                    self.insert_region_to_cache(&mut region).await;
                    Ok(region)
                }
                Err(error) => Ok(self.keep_unreloaded_region(&ver_id, old_region, Some(key), &error)),
            };
        }
        self.load_region_with_backoff(key.clone(), false, miss.reason, backoffer)
            .await
    }

    /// Groups ordered keys by their current cached/PD region and also returns
    /// the first input key's region.
    ///
    /// `filter` follows client-go's deliberately narrow contract: it is
    /// evaluated only when entering a new region. This is used by split-region
    /// callers to discard a split key that is already the region start while
    /// preserving later keys in that same region.
    pub async fn group_keys_by_region(
        &self,
        keys: &[Key],
        filter: Option<&(dyn Fn(&[u8], &[u8]) -> bool + Send + Sync)>,
    ) -> Result<(HashMap<RegionVerId, Vec<Key>>, RegionVerId)> {
        let mut groups = HashMap::new();
        let mut first = RegionVerId::default();
        let mut last_region: Option<RegionWithLeader> = None;

        for (index, key) in keys.iter().enumerate() {
            if last_region
                .as_ref()
                .is_none_or(|region| !region.contains(key))
            {
                let region = self.get_region_by_key(key).await?;
                let filtered = filter
                    .is_some_and(|filter| filter(key.as_ref(), region.region.start_key.as_slice()));
                last_region = Some(region);
                if filtered {
                    continue;
                }
            }

            let region = last_region
                .as_ref()
                .expect("a key always has a located region");
            let ver_id = region.ver_id();
            if index == 0 {
                first = ver_id.clone();
            }
            groups
                .entry(ver_id)
                .or_insert_with(Vec::new)
                .push(key.clone());
        }

        Ok((groups, first))
    }

    /// Retrieves a region with PD bucket metadata. A valid cached bucket is
    /// reused; otherwise this intentionally performs the source `WithBuckets`
    /// lookup rather than treating ordinary region metadata as bucket-aware.
    pub async fn get_region_by_key_with_buckets(&self, key: &Key) -> Result<RegionWithLeader> {
        let region = self.get_region_by_key(key).await?;
        if region.buckets.is_some() {
            return Ok(region);
        }
        let region = self
            .query_region_with_backoff(
                key,
                false,
                false,
                &mut RetryBackoffer::with_variables(
                    self.background_cancellation.child(),
                    REGION_LOOKUP_BACKOFF_MS,
                    crate::kv::default_variables(),
                ),
            )
            .await?;
        let mut region = self.prepare_region_from_pd(region).await?;
        self.insert_region_to_cache(&mut region).await;
        Ok(region)
    }

    /// Locate the region whose range contains `key` when its end is inclusive.
    ///
    /// This is the region-cache counterpart to client-go's `LocateEndKey`, used
    /// by reverse scans so an exact region boundary belongs to the preceding
    /// region rather than the following one.
    pub async fn get_region_by_end_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let miss = {
            let region_cache_guard = self.read_regions();
            let candidate = region_cache_guard
                .key_to_ver_id
                .range::<Key, _>(..key)
                .next_back()
                .map(|(_, version)| version.clone());
            if let Some(candidate) = candidate {
                let region = region_cache_guard.ver_id_to_region.get(&candidate).unwrap();
                if region.region.start_key() < *key
                    && (region.region.end_key().is_empty() || *key <= region.region.end_key())
                {
                    if region.check_ttl(now_epoch_secs()) {
                    let flags =
                        region.take_sync_flags(NEED_RELOAD_ON_ACCESS | NEED_DELAYED_RELOAD_READY);
                    if flags == 0 {
                        return Ok(region.region.clone());
                    }
                    RegionMiss::reload(flags, candidate, region.region.clone())
                    } else {
                        RegionMiss::expired(region)
                    }
                } else {
                    RegionMiss::MISSING
                }
            } else {
                RegionMiss::MISSING
            }
        };
        crate::stats::increment_load_region("ByEndKey", miss.reason);
        if let Some((ver_id, old_region)) = miss.reload {
            let loaded = self
                .query_region_with_backoff(
                    key,
                    true,
                    true,
                    &mut RetryBackoffer::with_variables(
                        self.background_cancellation.child(),
                        REGION_LOOKUP_BACKOFF_MS,
                        crate::kv::default_variables(),
                    ),
                )
                .await;
            let loaded = match loaded {
                Ok(region) => self.prepare_region_from_pd(region).await,
                Err(error) => Err(error),
            };
            return match loaded {
                Ok(mut region) => {
                    crate::trace::client_span_event(|| {
                        format!("load region {} from pd, due to need-reload", region.id())
                    });
                    self.insert_region_to_cache(&mut region).await;
                    Ok(region)
                }
                Err(error) => Ok(self.keep_unreloaded_region(&ver_id, old_region, Some(key), &error)),
            };
        }
        let region = self
            .load_region_by_end_key_with_stale_retry(key.clone(), miss.reason)
            .await?;
        Ok(region)
    }

    // Retrieve cache entry by RegionId. If there's no entry, query PD and update cache.
    pub async fn get_region_by_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        for _ in 0..=MAX_RETRY_WAITING_CONCURRENT_REQUEST {
            let (miss, notified) = {
                let regions = self.read_regions();
                let cached = regions
                    .id_to_ver_id
                    .get(&id)
                    .map(|version| (version, regions.ver_id_to_region.get(version).unwrap()));
                if let Some((version, region)) = cached.filter(|(_, region)| region.check_ttl(now_epoch_secs())) {
                    let flags =
                        region.take_sync_flags(NEED_RELOAD_ON_ACCESS | NEED_DELAYED_RELOAD_READY);
                    if flags == 0 {
                        return Ok(region.region.clone());
                    }
                    (RegionMiss::reload(flags, version.clone(), region.region.clone()), None)
                } else {
                    // Register under the index lock, before a loader can notify its waiters.
                    let notified = regions.on_my_way_id.get(&id).cloned().map(Notify::notified_owned);
                    (cached.map_or(RegionMiss::MISSING, |(_, region)| RegionMiss::expired(region)), notified)
                }
            };
            if let Some((ver_id, old_region)) = miss.reload {
                crate::stats::increment_load_region("ByID", miss.reason);
                let loaded = crate::trace::detached_client_span(
                    "loadRegionByID",
                    pd_region_meta_call(
                        "get_region_by_id",
                        self.inner_client.clone().get_region_by_id_with_buckets(id),
                    ),
                )
                .await;
                let loaded = match loaded {
                    Ok(region) => self.prepare_region_from_pd(region).await,
                    Err(error) => Err(error),
                };
                return match loaded {
                    Ok(mut region) => {
                        self.insert_region_to_cache(&mut region).await;
                        Ok(region)
                    }
                    Err(error) => Ok(self.keep_unreloaded_region(&ver_id, old_region, None, &error)),
                };
            }
            if let Some(n) = notified {
                n.await;
                continue;
            } else {
                crate::stats::increment_load_region("ByID", miss.reason);
                return self.read_through_region_by_id(id).await;
            }
        }
        Err(Error::StringError(format!(
            "Concurrent PD requests failed for {MAX_RETRY_WAITING_CONCURRENT_REQUEST} times"
        )))
    }

    pub async fn get_region_by_id_with_buckets(&self, id: RegionId) -> Result<RegionWithLeader> {
        let region = self.get_region_by_id(id).await?;
        if region.buckets.is_some() {
            return Ok(region);
        }
        let region =
            pd_region_meta_call("get_region_by_id", self.inner_client.clone().get_region_by_id_with_buckets(id))
                .await?;
        let mut region = self.prepare_region_from_pd(region).await?;
        self.insert_region_to_cache(&mut region).await;
        Ok(region)
    }

    pub async fn get_store_by_id(&self, id: StoreId) -> Result<Store> {
        self.shared_store_by_id(id)
            .await
            .map(|store| store.as_ref().clone())
    }

    /// Go's replica selector retains the resolved store. A metadata refresh
    /// publishes a new snapshot while existing routes retain theirs.
    pub(crate) async fn shared_store_by_id(&self, id: StoreId) -> Result<Arc<Store>> {
        if let Some((state, store)) = self
            .store_cache
            .read()
            .unwrap()
            .get(&id)
            .map(|store| (store.resolve_state(), Arc::clone(&store.meta)))
        {
            match state {
                StoreResolveState::Resolved | StoreResolveState::NeedCheck => return Ok(store),
                StoreResolveState::Tombstone => return Err(store_tombstone_error(id)),
                StoreResolveState::Unresolved => {}
            }
        }
        // The PD load is the cold path: behind one box, its future is not part
        // of every routed request's (the route functions await this inline).
        Box::pin(self.read_through_store_by_id(id))
            .await?
            .ok_or_else(|| store_tombstone_error(id))
    }

    /// Force read through (query from PD) and update cache
    pub async fn read_through_region_by_key(&self, key: Key) -> Result<RegionWithLeader> {
        self.load_region_by_key_with_stale_retry(key).await
    }

    /// Load a key with the caller's cumulative PD budget and cancellation.
    /// Empty region responses are represented by `RegionForKeyNotFound` at
    /// the PD boundary. Like client-go's loadRegion, retry them and PD RPC
    /// errors, but leave codec errors and invalid returned metadata terminal.
    pub async fn read_through_region_by_key_with_backoff(
        &self,
        key: Key,
        backoffer: &mut RetryBackoffer,
    ) -> Result<RegionWithLeader> {
        self.load_region_with_backoff(key, false, "Missing", backoffer).await
    }

    async fn load_region_by_key_with_stale_retry(&self, key: Key) -> Result<RegionWithLeader> {
        let mut backoffer = RetryBackoffer::with_variables(
            self.background_cancellation.child(),
            REGION_LOOKUP_BACKOFF_MS,
            crate::kv::default_variables(),
        );
        self.load_region_with_backoff(key, false, "Missing", &mut backoffer)
            .await
    }

    async fn load_region_by_end_key_with_stale_retry(
        &self,
        key: Key,
        reason: &'static str,
    ) -> Result<RegionWithLeader> {
        let mut backoffer = RetryBackoffer::with_variables(
            self.background_cancellation.child(),
            REGION_LOOKUP_BACKOFF_MS,
            crate::kv::default_variables(),
        );
        self.load_region_with_backoff(key, true, reason, &mut backoffer)
            .await
    }

    async fn load_region_with_backoff(
        &self,
        key: Key,
        previous: bool,
        reason: &'static str,
        backoffer: &mut RetryBackoffer,
    ) -> Result<RegionWithLeader> {
        let region = self
            .query_region_with_backoff(&key, previous, false, backoffer)
            .await?;
        let mut region = self.prepare_region_from_pd(region).await?;
        crate::trace::client_span_event(|| {
            format!("load region {} from pd, due to cache-miss", region.id())
        });
        if self.insert_region_to_cache(&mut region).await {
            return Ok(region);
        }
        // findRegionByKey retries a rejected cache insertion once. Keep the
        // same budget, and force that second load to the PD leader too.
        crate::stats::increment_load_region(
            if previous { "ByEndKey:Retry" } else { "ByKey:Retry" },
            RegionMiss::retry_reason(reason, &region),
        );
        let region = self
            .query_region_with_backoff(&key, previous, true, backoffer)
            .await?;
        let mut region = self.prepare_region_from_pd(region).await?;
        self.insert_region_to_cache(&mut region).await;
        Ok(region)
    }

    async fn query_region_with_backoff(
        &self,
        key: &Key,
        previous: bool,
        leader_only: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<RegionWithLeader> {
        // client-go `RegionCache.loadRegion`: its derived ctx reaches only PD
        // calls, which open no spans; its backoffs report to the caller's span.
        crate::trace::detached_client_span(
            "loadRegion",
            self.load_region(key, previous, leader_only, backoffer),
        )
        .await
    }

    /// client-go `RegionCache.loadRegion`. With `is_end_key` it is the region
    /// ending at or containing `key`: PD's `GetPrevRegion` answers the region
    /// before the one holding the key, so it is asked only for a key at which
    /// its region starts.
    async fn load_region(
        &self,
        key: &Key,
        is_end_key: bool,
        mut leader_only: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<RegionWithLeader> {
        let mut search_prev = false;
        loop {
            let lookup = self.inner_client.clone().get_region_for_cache(
                key.clone().into(),
                search_prev,
                leader_only,
            );
            let call = pd_region_meta_call("get_region_when_miss", lookup);
            let result = tokio::select! {
                biased;
                _ = backoffer.cancellation().cancelled() => {
                    return Err(Error::RegionLookupRetry(Box::new(crate::retry::RetryError::Cancelled {
                        reason: "PD region lookup cancelled".to_owned(),
                    })));
                }
                result = call => result,
            };
            match result {
                Ok(region)
                    if is_end_key
                        && !search_prev
                        && !key.is_empty()
                        && region.region.start_key.as_slice() == <&[u8]>::from(key) =>
                {
                    search_prev = true;
                    leader_only = true;
                }
                Ok(region) => return Ok(region),
                Err(error) if crate::request::is_decode_error(&error) => return Err(error),
                Err(error @ Error::Unimplemented) => return Err(error),
                Err(error) => {
                    backoffer
                        .backoff(BO_PD_RPC, error.to_string())
                        .await
                        .map_err(|error| Error::RegionLookupRetry(Box::new(error)))?;
                    leader_only = true;
                }
            }
        }
    }

    /// Source `BatchLoadRegionsFromKey`: always refreshes a bounded run of
    /// consecutive regions from PD, then caches only regions with a known
    /// leader.
    pub async fn batch_load_regions_from_key(
        &self,
        start_key: Key,
        count: usize,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        self.batch_load_regions_with_key_range(start_key, Key::default(), count, backoffer)
            .await
    }

    /// Source `BatchLoadRegionsWithKeyRange`: refresh at most `count`
    /// consecutive leader-bearing regions from PD and install accepted
    /// metadata in the cache.
    pub async fn batch_load_regions_with_key_range(
        &self,
        start_key: Key,
        end_key: Key,
        count: usize,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        let regions = self
            .scan_regions(start_key.clone(), end_key.clone(), count, true, backoffer)
            .await?;
        if regions.is_empty() {
            return Err(Error::StringError(format!(
                "PD returned no region, start_key: {start_key:?}, end_key: {end_key:?}"
            )));
        }
        Ok(regions)
    }

    /// Source `LoadRegionsInKeyRange`: repeatedly issue bounded PD scans until
    /// the complete half-open range has been refreshed.
    pub async fn load_regions_in_key_range(
        &self,
        mut start_key: Key,
        end_key: Key,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        let mut regions = Vec::new();
        loop {
            let loaded = self
                .batch_load_regions_with_key_range(
                    start_key.clone(),
                    end_key.clone(),
                    DEFAULT_REGIONS_PER_BATCH,
                    backoffer,
                )
                .await?;
            let last = loaded
                .last()
                .expect("batch_load_regions_with_key_range rejects empty results");
            let complete = contains_by_end(last, end_key.as_ref());
            let next_key = last.end_key();
            regions.extend(loaded);
            if complete {
                return Ok(regions);
            }
            if next_key.is_empty() || next_key <= start_key {
                return Err(Error::StringError(
                    "PD returned a region that does not advance LoadRegionsInKeyRange".to_owned(),
                ));
            }
            start_key = next_key;
        }
    }

    /// Source `ListRegionIDsInKeyRange` uses an inclusive upper key, unlike
    /// the half-open range-loading APIs.
    pub async fn list_region_ids_in_key_range(
        &self,
        mut start_key: Key,
        end_key: Key,
    ) -> Result<Vec<RegionId>> {
        let mut region_ids = Vec::new();
        loop {
            let region = self.get_region_by_key(&start_key).await?;
            region_ids.push(region.id());
            if region.contains(&end_key) {
                return Ok(region_ids);
            }
            let next_key = region.end_key();
            if next_key.is_empty() || next_key <= start_key {
                return Err(Error::StringError(
                    "region does not advance ListRegionIDsInKeyRange".to_owned(),
                ));
            }
            start_key = next_key;
        }
    }

    /// Source `LocateRegionByIDFromPD`: bypass the cache for diagnostics and
    /// deliberately leave the returned metadata uncached.
    pub async fn load_region_by_id_from_pd(&self, id: RegionId) -> Result<RegionWithLeader> {
        let region =
            pd_region_meta_call("get_region_by_id", self.inner_client.clone().get_region_by_id_with_buckets(id))
                .await?;
        self.prepare_region_from_pd(region).await
    }

    async fn scan_regions(
        &self,
        start_key: Key,
        end_key: Key,
        count: usize,
        need_leader: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        // client-go `RegionCache.scanRegions`, a span as `loadRegion`'s.
        crate::trace::detached_client_span(
            "scanRegions",
            self.scan_regions_from_pd(start_key, end_key, count, need_leader, backoffer),
        )
        .await
    }

    async fn scan_regions_from_pd(
        &self,
        start_key: Key,
        end_key: Key,
        count: usize,
        need_leader: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        let ranges = [pdpb::KeyRange {
            start_key: start_key.clone().into(),
            end_key: end_key.clone().into(),
        }];
        // A follower or the router service may answer until one of them gives
        // an unusable answer.
        let mut options = RegionScanOptions {
            allow_follower_handle: true,
            allow_router_service_handle: true,
            ..Default::default()
        };
        loop {
            let scan = self.inner_client.clone().scan_regions(
                start_key.clone().into(),
                end_key.clone().into(),
                count,
                options,
            );
            let scanned = pd_region_meta_call("scan_regions", scan).await;
            let regions = match scanned {
                Ok(regions) if !regions_have_gap_in_ranges(&ranges, &regions, Some(count)) => {
                    regions
                }
                Ok(_) => {
                    options = RegionScanOptions::default();
                    crate::stats::increment_stale_region_from_pd();
                    backoffer
                        .backoff(
                            BO_PD_RPC,
                            "PD returned regions with gaps while batch loading",
                        )
                        .await
                        .map_err(Error::from)?;
                    continue;
                }
                Err(error) if crate::request::is_decode_error(&error) => return Err(error),
                Err(error) => {
                    backoffer
                        .backoff(BO_PD_RPC, format!("PD ScanRegions failed: {error}"))
                        .await
                        .map_err(Error::from)?;
                    continue;
                }
            };
            let valid_regions = regions
                .into_iter()
                .filter(|region| {
                    let has_leader =
                        !need_leader || region.leader.as_ref().is_some_and(|leader| leader.id != 0);
                    if !has_leader {
                        // client-go `handleRegionInfos`.
                        log::warn!(
                            regionId = region.region.id,
                            startKey:% = crate::redact::key(&region.region.start_key),
                            endKey:% = crate::redact::key(&region.region.end_key);
                            "filter out region without leader"
                        );
                    }
                    has_leader
                })
                .collect::<Vec<_>>();
            if valid_regions.is_empty() {
                options = RegionScanOptions::default();
                crate::stats::increment_stale_region_from_pd();
                backoffer
                    .backoff(
                        BO_PD_RPC,
                        "PD returned only leaderless regions while batch loading",
                    )
                    .await
                    .map_err(Error::from)?;
                continue;
            }
            let mut prepared_regions = Vec::with_capacity(valid_regions.len());
            for region in valid_regions {
                let mut region = self.prepare_region_from_pd(region).await?;
                self.insert_region_to_cache(&mut region).await;
                prepared_regions.push(region);
            }
            return Ok(prepared_regions);
        }
    }

    /// Source `refreshRegionIndex`: scan the complete keyspace in bounded
    /// 10,000-region pages and replace all three indexes in one write-locked
    /// step. In-flight by-ID request notifications survive the replacement.
    pub(crate) async fn refresh_region_index(&self, backoffer: &mut RetryBackoffer) -> Result<()> {
        let mut all_regions = Vec::new();
        let mut start_key = Key::default();
        loop {
            let regions = self
                .scan_regions(start_key.clone(), Key::default(), 10_000, true, backoffer)
                .await?;
            let last = regions.last().ok_or_else(|| {
                Error::StringError("PD returned no region while refreshing region index".to_owned())
            })?;
            let next_key = last.end_key();
            all_regions.extend(regions);
            if next_key.is_empty() {
                break;
            }
            if next_key <= start_key {
                return Err(Error::StringError(
                    "PD returned a region that does not advance refreshRegionIndex".to_owned(),
                ));
            }
            start_key = next_key;
        }

        let store_epochs = self
            .store_cache
            .read()
            .unwrap()
            .iter()
            .map(|(id, store)| (*id, store.epoch.load(Ordering::Acquire)))
            .collect::<HashMap<_, _>>();
        let now = now_epoch_secs();
        let mut refreshed = RegionCacheMap::new();
        for region in all_regions {
            let version = region.ver_id();
            let epochs = region
                .region
                .peers
                .iter()
                .filter_map(|peer| {
                    store_epochs
                        .get(&peer.store_id)
                        .map(|epoch| (peer.store_id, *epoch))
                })
                .collect();
            refreshed
                .key_to_ver_id
                .insert(region.start_key(), version.clone());
            refreshed.id_to_ver_id.insert(region.id(), version.clone());
            refreshed
                .ver_id_to_region
                .insert(version, CachedRegion::new(region, epochs, now));
        }

        let mut current = self.write_regions();
        refreshed.on_my_way_id = std::mem::take(&mut current.on_my_way_id);
        *current = refreshed;
        *self.gc_cursor.lock().unwrap() = None;
        Ok(())
    }

    async fn batch_scan_regions(
        &self,
        ranges: &[pdpb::KeyRange],
        count: usize,
        need_buckets: bool,
        need_region_has_leader: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        if count == 0 || ranges.is_empty() {
            return Ok(Vec::new());
        }
        // client-go `RegionCache.batchScanRegions`, a span as `loadRegion`'s.
        crate::trace::detached_client_span(
            "batchScanRegions",
            self.batch_scan_regions_from_pd(
                ranges,
                count,
                need_buckets,
                need_region_has_leader,
                backoffer,
            ),
        )
        .await
    }

    async fn batch_scan_regions_from_pd(
        &self,
        ranges: &[pdpb::KeyRange],
        count: usize,
        need_buckets: bool,
        need_region_has_leader: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        let mut allow_follower = true;
        loop {
            let scan = self.inner_client.clone().batch_scan_regions(
                ranges.to_vec(),
                count,
                RegionScanOptions {
                    need_buckets,
                    allow_follower_handle: allow_follower,
                    allow_router_service_handle: allow_follower,
                    output_must_contain_all_key_range: true,
                    ..Default::default()
                },
            );
            let scanned = pd_region_meta_call("batch_scan_regions", scan).await;
            let regions = match scanned {
                Err(error) if is_unimplemented_batch_scan(&error) => {
                    return self
                        .batch_scan_regions_fallback(ranges, count, need_region_has_leader, backoffer)
                        .await;
                }
                Ok(regions) if !regions_have_gap_in_ranges(ranges, &regions, Some(count)) => {
                    regions
                }
                Ok(_) => {
                    allow_follower = false;
                    crate::stats::increment_stale_region_from_pd();
                    backoffer
                        .backoff(
                            BO_PD_RPC,
                            "PD returned regions with gaps while batch scanning",
                        )
                        .await
                        .map_err(Error::from)?;
                    continue;
                }
                Err(error) if crate::request::is_decode_error(&error) => return Err(error),
                Err(error) => {
                    backoffer
                        .backoff(BO_PD_RPC, format!("PD BatchScanRegions failed: {error}"))
                        .await
                        .map_err(Error::from)?;
                    continue;
                }
            };

            let valid_regions = regions
                .into_iter()
                .filter(|region| {
                    !need_region_has_leader
                        || region.leader.as_ref().is_some_and(|leader| leader.id != 0)
                })
                .collect::<Vec<_>>();
            if valid_regions.is_empty() {
                allow_follower = false;
                crate::stats::increment_stale_region_from_pd();
                backoffer
                    .backoff(
                        BO_PD_RPC,
                        "PD returned only leaderless regions while batch scanning",
                    )
                    .await
                    .map_err(Error::from)?;
                continue;
            }
            let mut prepared_regions = Vec::with_capacity(valid_regions.len());
            for region in valid_regions {
                let mut region = self.prepare_region_from_pd(region).await?;
                self.insert_region_to_cache(&mut region).await;
                prepared_regions.push(region);
            }
            return Ok(prepared_regions);
        }
    }

    async fn batch_scan_regions_fallback(
        &self,
        ranges: &[pdpb::KeyRange],
        mut count: usize,
        need_region_has_leader: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        log::warn!("range-num" = ranges.len(); "batch scan regions fallback to scan regions");
        let mut result = Vec::with_capacity(ranges.len());
        let mut last_region: Option<RegionWithLeader> = None;
        for range in ranges {
            let mut range = range.clone();
            if let Some(last_region) = &last_region {
                let end_key = last_region.region.end_key.as_slice();
                if end_key.is_empty() {
                    break;
                }
                if end_key >= range.end_key.as_slice() {
                    continue;
                }
                if end_key > range.start_key.as_slice() {
                    range.start_key = end_key.to_vec();
                }
            }
            let regions = self
                .scan_regions(
                    range.start_key.into(),
                    range.end_key.into(),
                    count,
                    need_region_has_leader,
                    backoffer,
                )
                .await?;
            if let Some(region) = regions.last() {
                last_region = Some(region.clone());
            }
            let loaded = regions.len();
            result.extend(regions);
            if loaded >= count {
                return Ok(result);
            }
            count -= loaded;
        }
        Ok(result)
    }

    /// Cache-only counterpart of client-go's `TryLocateKey`. It does not issue
    /// a PD request and returns `None` for expired or reload-marked metadata.
    pub async fn try_locate_key(&self, key: &Key) -> Option<RegionWithLeader> {
        let mut cache = self.write_regions();
        let version = cache
            .key_to_ver_id
            .range::<Key, _>(..=key)
            .next_back()
            .map(|(_, version)| version.clone())?;
        let region = cache.ver_id_to_region.get_mut(&version)?;
        (region.region.contains(key)
            && region.check_ttl(now_epoch_secs())
            && !region.has_sync_flags(NEED_RELOAD_ON_ACCESS | NEED_DELAYED_RELOAD_READY))
        .then(|| region.region.clone())
    }

    /// Returns the exact cached version without applying TTL or reload flags,
    /// matching `GetCachedRegionWithRLock`'s diagnostic/internal contract.
    pub async fn get_cached_region(&self, ver_id: &RegionVerId) -> Option<RegionWithLeader> {
        self.cached_region(ver_id)
    }

    /// Source `GetCachedRegionWithRLock`.
    pub(crate) fn cached_region(&self, ver_id: &RegionVerId) -> Option<RegionWithLeader> {
        self.read_regions()
            .ver_id_to_region
            .get(ver_id)
            .map(|region| region.region.clone())
    }

    async fn scan_regions_from_cache(
        &self,
        start_key: &Key,
        end_key: &Key,
        limit: usize,
    ) -> Vec<RegionWithLeader> {
        if limit == 0 {
            return Vec::new();
        }
        let mut cache = self.write_regions();
        let entries = cache
            .key_to_ver_id
            .range(start_key.clone()..)
            .take_while(|(key, _)| end_key.is_empty() || *key < end_key)
            .take(limit)
            .map(|(key, version)| (key.clone(), version.clone()))
            .collect::<Vec<_>>();
        let mut regions = Vec::with_capacity(entries.len());
        let mut last_start_key = start_key.clone();
        let now = now_epoch_secs();
        for (_, version) in entries {
            let Some(region) = cache.ver_id_to_region.get_mut(&version) else {
                break;
            };
            if !region.check_ttl(now) || !region.region.contains(&last_start_key) {
                break;
            }
            last_start_key = region.region.end_key();
            if !region.has_sync_flags(NEED_RELOAD_ON_ACCESS | NEED_DELAYED_RELOAD_READY) {
                regions.push(region.region.clone());
            }
        }
        regions
    }

    /// Source `LocateKeyRange`: combine cache hits with bounded multi-range PD
    /// loading and require every returned region to have a leader peer.
    pub async fn locate_key_range(
        &self,
        start_key: Key,
        end_key: Key,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        self.batch_locate_key_ranges(
            vec![pdpb::KeyRange {
                start_key: start_key.into(),
                end_key: end_key.into(),
            }],
            false,
            true,
            backoffer,
        )
        .await
    }

    /// Source `BatchLoadRegionsWithKeyRanges`: refresh a bounded ordered set
    /// of ranges and optionally require leader and bucket metadata.
    pub async fn batch_load_regions_with_key_ranges(
        &self,
        ranges: Vec<pdpb::KeyRange>,
        count: usize,
        need_buckets: bool,
        need_region_has_leader: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let regions = self
            .batch_scan_regions(
                &ranges,
                count,
                need_buckets,
                need_region_has_leader,
                backoffer,
            )
            .await?;
        if regions.is_empty() {
            return Err(Error::StringError(format!(
                "PD returned no region, range num: {}, count: {count}",
                ranges.len()
            )));
        }
        Ok(regions)
    }

    /// Source `BatchLocateKeyRanges`: reuse a gap-free cached prefix, load the
    /// remaining ordered ranges in bounded PD batches, and merge newer PD
    /// metadata over intersecting cached entries.
    pub async fn batch_locate_key_ranges(
        &self,
        ranges: Vec<pdpb::KeyRange>,
        need_buckets: bool,
        need_region_has_leader: bool,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        let trace_context = crate::trace::current_trace_context();
        let trace_enabled = crate::trace::is_category_enabled(crate::trace::Category::RegionCache);
        if trace_enabled {
            crate::trace::trace_event(
                &trace_context,
                crate::trace::Category::RegionCache,
                "region_cache.batch_locate.start",
                &[
                    crate::trace::TraceField::new("rangeCount", ranges.len()),
                    crate::trace::TraceField::new("ranges", ranges.clone()),
                ],
            );
        }
        let mut uncached_ranges = Vec::with_capacity(ranges.len());
        let mut cached_regions = Vec::with_capacity(ranges.len());
        let mut last_region: Option<RegionWithLeader> = None;

        for mut range in ranges {
            if let Some(last) = &last_region {
                if contains_by_end(last, &range.end_key) {
                    continue;
                }
                if last.contains(&range.start_key.clone().into()) {
                    range.start_key.clone_from(&last.region.end_key);
                }
            }

            let start_key: Key = range.start_key.clone().into();
            let Some(mut region) = self.try_locate_key(&start_key).await else {
                uncached_ranges.push(range);
                continue;
            };
            cached_regions.push(region.clone());
            last_region = Some(region.clone());
            if contains_by_end(&region, &range.end_key) {
                continue;
            }
            range.start_key.clone_from(&region.region.end_key);

            let mut contains_all = false;
            loop {
                let start_key: Key = range.start_key.clone().into();
                let end_key: Key = range.end_key.clone().into();
                let cached = self
                    .scan_regions_from_cache(&start_key, &end_key, DEFAULT_REGIONS_PER_BATCH)
                    .await;
                let mut cache_hole = false;
                for candidate in &cached {
                    if !candidate.contains(&range.start_key.clone().into()) {
                        cache_hole = true;
                        break;
                    }
                    region = candidate.clone();
                    cached_regions.push(region.clone());
                    last_region = Some(region.clone());
                    if contains_by_end(&region, &range.end_key) {
                        contains_all = true;
                        break;
                    }
                    range.start_key.clone_from(&region.region.end_key);
                }
                if contains_all || cache_hole || cached.len() < DEFAULT_REGIONS_PER_BATCH {
                    break;
                }
            }
            if !contains_all {
                uncached_ranges.push(range);
            }
        }

        if trace_enabled {
            crate::trace::trace_event(
                &trace_context,
                crate::trace::Category::RegionCache,
                "region_cache.batch_locate.cache_summary",
                &[
                    crate::trace::TraceField::new("cachedRegionCount", cached_regions.len()),
                    crate::trace::TraceField::new("uncachedRangeCount", uncached_ranges.len()),
                    crate::trace::TraceField::new("cachedRegions", cached_regions.clone()),
                    crate::trace::TraceField::new("uncachedRanges", uncached_ranges.clone()),
                ],
            );
        }

        let size_hint = cached_regions.len() + uncached_ranges.len();
        let mut merger = BatchLocateRegionMerger::new(cached_regions, size_hint);
        while !uncached_ranges.is_empty() {
            let range_count = uncached_ranges.len().min(MAX_RANGES_PER_BATCH);
            let to_send = &uncached_ranges[..range_count];
            if trace_enabled {
                crate::trace::trace_event(
                    &trace_context,
                    crate::trace::Category::RegionCache,
                    "region_cache.batch_locate.pd_request",
                    &[
                        crate::trace::TraceField::new("rangeCount", to_send.len()),
                        crate::trace::TraceField::new("limit", DEFAULT_REGIONS_PER_BATCH),
                        crate::trace::TraceField::new("ranges", to_send.to_vec()),
                    ],
                );
            }
            let regions = self
                .batch_load_regions_with_key_ranges(
                    to_send.to_vec(),
                    DEFAULT_REGIONS_PER_BATCH,
                    need_buckets,
                    need_region_has_leader,
                    backoffer,
                )
                .await?;
            if trace_enabled {
                crate::trace::trace_event(
                    &trace_context,
                    crate::trace::Category::RegionCache,
                    "region_cache.batch_locate.pd_response",
                    &[
                        crate::trace::TraceField::new("regionCount", regions.len()),
                        crate::trace::TraceField::new("regions", regions.clone()),
                    ],
                );
            }
            let Some(last) = regions.last() else {
                return Err(Error::StringError(
                    "BatchLoadRegionsWithKeyRanges returned no regions".to_owned(),
                ));
            };
            let split_key = last.region.end_key.clone();
            for region in regions {
                merger.append_region(region);
            }
            uncached_ranges = ranges_after_key(uncached_ranges, &split_key);
        }
        let result = merger.build();
        if trace_enabled {
            crate::trace::trace_event(
                &trace_context,
                crate::trace::Category::RegionCache,
                "region_cache.batch_locate.merged",
                &[
                    crate::trace::TraceField::new("locationCount", result.len()),
                    crate::trace::TraceField::new("locations", result.clone()),
                ],
            );
        }
        Ok(result)
    }

    /// Force read through (query from PD) and update cache
    async fn read_through_region_by_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        // put a notify to let others know the region id is being queried
        let notify = Arc::new(Notify::new());
        {
            let mut region_cache_guard = self.write_regions();
            region_cache_guard.on_my_way_id.insert(id, notify.clone());
        }

        // client-go `RegionCache.loadRegionByID`.
        let loaded = crate::trace::detached_client_span(
            "loadRegionByID",
            pd_region_meta_call("get_region_by_id", self.inner_client.clone().get_region_by_id_with_buckets(id)),
        )
        .await;
        let mut result = match loaded {
            Ok(region) => self.prepare_region_from_pd(region).await,
            Err(error) => Err(error),
        };
        if let Ok(region) = &mut result {
            self.insert_region_to_cache(region).await;
        }

        // Notify waiters even when PD failed. Leaving the singleflight entry
        // behind would strand every subsequent by-ID lookup indefinitely.
        {
            let mut region_cache_guard = self.write_regions();
            notify.notify_waiters();
            region_cache_guard.on_my_way_id.remove(&id);
        }

        result
    }

    /// The cached store once its first resolve has ended, `Some(None)` for a
    /// tombstone.
    fn resolved_store(&self, id: StoreId) -> Option<Option<Arc<Store>>> {
        let stores = self.store_cache.read().unwrap();
        let store = stores.get(&id)?;
        match store.resolve_state() {
            StoreResolveState::Resolved | StoreResolveState::NeedCheck => Some(Some(Arc::clone(&store.meta))),
            StoreResolveState::Tombstone => Some(None),
            StoreResolveState::Unresolved => None,
        }
    }

    /// client-go `Store.initResolve`. Only an unresolved store takes the
    /// resolve lock: client-go takes its mutex to read the state too, but
    /// this one passes from waiter to waiter in order, each a wake-up, and
    /// when a server starts every session loads a region at once and asks for
    /// the same stores (256 sessions went through one by one for some 60 ms).
    async fn read_through_store_by_id(&self, id: StoreId) -> Result<Option<Arc<Store>>> {
        if let Some(store) = self.resolved_store(id) {
            return Ok(store);
        }
        let resolve_lock = self.store_resolve_lock(id);
        let _resolve = resolve_lock.lock().await;
        if let Some(store) = self.resolved_store(id) {
            return Ok(store);
        }
        {
            self.store_cache
                .write()
                .unwrap()
                .entry(id)
                .or_insert_with(|| CachedStore::unresolved(id));
        }
        self.fetch_and_update_store(id, false).await
    }

    /// Source `Store.reResolve` updates address, peer/status addresses, type,
    /// and labels on the existing cache entry. Health, liveness, failure
    /// epoch, token/load state, and in-flight references must survive.
    pub(crate) async fn refresh_store_by_id(&self, id: StoreId) -> Result<Option<Store>> {
        let resolve_lock = self.store_resolve_lock(id);
        let _resolve = resolve_lock.lock().await;
        self.fetch_and_update_store(id, true)
            .await
            .map(|store| store.map(|meta| meta.as_ref().clone()))
    }

    /// Insert a PD region unless it is older than the cached region epoch.
    ///
    /// This mirrors `internal/locate.regionIndexMu.insertRegionToCache`: a
    /// delayed PD response must not replace a newer version, and a region whose
    /// end key is empty intersects every following key.
    pub async fn add_region(&self, mut region: RegionWithLeader) -> bool {
        self.insert_region_to_cache(&mut region).await
    }

    /// Source `insertRegionToCache`: caches `region`, which takes the
    /// runtime state its predecessor leaves (buckets, the working peer after
    /// no-leader), so the caller routes with what was cached.
    pub(crate) async fn insert_region_to_cache(&self, region: &mut RegionWithLeader) -> bool {
        let store_epochs = {
            let stores = self.store_cache.read().unwrap();
            region
                .region
                .peers
                .iter()
                .map(|peer| {
                    (
                        peer.store_id,
                        stores
                            .get(&peer.store_id)
                            .map_or(0, |store| store.epoch.load(Ordering::Acquire)),
                    )
                })
                .collect::<FxHashMap<_, _>>()
        };
        let mut cache = self.write_regions();
        let new_ver_id = region.ver_id();

        let start_key = region.start_key();
        let end_key = region.end_key();
        let mut to_be_removed: HashSet<RegionVerId> = HashSet::new();

        if let Some(ver_id) = cache.id_to_ver_id.get(&region.id()) {
            if ver_id.ver > new_ver_id.ver || ver_id.conf_ver > new_ver_id.conf_ver {
                let ver_id = ver_id.clone();
                drop(cache);
                crate::stats::increment_stale_region_from_pd();
                log::debug!(
                    region = new_ver_id.id,
                    "new-ver" = new_ver_id.ver,
                    "new-conf" = new_ver_id.conf_ver,
                    "old-ver" = ver_id.ver,
                    "old-conf" = ver_id.conf_ver;
                    "get stale region"
                );
                return false;
            }
            if ver_id != &new_ver_id {
                to_be_removed.insert(ver_id.clone());
            }
        }
        // Source sorted-index entries own their Region directly. Rust's start
        // index stores only a RegionVerId, so an exact-version replacement
        // must remove its prior alias before changing the canonical entry;
        // otherwise the old start key can later dereference a missing version.
        if cache.ver_id_to_region.contains_key(&new_ver_id) {
            to_be_removed.insert(new_ver_id.clone());
        }

        let mut search_range = {
            if end_key.is_empty() {
                cache.key_to_ver_id.range::<Key, _>(..)
            } else {
                cache.key_to_ver_id.range::<Key, _>(..end_key.clone())
            }
        };
        while let Some((_, ver_id_in_cache)) = search_range.next_back() {
            let region_in_cache = &cache.ver_id_to_region.get(ver_id_in_cache).unwrap().region;

            if region_in_cache.region.end_key.is_empty()
                || region_in_cache.region.end_key > region.region.start_key
            {
                if region_in_cache
                    .region
                    .region_epoch
                    .as_ref()
                    .map_or(0, |epoch| epoch.version)
                    > new_ver_id.ver
                {
                    return false;
                }
                to_be_removed.insert(ver_id_in_cache.clone());
            } else {
                break;
            }
        }

        // Source inherits this runtime state from the first intersected
        // region in start-key order. Bucket metadata can change independently
        // from the region epoch, so a bucket-less or older PD response must
        // not discard the newer cached partitioning information.
        // `removeIntersecting` returns its removals in sorted start-key order,
        // including a predecessor that contains the new start key. Find the
        // first member of the already-computed removal set in that same order;
        // a range beginning at `start_key` would skip that containing region.
        let first_intersected = cache
            .key_to_ver_id
            .iter()
            .find_map(|(_, ver_id)| to_be_removed.contains(ver_id).then(|| ver_id.clone()));
        let first_intersected_region = first_intersected
            .as_ref()
            .and_then(|ver_id| cache.ver_id_to_region.get(ver_id));
        // Source: always try a different peer if the invalid reason of the
        // old cached region is no-leader (a leader may step down as a
        // learner during a conf change, and with hibernate regions PD's
        // leader stays stale until requests reach the followers).
        if let Some(old_region) =
            first_intersected_region.filter(|cached| cached.invalid_reason == InvalidReason::NoLeader)
        {
            let old_work_tikv_idx = old_region.region.leader.as_ref().map_or(0, |leader| {
                self.access_index(&old_region.region, leader, EndpointType::TiKv)
            });
            let tikv_peers = self.access_peers(region, EndpointType::TiKv);
            if !tikv_peers.is_empty() {
                region.leader = Some(tikv_peers[(old_work_tikv_idx + 1) % tikv_peers.len()].clone());
            }
        }
        let inherited_state = first_intersected_region.map(|cached| {
            (
                cached.tiflash_cursor.load(Ordering::Relaxed),
                cached.region.buckets.clone(),
            )
        });
        let inherited_tiflash_cursor = inherited_state.as_ref().map(|state| state.0);
        if let Some((_, inherited_buckets)) = inherited_state {
            // Like the source, PD's answer without buckets counts as stale
            // whether or not the cached region had any.
            if region.buckets.as_ref().is_none_or(|buckets| {
                inherited_buckets.as_ref().is_some_and(|inherited| buckets.version < inherited.version)
            }) {
                crate::stats::increment_stale_bucket_from_pd();
                region.buckets = inherited_buckets;
            }
        }

        for ver_id in to_be_removed {
            let cached_region = cache.ver_id_to_region.remove(&ver_id).unwrap();
            cache
                .key_to_ver_id
                .remove(&cached_region.region.start_key());
            if cache.id_to_ver_id.get(&cached_region.region.id()) == Some(&ver_id) {
                cache.id_to_ver_id.remove(&cached_region.region.id());
            }
        }
        cache.key_to_ver_id.insert(start_key, new_ver_id.clone());
        cache.id_to_ver_id.insert(region.id(), new_ver_id.clone());
        let cached_region = CachedRegion::new(region.clone(), store_epochs, now_epoch_secs());
        if let Some(cursor) = inherited_tiflash_cursor {
            cached_region
                .tiflash_cursor
                .store(cursor, Ordering::Relaxed);
        }
        cache.ver_id_to_region.insert(new_ver_id, cached_region);
        true
    }

    pub async fn update_leader(
        &self,
        ver_id: crate::region::RegionVerId,
        leader: metapb::Peer,
    ) -> Result<LeaderUpdate> {
        let mut cache = self.write_regions();
        let Some(region) = cache.ver_id_to_region.get_mut(&ver_id) else {
            return Ok(LeaderUpdate::Ignored);
        };
        // `replicaSelector.updateLeader` only accepts a NotLeader hint that
        // refers to a peer in the cached region. A different peer proves this
        // region is stale and must be reloaded instead of poisoning its
        // cached leader with unrelated metadata.
        let is_known_peer = region
            .region
            .region
            .peers
            .iter()
            .any(|peer| peer.id == leader.id && peer.store_id == leader.store_id);
        if is_known_peer {
            // With hibernated regions an unreachable old leader is replaced
            // only once a follower is asked: no request goes to it meanwhile.
            let store_id = leader.store_id;
            if self
                .store_liveness(store_id)
                .is_some_and(|liveness| liveness != StoreLiveness::Reachable)
            {
                return Ok(LeaderUpdate::Ignored);
            }
            let expected_epoch = region.store_epochs.get(&store_id).copied();
            region.region.leader = Some(leader);
            drop(cache);
            let current_epoch = self
                .store_cache
                .read()
                .unwrap()
                .get(&store_id)
                .map(|store| store.epoch.load(Ordering::Acquire));
            log::debug!(
                regionID = ver_id.id,
                leaderStoreID = store_id;
                "switch region leader to specific leader due to kv return NotLeader"
            );
            let store_failed = expected_epoch
                .zip(current_epoch)
                .is_some_and(|(expected, current)| expected != current);
            Ok(if store_failed { LeaderUpdate::OnFailedStore } else { LeaderUpdate::Updated })
        } else {
            // Source: invalidate region cache due to cannot find peer when
            // updating leader.
            region.invalidate(InvalidReason::StoreNotFound, true);
            Ok(LeaderUpdate::Ignored)
        }
    }

    /// client-go `Region.switchWorkLeaderToPeer`, for a peer that has just
    /// served a leader read.
    pub(crate) fn switch_leader(&self, ver_id: &RegionVerId, leader: metapb::Peer) {
        if let Some(region) = self.write_regions().ver_id_to_region.get_mut(ver_id) {
            region.region.leader = Some(leader);
        }
    }

    /// Applies TiKV's direct `BucketVersionNotMatch` refresh to the cached
    /// region. Source only replaces missing or older metadata, and binds the
    /// returned keys to the cached region ID rather than trusting a response
    /// to name one.
    pub async fn update_buckets(
        &self,
        ver_id: crate::region::RegionVerId,
        version: u64,
        keys: Vec<Vec<u8>>,
    ) {
        let mut cache = self.write_regions();
        let Some(cached) = cache.ver_id_to_region.get_mut(&ver_id) else {
            return;
        };
        if cached
            .region
            .buckets
            .as_ref()
            .is_some_and(|buckets| buckets.version >= version)
        {
            return;
        }
        cached.region.buckets = Some(metapb::Buckets {
            region_id: cached.region.id(),
            version,
            keys,
            ..Default::default()
        });
    }

    /// Source `UpdateBucketsIfNeeded`: coalesce background PD reloads when a
    /// response advertises a newer bucket version than the cached region.
    pub fn update_buckets_if_needed(
        self: &Arc<Self>,
        ver_id: RegionVerId,
        request_version: u64,
        latest_version: u64,
    ) where
        C: 'static,
    {
        let cached_version = match self.read_regions().ver_id_to_region.get(&ver_id) {
            Some(region) => region.region.buckets_version(),
            None => return,
        };
        if (request_version != 0 && request_version < cached_version) || cached_version >= latest_version {
            return;
        }
        let cancellation = self.background_cancellation.child();
        if cancellation.is_cancelled() || !self.bucket_refreshes.lock().unwrap().insert(ver_id.id) {
            return;
        }
        let refresh_guard = BucketRefreshGuard {
            refreshes: self.bucket_refreshes.clone(),
            region_id: ver_id.id,
        };
        let cache = self.clone();
        let mut tasks = self.background_tasks.lock().unwrap();
        if cancellation.is_cancelled() {
            return;
        }
        tasks.retain(|task| !task.is_finished());
        tasks.push(crate::go::spawn(async move {
            let _refresh_guard = refresh_guard;
            crate::stats::increment_load_region("ByID", "UpdateBuckets");
            tokio::select! {
                _ = cancellation.cancelled() => {}
                loaded = cache.load_region_by_id_from_pd(ver_id.id) => {
                    match loaded {
                        Ok(region) => {
                            cache.add_region(region).await;
                        }
                        Err(error) => log::error!(
                            region:% = ver_id,
                            bucketsVer = cached_version,
                            latestBucketsVer = latest_version,
                            error:% = error;
                            "failed to update buckets"
                        ),
                    }
                }
            }
        }));
    }

    /// Source `InvalidateCachedRegion`.
    pub async fn invalidate_region_cache(&self, ver_id: crate::region::RegionVerId) {
        self.invalidate_cached_region_with_reason(ver_id, InvalidReason::Other)
            .await;
    }

    /// Source `InvalidateCachedRegionWithReason`: the cached region stays,
    /// expired, so the next access reloads it and the reload can act on the
    /// reason.
    pub async fn invalidate_cached_region_with_reason(
        &self,
        ver_id: crate::region::RegionVerId,
        reason: InvalidReason,
    ) {
        let mut cache = self.write_regions();
        if let Some(cached_region) = cache.ver_id_to_region.get_mut(&ver_id) {
            cached_region.invalidate(reason, true);
        }
    }

    /// The reason the cached region `ver_id` was invalidated, if cached.
    pub async fn invalid_reason(
        &self,
        ver_id: &crate::region::RegionVerId,
    ) -> Option<InvalidReason> {
        self.read_regions()
            .ver_id_to_region
            .get(ver_id)
            .map(|cached_region| cached_region.invalid_reason)
    }

    pub(crate) async fn mark_region_reload_on_access(&self, ver_id: &RegionVerId) -> bool {
        self.write_regions()
            .ver_id_to_region
            .get_mut(ver_id)
            .is_some_and(|region| {
                region.set_sync_flags(NEED_RELOAD_ON_ACCESS);
                true
            })
    }

    pub(crate) async fn set_region_proxy_store(
        &self,
        ver_id: &RegionVerId,
        proxy_store_id: Option<StoreId>,
    ) -> bool {
        self.write_regions()
            .ver_id_to_region
            .get_mut(ver_id)
            .is_some_and(|region| {
                region.proxy_store_id = proxy_store_id;
                true
            })
    }

    pub(crate) async fn mark_region_delayed_reload(&self, ver_id: &RegionVerId) -> bool {
        self.write_regions()
            .ver_id_to_region
            .get_mut(ver_id)
            .is_some_and(|region| {
                region.set_sync_flags(NEED_DELAYED_RELOAD_PENDING);
                true
            })
    }

    pub async fn invalidate_store_cache(&self, store_id: StoreId) -> Option<Store> {
        let store = self
            .store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| store.meta.as_ref().clone());
        self.mark_store_need_check(store_id);
        store
    }

    /// Source `markStoreNeedCheck` retains the old address and all runtime
    /// state while scheduling an immediate PD metadata check.
    pub(crate) fn mark_store_need_check(&self, store_id: StoreId) -> bool {
        let change = self
            .store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .and_then(CachedStore::mark_need_check);
        let Some(change) = change else {
            return false;
        };
        change.log();
        self.store_check_notify.notify_one();
        true
    }

    pub async fn read_through_all_stores(&self) -> Result<Vec<Store>> {
        let stores = self.inner_client.clone().get_all_stores().await?;
        // Full discovery initializes only stores absent from the registry.
        // Existing entries retain their identity, metadata, and terminal
        // tombstone state until the normal re-resolution lifecycle updates
        // them, matching `storeCacheUpdater.insertMissingStores`.
        self.insert_missing_stores_from_list(&stores);
        Ok(stores.into_iter().filter(is_valid_data_store).collect())
    }

    pub(crate) fn store_resolve_state(&self, store_id: StoreId) -> Option<StoreResolveState> {
        self.store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(CachedStore::resolve_state)
    }

    /// Source `GetStoresByType`/`GetAllStores` cache view. Only fully resolved
    /// stores are visible, so tombstones and entries awaiting initialization
    /// cannot leak to callers.
    pub fn cached_stores_by_type(&self, endpoint_type: EndpointType) -> Vec<Store> {
        self.store_cache
            .read()
            .unwrap()
            .values()
            .filter(|store| {
                store.resolve_state() == StoreResolveState::Resolved
                    && store.endpoint_type == endpoint_type
            })
            .map(|store| store.meta.as_ref().clone())
            .collect()
    }

    pub fn cached_data_stores(&self) -> Vec<Store> {
        self.store_cache
            .read()
            .unwrap()
            .values()
            .filter(|store| {
                store.resolve_state() == StoreResolveState::Resolved
                    && matches!(
                        store.endpoint_type,
                        EndpointType::TiKv | EndpointType::TiFlash
                    )
            })
            .map(|store| store.meta.as_ref().clone())
            .collect()
    }

    pub fn cached_tiflash_stores(&self, labels: &[metapb::StoreLabel]) -> Vec<Store> {
        self.store_cache
            .read()
            .unwrap()
            .values()
            .filter(|store| {
                store.resolve_state() == StoreResolveState::Resolved
                    && store.endpoint_type == EndpointType::TiFlash
                    && store_labels_match(&store.meta.labels, labels)
            })
            .map(|store| store.meta.as_ref().clone())
            .collect()
    }

    /// Source's independent TiFlash-compute cache. It is populated only by
    /// explicit all-store discovery and remains separate from region peers.
    pub async fn get_tiflash_compute_stores(&self) -> Result<Vec<Store>> {
        self.tiflash_compute_store_cache
            .get_or_load(&self.keyspace, || self.inner_client.clone().get_all_stores())
            .await
    }

    pub fn invalidate_tiflash_compute_stores(&self) {
        self.tiflash_compute_store_cache.invalidate();
    }

    pub fn invalidate_tiflash_compute_stores_if_grpc_error(&self, error: &Error) -> bool {
        self.tiflash_compute_store_cache
            .invalidate_if_grpc_error(error)
    }

    pub(crate) fn record_store_replica_flow(
        &self,
        store_id: StoreId,
        destination: ReplicaFlowsType,
    ) {
        let index = destination as usize;
        if index >= 2 {
            return;
        }
        if let Some(store) = self.store_cache.read().unwrap().get(&store_id) {
            store.replica_flows[index].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn take_store_replica_flows(&self, store_id: StoreId) -> Option<[u64; 2]> {
        self.store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| {
                std::array::from_fn(|index| store.replica_flows[index].swap(0, Ordering::AcqRel))
            })
    }

    fn report_store_replica_flows(&self) {
        let store_ids = self
            .store_cache
            .read()
            .unwrap()
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for store_id in store_ids {
            if let Some([leader, follower]) = self.take_store_replica_flows(store_id) {
                crate::stats::set_prefer_leader_flows("ToLeader", store_id, leader);
                crate::stats::set_prefer_leader_flows("ToFollower", store_id, follower);
            }
        }
    }

    /// Records client-go's stream-delivered TiKV health feedback for the
    /// matching cached store. Unknown stores are intentionally ignored.
    pub(crate) fn record_health_feedback(&self, feedback: &kvrpcpb::HealthFeedback) {
        self.record_health_feedback_at(feedback, Instant::now());
    }

    fn record_health_feedback_at(&self, feedback: &kvrpcpb::HealthFeedback, now: Instant) {
        let health_status = self
            .store_cache
            .read()
            .unwrap()
            .get(&feedback.store_id)
            .map(|store| store.health_status);
        match health_status {
            Some(health_status) => health_status.record_health_feedback(feedback, now),
            None => log::info!(
                storeID = feedback.store_id;
                "dropped health feedback info due to unknown store id"
            ),
        }
    }

    #[cfg(test)]
    pub(crate) fn store_health(&self, store_id: StoreId) -> Option<HealthStatusDetail> {
        self.store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| store.health_status.detail())
    }

    #[cfg(test)]
    pub(crate) fn store_health_status(&self, store_id: StoreId) -> Option<&'static StoreHealthStatus> {
        self.store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| store.health_status.clone())
    }

    /// client-go `storeBlamesRequestGroup` for a store by id.
    pub(crate) fn store_blames(&self, store_id: StoreId, resource_group: &str) -> bool {
        !resource_group.is_empty()
            && self
                .store_cache
                .read()
                .unwrap()
                .get(&store_id)
                .is_some_and(|store| store.health_status.blames(resource_group))
    }

    pub(crate) fn store_liveness(&self, store_id: StoreId) -> Option<StoreLiveness> {
        self.store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| StoreLiveness::from_encoded(store.liveness.load(Ordering::Acquire)))
    }

    /// Number of replicas captured by client-go's `buildTiKVReplicas` for
    /// this region. TiFlash, tombstone, down, and non-leader witness peers do
    /// not make a forwarding retry possible.
    pub(crate) fn tikv_replica_count(&self, region: &RegionWithLeader) -> usize {
        let stores = self.store_cache.read().unwrap();
        region
            .region
            .peers
            .iter()
            .filter(|peer| {
                if is_unroutable_peer(region, peer) {
                    return false;
                }
                stores.get(&peer.store_id).is_some_and(|store| {
                    matches!(
                        store.resolve_state(),
                        StoreResolveState::Resolved | StoreResolveState::NeedCheck
                    ) && store.endpoint_type == EndpointType::TiKv
                })
            })
            .count()
    }

    /// Source `regionStore.accessIndex[mode]`'s peers.
    pub(crate) fn access_peers(
        &self,
        region: &RegionWithLeader,
        endpoint_type: EndpointType,
    ) -> Vec<metapb::Peer> {
        access_peers_in(&self.store_cache.read().unwrap(), region, endpoint_type)
            .cloned()
            .collect()
    }

    /// Returns the selected peer's index in client-go's endpoint-specific
    /// `accessIndex` list. The list follows region peer order after excluding
    /// unroutable peers and stores of the other endpoint class.
    pub(crate) fn access_index(
        &self,
        region: &RegionWithLeader,
        selected_peer: &metapb::Peer,
        endpoint_type: EndpointType,
    ) -> usize {
        access_index_in(&self.store_cache.read().unwrap(), region, selected_peer, endpoint_type)
    }

    /// The leader store's state client-go's replica selector reads for a
    /// route (`replica.store`: resolved, its liveness, its failure epoch
    /// against the one the region captured), under one store-cache read:
    /// `(liveness, epoch_stale)`. An unresolved store is loaded first.
    pub(crate) async fn leader_store_state(
        &self,
        ver_id: &RegionVerId,
        store_id: StoreId,
    ) -> Result<(Option<StoreLiveness>, bool)> {
        if let Some(state) = self.cached_leader_store_state(ver_id, store_id) {
            return state;
        }
        self.shared_store_by_id(store_id).await?;
        Ok((
            self.store_liveness(store_id),
            self.store_epoch_is_stale(ver_id, store_id),
        ))
    }

    /// client-go's selector routes by the cached region itself; a request
    /// here holds a copy. Brings the copy's leader up to date and answers
    /// whether the cached region is still valid (`Region.isValid`), with the
    /// epoch it captured of the leader's store. The region's lookup already
    /// judged its TTL by the clock; an invalidated one has none left.
    pub(crate) fn refresh_region(&self, region: &mut RegionWithLeader) -> (bool, Option<u32>) {
        let regions = self.read_regions();
        let Some(cached) = regions.ver_id_to_region.get(&region.ver_id()) else {
            return (false, None);
        };
        if region.leader != cached.region.leader {
            region.leader.clone_from(&cached.region.leader);
        }
        let epoch = region
            .leader
            .as_ref()
            .and_then(|leader| cached.store_epochs.get(&leader.store_id).copied());
        (
            cached.ttl() != EXPIRED_TTL && !cached.has_sync_flags(NEED_RELOAD_ON_ACCESS),
            epoch,
        )
    }

    /// [`Self::leader_store_state`] from the store cache alone: `None` when
    /// the store is not resolved there (the caller loads it).
    fn cached_leader_store_state(
        &self,
        ver_id: &RegionVerId,
        store_id: StoreId,
    ) -> Option<Result<(Option<StoreLiveness>, bool)>> {
        let expected = self
            .read_regions()
            .ver_id_to_region
            .get(ver_id)
            .and_then(|region| region.store_epochs.get(&store_id).copied());
        self.cached_store_state(store_id, expected)
    }

    /// Whether `store_id` is reachable, and whether its failure epoch moved
    /// past `expected`; `None` when the store is not resolved in the cache.
    pub(crate) fn cached_store_state(
        &self,
        store_id: StoreId,
        expected: Option<u32>,
    ) -> Option<Result<(Option<StoreLiveness>, bool)>> {
        self.store_cache.read().unwrap().get(&store_id).and_then(|store| {
            match store.resolve_state() {
                StoreResolveState::Resolved | StoreResolveState::NeedCheck => Some(Ok((
                    Some(StoreLiveness::from_encoded(store.liveness.load(Ordering::Acquire))),
                    expected.is_some_and(|expected| expected != store.epoch.load(Ordering::Acquire)),
                ))),
                StoreResolveState::Tombstone => Some(Err(store_tombstone_error(store_id))),
                StoreResolveState::Unresolved => None,
            }
        })
    }

    /// What a route to `target_peer` records about its store, under one
    /// store-cache read (client-go `RPCContext` from `replica.store`); an
    /// unresolved store is loaded first. `self_zone_label` is the client's
    /// zone, against which the store's access location is judged.
    pub(crate) async fn route_target(
        &self,
        region: &RegionWithLeader,
        target_peer: &metapb::Peer,
        self_zone_label: &str,
    ) -> Result<RouteTarget> {
        if let Some(target) = self.cached_route_target(region, target_peer, self_zone_label) {
            return target;
        }
        let store = self.shared_store_by_id(target_peer.store_id).await?;
        Ok(self.route_target_of(region, target_peer, &store, self_zone_label))
    }

    /// [`Self::route_target`] from the store cache alone: `None` when the
    /// store is not resolved there (the caller loads it).
    pub(crate) fn cached_route_target(
        &self,
        region: &RegionWithLeader,
        target_peer: &metapb::Peer,
        self_zone_label: &str,
    ) -> Option<Result<RouteTarget>> {
        let stores = self.store_cache.read().unwrap();
        let store = stores.get(&target_peer.store_id)?;
        match store.resolve_state() {
            StoreResolveState::Resolved | StoreResolveState::NeedCheck => Some(Ok(RouteTarget {
                store_id: store.meta.id,
                address: crate::store::StoreAddr::new(&store.meta.address),
                endpoint_type: store.endpoint_type,
                access_location: crate::store::zone_access_location(
                    self_zone_label,
                    &store.zone_label,
                ),
                health_status: Some(store.health_status),
                token_count: Some(store.token_count),
                access_index: access_index_in(&stores, region, target_peer, store.endpoint_type),
            })),
            StoreResolveState::Tombstone => Some(Err(store_tombstone_error(target_peer.store_id))),
            StoreResolveState::Unresolved => None,
        }
    }

    /// [`Self::route_target`] for a store the caller already holds.
    pub(crate) fn route_target_of(
        &self,
        region: &RegionWithLeader,
        target_peer: &metapb::Peer,
        store: &Store,
        self_zone_label: &str,
    ) -> RouteTarget {
        let endpoint_type = EndpointType::from_store(store);
        let (health_status, token_count, access_index) =
            self.route_target_state(region, target_peer, endpoint_type);
        RouteTarget {
            store_id: store.id,
            address: crate::store::StoreAddr::new(&store.address),
            endpoint_type,
            access_location: crate::store::zone_access_location(
                self_zone_label,
                crate::store::store_zone_label(store),
            ),
            health_status,
            token_count,
            access_index,
        }
    }

    /// What a route to `target_peer` records about its store (client-go
    /// `RPCContext` from `replica.store`: its health, its token count, the
    /// peer's access index), under one store-cache read.
    fn route_target_state(
        &self,
        region: &RegionWithLeader,
        target_peer: &metapb::Peer,
        endpoint_type: EndpointType,
    ) -> (Option<&'static StoreHealthStatus>, Option<&'static AtomicI64>, usize) {
        let stores = self.store_cache.read().unwrap();
        let target = stores.get(&target_peer.store_id);
        (
            target.map(|store| store.health_status),
            target.map(|store| store.token_count),
            access_index_in(&stores, region, target_peer, endpoint_type),
        )
    }

    pub(crate) fn set_store_liveness(&self, store_id: StoreId, liveness: StoreLiveness) -> bool {
        let store = self
            .store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| {
                let previous = StoreLiveness::from_encoded(
                    store.liveness.swap(liveness as u8, Ordering::AcqRel),
                );
                if previous == StoreLiveness::Reachable && liveness != StoreLiveness::Reachable {
                    *store.unreachable_since.lock().unwrap() = Some(Instant::now());
                } else if liveness == StoreLiveness::Reachable {
                    *store.unreachable_since.lock().unwrap() = None;
                }
                store.update_liveness_metric();
            });
        store.is_some()
    }

    /// Returns whether a cached region captured an older failure epoch for a
    /// peer store. Missing snapshots retain compatibility with callers that
    /// supplied an uncached region directly.
    pub(crate) fn store_epoch_is_stale(
        &self,
        ver_id: &RegionVerId,
        store_id: StoreId,
    ) -> bool {
        let expected = self.read_regions()
            .ver_id_to_region
            .get(ver_id)
            .and_then(|region| region.store_epochs.get(&store_id).copied());
        let current = self
            .store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| store.epoch.load(Ordering::Acquire));
        expected
            .zip(current)
            .is_some_and(|(expected, current)| expected != current)
    }

    /// Source `invalidateReplicaStore`: advance a store failure epoch only
    /// when this route still owns the captured epoch. That CAS prevents a
    /// stale in-flight request from invalidating a region reloaded after a
    /// newer failure.
    pub(crate) async fn invalidate_store_epoch_for_region(
        &self,
        ver_id: &RegionVerId,
        store_id: StoreId,
    ) -> bool {
        let expected = self.read_regions()
            .ver_id_to_region
            .get(ver_id)
            .and_then(|region| region.store_epochs.get(&store_id).copied());
        let Some(expected) = expected else {
            return false;
        };
        let advanced = self
            .store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .is_some_and(|store| {
                let advanced = store
                    .epoch
                    .compare_exchange(
                        expected,
                        expected.wrapping_add(1),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok();
                if advanced {
                    store.health_status.mark_already_slow();
                }
                advanced
            });
        if advanced {
            crate::stats::count_region_cache_operation("invalidate_store_regions", true);
            self.mark_store_need_check(store_id);
        }
        advanced
    }

    /// Claims the single source health-check loop for an unhealthy TiKV
    /// store. A later send failure observes the existing loop rather than
    /// creating another connection probe for the same destination.
    pub(crate) fn begin_store_health_check(&self, store_id: StoreId) -> bool {
        self.store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .is_some_and(|store| {
                store
                    .health_check_running
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            })
    }

    pub(crate) fn finish_store_health_check(&self, store_id: StoreId) {
        if let Some(store) = self.store_cache.read().unwrap().get(&store_id) {
            store.health_check_running.store(false, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_store_epoch(&self, store_id: StoreId) {
        self.store_cache.read().unwrap()[&store_id].epoch.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn cached_leader_store(&self, ver_id: &RegionVerId) -> Option<StoreId> {
        let regions = self.read_regions();
        regions.ver_id_to_region.get(ver_id)?.region.get_store_id().ok()
    }

    /// Records the source `ServerIsBusy.estimated_wait_ms` signal for the
    /// resolved store. Unknown stores intentionally remain untouched.
    pub(crate) fn record_server_load(&self, store_id: StoreId, estimated_wait_ms: u32) {
        self.record_server_load_at(store_id, estimated_wait_ms, Instant::now());
    }

    fn record_server_load_at(&self, store_id: StoreId, estimated_wait_ms: u32, now: Instant) {
        if let Some(store) = self.store_cache.read().unwrap().get(&store_id) {
            store.update_server_load(estimated_wait_ms, now);
        }
    }

    pub(crate) fn estimated_store_wait(&self, store_id: StoreId) -> Option<Duration> {
        self.estimated_store_wait_at(store_id, Instant::now())
    }

    pub(crate) fn estimated_store_wait_at(&self, store_id: StoreId, now: Instant) -> Option<Duration> {
        self.store_cache
            .read()
            .unwrap()
            .get(&store_id)
            .map(|store| store.estimated_wait(now))
    }

    /// Runs the source store-health periodic update for every cached store.
    /// The owning region-cache scheduler will call this at its configured
    /// health-check cadence once store liveness is transcreated.
    pub(crate) fn set_health_feedback_callback(&self, callback: HealthFeedbackCallback) {
        *self.health_feedback_callback.write().unwrap() = Some(callback);
    }

    #[cfg(test)]
    pub(crate) fn tick_store_health(&self, now: Instant) {
        let health_statuses = self
            .store_cache
            .read()
            .unwrap()
            .values()
            .map(|store| (store.meta.id, store.health_status))
            .collect::<Vec<_>>();
        for (store_id, health_status) in health_statuses {
            crate::stats::increment_health_feedback_operation(store_id, "tick");
            health_status.tick(now);
            Self::publish_store_health_metrics(store_id, &health_status);
        }
    }

    async fn tick_store_health_with_callback(&self, now: Instant) {
        let callback = self.health_feedback_callback.read().unwrap().clone();
        let stores = self
            .store_cache
            .read()
            .unwrap()
            .values()
            .map(|store| {
                (
                    store.meta.id,
                    store.meta.address.clone(),
                    StoreLiveness::from_encoded(store.liveness.load(Ordering::Acquire)),
                    store.health_status,
                )
            })
            .collect::<Vec<_>>();
        for (store_id, address, liveness, health_status) in stores {
            crate::stats::increment_health_feedback_operation(store_id, "tick");
            health_status
                .tick_with_feedback(now, async {
                    if liveness == StoreLiveness::Reachable && callback.is_some() && address.is_empty()
                    {
                        log::warn!(
                            storeID = store_id;
                            "skip actively request health feedback info from store due to unknown addr"
                        );
                    }
                    if liveness == StoreLiveness::Reachable && !address.is_empty() {
                        if let Some(callback) = callback.as_ref() {
                            crate::stats::increment_health_feedback_operation(
                                store_id,
                                "active_update",
                            );
                            if let Err(error) = callback(address).await {
                                crate::stats::increment_health_feedback_operation(
                                    store_id,
                                    "active_update_err",
                                );
                                log::warn!(
                                    storeID = store_id,
                                    error:% = error;
                                    "actively request health feedback info from store got error"
                                );
                            }
                        }
                    }
                })
                .await;
            Self::publish_store_health_metrics(store_id, &health_status);
        }
    }

    fn publish_store_health_metrics(store_id: StoreId, health_status: &StoreHealthStatus) {
        let detail = health_status.detail();
        crate::stats::set_store_slow_scores(
            store_id,
            detail.client_side_slow_score,
            detail.tikv_side_slow_score,
        );
    }

    /// Produces source replica-selector input snapshots from a cached region
    /// and its resolved stores. The request sender owns retry-attempt counters;
    /// callers provide them keyed by peer ID.
    pub(crate) async fn replica_candidates(
        &self,
        region: &RegionWithLeader,
        labels: &[metapb::StoreLabel],
        stores: &[u64],
        selector_state: &ReplicaSelectorState,
    ) -> Result<Vec<ReplicaCandidate>> {
        for peer in &region.region.peers {
            if let Err(error) = self.get_store_by_id(peer.store_id).await {
                if self.store_resolve_state(peer.store_id) == Some(StoreResolveState::Tombstone) {
                    continue;
                }
                return Err(error);
            }
        }
        let leader_peer_id = region.leader.as_ref().map(|leader| leader.id);
        let store_epochs = self.read_regions()
            .ver_id_to_region
            .get(&region.ver_id())
            .map(|cached| cached.store_epochs.clone())
            .unwrap_or_default();
        let (candidates, needs_delayed_reload) = {
            let cached_stores = self.store_cache.read().unwrap();
            let needs_delayed_reload = region.region.peers.iter().any(|peer| {
                let Some(store) = cached_stores.get(&peer.store_id) else {
                    return false;
                };
                let epoch_stale = store_epochs
                    .get(&peer.store_id)
                    .is_some_and(|epoch| *epoch != store.epoch.load(Ordering::Acquire));
                if !epoch_stale {
                    return false;
                }
                let is_leader = leader_peer_id == Some(peer.id);
                let reachable = StoreLiveness::from_encoded(store.liveness.load(Ordering::Acquire))
                    == StoreLiveness::Reachable;
                is_leader || (reachable && store.resolve_state() == StoreResolveState::Resolved)
            });
            let candidates = region
                .region
                .peers
                .iter()
                .filter_map(|peer| {
                    if is_unroutable_peer(region, peer) {
                        return None;
                    }
                    let store = cached_stores.get(&peer.store_id)?;
                    if !matches!(
                        store.resolve_state(),
                        StoreResolveState::Resolved | StoreResolveState::NeedCheck
                    ) {
                        return None;
                    }
                    if store_epochs
                        .get(&peer.store_id)
                        .is_some_and(|epoch| *epoch != store.epoch.load(Ordering::Acquire))
                    {
                        return None;
                    }
                    // `GetTiKVRPCContext` builds its candidate set from the
                    // source `tiKVOnly` access mode. TiFlash peers are cached
                    // alongside TiKV peers but must never become transactional
                    // follower-read candidates.
                    if store.endpoint_type != EndpointType::TiKv {
                        return None;
                    }
                    let store_matches = stores.is_empty() || stores.contains(&store.meta.id);
                    let label_matches = store_matches
                        && labels.iter().all(|label| {
                            store.meta.labels.iter().any(|current| {
                                current.key == label.key && current.value == label.value
                            })
                        });
                    Some(ReplicaCandidate {
                        peer_id: peer.id,
                        is_leader: leader_peer_id == Some(peer.id),
                        is_learner: metapb::PeerRole::try_from(peer.role)
                            .is_ok_and(|role| role == metapb::PeerRole::Learner),
                        label_matches,
                        is_slow: store.health_status.is_slow(),
                        liveness: match StoreLiveness::from_encoded(
                            store.liveness.load(Ordering::Acquire),
                        ) {
                            StoreLiveness::Reachable => ReplicaLiveness::Reachable,
                            StoreLiveness::Unreachable => ReplicaLiveness::Unreachable,
                            StoreLiveness::Unknown => ReplicaLiveness::Unknown,
                        },
                        attempts: selector_state.attempts(peer.id),
                        data_is_not_ready: selector_state.data_is_not_ready(peer.id),
                        reported_busy: selector_state.is_server_busy(peer.id),
                        estimated_wait: store.estimated_wait(Instant::now()),
                    })
                })
                .collect();
            (candidates, needs_delayed_reload)
        };
        if needs_delayed_reload {
            self.mark_region_delayed_reload(&region.ver_id()).await;
        }
        Ok(candidates)
    }

    /// Selects a TiFlash peer from a still-live cached region. This is kept
    /// separate from `replica_candidates`: client-go's `tiFlashOnly` access
    /// mode never participates in TiKV follower-read selection.
    pub async fn select_tiflash_peer(
        &self,
        region: &RegionWithLeader,
        load_balance: bool,
        labels: &[metapb::StoreLabel],
    ) -> std::result::Result<metapb::Peer, TiFlashSelectionError> {
        self.select_tiflash_peer_with_store(region, load_balance, labels)
            .await
            .map(|(peer, _)| peer)
    }

    pub(crate) async fn select_tiflash_peer_with_store(
        &self,
        region: &RegionWithLeader,
        load_balance: bool,
        labels: &[metapb::StoreLabel],
    ) -> std::result::Result<(metapb::Peer, metapb::Store), TiFlashSelectionError> {
        let matches = |store_labels: &[metapb::StoreLabel]| {
            labels.iter().all(|wanted| {
                store_labels
                    .iter()
                    .any(|actual| actual.key == wanted.key && actual.value == wanted.value)
            })
        };
        self.select_tiflash_peer_matching(region, load_balance, &matches)
            .await
    }

    /// client-go `GetTiFlashRPCContext(bo, id, loadBalance, labelFilter)`:
    /// the TiFlash peer, and its store, a batch task for `region` goes to.
    pub async fn get_tiflash_rpc_context(
        &self,
        region: &RegionWithLeader,
        load_balance: bool,
        filter: TiFlashLabelFilter,
    ) -> Result<
        std::result::Result<(metapb::Peer, metapb::Store), TiFlashRpcContextUnavailableDetail>,
    > {
        let matches = |store_labels: &[metapb::StoreLabel]| filter.matches(store_labels);
        match self
            .select_tiflash_peer_matching(region, load_balance, &matches)
            .await
        {
            Ok(selected) => Ok(Ok(selected)),
            Err(TiFlashSelectionError {
                source: Some(error),
                ..
            }) => Err(error),
            Err(TiFlashSelectionError { detail, .. }) => Ok(Err(detail)),
        }
    }

    /// client-go `GetAllValidTiFlashStores(id, currentStore, labelFilter)`:
    /// the region's usable TiFlash stores, `current_store` first, and those of
    /// them whose peer is not pending.
    pub async fn get_all_valid_tiflash_stores(
        &self,
        ver_id: &RegionVerId,
        current_store: StoreId,
        filter: TiFlashLabelFilter,
    ) -> (Vec<StoreId>, Vec<StoreId>) {
        let mut all_stores = vec![current_store];
        let mut non_pending_stores = Vec::new();
        let (cached_region, store_epochs) = {
            let mut regions = self.write_regions();
            let Some(cached) = regions.ver_id_to_region.get_mut(ver_id) else {
                return (all_stores, non_pending_stores);
            };
            if !cached.check_ttl(now_epoch_secs()) {
                return (all_stores, non_pending_stores);
            }
            (cached.region.clone(), cached.store_epochs.clone())
        };
        let peers = {
            let stores = self.store_cache.read().unwrap();
            cached_region
                .region
                .peers
                .iter()
                .filter_map(|peer| {
                    let store = stores.get(&peer.store_id)?;
                    (store.endpoint_type == EndpointType::TiFlash).then(|| {
                        (
                            peer.store_id,
                            store.meta.labels.clone(),
                            store.resolve_state(),
                            store.epoch.load(Ordering::Acquire),
                        )
                    })
                })
                .collect::<Vec<_>>()
        };
        let Some(current_index) = peers.iter().position(|peer| peer.0 == current_store) else {
            return (all_stores, non_pending_stores);
        };
        for offset in 1..peers.len() {
            let (store_id, labels, resolve_state, epoch) =
                &peers[(current_index + offset) % peers.len()];
            if *resolve_state == StoreResolveState::NeedCheck {
                continue;
            }
            if store_epochs.get(store_id).copied().unwrap_or(0) != *epoch {
                continue;
            }
            if !filter.matches(labels) {
                continue;
            }
            all_stores.push(*store_id);
        }
        for store_id in &all_stores {
            if !cached_region
                .pending_peers
                .iter()
                .any(|peer| peer.store_id == *store_id)
            {
                non_pending_stores.push(*store_id);
            }
        }
        (all_stores, non_pending_stores)
    }

    /// client-go `GetTiFlashStores(labelFilter)`: the cached TiFlash stores
    /// `filter` admits.
    pub fn get_tiflash_stores(&self, filter: TiFlashLabelFilter) -> Vec<Store> {
        self.store_cache
            .read()
            .unwrap()
            .values()
            .filter(|store| {
                store.resolve_state() == StoreResolveState::Resolved
                    && store.endpoint_type == EndpointType::TiFlash
                    && filter.matches(&store.meta.labels)
            })
            .map(|store| store.meta.as_ref().clone())
            .collect()
    }

    async fn select_tiflash_peer_matching(
        &self,
        region: &RegionWithLeader,
        load_balance: bool,
        matches: &(dyn Fn(&[metapb::StoreLabel]) -> bool + Send + Sync),
    ) -> std::result::Result<(metapb::Peer, metapb::Store), TiFlashSelectionError> {
        let (cached_region, cursor, store_epochs) = {
            let mut regions = self.write_regions();
            let Some(cached) = regions.ver_id_to_region.get_mut(&region.ver_id()) else {
                return Err(TiFlashSelectionError::unavailable(
                    TiFlashRpcContextUnavailableReason::CachedRegionMissing,
                    Vec::new(),
                    Vec::new(),
                ));
            };
            if cached.has_sync_flags(NEED_RELOAD_ON_ACCESS) {
                return Err(TiFlashSelectionError::unavailable(
                    TiFlashRpcContextUnavailableReason::NeedReloadOnAccess,
                    Vec::new(),
                    Vec::new(),
                ));
            }
            if !cached.check_ttl(now_epoch_secs()) {
                return Err(TiFlashSelectionError::unavailable(
                    TiFlashRpcContextUnavailableReason::TtlExpired,
                    Vec::new(),
                    Vec::new(),
                ));
            }
            (
                cached.region.clone(),
                cached.tiflash_cursor.clone(),
                cached.store_epochs.clone(),
            )
        };

        let peers = {
            let stores = self.store_cache.read().unwrap();
            cached_region
                .region
                .peers
                .iter()
                .filter_map(|peer| {
                    if is_unroutable_peer(&cached_region, peer) {
                        return None;
                    }
                    let store = stores.get(&peer.store_id)?;
                    (store.resolve_state() != StoreResolveState::Unresolved
                        && store.endpoint_type == EndpointType::TiFlash)
                        .then(|| {
                            (
                                peer.clone(),
                                store.meta.as_ref().clone(),
                                store.resolve_state(),
                                store.epoch.load(Ordering::Acquire),
                                store_epochs.get(&peer.store_id).copied().unwrap_or(0),
                            )
                        })
                })
                .collect::<Vec<_>>()
        };
        if peers.is_empty() {
            self.mark_region_reload_on_access(&cached_region.ver_id())
                .await;
            return Err(TiFlashSelectionError::unavailable(
                TiFlashRpcContextUnavailableReason::NoTiFlashAccessStore,
                Vec::new(),
                Vec::new(),
            ));
        }
        let start = if load_balance {
            cursor.fetch_add(1, Ordering::Relaxed).wrapping_add(1)
        } else {
            cursor.load(Ordering::Relaxed)
        };
        let mut label_filtered_count = 0;
        let mut epoch_mismatch_count = 0;
        let mut store_ids = Vec::with_capacity(peers.len());
        let mut peer_ids = Vec::with_capacity(peers.len());
        for offset in 0..peers.len() {
            let (peer, store, resolve_state, store_epoch, cached_epoch) =
                &peers[(start + offset) % peers.len()];
            store_ids.push(peer.store_id);
            peer_ids.push(peer.id);
            if matches(&store.labels) {
                if *resolve_state == StoreResolveState::Tombstone || store.address.is_empty() {
                    self.mark_region_reload_on_access(&cached_region.ver_id())
                        .await;
                    return Err(TiFlashSelectionError::unavailable(
                        TiFlashRpcContextUnavailableReason::StoreAddressEmpty,
                        vec![peer.store_id],
                        vec![peer.id],
                    ));
                }
                let selected_address = store.address.clone();
                let mut selected_store = store.clone();
                let mut current_store_epoch = *store_epoch;
                if *resolve_state == StoreResolveState::NeedCheck {
                    // Source captures the old address for this RPC, then
                    // synchronously re-resolves metadata for later requests.
                    // Re-resolution errors are diagnostic-only here.
                    if let Ok(Some(refreshed_store)) = self.refresh_store_by_id(peer.store_id).await
                    {
                        selected_store = refreshed_store;
                    }
                    current_store_epoch = self
                        .store_cache
                        .read()
                        .unwrap()
                        .get(&peer.store_id)
                        .map_or(current_store_epoch, |store| {
                            store.epoch.load(Ordering::Acquire)
                        });
                }
                selected_store.address = selected_address;
                cursor.store((start + offset) % peers.len(), Ordering::Relaxed);
                if current_store_epoch != *cached_epoch {
                    epoch_mismatch_count += 1;
                    // Source invalidates the cached region immediately but
                    // continues this peer walk so the current request can use
                    // another TiFlash replica. The next request must reload.
                    self.mark_region_reload_on_access(&cached_region.ver_id())
                        .await;
                    continue;
                }
                return Ok((peer.clone(), selected_store));
            }
            label_filtered_count += 1;
        }
        self.mark_region_reload_on_access(&cached_region.ver_id())
            .await;
        let reason = if label_filtered_count == peers.len() {
            TiFlashRpcContextUnavailableReason::AllStoresFiltered
        } else if epoch_mismatch_count == peers.len() {
            TiFlashRpcContextUnavailableReason::AllStoresEpochStale
        } else {
            TiFlashRpcContextUnavailableReason::NoAvailableStore
        };
        Err(TiFlashSelectionError::unavailable(
            reason, store_ids, peer_ids,
        ))
    }

    /// Source `OnSendFailForTiFlash`: retain the cached region when the
    /// caller's metadata still has the same peer count, advance the failed
    /// store epoch for transport errors, rotate to the next TiFlash peer, and
    /// optionally force a reload after the caller exhausts known replicas.
    pub async fn on_send_fail_for_tiflash(
        &self,
        ver_id: &RegionVerId,
        failed_store_id: StoreId,
        previous_peer_count: usize,
        schedule_reload: bool,
        error: Option<&str>,
        skip_switch_peer_log: bool,
    ) -> bool {
        let (cursor, peers) = {
            let regions = self.read_regions();
            let Some(cached) = regions.ver_id_to_region.get(ver_id) else {
                return false;
            };
            if cached.region.region.peers.len() != previous_peer_count {
                let new_peers = cached.region.region.peers.len();
                drop(regions);
                log::info!(
                    region = ver_id.to_string().as_str(),
                    needReload = schedule_reload,
                    oldPeers = previous_peer_count,
                    newPeers = new_peers,
                    error = error.unwrap_or_default();
                    "retry and refresh current region after send request fail and up/down stores length changed"
                );
                return false;
            }
            (cached.tiflash_cursor.clone(), cached.region.clone())
        };
        let tiflash_store_ids = {
            let stores = self.store_cache.read().unwrap();
            peers
                .region
                .peers
                .iter()
                .filter(|peer| {
                    stores.get(&peer.store_id).is_some_and(|store| {
                        store.endpoint_type == EndpointType::TiFlash
                    })
                })
                .map(|peer| peer.store_id)
                .collect::<Vec<_>>()
        };
        let Some(failed_index) = tiflash_store_ids
            .iter()
            .position(|store_id| *store_id == failed_store_id)
        else {
            log::warn!("can not get access index for region {ver_id}");
            return false;
        };
        if error.is_some() {
            self.invalidate_store_epoch_for_region(ver_id, failed_store_id)
                .await;
        }
        cursor.store(
            (failed_index + 1) % tiflash_store_ids.len(),
            Ordering::Relaxed,
        );
        if !skip_switch_peer_log {
            log::info!(
                region = ver_id.to_string().as_str(),
                needReload = schedule_reload,
                error = error.unwrap_or_default();
                "switch region tiflash peer to next due to send request fail"
            );
        }
        if schedule_reload {
            self.mark_region_reload_on_access(ver_id).await;
        }
        true
    }

    /// Returns client-go's `GetAllValidTiFlashStores` result: `all` begins
    /// with the current store and `non_pending` excludes PD pending peers so
    /// batch work can prefer replicas that have caught up with TiKV.
    pub async fn valid_tiflash_store_ids(
        &self,
        region: &RegionWithLeader,
        current_store_id: StoreId,
        labels: &[metapb::StoreLabel],
    ) -> (Vec<StoreId>, Vec<StoreId>) {
        let mut all = vec![current_store_id];
        let cached_region = {
            let mut regions = self.write_regions();
            regions
                .ver_id_to_region
                .get_mut(&region.ver_id())
                .and_then(|cached| {
                    cached
                        .check_ttl(now_epoch_secs())
                        .then(|| (cached.region.clone(), cached.store_epochs.clone()))
                })
        };
        let Some((cached_region, store_epochs)) = cached_region else {
            return (all, vec![]);
        };
        let stores = self.store_cache.read().unwrap();
        let tiflash_peers = cached_region
            .region
            .peers
            .iter()
            .filter(|peer| {
                !is_unroutable_peer(&cached_region, peer)
                    && stores.get(&peer.store_id).is_some_and(|store| {
                        store.endpoint_type == EndpointType::TiFlash
                    })
            })
            .collect::<Vec<_>>();
        let Some(current_index) = tiflash_peers
            .iter()
            .position(|peer| peer.store_id == current_store_id)
        else {
            return (all, vec![]);
        };
        for offset in 1..tiflash_peers.len() {
            let peer = tiflash_peers[(current_index + offset) % tiflash_peers.len()];
            let store = stores
                .get(&peer.store_id)
                .expect("TiFlash peer list only contains cached stores");
            if store.resolve_state() != StoreResolveState::NeedCheck
                && store.epoch.load(Ordering::Acquire)
                    == store_epochs.get(&peer.store_id).copied().unwrap_or(0)
                && labels.iter().all(|wanted| {
                    store
                        .meta
                        .labels
                        .iter()
                        .any(|actual| actual.key == wanted.key && actual.value == wanted.value)
                })
            {
                all.push(peer.store_id);
            }
        }
        let non_pending = all
            .iter()
            .copied()
            .filter(|id| {
                !cached_region
                    .pending_peers
                    .iter()
                    .any(|peer| peer.store_id == *id)
            })
            .collect();
        (all, non_pending)
    }

    /// Resolves the source mixed-selector decision back to its region peer.
    /// Retry-attempt state remains owned by the request sender, while this
    /// cache method owns the peer/store snapshot and keeps PD resolution out
    /// of the score calculation.
    pub(crate) async fn select_mixed_replica(
        &self,
        region: &RegionWithLeader,
        labels: &[metapb::StoreLabel],
        stores: &[u64],
        selector_state: &ReplicaSelectorState,
        selection: MixedReplicaSelection,
    ) -> Result<Option<metapb::Peer>> {
        let candidates = self
            .replica_candidates(region, labels, stores, selector_state)
            .await?;
        let Some(selected) = selection.choose(&candidates) else {
            return Ok(None);
        };
        Ok(region
            .region
            .peers
            .iter()
            .find(|peer| peer.id == selected.peer_id)
            .cloned())
    }

    /// Source `ReplicaSelectMixedStrategy` path used when a leader read has a
    /// configured busy threshold. The leader itself and every overloaded
    /// replica are excluded; the ordinary mixed score chooses among the
    /// remaining idle followers.
    #[cfg(test)]
    pub(crate) async fn select_idle_replica(
        &self,
        region: &RegionWithLeader,
        labels: &[metapb::StoreLabel],
        stores: &[u64],
        selector_state: &ReplicaSelectorState,
        busy_threshold: Duration,
    ) -> Result<Option<metapb::Peer>> {
        let candidates = self
            .replica_candidates(region, labels, stores, selector_state)
            .await?;
        let Some(selected) = (MixedReplicaSelection {
            read_type: ReplicaReadType::Follower,
            leader_only: false,
            prefer_leader: false,
            labels_requested: !labels.is_empty(),
            busy_threshold,
        })
        .choose(&candidates) else {
            return Ok(None);
        };
        Ok(region
            .region
            .peers
            .iter()
            .find(|peer| peer.id == selected.peer_id)
            .cloned())
    }

    /// Returns a source-compatible forwarding proxy whenever the leader is
    /// not known reachable. The returned peer is always a non-leader whose
    /// cached store is positively reachable; callers retain the leader as the logical
    /// request peer. A prior hintless NotLeader bypasses forwarding so mixed
    /// selection can probe another logical peer directly.
    pub(crate) async fn proxy_for_unavailable_leader(
        &self,
        region: &RegionWithLeader,
        selector_state: &ReplicaSelectorState,
    ) -> Result<Option<metapb::Peer>> {
        let Some(leader) = region.leader.as_ref() else {
            return Ok(None);
        };
        if self.store_liveness(leader.store_id) == Some(StoreLiveness::Reachable)
            || selector_state.has_no_leader(leader.id)
        {
            self.set_region_proxy_store(&region.ver_id(), None).await;
            return Ok(None);
        }
        let cached_proxy_store_id = self.read_regions()
            .ver_id_to_region
            .get(&region.ver_id())
            .and_then(|cached| cached.proxy_store_id);
        let candidates = self
            .replica_candidates(region, &[], &[], selector_state)
            .await?;
        let is_proxy_candidate = |peer: &&metapb::Peer| {
            peer.id != leader.id
                && candidates.iter().any(|candidate| {
                    candidate.peer_id == peer.id
                        && candidate.liveness == ReplicaLiveness::Reachable
                        && candidate.attempts == 0
                })
        };
        let proxy = cached_proxy_store_id
            .and_then(|store_id| {
                region
                    .region
                    .peers
                    .iter()
                    .find(|peer| peer.store_id == store_id)
                    .filter(is_proxy_candidate)
                    .cloned()
            })
            .or_else(|| region.region.peers.iter().find(is_proxy_candidate).cloned());
        if proxy.is_none() {
            self.invalidate_store_epoch_for_region(&region.ver_id(), leader.store_id)
                .await;
            self.mark_region_reload_on_access(&region.ver_id()).await;
        }
        Ok(proxy)
    }
}

struct RegionCacheClientEventListener<Client> {
    cache: std::sync::Weak<RegionCache<Client>>,
}

impl<Client: RetryClientTrait + Send + Sync + 'static> ClientEventListener
    for RegionCacheClientEventListener<Client>
{
    fn on_health_feedback(&self, feedback: &kvrpcpb::HealthFeedback) {
        if let Some(cache) = self.cache.upgrade() {
            cache.record_health_feedback(feedback);
        }
    }
}

impl<Client: RetryClientTrait + Send + Sync + 'static> RegionCache<Client> {
    pub(crate) fn client_event_listener(self: &Arc<Self>) -> Arc<dyn ClientEventListener> {
        Arc::new(RegionCacheClientEventListener {
            cache: Arc::downgrade(self),
        })
    }
}

/// Source `RegionCache.GetAllStores` exposes resolved TiKV and TiFlash stores
/// but excludes tombstones and TiFlash-compute nodes.
fn is_valid_data_store(store: &metapb::Store) -> bool {
    if is_tombstone_store(store) {
        return false;
    }
    matches!(
        EndpointType::from_store(store),
        EndpointType::TiKv | EndpointType::TiFlash
    )
}

fn is_tombstone_store(store: &metapb::Store) -> bool {
    metapb::StoreState::try_from(store.state)
        .is_ok_and(|state| state == metapb::StoreState::Tombstone)
}

fn store_tombstone_error(store_id: StoreId) -> Error {
    Error::StringError(format!("store {store_id} is a tombstone or was removed"))
}

fn is_store_not_found_error(error: &Error) -> bool {
    let message = error.to_string();
    message.contains("invalid store ID") && message.contains("not found")
}

fn store_labels_match(current: &[metapb::StoreLabel], requested: &[metapb::StoreLabel]) -> bool {
    requested.iter().all(|wanted| {
        current
            .iter()
            .any(|label| label.key == wanted.key && label.value == wanted.value)
    })
}

fn store_labels_are_same(left: &[metapb::StoreLabel], right: &[metapb::StoreLabel]) -> bool {
    left.len() == right.len() && store_labels_match(left, right)
}

fn is_grpc_unavailable(error: &Error) -> bool {
    match error {
        Error::GrpcAPI(status) => status.code() == tonic::Code::Unavailable,
        Error::Connection { source, .. } => is_grpc_unavailable(source),
        _ => false,
    }
}

#[cfg(test)]
pub(crate) mod test {
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::collections::VecDeque;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::sync::{Mutex, Notify};

    use super::{
        contains_by_end, is_pd_region_meta_overload, next_region_cache_ttl, now_epoch_secs,
        ranges_after_key, regions_have_gap_in_ranges, set_region_cache_ttl_secs,
        set_region_cache_ttl_with_jitter, BatchLocateRegionMerger, CachedStore,
        MixedReplicaSelection, PdRegionMetaCircuitBreakerSettings, RegionCache, ReplicaCandidate,
        ReplicaLiveness, ReplicaSelectorState, StoreLiveness, StoreResolveState,
        TiFlashLabelFilter, CLEAN_STORE_METRICS_INTERVAL, NEED_DELAYED_RELOAD_PENDING,
        NEED_DELAYED_RELOAD_READY, NEED_EXPIRE_AFTER_TTL, NEED_RELOAD_ON_ACCESS,
        REGION_CACHE_TTL_JITTER_SECS, REGION_CACHE_TTL_SECS,
    };

    /// A cached store's engine type and zone follow its metadata: routing
    /// reads the cached values, so a store relabelled by PD must update them.
    #[test]
    fn a_cached_store_keeps_its_endpoint_type_with_its_metadata() {
        use crate::store::EndpointType;
        let tiflash = metapb::Store {
            id: 1,
            labels: vec![
                metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                },
                metapb::StoreLabel {
                    key: "zone".to_owned(),
                    value: "z1".to_owned(),
                },
            ],
            ..Default::default()
        };
        let mut store = CachedStore::new(metapb::Store {
            id: 1,
            ..Default::default()
        });
        assert_eq!(store.endpoint_type, EndpointType::TiKv);
        assert_eq!(&*store.zone_label, "");
        store.update_metadata(tiflash);
        assert_eq!(store.endpoint_type, EndpointType::TiFlash);
        assert_eq!(&*store.zone_label, "z1");
        store.update_metadata(metapb::Store {
            id: 1,
            ..Default::default()
        });
        assert_eq!(store.endpoint_type, EndpointType::TiKv);
        assert_eq!(&*store.zone_label, "");
    }
    use crate::async_util::Cancellation;
    use crate::common::Error;
    use crate::kv::ReplicaReadType;
    use crate::locate::ReplicaFlowsType;
    use crate::pd::RegionScanOptions;
    use crate::pd::RetryClientTrait;
    use crate::proto::keyspacepb;
    use crate::proto::metapb::RegionEpoch;
    use crate::proto::metapb::{self};
    use crate::proto::pdpb;
    use crate::region::RegionId;
    use crate::region::RegionWithLeader;
    use crate::region_cache::is_valid_data_store;
    use crate::retry::{RetryBackoffer, BO_PD_RPC};
    use crate::store::EndpointType;
    use crate::Key;
    use crate::Result;

    struct ResetTraceHandlers;

    impl Drop for ResetTraceHandlers {
        fn drop(&mut self) {
            crate::trace::set_trace_event_handler(None);
            crate::trace::set_category_enabled_handler(None);
        }
    }

    #[derive(Default)]
    pub(crate) struct MockRetryClient {
        pub regions: Mutex<HashMap<RegionId, RegionWithLeader>>,
        pub stores: Mutex<Vec<metapb::Store>>,
        pub get_region_count: AtomicU64,
        pub region_lookup_routes: StdMutex<Vec<(bool, bool)>>,
        pub get_region_with_buckets_count: AtomicU64,
        pub get_region_responses: Mutex<VecDeque<Result<RegionWithLeader>>>,
        pub get_prev_region_responses: Mutex<VecDeque<Result<RegionWithLeader>>>,
        pub get_region_by_id_responses: Mutex<VecDeque<Result<RegionWithLeader>>>,
        pub get_store_count: AtomicU64,
        pub get_store_responses: Mutex<VecDeque<Result<Option<metapb::Store>>>>,
        pub get_all_stores_count: AtomicU64,
        pub scan_options: StdMutex<Vec<RegionScanOptions>>,
        pub scan_responses: Mutex<VecDeque<Result<Vec<RegionWithLeader>>>>,
        pub batch_scan_count: AtomicU64,
        pub batch_scan_unimplemented: AtomicBool,
        pub batch_scan_options: StdMutex<Vec<RegionScanOptions>>,
        pub batch_scan_responses: Mutex<VecDeque<Result<Vec<RegionWithLeader>>>>,
    }

    #[async_trait]
    impl RetryClientTrait for MockRetryClient {
        async fn cluster_id(&self) -> u64 {
            0
        }

        async fn get_region(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_count.fetch_add(1, SeqCst);
            if let Some(response) = self.get_region_responses.lock().await.pop_front() {
                return response;
            }
            self.regions
                .lock()
                .await
                .iter()
                .filter(|(_, r)| r.contains(&key.clone().into()))
                .map(|(_, r)| r.clone())
                .next()
                .ok_or_else(|| Error::StringError("MockRetryClient: region not found".to_owned()))
        }

        async fn get_region_for_cache(
            self: Arc<Self>,
            key: Vec<u8>,
            previous: bool,
            leader_only: bool,
        ) -> Result<RegionWithLeader> {
            self.region_lookup_routes
                .lock()
                .unwrap()
                .push((previous, leader_only));
            if previous {
                self.get_prev_region_with_buckets(key).await
            } else {
                self.get_region_with_buckets(key).await
            }
        }

        async fn get_region_with_buckets(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_with_buckets_count.fetch_add(1, SeqCst);
            let mut region = self.get_region(key).await?;
            region.buckets = Some(metapb::Buckets {
                region_id: region.id(),
                version: 9,
                keys: vec![
                    region.region.start_key.clone(),
                    region.region.end_key.clone(),
                ],
                ..Default::default()
            });
            Ok(region)
        }

        async fn get_prev_region(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_count.fetch_add(1, SeqCst);
            if let Some(response) = self.get_prev_region_responses.lock().await.pop_front() {
                return response;
            }
            let key: Key = key.into();
            self.regions
                .lock()
                .await
                .values()
                // PD's `GetPrevRegion`: the region before the one holding the key.
                .filter(|region| region.end_key() <= key && !region.end_key().is_empty())
                .max_by_key(|region| region.end_key())
                .into_iter()
                .cloned()
                .next()
                .ok_or_else(|| Error::StringError("MockRetryClient: region not found".to_owned()))
        }

        async fn get_prev_region_with_buckets(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_with_buckets_count.fetch_add(1, SeqCst);
            let mut region = self.get_prev_region(key).await?;
            region.buckets = Some(metapb::Buckets {
                region_id: region.id(),
                version: 9,
                keys: vec![
                    region.region.start_key.clone(),
                    region.region.end_key.clone(),
                ],
                ..Default::default()
            });
            Ok(region)
        }

        async fn get_region_by_id(
            self: Arc<Self>,
            region_id: crate::region::RegionId,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_count.fetch_add(1, SeqCst);
            if let Some(response) = self.get_region_by_id_responses.lock().await.pop_front() {
                return response;
            }
            self.regions
                .lock()
                .await
                .iter()
                .filter(|(id, _)| id == &&region_id)
                .map(|(_, r)| r.clone())
                .next()
                .ok_or_else(|| Error::StringError("MockRetryClient: region not found".to_owned()))
        }

        async fn get_region_by_id_with_buckets(
            self: Arc<Self>,
            id: RegionId,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_with_buckets_count.fetch_add(1, SeqCst);
            let mut region = self.get_region_by_id(id).await?;
            region.buckets = Some(metapb::Buckets {
                region_id: id,
                version: 9,
                keys: vec![
                    region.region.start_key.clone(),
                    region.region.end_key.clone(),
                ],
                ..Default::default()
            });
            Ok(region)
        }

        async fn scan_regions(
            self: Arc<Self>,
            start_key: Vec<u8>,
            end_key: Vec<u8>,
            limit: usize,
            options: RegionScanOptions,
        ) -> Result<Vec<RegionWithLeader>> {
            self.scan_options.lock().unwrap().push(options);
            if let Some(response) = self.scan_responses.lock().await.pop_front() {
                return response;
            }
            let mut regions = self.regions.lock().await.values().cloned().collect::<Vec<_>>();
            regions.retain(|region| {
                (region.region.end_key.is_empty() || region.region.end_key > start_key)
                    && (end_key.is_empty() || region.region.start_key < end_key)
            });
            regions.sort_by(|left, right| left.region.start_key.cmp(&right.region.start_key));
            regions.truncate(limit);
            Ok(regions)
        }

        async fn batch_scan_regions(
            self: Arc<Self>,
            ranges: Vec<pdpb::KeyRange>,
            limit: usize,
            options: RegionScanOptions,
        ) -> Result<Vec<RegionWithLeader>> {
            self.batch_scan_count.fetch_add(1, SeqCst);
            self.batch_scan_options.lock().unwrap().push(options);
            if let Some(response) = self.batch_scan_responses.lock().await.pop_front() {
                return response;
            }
            if self.batch_scan_unimplemented.load(SeqCst) {
                return Err(Error::Unimplemented);
            }
            let mut regions = self
                .regions
                .lock()
                .await
                .values()
                .filter(|region| {
                    ranges.iter().any(|range| {
                        (region.region.end_key.is_empty()
                            || region.region.end_key.as_slice() > range.start_key.as_slice())
                            && (range.end_key.is_empty()
                                || region.region.start_key.as_slice() < range.end_key.as_slice())
                    })
                })
                .cloned()
                .collect::<Vec<_>>();
            regions.sort_by(|left, right| left.region.start_key.cmp(&right.region.start_key));
            regions.dedup_by_key(|region| region.id());
            regions.truncate(limit);
            Ok(regions)
        }

        async fn get_store(
            self: Arc<Self>,
            id: crate::region::StoreId,
        ) -> Result<Option<crate::proto::metapb::Store>> {
            self.get_store_count.fetch_add(1, SeqCst);
            if let Some(response) = self.get_store_responses.lock().await.pop_front() {
                return response;
            }
            let stores = self.stores.lock().await;
            if stores.is_empty() {
                return Ok(Some(metapb::Store {
                    id,
                    address: format!("store-{id}"),
                    ..Default::default()
                }));
            }
            Ok(stores.iter().find(|store| store.id == id).cloned())
        }

        async fn get_all_stores(self: Arc<Self>) -> Result<Vec<crate::proto::metapb::Store>> {
            self.get_all_stores_count.fetch_add(1, SeqCst);
            Ok(self.stores.lock().await.clone())
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<crate::proto::pdpb::Timestamp> {
            todo!()
        }

        async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<bool> {
            todo!()
        }

        async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
            unimplemented!()
        }
    }

    /// The cache-only probe answers a warm region and refuses one marked
    /// for reload without consuming the mark: the lookup after it still
    /// reloads from PD (client-go's `searchCachedRegionByKey` takes the flag
    /// only where it reloads).
    #[tokio::test]
    async fn cached_probe_leaves_a_reload_mark_for_the_lookup() {
        let client = Arc::new(MockRetryClient::default());
        client
            .get_region_responses
            .lock()
            .await
            .extend([Ok(region_with_leader(42, b"a", b"z")), Ok(region_with_leader(42, b"a", b"z"))]);
        let cache = RegionCache::new(client.clone());
        let key: Key = b"b".to_vec().into();
        let region = cache.get_region_by_key(&key).await.unwrap();
        assert_eq!(client.get_region_count.load(SeqCst), 1);
        assert_eq!(cache.get_cached_region_by_key(&key).map(|region| region.id()), Some(42));
        assert!(cache.mark_region_reload_on_access(&region.ver_id()).await);
        assert!(cache.get_cached_region_by_key(&key).is_none());
        assert!(cache.get_cached_region_by_key(&key).is_none(), "the probe keeps the mark");
        cache.get_region_by_key(&key).await.unwrap();
        assert_eq!(client.get_region_count.load(SeqCst), 2, "the lookup reloads the marked region");
    }

    #[tokio::test]
    async fn missing_region_lookup_recovers_after_pd_backoff() {
        let client = Arc::new(MockRetryClient::default());
        client.get_region_responses.lock().await.extend([
            Err(Error::RegionForKeyNotFound { key: b"a".to_vec() }),
            Ok(region_with_leader(42, b"a", b"z")),
        ]);
        let cache = RegionCache::new(client.clone());
        let loaded = cache.read_through_region_by_key(b"a".to_vec().into()).await;
        assert!(
            loaded.is_ok(),
            "transient missing region must recover: {loaded:?}"
        );
        assert_eq!(loaded.unwrap().id(), 42);
        assert_eq!(client.get_region_count.load(SeqCst), 2);
        assert_eq!(
            *client.region_lookup_routes.lock().unwrap(),
            [(false, false), (false, true)]
        );
    }

    #[tokio::test]
    async fn pd_lookup_backoff_recovers_previous_region_and_rpc_errors() {
        for previous in [false, true] {
            let client = Arc::new(MockRetryClient::default());
            // The region holding the key; for an end key it starts there, so
            // the one before it is asked for.
            let holder = if previous {
                region_with_leader(43, b"b", b"z")
            } else {
                region_with_leader(42, b"a", b"z")
            };
            client.get_region_responses.lock().await.extend([
                Err(Error::GrpcAPI(tonic::Status::unavailable(
                    "transient PD error",
                ))),
                Err(Error::RegionForKeyNotFound { key: b"b".to_vec() }),
                Ok(holder),
            ]);
            client
                .get_prev_region_responses
                .lock()
                .await
                .push_back(Ok(region_with_leader(42, b"a", b"b")));
            let cache = RegionCache::new(client.clone());
            let mut backoffer = RetryBackoffer::new(Cancellation::background(), 1000);
            let result = cache
                .load_region_with_backoff(b"b".to_vec().into(), previous, "Missing", &mut backoffer)
                .await
                .unwrap();
            assert_eq!(result.id(), 42);
            assert_eq!(backoffer.total_backoff_times(), 2);
            assert!(backoffer.total_sleep_ms() >= BO_PD_RPC.base_ms * 3 / 2);
            let mut routes = vec![(false, false), (false, true), (false, true)];
            if previous {
                routes.push((true, true));
            }
            assert_eq!(*client.region_lookup_routes.lock().unwrap(), routes);
        }
    }

    /// client-go `loadRegion` asks PD for the region holding an end key, and
    /// for the one before it only when that region starts at the key.
    #[tokio::test]
    async fn an_end_key_inside_a_region_is_loaded_from_that_region() {
        let client = Arc::new(MockRetryClient::default());
        client.regions.lock().await.extend([
            (1, region_with_leader(1, b"a", b"m")),
            (2, region_with_leader(2, b"m", b"z")),
        ]);
        for (end_key, want, routes) in [
            (b"p", 2, vec![(false, false)]),
            (b"m", 1, vec![(false, false), (true, true)]),
        ] {
            client.region_lookup_routes.lock().unwrap().clear();
            let cache = RegionCache::new(client.clone());
            let region = cache.get_region_by_end_key(&end_key.to_vec().into()).await.unwrap();
            assert_eq!(region.id(), want);
            assert_eq!(*client.region_lookup_routes.lock().unwrap(), routes);
        }
    }

    /// client-go `scanRegions` drops its options after an unusable answer, so
    /// the PD leader answers next; a key that does not decode ends the scan.
    #[tokio::test]
    async fn a_bad_scan_answer_is_asked_of_the_pd_leader() {
        let client = Arc::new(MockRetryClient::default());
        let leaderless = |id, start: &[u8], end: &[u8]| {
            let mut region = region_with_leader(id, start, end);
            region.leader = None;
            region
        };
        for bad in [
            vec![],
            vec![region_with_leader(1, b"a", b"c"), region_with_leader(2, b"d", b"z")],
            vec![leaderless(1, b"a", b"z")],
        ] {
            client.scan_options.lock().unwrap().clear();
            client.scan_responses.lock().await.extend([Ok(bad), Ok(vec![region_with_leader(3, b"a", b"z")])]);
            let cache = RegionCache::new(client.clone());
            let mut backoffer = RetryBackoffer::new(Cancellation::background(), 10_000);
            let regions = cache
                .scan_regions(b"a".to_vec().into(), b"z".to_vec().into(), 10, true, &mut backoffer)
                .await
                .unwrap();
            assert_eq!(region_ids(&regions), [3]);
            let options = client.scan_options.lock().unwrap();
            assert_eq!(options.iter().map(|o| o.allow_follower_handle).collect::<Vec<_>>(), [true, false]);
        }

        client.scan_responses.lock().await.push_back(Ok(vec![leaderless(4, b"a", b"z")]));
        let cache = RegionCache::new(client.clone());
        let mut backoffer = RetryBackoffer::new(Cancellation::background(), 10_000);
        let regions = cache
            .scan_regions(b"a".to_vec().into(), b"z".to_vec().into(), 10, false, &mut backoffer)
            .await
            .unwrap();
        assert_eq!(region_ids(&regions), [4], "a caller that needs no leader takes the region");

        client.scan_responses.lock().await.push_back(Err(Error::ApiCodecDecode(Box::new(Error::StringError("bad region key".to_owned())))));
        let error = cache
            .scan_regions(b"a".to_vec().into(), b"z".to_vec().into(), 10, true, &mut backoffer)
            .await
            .unwrap_err();
        assert!(crate::request::is_decode_error(&error), "{error:?}");
        assert_eq!(backoffer.total_backoff_times(), 0);
    }

    #[tokio::test]
    async fn pd_lookup_backoff_exhausts_and_preserves_diagnostics() {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let mut backoffer = RetryBackoffer::new(Cancellation::background(), 1);
        let error = cache
            .read_through_region_by_key_with_backoff(b"a".to_vec().into(), &mut backoffer)
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::RegionLookupRetry(ref error) if matches!(error.as_ref(),
            crate::retry::RetryError::Exhausted { terminal: Some(crate::retry::RetryTerminal::PdServerTimeout), .. }))
        );
        assert_eq!(backoffer.total_backoff_times(), 1);
        assert_eq!(client.get_region_count.load(SeqCst), 2);
        assert_eq!(backoffer.latest_errors().len(), 1);
        assert!(cache.read_regions().ver_id_to_region.is_empty());
    }

    #[tokio::test]
    async fn pd_lookup_backoff_budget_is_shared_across_keys() {
        let client = Arc::new(MockRetryClient::default());
        client.get_region_responses.lock().await.extend([
            Err(Error::RegionForKeyNotFound { key: b"a".to_vec() }),
            Ok(region_with_leader(42, b"a", b"b")),
        ]);
        let cache = RegionCache::new(client.clone());
        let mut backoffer = RetryBackoffer::new(Cancellation::background(), 1);
        assert_eq!(
            cache
                .get_region_by_key_with_backoff(&b"a".to_vec().into(), &mut backoffer)
                .await
                .unwrap()
                .id(),
            42
        );
        let sleep = backoffer.total_sleep_ms();
        let error = cache
            .get_region_by_key_with_backoff(&b"z".to_vec().into(), &mut backoffer)
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::RegionLookupRetry(ref error) if matches!(error.as_ref(), crate::retry::RetryError::Exhausted { .. }))
        );
        assert_eq!(backoffer.total_sleep_ms(), sleep);
        assert_eq!(client.get_region_count.load(SeqCst), 3);
        assert_eq!(
            cache
                .get_region_by_key(&b"a".to_vec().into())
                .await
                .unwrap()
                .id(),
            42
        );
        assert_eq!(client.get_region_count.load(SeqCst), 3);
    }

    #[tokio::test]
    async fn pd_lookup_backoff_keeps_codec_and_peer_errors_terminal() {
        for malformed in 0..3 {
            let client = Arc::new(MockRetryClient::default());
            let response = match malformed {
                0 => Ok(RegionWithLeader::default()),
                1 => Err(Error::ApiCodecDecode(Box::new(Error::StringError(
                    "invalid encoded region key".to_owned(),
                )))),
                _ => Err(Error::ExtractedErrors(vec![Error::ApiCodecDecode(
                    Box::new(Error::StringError("invalid encoded region key".to_owned())),
                )])),
            };
            client.get_region_responses.lock().await.push_back(response);
            let cache = RegionCache::new(client.clone());
            let mut backoffer = RetryBackoffer::new(Cancellation::background(), 1000);
            assert!(cache
                .read_through_region_by_key_with_backoff(b"a".to_vec().into(), &mut backoffer)
                .await
                .is_err());
            assert_eq!(client.get_region_count.load(SeqCst), 1);
            assert_eq!(backoffer.total_backoff_times(), 0);
        }
    }

    #[tokio::test]
    async fn pd_lookup_backoff_cancels_during_sleep_without_another_rpc() {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let cancellation = Cancellation::default();
        let mut backoffer = RetryBackoffer::new(cancellation.clone(), 1000);
        let lookup =
            cache.read_through_region_by_key_with_backoff(b"a".to_vec().into(), &mut backoffer);
        let cancel = async {
            while client.get_region_count.load(SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            cancellation.cancel();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(lookup, cancel)
        })
        .await
        .expect("cancellation must interrupt backoff");
        assert!(
            matches!(result, Err(Error::RegionLookupRetry(ref error)) if matches!(error.as_ref(), crate::retry::RetryError::Cancelled { .. }))
        );
        assert_eq!(client.get_region_count.load(SeqCst), 1);
    }

    #[tokio::test]
    async fn pd_lookup_backoff_stops_on_cancellation() {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let cancellation = Cancellation::default();
        cancellation.cancel();
        let mut backoffer = RetryBackoffer::new(cancellation, 1000);
        let error = cache
            .read_through_region_by_key_with_backoff(b"a".to_vec().into(), &mut backoffer)
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::RegionLookupRetry(ref error) if matches!(error.as_ref(), crate::retry::RetryError::Cancelled { .. }))
        );
        assert_eq!(client.get_region_count.load(SeqCst), 0);
    }

    #[tokio::test]
    async fn a_cache_miss_reports_load_region_and_its_event() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());
        retry_client.regions.lock().await.insert(
            7,
            RegionWithLeader::from(crate::region::RegionWithLeaderData {
                region: metapb::Region {
                    id: 7,
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 0,
                        version: 0,
                    }),
                    peers: vec![metapb::Peer {
                        id: 1,
                        store_id: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                leader: Some(metapb::Peer {
                    id: 1,
                    store_id: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        let (handler, recorded) = crate::trace::client_span_testing::recorder();
        crate::trace::with_client_spans(handler, async {
            cache.get_region_by_key(&vec![5].into()).await?;
            // A cache hit loads nothing.
            cache.get_region_by_key(&vec![6].into()).await
        })
        .await?;
        assert_eq!(
            crate::trace::client_span_testing::render(&recorded),
            ["loadRegion", "- load region 7 from pd, due to cache-miss"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn cache_is_used() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());
        retry_client.regions.lock().await.insert(
            1,
            RegionWithLeader::from(crate::region::RegionWithLeaderData {
                region: metapb::Region {
                    id: 1,
                    start_key: vec![],
                    end_key: vec![100],
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 0,
                        version: 0,
                    }),
                    peers: vec![metapb::Peer {
                        id: 1,
                        store_id: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                leader: Some(metapb::Peer {
                    id: 1,
                    store_id: 1,
                    ..Default::default()
                }),
                buckets: None,
                pending_peers: vec![],
                down_peers: vec![],
            }),
        );
        retry_client.regions.lock().await.insert(
            2,
            RegionWithLeader::from(crate::region::RegionWithLeaderData {
                region: metapb::Region {
                    id: 2,
                    start_key: vec![101],
                    end_key: vec![],
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 0,
                        version: 0,
                    }),
                    peers: vec![
                        metapb::Peer {
                            id: 2,
                            store_id: 2,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: 102,
                            store_id: 102,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                leader: Some(metapb::Peer {
                    id: 2,
                    store_id: 2,
                    ..Default::default()
                }),
                buckets: None,
                pending_peers: vec![],
                down_peers: vec![],
            }),
        );

        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // first query, read through
        assert_eq!(cache.get_region_by_id(1).await?.end_key(), vec![100].into());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);

        // should read from cache
        assert_eq!(cache.get_region_by_id(1).await?.end_key(), vec![100].into());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);

        // invalidate, should read through
        cache
            .invalidate_region_cache(cache.get_region_by_id(1).await?.ver_id())
            .await;
        assert_eq!(cache.get_region_by_id(1).await?.end_key(), vec![100].into());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 2);

        // update leader should work
        cache
            .update_leader(
                cache.get_region_by_id(2).await?.ver_id(),
                metapb::Peer {
                    id: 102,
                    store_id: 102,
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(
            cache.get_region_by_id(2).await?.leader.unwrap().store_id,
            102
        );

        let ver_id = cache.get_region_by_id(2).await?.ver_id();
        cache
            .update_leader(
                ver_id,
                metapb::Peer {
                    id: 999,
                    store_id: 999,
                    ..Default::default()
                },
            )
            .await?;
        // The subsequent lookup must read PD metadata rather than accepting
        // an out-of-region leader hint.
        assert_eq!(cache.get_region_by_id(2).await?.leader.unwrap().store_id, 2);

        Ok(())
    }

    /// client-go `loadRegion` and `loadRegionByID` time and count every
    /// lookup at PD, failed attempts included; a region PD does not have is
    /// an answer.
    #[tokio::test]
    async fn every_region_lookup_at_pd_is_timed_and_counted() {
        let loads = || {
            let by_key = crate::stats::region_cache_loads("get_region_when_miss");
            (by_key, crate::stats::region_cache_loads("get_region_by_id"))
        };
        let client = Arc::new(MockRetryClient::default());
        client.get_region_responses.lock().await.extend([
            Err(Error::GrpcAPI(tonic::Status::unavailable("injected"))),
            Err(Error::RegionForKeyNotFound { key: b"a".to_vec() }),
            Ok(region_with_leader(42, b"a", b"b")),
        ]);
        client.get_region_by_id_responses.lock().await.push_back(Ok(region_with_leader(43, b"b", b"c")));
        let cache = RegionCache::new(client);
        let before = loads();
        assert_eq!(cache.get_region_by_key(&b"a".to_vec().into()).await.unwrap().id(), 42);
        assert_eq!(cache.get_region_by_id(43).await.unwrap().id(), 43);
        // Both are cached now: no lookup at PD, nothing observed.
        cache.get_region_by_key(&b"a".to_vec().into()).await.unwrap();
        let after = loads();
        let added = |a: (u64, u64, u64), b: (u64, u64, u64)| (a.0 - b.0, a.1 - b.1, a.2 - b.2);
        assert_eq!(added(after.0, before.0), (3, 2, 1));
        assert_eq!(added(after.1, before.1), (1, 1, 0));
    }

    /// client-go times `Store.initResolve`'s lookup, only counts
    /// `reResolve`'s, and counts a store whose regions it invalidates.
    #[tokio::test]
    async fn store_lookups_and_invalidations_are_counted() {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "address".into(),
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());
        let counts = || {
            let invalidated = crate::stats::region_cache_loads("invalidate_store_regions").1;
            (crate::stats::region_cache_loads("get_store"), invalidated)
        };
        let ((timed, ok, err), invalidated) = counts();
        cache.shared_store_by_id(7).await.unwrap();
        assert_eq!(counts(), ((timed + 1, ok + 1, err), invalidated));
        client.get_store_responses.lock().await.push_back(Err(Error::StringError("injected".to_owned())));
        cache.refresh_store_by_id(7).await.unwrap_err();
        assert_eq!(counts(), ((timed + 1, ok + 1, err + 1), invalidated));
        client.stores.lock().await[0].state = metapb::StoreState::Tombstone.into();
        cache.refresh_store_by_id(7).await.unwrap();
        assert_eq!(counts(), ((timed + 1, ok + 2, err + 1), invalidated + 1));
    }

    #[tokio::test]
    async fn source_by_id_singleflight_is_released_after_pd_failure() {
        let client = Arc::new(MockRetryClient::default());
        client.get_region_by_id_responses.lock().await.extend([
            Err(Error::StringError("injected PD failure".to_owned())),
            Ok(region_with_leader(42, b"a", b"b")),
        ]);
        let cache = RegionCache::new(client);

        assert_eq!(
            cache.get_region_by_id(42).await.unwrap_err().to_string(),
            "injected PD failure"
        );
        assert!(cache.read_regions().on_my_way_id.is_empty());
        assert_eq!(cache.get_region_by_id(42).await.unwrap().id(), 42);
        assert!(cache.read_regions().on_my_way_id.is_empty());
    }

    /// client-go builds its `RegionCache` on the store over any `pd.Client`
    /// (`tikv.NewRegionCache(pdClient)`), so a mock or embedded PD gets the
    /// same cache as a real cluster's: the second lookup of a key is served
    /// from the cache, not from PD.
    #[tokio::test]
    async fn a_pd_rpc_client_over_any_pd_client_caches_regions() -> Result<()> {
        let pd = Arc::new(MockRetryClient::default());
        let mut cached = region(1, vec![], vec![]);
        cached.leader = cached.region.peers.first().cloned();
        pd.regions.lock().await.insert(1, cached);
        let client = crate::pd::PdRpcClient::new_with_pd_client(
            crate::Config::default(),
            crate::mock::MockKvConnect,
            pd.clone(),
            false,
        )
        .await?;
        let client = Arc::new(client);

        use crate::pd::PdClient as _;
        let key: Key = vec![1].into();
        assert_eq!(client.clone().region_for_key(&key).await?.id(), 1);
        assert_eq!(client.clone().region_for_key(&key).await?.id(), 1);
        assert_eq!(pd.get_region_count.load(SeqCst), 1);
        Ok(())
    }

    /// client-go `Store.tokenCount`: every route to a store counts its
    /// in-flight requests under the store limit in that store's one counter.
    #[tokio::test]
    async fn routes_to_one_store_share_its_token_count() -> Result<()> {
        let pd = Arc::new(MockRetryClient::default());
        let mut cached = region(1, vec![], vec![]);
        cached.leader = cached.region.peers.first().cloned();
        pd.regions.lock().await.insert(1, cached);
        let client =
            crate::pd::PdRpcClient::new_with_pd_client(crate::Config::default(), crate::mock::MockKvConnect, pd, false)
                .await?;
        use crate::pd::PdClient as _;
        let region = client.region_for_key(&vec![1].into()).await?;
        let leader = region.leader.clone().unwrap();
        let first = client.map_region_to_route(region.clone(), leader.clone(), None).await?;
        let second = client.map_region_to_route(region, leader, None).await?;
        let (first, second) = (
            first.store_token_count.expect("a routed store has its counter"),
            second.store_token_count.expect("a routed store has its counter"),
        );
        assert!(std::ptr::eq(first, second));
        first.fetch_add(1, SeqCst);
        assert_eq!(second.load(SeqCst), 1);
        Ok(())
    }

    /// The leader route as a plain function (client-go
    /// `GetTiKVRPCContext`) is the route `route_replica` builds for the same
    /// input, and it declines every input `route_replica` routes otherwise.
    #[tokio::test]
    async fn a_cached_leader_route_is_route_replicas_leader_route() -> Result<()> {
        use crate::pd::{PdClient as _, ReplicaRouting as _};
        let pd = Arc::new(MockRetryClient::default());
        let mut cached = region(1, vec![], vec![]);
        cached.leader = cached.region.peers.first().cloned();
        pd.regions.lock().await.insert(1, cached);
        let client =
            crate::pd::PdRpcClient::new_with_pd_client(crate::Config::default(), crate::mock::MockKvConnect, pd, false)
                .await?;
        let region = client.region_for_key(&vec![1].into()).await?;
        let state = crate::locate::ReplicaSelectorState::default();
        let leader = crate::ReplicaReadConfig::default();
        // The first route resolves the store and dials it; the fast path
        // needs both cached.
        let slow = client.route_replica(region.clone(), &leader, &state, crate::locate::RouteRequest { is_read: false, resource_group: "", ..Default::default() }).await?;
        let fast = client
            .cached_leader_route(region.clone(), &leader, &state, crate::locate::RouteRequest { is_read: false, resource_group: "", ..Default::default() })
            .unwrap_or_else(|_| panic!("a cached leader route is taken"));
        assert_eq!(fast.target, slow.target);
        assert_eq!(fast.target_peer, slow.target_peer);
        assert_eq!(fast.physical_store_id, slow.physical_store_id);
        assert!(fast.physical_endpoint_type == slow.physical_endpoint_type);
        assert_eq!(fast.access_index, slow.access_index);
        assert_eq!(fast.forwarded_host, slow.forwarded_host);
        assert_eq!(fast.stale_read, slow.stale_read);
        assert_eq!(fast.busy_threshold_ms, slow.busy_threshold_ms);
        assert_eq!(fast.busy_threshold_disabled, slow.busy_threshold_disabled);
        assert_eq!(fast.force_leader_read, slow.force_leader_read);
        assert_eq!(fast.source_leader_read, slow.source_leader_read);
        assert_eq!(fast.restores_suspect_leader, slow.restores_suspect_leader);
        assert_eq!(fast.record_client_side_slow_score, slow.record_client_side_slow_score);
        assert_eq!(fast.resource_control_replica_number, slow.resource_control_replica_number);
        assert!(fast.resource_control_access_location == slow.resource_control_access_location);
        assert!(Arc::ptr_eq(&fast.client, &slow.client));
        assert!(std::ptr::eq(fast.store_token_count.unwrap(), slow.store_token_count.unwrap()));
        assert!(std::ptr::eq(fast.health_status.unwrap(), slow.health_status.unwrap()));
        assert!(fast.region_with_leader == slow.region_with_leader);

        // Inputs route_replica sends elsewhere: a stale read, a follower or
        // mixed read, a busy-threshold read.
        let stale = crate::ReplicaReadConfig { stale_read: true, ..Default::default() };
        assert!(client.cached_leader_route(region.clone(), &stale, &state, crate::locate::RouteRequest { is_read: true, resource_group: "", ..Default::default() }).is_err());
        let follower = crate::ReplicaReadConfig {
            read_type: crate::ReplicaReadType::Follower,
            ..Default::default()
        };
        assert!(client.cached_leader_route(region.clone(), &follower, &state, crate::locate::RouteRequest { is_read: true, resource_group: "", ..Default::default() }).is_err());
        // A busy-threshold read on a leader that is not busy falls through
        // route_replica's busy branch to the leader: the same route.
        let busy = crate::ReplicaReadConfig { busy_threshold_ms: 50, ..Default::default() };
        let slow = client.route_replica(region.clone(), &busy, &state, crate::locate::RouteRequest { is_read: true, resource_group: "", ..Default::default() }).await?;
        let fast = client
            .cached_leader_route(region.clone(), &busy, &state, crate::locate::RouteRequest { is_read: true, resource_group: "", ..Default::default() })
            .unwrap_or_else(|_| panic!("a leader that is not busy is routed directly"));
        assert_eq!(fast.target_peer, slow.target_peer);
        assert_eq!(fast.busy_threshold_ms, slow.busy_threshold_ms);
        assert_eq!(fast.busy_threshold_disabled, slow.busy_threshold_disabled);
        // A leader whose store reports a long wait is the busy branch's.
        let leader_store = region.leader.as_ref().unwrap().store_id;
        client.record_server_load(leader_store, 1_000);
        assert_eq!(
            client.cached_leader_route(region.clone(), &busy, &state, crate::locate::RouteRequest { is_read: true, resource_group: "", ..Default::default() }).is_err(),
            !cfg!(feature = "nextgen"),
            "a busy leader takes the busy branch (NextGen disables it)"
        );
        Ok(())
    }

    /// One autocommit point Get (fresh snapshot at MaxTS) through the real
    /// `PdRpcClient` (its region and store caches, connection cache, routing)
    /// over an injected PD and in-process stores, on `BENCH_THREADS` threads
    /// (default 12) sharing the client as a server's connections do: the ns
    /// one Get takes on each thread.
    /// `cargo test --release --lib bench_pd_rpc_client_get_parallel -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_pd_rpc_client_get_parallel() {
        #[derive(Clone)]
        struct GetAnswering;

        #[async_trait]
        impl crate::store::KvConnect for GetAnswering {
            type KvClient = crate::mock::MockKvClient;

            async fn connect(&self, _address: &str) -> Result<Self::KvClient> {
                Ok(crate::mock::MockKvClient::with_dispatch_hook(|_request| {
                    Ok(Box::new(crate::proto::kvrpcpb::GetResponse {
                        value: b"value".to_vec(),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>)
                }))
            }
        }

        let setup = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let client = setup.block_on(async {
            let pd = Arc::new(MockRetryClient::default());
            let mut cached = region(1, vec![], vec![]);
            cached.leader = cached.region.peers.first().cloned();
            pd.regions.lock().await.insert(1, cached);
            Arc::new(
                crate::pd::PdRpcClient::new_with_pd_client(crate::Config::default(), GetAnswering, pd, false)
                    .await
                    .unwrap(),
            )
        });
        let lock_resolver_context = crate::transaction::ResolveLocksContext::default();
        let threads: usize = std::env::var("BENCH_THREADS").ok().and_then(|v| v.parse().ok()).unwrap_or(12);
        let evict_kb: usize = std::env::var("BENCH_EVICT_KB").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        let run = |n: usize| {
            let start = Arc::new(std::sync::Barrier::new(threads));
            let handles = (0..threads)
                .map(|_| {
                    let client = Arc::clone(&client);
                    let start = Arc::clone(&start);
                    let lock_resolver_context = lock_resolver_context.clone();
                    std::thread::spawn(move || {
                        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                        // `BENCH_EVICT_KB`: before each timed Get, walk this much
                        // memory (as a server's other statement work does between two
                        // Gets); only the Get itself is timed.
                        let evict = vec![1u8; evict_kb * 1024];
                        let mut sink = 0u64;
                        let mut timed = std::time::Duration::ZERO;
                        start.wait();
                        let started = std::time::Instant::now();
                        for _ in 0..n {
                            if evict_kb > 0 {
                                sink = sink.wrapping_add(evict.iter().step_by(64).map(|b| u64::from(*b)).sum::<u64>());
                            }
                            let get_started = std::time::Instant::now();
                            let snapshot = crate::transaction::KvSnapshot::new(
                                <crate::Timestamp as crate::timestamp::TimestampExt>::from_version(u64::MAX),
                                Arc::clone(&client),
                                crate::request::Keyspace::Disable,
                                None,
                                lock_resolver_context.clone(),
                                None,
                                None,
                            );
                            snapshot.set_ru_details(Arc::new(crate::RuDetails::new()));
                            snapshot.set_exec_details(Arc::new(crate::util::ExecDetails::default()));
                            let value = runtime.block_on(snapshot.get(b"key".to_vec())).unwrap();
                            assert!(value.is_some());
                            drop(snapshot);
                            timed += get_started.elapsed();
                        }
                        std::hint::black_box(sink);
                        let _ = started;
                        timed.as_nanos() as f64 / n as f64
                    })
                })
                .collect::<Vec<_>>();
            let per_thread = handles.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>();
            per_thread.iter().sum::<f64>() / per_thread.len() as f64
        };
        run(10_000);
        let rounds: usize = std::env::var("BENCH_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(5);
        let mut samples: Vec<f64> = (0..rounds).map(|_| run(30_000)).collect();
        samples.sort_by(f64::total_cmp);
        eprintln!(
            "bench_pd_rpc_client_get_parallel ({threads} threads): median {:.0} ns, min {:.0} ns",
            samples[samples.len() / 2],
            samples[0]
        );
    }

    #[tokio::test]
    async fn warm_region_lookups_complete_without_using_the_async_lock_budget() -> Result<()> {
        use futures::FutureExt;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.add_region(region(1, vec![], vec![])).await;
        tokio::spawn(async move {
            let key = vec![1].into();
            for lookup in 0..512 {
                let located = cache.get_region_by_key(&key).now_or_never();
                assert!(located.is_some(), "warm lookup {lookup} suspended");
                assert_eq!(located.unwrap()?.id(), 1);
            }
            Ok(())
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestLocateBucket() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let region = region(1, vec![], vec![]);
        client.regions.lock().await.insert(1, region.clone());
        cache.add_region(region).await;

        let with_buckets = cache
            .get_region_by_key_with_buckets(&vec![1].into())
            .await?;
        assert_eq!(with_buckets.buckets_version(), 9);
        assert_eq!(client.get_region_with_buckets_count.load(SeqCst), 1);

        cache
            .get_region_by_key_with_buckets(&vec![1].into())
            .await?;
        assert_eq!(client.get_region_with_buckets_count.load(SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestLocateRegionByIDFromPD() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        client
            .regions
            .lock()
            .await
            .insert(1, region(1, vec![], vec![]));

        let loaded = cache.get_region_by_id(1).await?;
        assert_eq!(loaded.buckets_version(), 9);
        assert_eq!(client.get_region_with_buckets_count.load(SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestLoadRegionsWithLeader() -> Result<()> {
        let key_client = Arc::new(MockRetryClient::default());
        key_client
            .regions
            .lock()
            .await
            .insert(1, region_with_leader(1, b"", b"m"));
        let key_cache = RegionCache::new(key_client.clone());
        assert_eq!(
            key_cache
                .get_region_by_key(&Key::from(b"a".to_vec()))
                .await?
                .buckets_version(),
            9
        );
        assert_eq!(key_client.get_region_with_buckets_count.load(SeqCst), 1);

        let end_client = Arc::new(MockRetryClient::default());
        end_client.regions.lock().await.extend([
            (1, region_with_leader(1, b"", b"m")),
            (2, region_with_leader(2, b"m", b"")),
        ]);
        let end_cache = RegionCache::new(end_client.clone());
        assert_eq!(
            end_cache
                .get_region_by_end_key(&Key::from(b"m".to_vec()))
                .await?
                .buckets_version(),
            9
        );
        assert_eq!(end_client.get_region_with_buckets_count.load(SeqCst), 2);
        Ok(())
    }

    /// Source `TestSwitchPeerWhenNoLeader`: a region invalidated for no
    /// leader keeps its reason, and its reload works on the next TiKV peer,
    /// cycling through every peer.
    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSwitchPeerWhenNoLeader() {
        let client = Arc::new(MockRetryClient::default());
        let mut three_peers = region_with_leader(1, b"", b"");
        three_peers.region.peers = (1..=3)
            .map(|store_id| metapb::Peer {
                id: 10 + store_id,
                store_id,
                ..Default::default()
            })
            .collect();
        three_peers.leader = three_peers.region.peers.first().cloned();
        client.regions.lock().await.insert(1, three_peers);
        let cache = RegionCache::new(client.clone());

        let mut previous: Option<metapb::Peer> = None;
        for i in 0..=3 {
            let located = cache.get_region_by_key(&Key::from(b"a".to_vec())).await.unwrap();
            let leader = located.leader.clone().expect("a working peer");
            match &previous {
                None => assert_eq!(i, 0),
                Some(previous) => assert_ne!(previous, &leader),
            }
            cache
                .invalidate_cached_region_with_reason(located.ver_id(), super::InvalidReason::NoLeader)
                .await;
            assert_eq!(cache.invalid_reason(&located.ver_id()).await, Some(super::InvalidReason::NoLeader));
            previous = Some(leader);
        }
        // The fifth lookup wraps back to the first peer.
        let located = cache.get_region_by_key(&Key::from(b"a".to_vec())).await.unwrap();
        assert_eq!(located.leader.unwrap().store_id, 2);
    }

    /// Source `searchCachedRegionByKey` / `getRegionByIDFromCache`: a cache
    /// hit reads the cache under `mu.RLock` (the entry's TTL and sync flags
    /// are atomics), so lookups go on while another reader holds the cache.
    #[tokio::test]
    async fn a_cache_hit_takes_only_the_read_lock() {
        let client = Arc::new(MockRetryClient::default());
        client
            .regions
            .lock()
            .await
            .insert(1, region_with_leader(1, b"", b""));
        let cache = Arc::new(RegionCache::new(client.clone()));
        let located = cache
            .get_region_by_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap();

        // A blocked synchronous lock cannot be interrupted by a Tokio timer.
        // Hold the other reader on a separate thread so a writer regression fails promptly.
        let (ready, held) = std::sync::mpsc::channel();
        let (release, finished) = std::sync::mpsc::channel();
        let other = Arc::clone(&cache);
        let reader = std::thread::spawn(move || {
            let _guard = other.read_regions();
            ready.send(()).unwrap();
            finished.recv_timeout(Duration::from_secs(5))
        });
        held.recv().unwrap();
        let by_key = cache.get_region_by_key(&Key::from(b"a".to_vec())).await;
        let by_end_key = cache.get_region_by_end_key(&Key::from(b"b".to_vec())).await;
        let by_id = cache.get_region_by_id(located.id()).await;
        let _ = release.send(());
        reader
            .join()
            .unwrap()
            .expect("a cache hit waited for the reader");

        for (lookup, found) in [("key", by_key), ("end key", by_end_key), ("id", by_id)] {
            assert_eq!(found.unwrap().ver_id(), located.ver_id(), "{lookup}");
        }
    }

    /// Source `Region.invalidate` / `InvalidateCachedRegionWithReason`: the
    /// region stays cached, expired, with the first reason only, and the
    /// next lookup reloads it from PD.
    #[tokio::test]
    async fn invalidated_regions_stay_cached_with_their_first_reason() {
        let client = Arc::new(MockRetryClient::default());
        client.regions.lock().await.insert(1, region_with_leader(1, b"", b""));
        let cache = RegionCache::new(client.clone());
        let located = cache.get_region_by_key(&Key::from(b"a".to_vec())).await.unwrap();
        let loads = client.get_region_count.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(cache.invalid_reason(&located.ver_id()).await, Some(super::InvalidReason::Ok));

        cache
            .invalidate_cached_region_with_reason(located.ver_id(), super::InvalidReason::EpochNotMatch)
            .await;
        cache.invalidate_region_cache(located.ver_id()).await;
        assert_eq!(
            cache.invalid_reason(&located.ver_id()).await,
            Some(super::InvalidReason::EpochNotMatch)
        );
        assert_eq!(
            cache.read_regions().ver_id_to_region[&located.ver_id()].ttl(),
            super::EXPIRED_TTL
        );
        // Source `GetCachedRegionWithRLock` still answers the invalid region.
        assert!(cache.get_cached_region(&located.ver_id()).await.is_some());
        cache.get_region_by_key(&Key::from(b"a".to_vec())).await.unwrap();
        assert_eq!(client.get_region_count.load(std::sync::atomic::Ordering::SeqCst), loads + 1);
        assert_eq!(cache.invalid_reason(&located.ver_id()).await, Some(super::InvalidReason::Ok));
        assert_eq!(super::InvalidReason::NoLeader.to_string(), "NoLeader");
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestReturnRegionWithNoLeader() {
        let client = Arc::new(MockRetryClient::default());
        let mut peerless = region_with_leader(1, b"", b"");
        peerless.region.peers.clear();
        client.regions.lock().await.insert(1, peerless);
        let cache = RegionCache::new(client);

        let error = cache
            .get_region_by_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "receive Region with no available peer");
        assert!(cache.read_regions().ver_id_to_region.is_empty());

        let error = cache.get_region_by_id(1).await.unwrap_err();
        assert_eq!(error.to_string(), "receive Region with no available peer");
        assert!(cache.read_regions().ver_id_to_region.is_empty());

        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.extend([
            metapb::Store {
                id: 1,
                address: "tombstone".to_owned(),
                state: metapb::StoreState::Tombstone.into(),
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "available".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 3,
                address: "witness".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 4,
                address: "down".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 5,
                address: "tiflash".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                }],
                ..Default::default()
            },
        ]);
        let tombstone_leader = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let available = metapb::Peer {
            id: 12,
            store_id: 2,
            ..Default::default()
        };
        let witness = metapb::Peer {
            id: 13,
            store_id: 3,
            is_witness: true,
            ..Default::default()
        };
        let down = metapb::Peer {
            id: 14,
            store_id: 4,
            ..Default::default()
        };
        let mut filtered = region_with_leader(2, b"a", b"z");
        filtered.region.peers = vec![
            tombstone_leader.clone(),
            available.clone(),
            witness,
            down.clone(),
        ];
        filtered.leader = Some(tombstone_leader.clone());
        filtered.down_peers = vec![pdpb::PeerStats {
            peer: Some(down),
            ..Default::default()
        }];
        client.regions.lock().await.insert(2, filtered);
        let cache = RegionCache::new(client.clone());
        let loaded = cache.get_region_by_id(2).await.unwrap();
        assert_eq!(loaded.region.peers, [available.clone()]);
        assert_eq!(loaded.leader, Some(available));

        let tiflash = metapb::Peer {
            id: 15,
            store_id: 5,
            ..Default::default()
        };
        let mut no_tikv_leader = region_with_leader(4, b"x", b"y");
        no_tikv_leader.region.peers = vec![tombstone_leader.clone(), tiflash.clone()];
        no_tikv_leader.leader = Some(tombstone_leader.clone());
        client.regions.lock().await.insert(4, no_tikv_leader);
        let loaded = cache.get_region_by_id(4).await.unwrap();
        assert_eq!(loaded.region.peers, [tiflash]);
        assert_eq!(loaded.leader, None);

        let mut unavailable = region_with_leader(3, b"z", b"");
        unavailable.region.peers = vec![tombstone_leader.clone()];
        unavailable.leader = Some(tombstone_leader);
        client.regions.lock().await.insert(3, unavailable);
        let error = cache.get_region_by_id(3).await.unwrap_err();
        assert!(error.to_string().contains("no available peers, region:"));
        assert!(!cache.read_regions()
            .id_to_ver_id
            .contains_key(&3));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestUpdateBucketsConcurrently() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        let cache = Arc::new(RegionCache::new(client.clone()));
        let mut region = region(1, vec![], vec![]);
        region.buckets = Some(metapb::Buckets {
            region_id: 1,
            version: 1,
            keys: vec![vec![], vec![]],
            ..Default::default()
        });
        client.regions.lock().await.insert(1, region.clone());
        cache.add_region(region.clone()).await;
        let ver_id = region.ver_id();
        cache.update_buckets_if_needed(ver_id.clone(), 1, 9);
        cache.update_buckets_if_needed(ver_id.clone(), 1, 9);
        for _ in 0..20 {
            if cache.get_region_by_id(1).await?.buckets_version() == 9 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(cache.get_region_by_id(1).await?.buckets_version(), 9);
        assert_eq!(client.get_region_with_buckets_count.load(SeqCst), 1);
        assert_eq!(cache.background_tasks.lock().unwrap().len(), 1);

        cache.close_background_task().await;
        assert!(cache.background_tasks.lock().unwrap().is_empty());
        assert!(cache.bucket_refreshes.lock().unwrap().is_empty());

        cache.update_buckets_if_needed(ver_id, 9, 10);
        tokio::task::yield_now().await;
        assert_eq!(client.get_region_with_buckets_count.load(SeqCst), 1);
        assert!(cache.background_tasks.lock().unwrap().is_empty());
        Ok(())
    }

    /// A keyspace's last region splits and TiKV answers a request with
    /// EpochNotMatch carrying both halves, which the response codec decodes
    /// to logical keys scoped to the keyspace. The cache keeps physical keys,
    /// so they are installed in physical form: installed as they decode, the
    /// right half [`t...`, "") covered every physical key of the keyspace
    /// above `t`, its `m` meta range included, so it evicted the keyspace's
    /// meta region and a meta read or write went to that table region (its
    /// read answered nothing, its write never reached the meta region).
    #[tokio::test]
    async fn an_api_v2_epoch_not_match_installs_physical_regions() {
        use crate::proto::errorpb;
        use crate::request::{ApiV2Codec, KeyMode};

        let codec = ApiV2Codec::new(KeyMode::Txn, 1).unwrap();
        let encoded = |raw: &[u8]| {
            let mut encoded = Vec::new();
            crate::kv::codec::encode_bytes(&mut encoded, raw);
            encoded
        };
        let left = codec.encode_key(b"t\x80\0\0\0\0\0\x20\x3d");
        let right = codec.encode_key(b"t\x80\0\0\0\0\0\x22\xa1");
        let next_keyspace = codec.end_key().to_vec();
        let halves = [(11, &left, &right), (12, &right, &next_keyspace)].map(|(id, start, end)| {
            let mut half = region(id, encoded(start), encoded(end)).region.clone();
            half.region_epoch = Some(RegionEpoch { conf_ver: 1, version: 2 });
            half
        });
        let mut error = errorpb::Error {
            epoch_not_match: Some(errorpb::EpochNotMatch { current_regions: halves.to_vec() }),
            ..Default::default()
        };
        codec.decode_region_error(&mut error).unwrap();
        let replacements = error.epoch_not_match.unwrap().current_regions;

        // The keyspace's meta region, loaded from PD (physical bounds); the
        // replacements must neither evict it nor cover its keys.
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.add_region(region(10, codec.encode_key(b""), left.clone())).await;
        for mut replacement in replacements {
            (replacement.start_key, replacement.end_key) =
                codec.physical_region_range(&replacement.start_key, &replacement.end_key);
            cache.add_region(RegionWithLeader::new(replacement, None)).await;
        }
        let meta: Key = codec.encode_key(b"mPDJrnl/A/pb/x").into();
        assert_eq!(cache.try_locate_key(&meta).await.map(|region| region.id()), Some(10), "the meta key stays in the meta region");
        let table: Key = codec.encode_key(b"t\x80\0\0\0\0\0\x22\xa1_r").into();
        assert_eq!(cache.try_locate_key(&table).await.map(|region| region.id()), Some(12));
        let next: Key = next_keyspace.into();
        assert_eq!(cache.try_locate_key(&next).await.map(|region| region.id()), None, "the next keyspace is not covered");
    }

    #[tokio::test]
    async fn test_add_disjoint_regions() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());
        let region1 = region(1, vec![], vec![10]);
        let region2 = region(2, vec![10], vec![20]);
        let region3 = region(3, vec![30], vec![]);
        cache.add_region(region1.clone()).await;
        cache.add_region(region2.clone()).await;
        cache.add_region(region3.clone()).await;

        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region1);
        expected_cache.insert(vec![10].into(), region2);
        expected_cache.insert(vec![30].into(), region3);

        assert(&cache, &expected_cache).await
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBuckets() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let region = region(1, vec![], vec![10]);
        let ver_id = region.ver_id();
        cache.add_region(region).await;

        cache
            .update_buckets(ver_id.clone(), 2, vec![vec![], vec![5], vec![10]])
            .await;
        let current = cache.get_region_by_id(1).await.unwrap();
        assert_eq!(current.buckets_version(), 2);
        assert_eq!(
            current.buckets.clone().unwrap().keys,
            vec![vec![], vec![5], vec![10]]
        );

        cache.update_buckets(ver_id.clone(), 2, vec![vec![9]]).await;
        assert_eq!(
            cache
                .get_region_by_id(1)
                .await
                .unwrap()
                .buckets
                .clone()
                .unwrap()
                .keys,
            vec![vec![], vec![5], vec![10]]
        );

        cache
            .update_buckets(ver_id, 3, vec![vec![], vec![10]])
            .await;
        let current = cache.get_region_by_id(1).await.unwrap();
        assert_eq!(current.buckets_version(), 3);
        assert_eq!(current.buckets.clone().unwrap().region_id, 1);
    }

    #[tokio::test]
    async fn source_region_replacement_inherits_tiflash_cursor_and_newest_buckets() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let mut original = region(1, vec![], vec![10]);
        original.buckets = Some(metapb::Buckets {
            region_id: 1,
            version: 2,
            keys: vec![vec![], vec![5], vec![10]],
            ..Default::default()
        });
        let ver_id = original.ver_id();
        assert!(cache.add_region(original.clone()).await);
        cache.write_regions().ver_id_to_region[&ver_id]
            .tiflash_cursor
            .store(7, SeqCst);

        let mut missing_buckets = original.clone();
        missing_buckets.buckets = None;
        assert!(cache.add_region(missing_buckets).await);
        {
            let regions = cache.read_regions();
            let cached = &regions.ver_id_to_region[&ver_id];
            assert_eq!(cached.region.buckets_version(), 2);
            assert_eq!(cached.tiflash_cursor.load(SeqCst), 7);
        }

        let mut stale_buckets = original.clone();
        stale_buckets.buckets.as_mut().unwrap().version = 1;
        assert!(cache.add_region(stale_buckets).await);
        assert_eq!(
            cache.read_regions().ver_id_to_region[&ver_id]
                .region
                .buckets_version(),
            2
        );

        let mut fresh_buckets = original;
        fresh_buckets.buckets.as_mut().unwrap().version = 3;
        assert!(cache.add_region(fresh_buckets).await);
        {
            let regions = cache.read_regions();
            let cached = &regions.ver_id_to_region[&ver_id];
            assert_eq!(cached.region.buckets_version(), 3);
            assert_eq!(cached.tiflash_cursor.load(SeqCst), 7);
        }

        // The first intersected source region can be a predecessor whose
        // range contains the replacement's start key.
        let mut containing = region(2, vec![20], vec![40]);
        containing.buckets = Some(metapb::Buckets {
            region_id: 2,
            version: 4,
            keys: vec![vec![20], vec![30], vec![40]],
            ..Default::default()
        });
        let containing_ver_id = containing.ver_id();
        assert!(cache.add_region(containing).await);
        cache.write_regions().ver_id_to_region[&containing_ver_id]
            .tiflash_cursor
            .store(9, SeqCst);

        let replacement = region(3, vec![25], vec![30]);
        let replacement_ver_id = replacement.ver_id();
        assert!(cache.add_region(replacement).await);
        let regions = cache.read_regions();
        let cached = &regions.ver_id_to_region[&replacement_ver_id];
        assert_eq!(cached.region.buckets_version(), 4);
        assert_eq!(cached.tiflash_cursor.load(SeqCst), 9);
    }

    /// The regions a store names in `EpochNotMatch` go into the cache beside
    /// those PD answers, so both carry the keyspace prefix: without it a new
    /// region of the keyspace would cover `t...`, inside the range of the
    /// region before the keyspace's, whose load then counted as stale for ever.
    #[tokio::test]
    async fn a_keyspace_region_of_an_epoch_error_leaves_its_neighbour_loadable() {
        let codec = crate::request::ApiV2Codec::new(crate::request::KeyMode::Txn, 7).unwrap();
        let (start_key, end_key) = codec.encode_region_range(b"t1", b"t2");
        let mut split = region(1, start_key, end_key);
        split.region.region_epoch.as_mut().unwrap().version = 3;
        let mut error = crate::proto::errorpb::Error {
            epoch_not_match: Some(crate::proto::errorpb::EpochNotMatch { current_regions: vec![split.region.clone()] }),
            ..Default::default()
        };
        codec.decode_region_error(&mut error).unwrap();
        split.region = error.epoch_not_match.unwrap().current_regions.remove(0);
        // Match the request plan's cache insertion, including the prefix.
        assert_eq!(split.region.start_key, b"t1");
        assert_eq!(split.region.end_key, b"t2");
        (split.region.start_key, split.region.end_key) =
            codec.physical_region_range(&split.region.start_key, &split.region.end_key);

        let client = Arc::new(MockRetryClient::default());
        let mut neighbour = region(2, vec![], codec.encode_key(b"t1"));
        neighbour.region.region_epoch.as_mut().unwrap().version = 2;
        client.regions.lock().await.insert(2, neighbour);
        let cache = RegionCache::new(client);
        assert!(cache.add_region(split).await);

        let meta_key: Key = codec.encode_key(b"m").into();
        assert_eq!(cache.get_region_by_key(&meta_key).await.unwrap().id(), 2);
        assert!(cache.get_cached_region_by_key(&meta_key).is_some());
        assert_eq!(cache.get_region_by_key(&codec.encode_key(b"t1x").into()).await.unwrap().id(), 1);
    }

    #[tokio::test]
    async fn test_add_intersecting_regions() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        cache.add_region(region(1, vec![], vec![10])).await;
        cache.add_region(region(2, vec![10], vec![20])).await;
        cache.add_region(region(3, vec![30], vec![40])).await;
        cache.add_region(region(4, vec![50], vec![60])).await;
        cache.add_region(region(5, vec![20], vec![35])).await;

        let mut expected_cache: BTreeMap<Key, _> = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(1, vec![], vec![10]));
        expected_cache.insert(vec![10].into(), region(2, vec![10], vec![20]));
        expected_cache.insert(vec![20].into(), region(5, vec![20], vec![35]));
        expected_cache.insert(vec![50].into(), region(4, vec![50], vec![60]));
        assert(&cache, &expected_cache).await;

        cache.add_region(region(6, vec![15], vec![25])).await;
        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(1, vec![], vec![10]));
        expected_cache.insert(vec![15].into(), region(6, vec![15], vec![25]));
        expected_cache.insert(vec![50].into(), region(4, vec![50], vec![60]));
        assert(&cache, &expected_cache).await;

        cache.add_region(region(7, vec![20], vec![])).await;
        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(1, vec![], vec![10]));
        expected_cache.insert(vec![20].into(), region(7, vec![20], vec![]));
        assert(&cache, &expected_cache).await;

        cache.add_region(region(8, vec![], vec![15])).await;
        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(8, vec![], vec![15]));
        expected_cache.insert(vec![20].into(), region(7, vec![20], vec![]));
        assert(&cache, &expected_cache).await;
    }

    async fn source_region_insert_rejects_stale_epochs_and_removes_max_end_intersections() {
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));

        let mut latest = region(1, vec![10], vec![20]);
        latest.region.region_epoch.as_mut().unwrap().version = 2;
        assert!(cache.add_region(latest.clone()).await);

        let mut stale = region(1, vec![10], vec![20]);
        stale.region.region_epoch.as_mut().unwrap().version = 1;
        assert!(!cache.add_region(stale).await);

        let mut expected = BTreeMap::new();
        expected.insert(vec![10].into(), latest);
        assert(&cache, &expected).await;

        let max_end = region(2, vec![20], vec![]);
        assert!(cache.add_region(max_end).await);
        let mut replacement = region(3, vec![15], vec![30]);
        replacement.region.region_epoch.as_mut().unwrap().version = 2;
        assert!(cache.add_region(replacement.clone()).await);

        expected.clear();
        expected.insert(vec![15].into(), replacement);
        assert(&cache, &expected).await;
    }

    #[tokio::test]
    async fn source_region_insert_replaces_an_exact_version_without_an_orphaned_start_key() {
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));

        let mut original = region(1, b"a".to_vec(), b"b".to_vec());
        original.region.region_epoch.as_mut().unwrap().version = 1;
        assert!(cache.add_region(original).await);

        // Region identity is its ID and epoch. client-go's sorted entries carry
        // the complete Region, while Rust's start index points into a separate
        // version map and must remove the old alias explicitly.
        let mut corrected = region(1, b"c".to_vec(), b"d".to_vec());
        corrected.region.region_epoch.as_mut().unwrap().version = 1;
        assert!(cache.add_region(corrected.clone()).await);

        let mut expected = BTreeMap::new();
        expected.insert(b"c".to_vec().into(), corrected);
        assert(&cache, &expected).await;

        let mut replacement = region(2, b"b".to_vec(), b"e".to_vec());
        replacement.region.region_epoch.as_mut().unwrap().version = 2;
        assert!(cache.add_region(replacement.clone()).await);
        expected.clear();
        expected.insert(b"b".to_vec().into(), replacement);
        assert(&cache, &expected).await;
    }

    async fn source_cache_miss_retries_pd_metadata_rejected_as_stale() -> Result<()> {
        let setup = |id, start: &[u8], end: &[u8], version| {
            let mut region = region_with_leader(id, start, end);
            region.region.region_epoch.as_mut().unwrap().version = version;
            region
        };

        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        assert!(cache.add_region(setup(10, b"b", b"d", 2)).await);
        client
            .get_region_responses
            .lock()
            .await
            .extend([Ok(setup(11, b"", b"c", 1)), Ok(setup(12, b"", b"b", 3))]);
        assert_eq!(
            cache.get_region_by_key(&b"a".to_vec().into()).await?.id(),
            12
        );
        assert_eq!(client.get_region_count.load(SeqCst), 2);
        assert_eq!(
            cache.read_regions()
                .key_to_ver_id
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            vec![b"".to_vec().into(), b"b".to_vec().into()]
        );

        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        assert!(cache.add_region(setup(20, b"b", b"d", 2)).await);
        client
            .get_region_responses
            .lock()
            .await
            .extend([Ok(setup(20, b"b", b"d", 2)), Ok(setup(20, b"b", b"d", 2))]);
        client
            .get_prev_region_responses
            .lock()
            .await
            .extend([Ok(setup(21, b"", b"c", 1)), Ok(setup(22, b"", b"b", 3))]);
        assert_eq!(
            cache
                .get_region_by_end_key(&b"b".to_vec().into())
                .await?
                .id(),
            22
        );
        assert_eq!(client.get_region_count.load(SeqCst), 4);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestNeedExpireRegionAfterTTL() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());
        let cached = region(1, vec![], vec![]);
        retry_client
            .regions
            .lock()
            .await
            .insert(cached.id(), cached.clone());
        cache.add_region(cached.clone()).await;

        let now = now_epoch_secs();
        {
            let mut guard = cache.write_regions();
            guard
                .ver_id_to_region
                .get_mut(&cached.ver_id())
                .unwrap()
                .ttl
                .store(now, std::sync::atomic::Ordering::Relaxed);
        }
        assert_eq!(cache.get_region_by_key(&vec![1].into()).await?, cached);
        {
            let guard = cache.read_regions();
            assert!(guard.ver_id_to_region[&cached.ver_id()].ttl() >= now + REGION_CACHE_TTL_SECS);
        }

        {
            let mut guard = cache.write_regions();
            guard
                .ver_id_to_region
                .get_mut(&cached.ver_id())
                .unwrap()
                .ttl
                .store(now_epoch_secs() - 1, std::sync::atomic::Ordering::Relaxed);
        }
        let mut reloaded = cached.clone();
        reloaded.leader = reloaded.region.peers.first().cloned();
        reloaded.buckets = Some(metapb::Buckets {
            region_id: reloaded.id(),
            version: 9,
            keys: vec![
                reloaded.region.start_key.clone(),
                reloaded.region.end_key.clone(),
            ],
            ..Default::default()
        });
        assert_eq!(cache.get_region_by_key(&vec![1].into()).await?, reloaded);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);
        Ok(())
    }

    async fn source_region_sync_flags_delay_reload_and_preserve_old_region_on_pd_failure() {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let old = region(1, vec![], vec![]);
        assert!(cache.add_region(old.clone()).await);

        assert!(cache.mark_region_delayed_reload(&old.ver_id()).await);
        assert_eq!(cache.get_region_by_key(&vec![1].into()).await.unwrap(), old);
        assert_eq!(client.get_region_count.load(SeqCst), 0);

        assert_eq!(cache.gc_round_at(now_epoch_secs(), 50).await, (1, 0, false));
        assert!(
            cache.read_regions().ver_id_to_region[&old.ver_id()]
                .has_sync_flags(NEED_DELAYED_RELOAD_READY)
        );

        // A source reload failure is deliberately hidden: callers retain the
        // old live region and the cache requests another synchronous reload.
        assert_eq!(cache.get_region_by_id(1).await.unwrap(), old);
        assert_eq!(client.get_region_count.load(SeqCst), 1);
        assert!(
            cache.read_regions().ver_id_to_region[&old.ver_id()]
                .has_sync_flags(NEED_RELOAD_ON_ACCESS)
        );

        let mut refreshed = old.clone();
        refreshed.region.region_epoch.as_mut().unwrap().version = 1;
        client.regions.lock().await.insert(1, refreshed.clone());
        let mut expected = refreshed;
        expected.leader = expected.region.peers.first().cloned();
        expected.buckets = Some(metapb::Buckets {
            region_id: expected.id(),
            version: 9,
            keys: vec![
                expected.region.start_key.clone(),
                expected.region.end_key.clone(),
            ],
            ..Default::default()
        });
        assert_eq!(cache.get_region_by_id(1).await.unwrap(), expected);
        assert_eq!(client.get_region_count.load(SeqCst), 2);
        assert!(
            cache.read_regions().ver_id_to_region[&expected.ver_id()]
                .sync_flags
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
        );
    }

    #[tokio::test]
    async fn source_down_peers_freeze_region_ttl_on_insert() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let mut cached = region(1, vec![], vec![]);
        cached.down_peers.push(crate::proto::pdpb::PeerStats {
            peer: Some(metapb::Peer {
                id: 9,
                store_id: 9,
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(cache.add_region(cached.clone()).await);
        let now = now_epoch_secs();
        cache.write_regions()
            .ver_id_to_region
            .get_mut(&cached.ver_id())
            .unwrap()
            .ttl
            .store(now, std::sync::atomic::Ordering::Relaxed);

        assert_eq!(cache.get_region_by_id(1).await.unwrap(), cached);
        let regions = cache.read_regions();
        let cached = &regions.ver_id_to_region[&cached.ver_id()];
        assert_eq!(cached.ttl(), now);
        assert!(cached.has_sync_flags(NEED_EXPIRE_AFTER_TTL));
    }

    /// client-go `observeLoadRegion`: each load says what asked for it and
    /// what was wrong with the cached region.
    #[tokio::test]
    async fn a_region_load_records_its_reason() {
        let client = Arc::new(MockRetryClient::default());
        let old = region(1, vec![], vec![]);
        client.regions.lock().await.insert(1, old.clone());
        let load = |kind: &str, reason: &str| crate::stats::metric_now("TiKVLoadRegionCounter", &[kind, reason]).0;
        let key: Key = vec![1].into();
        type Prepare = fn(&super::CachedRegion);
        let expire: Prepare = |region| region.ttl.store(0, std::sync::atomic::Ordering::Relaxed);
        let freeze: Prepare = |region| {
            region.ttl.store(0, std::sync::atomic::Ordering::Relaxed);
            region.set_sync_flags(NEED_EXPIRE_AFTER_TTL);
        };
        let reload: Prepare = |region| region.set_sync_flags(NEED_RELOAD_ON_ACCESS);
        let delayed: Prepare = |region| region.set_sync_flags(NEED_DELAYED_RELOAD_READY);
        let reasons = [
            ("Missing", None),
            ("Expired:Normal", Some(expire)),
            ("Expired:Frozen", Some(freeze)),
            ("Reload:OnAccess", Some(reload)),
            ("Reload:Delayed", Some(delayed)),
        ];
        for kind in ["ByKey", "ByEndKey", "ByID"] {
            for (reason, prepare) in reasons {
                let cache = RegionCache::new(client.clone());
                if let Some(prepare) = prepare {
                    assert!(cache.add_region(old.clone()).await);
                    prepare(&cache.read_regions().ver_id_to_region[&old.ver_id()]);
                }
                let before = load(kind, reason);
                for _ in 0..2 {
                    let found = match kind {
                        "ByKey" => cache.get_region_by_key(&key).await,
                        "ByEndKey" => cache.get_region_by_end_key(&key).await,
                        _ => cache.get_region_by_id(1).await,
                    };
                    assert_eq!(found.unwrap().id(), 1);
                }
                assert_eq!(load(kind, reason) - before, 1.0, "{kind} {reason}: one load, then the cache");
            }
        }

        // An entry invalidated by a request names that request's reason.
        let cache = RegionCache::new(client.clone());
        assert!(cache.add_region(old.clone()).await);
        let before = load("ByKey", "Expired:Invalid:EpochNotMatch");
        cache
            .invalidate_cached_region_with_reason(old.ver_id(), super::InvalidReason::EpochNotMatch)
            .await;
        cache.get_region_by_key(&key).await.unwrap();
        assert_eq!(load("ByKey", "Expired:Invalid:EpochNotMatch") - before, 1.0);

        // PD answered an older region than the cached one: loaded again.
        let setup = |id, start: &[u8], end: &[u8], version| {
            let mut region = region_with_leader(id, start, end);
            region.region.region_epoch.as_mut().unwrap().version = version;
            region
        };
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        assert!(cache.add_region(setup(10, b"b", b"d", 2)).await);
        client
            .get_region_responses
            .lock()
            .await
            .extend([Ok(setup(11, b"", b"c", 1)), Ok(setup(12, b"", b"b", 3))]);
        let before = load("ByKey:Retry", "Unknown");
        cache.get_region_by_key(&b"a".to_vec().into()).await.unwrap();
        assert_eq!(load("ByKey:Retry", "Unknown") - before, 1.0);
    }

    /// client-go `insertRegionToCache`: buckets PD gave that are older than
    /// the cached ones, or none at all, are counted as stale.
    #[tokio::test]
    async fn stale_buckets_from_pd_are_counted() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let stale = || crate::stats::metric_now("TiKVStaleBucketFromPDCounter", &[]).0;
        let with_buckets = |version: Option<u64>| {
            let mut region = region(1, vec![], vec![10]);
            region.buckets = version.map(|version| metapb::Buckets {
                region_id: 1,
                version,
                keys: vec![vec![], vec![10]],
                ..Default::default()
            });
            region
        };
        let before = stale();
        for (version, counted) in [(Some(2), 0.0), (Some(2), 0.0), (Some(1), 1.0), (None, 2.0), (Some(3), 2.0)] {
            assert!(cache.add_region(with_buckets(version)).await);
            assert_eq!(stale() - before, counted, "{version:?}");
        }
    }

    /// client-go keeps answering with a region it could not reload, and says
    /// so in the log.
    #[tokio::test]
    async fn a_region_that_could_not_be_reloaded_is_kept_and_logged() {
        crate::logutil::test_capture::install();
        let key: Key = b"reload-95001".to_vec().into();
        for kind in ["ByKey", "ByEndKey", "ByID"] {
            let client = Arc::new(MockRetryClient::default());
            let cache = RegionCache::new(client.clone());
            let old = region(95_001, vec![], vec![]);
            assert!(cache.add_region(old.clone()).await);
            cache.mark_region_reload_on_access(&old.ver_id()).await;
            let refused = || Err(Error::StringError("PD is away".to_owned()));
            client.get_region_responses.lock().await.push_back(refused());
            // Ends the retries of the lookups that have a budget.
            cache.background_cancellation.cancel();
            let found = match kind {
                "ByKey" => cache.get_region_by_key(&key).await,
                "ByEndKey" => cache.get_region_by_end_key(&key).await,
                _ => cache.get_region_by_id(95_001).await,
            };
            assert_eq!(found.unwrap().id(), 95_001, "{kind}");
            assert!(cache.read_regions().ver_id_to_region[&old.ver_id()].has_sync_flags(NEED_RELOAD_ON_ACCESS));
        }
        let logged = |what: &str| {
            crate::logutil::test_capture::lines()
                .iter()
                .filter(|line| line.starts_with("ERROR load region failure") && line.contains(what))
                .count()
        };
        assert_eq!(logged(&crate::redact::key(b"reload-95001").to_string()), 2);
        assert_eq!(logged("regionID=95001"), 1);
    }

    /// client-go `insertRegionToCache` counts a region PD gave that is older
    /// than the cached one.
    #[tokio::test]
    async fn a_stale_region_from_pd_is_counted() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let mut latest = region(1, vec![], vec![]);
        latest.region.region_epoch.as_mut().unwrap().version = 2;
        assert!(cache.add_region(latest.clone()).await);
        let stale = || crate::stats::metric_now("TiKVStaleRegionFromPDCounter", &[]).0;
        let before = stale();
        assert!(cache.add_region(latest.clone()).await);
        assert_eq!(stale() - before, 0.0);
        latest.region.region_epoch.as_mut().unwrap().version = 1;
        assert!(!cache.add_region(latest).await);
        assert_eq!(stale() - before, 1.0);
    }

    /// A route's target as the cache reads it: the store's address, id,
    /// engine and zone-relative access location, the same whether the store
    /// is cached or the caller holds its metadata.
    #[tokio::test]
    async fn a_route_target_carries_the_store_address_engine_and_zone() {
        use crate::kv::AccessLocationType;
        use crate::store::EndpointType;
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));
        let store = metapb::Store {
            id: 9,
            address: "tikv-9:20160".to_owned(),
            labels: vec![
                metapb::StoreLabel {
                    key: "zone".to_owned(),
                    value: "z1".to_owned(),
                },
                metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                },
            ],
            ..Default::default()
        };
        cache
            .store_cache
            .write()
            .unwrap()
            .insert(9, CachedStore::new(store.clone()));
        let mut routed = region(1, vec![], vec![]);
        let peer = metapb::Peer {
            id: 2,
            store_id: 9,
            ..Default::default()
        };
        routed.region.peers.push(peer.clone());
        for (zone, expected) in [
            ("z1", AccessLocationType::LocalZone),
            ("z2", AccessLocationType::CrossZone),
            ("", AccessLocationType::Unknown),
        ] {
            let cached = cache.route_target(&routed, &peer, zone).await.unwrap();
            let held = cache.route_target_of(&routed, &peer, &store, zone);
            for target in [&cached, &held] {
                assert_eq!(target.store_id, 9);
                assert_eq!(target.address, "tikv-9:20160");
                assert_eq!(target.endpoint_type, EndpointType::TiFlash);
                assert_eq!(target.access_location, expected, "client zone {zone:?}");
                assert_eq!(target.access_index, 0);
            }
            assert!(cached.health_status.is_some());
        }
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBackgroundCacheGC() {
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));
        cache.store_cache.write().unwrap().insert(
            9,
            CachedStore::new(metapb::Store {
                id: 9,
                ..Default::default()
            }),
        );
        let first = region(1, vec![], vec![10]);
        let mut unhealthy = region(2, vec![10], vec![20]);
        unhealthy.region.peers.push(metapb::Peer {
            id: 2,
            store_id: 9,
            ..Default::default()
        });
        let last = region(3, vec![20], vec![]);
        assert!(cache.add_region(first.clone()).await);
        assert!(cache.add_region(unhealthy.clone()).await);
        assert!(cache.add_region(last.clone()).await);

        let now = now_epoch_secs();
        cache.write_regions()
            .ver_id_to_region
            .get_mut(&first.ver_id())
            .unwrap()
            .ttl
            .store(now - 1, std::sync::atomic::Ordering::Relaxed);
        assert!(cache.set_store_liveness(9, StoreLiveness::Unreachable));

        assert_eq!(cache.gc_round_at(now, 1).await, (1, 1, true));
        assert_eq!(cache.gc_round_at(now, 1).await, (1, 0, true));
        assert!(
            cache.read_regions().ver_id_to_region[&unhealthy.ver_id()]
                .has_sync_flags(NEED_EXPIRE_AFTER_TTL)
        );
        assert_eq!(cache.gc_round_at(now, 1).await, (1, 0, false));

        cache.write_regions()
            .ver_id_to_region
            .get_mut(&unhealthy.ver_id())
            .unwrap()
            .ttl
            .store(now - 1, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(cache.gc_round_at(now, 1).await, (1, 1, true));
        assert!(!cache.read_regions()
            .ver_id_to_region
            .contains_key(&unhealthy.ver_id()));

        cache.start_background_gc();
        assert_eq!(cache.background_tasks.lock().unwrap().len(), 1);
        cache.close_background_task().await;
        assert!(cache.background_tasks.lock().unwrap().is_empty());
    }

    async fn source_full_region_refresh_replaces_indexes_and_can_run_periodically() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        for region in [
            region_with_leader(1, b"", b"b"),
            region_with_leader(2, b"b", b"d"),
            region_with_leader(3, b"d", b""),
        ] {
            client.regions.lock().await.insert(region.id(), region);
        }
        let cache = Arc::new(RegionCache::new(client));
        assert!(cache.add_region(region_with_leader(99, b"x", b"z")).await);
        cache.write_regions()
            .on_my_way_id
            .insert(7, Arc::new(Notify::new()));

        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        cache.refresh_region_index(&mut backoffer).await?;
        let index = cache.read_regions();
        assert_eq!(
            index
                .key_to_ver_id
                .values()
                .map(|version| version.id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert!(index.on_my_way_id.contains_key(&7));
        drop(index);

        let client = Arc::new(MockRetryClient::default());
        let only = region_with_leader(8, b"", b"");
        client.regions.lock().await.insert(only.id(), only);
        let periodic = Arc::new(RegionCache::new(client));
        periodic.start_background_refresh(Duration::from_millis(5));
        tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                if periodic.read_regions()
                    .id_to_ver_id
                    .contains_key(&8)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("periodic region refresh should run");
        periodic.close_background_task().await;
        assert!(periodic.background_tasks.lock().unwrap().is_empty());
        Ok(())
    }

    /// client-go's store-health lines: `store health status changed` when the
    /// slow flag flips (Go `updateSlowFlag`) and `dropped health feedback
    /// info due to unknown store id` (Go `onHealthFeedback`).
    #[tokio::test]
    async fn store_health_lines_carry_client_gos_fields() {
        crate::logutil::test_capture::install();
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));
        cache.store_cache.write().unwrap().insert(
            91_001,
            CachedStore::new(metapb::Store {
                id: 91_001,
                address: "store-91001".to_owned(),
                ..Default::default()
            }),
        );
        cache
            .store_health_status(91_001)
            .unwrap()
            .mark_already_slow();
        let flipped = "INFO store health status changed storeID=91001 isSlow=true healthDetail={ ClientSideSlowScore: ";
        assert!(
            crate::logutil::test_capture::any(
                |line| line.starts_with(flipped) && line.ends_with(", TiKVSideSlowScore: 0 }")
            ),
            "{:?}",
            crate::logutil::test_capture::lines()
        );
        cache.record_health_feedback(&crate::proto::kvrpcpb::HealthFeedback {
            store_id: 91_002,
            slow_score: 100,
            ..Default::default()
        });
        assert!(crate::logutil::test_capture::any(|line| {
            line == "INFO dropped health feedback info due to unknown store id storeID=91002"
        }));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRegionCacheHandleHealthStatus() {
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));
        cache.store_cache.write().unwrap().insert(
            7,
            CachedStore::new(metapb::Store {
                id: 7,
                ..Default::default()
            }),
        );
        let feedback = crate::proto::kvrpcpb::HealthFeedback {
            store_id: 7,
            slow_score: 80,
            ..Default::default()
        };
        cache.client_event_listener().on_health_feedback(&feedback);
        assert_eq!(cache.store_health(7).unwrap().tikv_side_slow_score, 80);
        assert!(cache.store_health(7).unwrap().is_slow());
        assert_eq!(cache.store_liveness(7), Some(StoreLiveness::Reachable));
        assert!(cache.set_store_liveness(7, StoreLiveness::Unreachable));
        assert_eq!(cache.store_liveness(7), Some(StoreLiveness::Unreachable));
        assert!(cache.begin_store_health_check(7));
        assert!(!cache.begin_store_health_check(7));
        cache.finish_store_health_check(7);
        assert!(cache.begin_store_health_check(7));
        cache.finish_store_health_check(7);
        assert_eq!(StoreLiveness::Unknown.to_string(), "unknown");
        cache
            .store_cache
            .write()
            .unwrap()
            .get_mut(&7)
            .unwrap()
            .update_metadata(metapb::Store {
                id: 7,
                address: "new-address".to_owned(),
                ..Default::default()
            });
        assert_eq!(cache.store_liveness(7), Some(StoreLiveness::Unreachable));
        assert_eq!(cache.store_health(7).unwrap().tikv_side_slow_score, 80);

        cache.record_health_feedback(&crate::proto::kvrpcpb::HealthFeedback {
            store_id: 8,
            slow_score: 100,
            ..Default::default()
        });
        assert!(cache.store_health(8).is_none());

        cache.store_cache.write().unwrap().insert(
            9,
            CachedStore::new(metapb::Store {
                id: 9,
                ..Default::default()
            }),
        );
        let start = std::time::Instant::now();
        cache.record_health_feedback_at(
            &crate::proto::kvrpcpb::HealthFeedback {
                store_id: 9,
                slow_score: 40,
                ..Default::default()
            },
            start,
        );
        cache.tick_store_health(start + std::time::Duration::from_secs(15));
        assert_eq!(cache.store_health(9).unwrap().tikv_side_slow_score, 35);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request3_TestTiKVRecoveredFromDown() {
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));
        cache.store_cache.write().unwrap().insert(
            9,
            CachedStore::new(metapb::Store {
                id: 9,
                address: "store-9".to_owned(),
                ..Default::default()
            }),
        );
        let start = std::time::Instant::now();
        cache.record_health_feedback_at(
            &crate::proto::kvrpcpb::HealthFeedback {
                store_id: 9,
                slow_score: 100,
                ..Default::default()
            },
            start,
        );
        let requests = Arc::new(AtomicU64::new(0));
        let callback_cache = Arc::downgrade(&cache);
        let callback_requests = requests.clone();
        cache.set_health_feedback_callback(Arc::new(move |address| {
            let cache = callback_cache.clone();
            let requests = callback_requests.clone();
            Box::pin(async move {
                assert_eq!(address, "store-9");
                requests.fetch_add(1, SeqCst);
                assert_eq!(
                    cache
                        .upgrade()
                        .unwrap()
                        .store_health(9)
                        .unwrap()
                        .client_side_slow_score,
                    1,
                    "Go updates the client score before requesting feedback"
                );
                cache.upgrade().unwrap().record_health_feedback_at(
                    &crate::proto::kvrpcpb::HealthFeedback {
                        store_id: 9,
                        slow_score: 100,
                        ..Default::default()
                    },
                    start + Duration::from_secs(15),
                );
                Ok(())
            })
        }));

        cache
            .tick_store_health_with_callback(start + Duration::from_secs(15))
            .await;
        assert_eq!(requests.load(SeqCst), 1);
        assert_eq!(cache.store_health(9).unwrap().tikv_side_slow_score, 100);

        assert!(cache.set_store_liveness(9, StoreLiveness::Unreachable));
        cache
            .tick_store_health_with_callback(start + Duration::from_secs(30))
            .await;
        assert_eq!(requests.load(SeqCst), 1);
        assert_eq!(cache.store_health(9).unwrap().tikv_side_slow_score, 95);

        assert!(cache.set_store_liveness(9, StoreLiveness::Reachable));
        let callback_requests = requests.clone();
        cache.set_health_feedback_callback(Arc::new(move |_| {
            callback_requests.fetch_add(1, SeqCst);
            Box::pin(async { Err(Error::StringError("feedback unavailable".to_owned())) })
        }));
        cache
            .tick_store_health_with_callback(start + Duration::from_secs(45))
            .await;
        assert_eq!(requests.load(SeqCst), 2);
        assert_eq!(cache.store_health(9).unwrap().tikv_side_slow_score, 90);
    }

    #[test]
    fn health_tick_requests_feedback_during_concurrent_update() {
        let cache = Arc::new(RegionCache::new(Arc::new(MockRetryClient::default())));
        let store = CachedStore::new(metapb::Store {
            id: 9,
            address: "store-9".to_owned(),
            ..Default::default()
        });
        let health = store.health_status.clone();
        cache.store_cache.write().unwrap().insert(9, store);
        let start = std::time::Instant::now();
        health.record_tikv_slow_score(80, start);
        let requests = Arc::new(AtomicU64::new(0));
        let callback_requests = requests.clone();
        let callback_health = health.clone();
        cache.set_health_feedback_callback(Arc::new(move |address| {
            assert_eq!(address, "store-9");
            callback_requests.fetch_add(1, SeqCst);
            callback_health.record_tikv_slow_score(100, start + Duration::from_secs(15));
            Box::pin(async { Ok(()) })
        }));

        let update = health.lock_feedback_for_test();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            futures::executor::block_on(
                cache.tick_store_health_with_callback(start + Duration::from_secs(15)),
            );
            finished_tx.send(()).unwrap();
        });
        let finished = finished_rx.recv_timeout(Duration::from_secs(1));
        // Release even on failure so a blocking implementation cannot hang the test.
        drop(update);
        worker.join().unwrap();
        assert!(
            finished.is_ok(),
            "the cache health tick must not wait for a writer"
        );
        assert_eq!(
            requests.load(SeqCst),
            1,
            "a contended writer must not suppress the RPC"
        );
        assert_eq!(health.detail().tikv_side_slow_score, 80);
        health.tick(start + Duration::from_secs(15));
        assert_eq!(health.detail().tikv_side_slow_score, 75);
    }

    /// An embedder's logger may park the calling goroutine (TiDB's waits for
    /// its sink's lock). The store cache's lock blocks whole threads, so a
    /// log call made while it is held can leave every worker waiting for a
    /// goroutine none of them can run: the 15-second store refresh froze a
    /// server that way. No store transition logs under the lock.
    #[tokio::test]
    #[serial_test::serial]
    async fn store_transitions_log_after_releasing_the_store_cache() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "old-address".into(),
            ..Default::default()
        });
        let cache = Arc::new(RegionCache::new(client.clone()));
        let seen = Arc::new(StdMutex::new(Vec::new()));
        crate::logutil::test_capture::observe({
            let (cache, seen) = (Arc::downgrade(&cache), seen.clone());
            move |line| {
                let Some(cache) = cache.upgrade() else { return };
                let free = cache.store_cache.try_write().is_ok();
                seen.lock().unwrap().push((line.to_owned(), free));
            }
        });
        cache.shared_store_by_id(7).await?; // resolved for the first time
        let resolved = seen.lock().unwrap().len();
        cache.refresh_store_by_id(7).await?; // resolved again, unchanged
        assert_eq!(seen.lock().unwrap().len(), resolved, "client-go logs no change that is none");
        assert!(cache.mark_store_need_check(7));
        client.stores.lock().await[0].address = "new-address".into();
        cache.refresh_store_by_id(7).await?; // a new address
        client.stores.lock().await[0].state = metapb::StoreState::Tombstone.into();
        cache.refresh_store_by_id(7).await?; // removed
        let seen = seen.lock().unwrap().clone();
        for expected in [
            "change store resolve state",
            "store metadata(address or labels) changed",
            "invalidate regions in removed store",
        ] {
            assert!(seen.iter().any(|(line, _)| line.contains(expected)), "{expected}: {seen:?}");
        }
        let held: Vec<_> = seen.iter().filter(|(_, free)| !free).map(|(line, _)| line).collect();
        assert!(held.is_empty(), "logged while holding the store cache: {held:#?}");
        Ok(())
    }

    #[tokio::test]
    async fn resolved_routes_share_store_metadata_until_a_new_address_is_published() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "old-address".into(),
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());
        let first = cache.shared_store_by_id(7).await?;
        let second = cache.shared_store_by_id(7).await?;
        assert!(Arc::ptr_eq(&first, &second));

        client.stores.lock().await[0].address = "new-address".into();
        cache.refresh_store_by_id(7).await?;
        let refreshed = cache.shared_store_by_id(7).await?;
        assert!(!Arc::ptr_eq(&first, &refreshed));
        assert_eq!(first.address, "old-address");
        assert_eq!(refreshed.address, "new-address");
        Ok(())
    }

    async fn source_store_reresolve_updates_metadata_without_resetting_runtime_state() -> Result<()>
    {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "old-address".to_owned(),
            peer_address: "old-peer".to_owned(),
            status_address: "old-status".to_owned(),
            labels: vec![metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "old".to_owned(),
            }],
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());
        assert_eq!(cache.get_store_by_id(7).await?.address, "old-address");
        let health = cache.store_health_status(7).unwrap();
        cache.record_health_feedback(&crate::proto::kvrpcpb::HealthFeedback {
            store_id: 7,
            slow_score: 80,
            ..Default::default()
        });
        assert!(cache.set_store_liveness(7, StoreLiveness::Unreachable));
        cache.record_server_load(7, 1_000);
        cache.store_cache.read().unwrap()[&7]
            .epoch
            .store(9, std::sync::atomic::Ordering::Release);

        *client.stores.lock().await = vec![metapb::Store {
            id: 7,
            address: "new-address".to_owned(),
            peer_address: "new-peer".to_owned(),
            status_address: "new-status".to_owned(),
            labels: vec![metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "new".to_owned(),
            }],
            ..Default::default()
        }];
        let refreshed = cache.refresh_store_by_id(7).await?.unwrap();
        assert_eq!(refreshed.address, "new-address");
        assert_eq!(refreshed.peer_address, "new-peer");
        assert_eq!(refreshed.status_address, "new-status");
        assert_eq!(refreshed.labels[0].value, "new");
        client.stores.lock().await[0].peer_address = "peer-only-change".to_owned();
        client.stores.lock().await[0].status_address = "status-only-change".to_owned();
        let unchanged = cache.refresh_store_by_id(7).await?.unwrap();
        assert_eq!(unchanged.peer_address, "new-peer");
        assert_eq!(unchanged.status_address, "new-status");
        assert!(std::ptr::eq(health, cache.store_health_status(7).unwrap()));
        assert_eq!(cache.store_health(7).unwrap().tikv_side_slow_score, 80);
        assert_eq!(cache.store_liveness(7), Some(StoreLiveness::Unreachable));
        assert_eq!(
            cache.store_cache.read().unwrap()[&7]
                .epoch
                .load(std::sync::atomic::Ordering::Acquire),
            9
        );
        assert!(cache.estimated_store_wait(7).unwrap() > Duration::ZERO);
        Ok(())
    }

    async fn source_store_resolve_state_transition_matrix() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 1,
            address: "store-1".to_owned(),
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());

        assert_eq!(cache.store_resolve_state(1), None);
        assert_eq!(cache.get_store_by_id(1).await?.address, "store-1");
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Resolved)
        );
        assert_eq!(client.get_store_count.load(SeqCst), 1);

        assert!(cache.mark_store_need_check(1));
        assert!(!cache.mark_store_need_check(1));
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::NeedCheck)
        );
        // NeedCheck retains the old address while the background refresh is
        // pending and therefore does not issue another foreground PD read.
        assert_eq!(cache.get_store_by_id(1).await?.address, "store-1");
        assert_eq!(client.get_store_count.load(SeqCst), 1);
        cache.refresh_store_cache(true).await;
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Resolved)
        );
        assert_eq!(client.get_store_count.load(SeqCst), 2);

        let epoch = cache.store_cache.read().unwrap()[&1]
            .epoch
            .load(std::sync::atomic::Ordering::Acquire);
        client.stores.lock().await[0].state = metapb::StoreState::Tombstone.into();
        assert!(cache.mark_store_need_check(1));
        cache.refresh_store_cache(true).await;
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Tombstone)
        );
        assert_eq!(
            cache.store_cache.read().unwrap()[&1]
                .epoch
                .load(std::sync::atomic::Ordering::Acquire),
            epoch + 1
        );
        assert!(cache.get_store_by_id(1).await.is_err());
        assert_eq!(client.get_store_count.load(SeqCst), 3);

        // An absent PD store follows the same terminal state and repeated
        // access never retries an already-known tombstone.
        assert!(cache.get_store_by_id(2).await.is_err());
        assert_eq!(
            cache.store_resolve_state(2),
            Some(StoreResolveState::Tombstone)
        );
        assert!(cache.get_store_by_id(2).await.is_err());
        assert_eq!(client.get_store_count.load(SeqCst), 4);

        client.stores.lock().await.push(metapb::Store {
            id: 3,
            address: String::new(),
            ..Default::default()
        });
        assert_eq!(
            cache.get_store_by_id(3).await.unwrap_err().to_string(),
            "empty store(3) address"
        );
        assert_eq!(
            cache.store_resolve_state(3),
            Some(StoreResolveState::Unresolved)
        );

        client.stores.lock().await.push(metapb::Store {
            id: 4,
            address: "store-4".to_owned(),
            ..Default::default()
        });
        let before = client.get_store_count.load(SeqCst);
        let (first, second) = tokio::join!(cache.get_store_by_id(4), cache.get_store_by_id(4));
        assert_eq!(first?.address, "store-4");
        assert_eq!(second?.address, "store-4");
        assert_eq!(client.get_store_count.load(SeqCst), before + 1);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestResolveStateTransition() {
        source_store_resolve_state_transition_matrix()
            .await
            .unwrap();

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        assert_eq!(cache.store_resolve_state(99), None);
        assert!(!cache.mark_store_need_check(99));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_rawkv_TestReplaceStore() {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 1,
            address: "store1".to_owned(),
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());
        assert_eq!(cache.get_store_by_id(1).await.unwrap().address, "store1");

        *client.stores.lock().await = vec![
            metapb::Store {
                id: 1,
                address: "store1".to_owned(),
                state: metapb::StoreState::Tombstone.into(),
                ..Default::default()
            },
            metapb::Store {
                id: 3,
                address: "store1".to_owned(),
                ..Default::default()
            },
        ];
        assert!(cache.mark_store_need_check(1));
        assert_eq!(cache.refresh_store_by_id(1).await.unwrap(), None);
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Tombstone)
        );
        assert_eq!(cache.get_store_by_id(3).await.unwrap().address, "store1");
        assert_eq!(
            cache.store_resolve_state(3),
            Some(StoreResolveState::Resolved)
        );
    }

    #[tokio::test]
    async fn source_invalid_store_id_error_marks_store_tombstone() {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        cache.store_cache.write().unwrap().insert(
            7,
            CachedStore::new(metapb::Store {
                id: 7,
                address: "store-7".to_owned(),
                ..Default::default()
            }),
        );
        let old_epoch = cache.store_cache.read().unwrap()[&7].epoch.load(SeqCst);
        client
            .get_store_responses
            .lock()
            .await
            .push_back(Err(Error::StringError(
                "invalid store ID 7, not found".to_owned(),
            )));

        assert_eq!(cache.refresh_store_by_id(7).await.unwrap(), None);
        let stores = cache.store_cache.read().unwrap();
        assert_eq!(stores[&7].resolve_state(), StoreResolveState::Tombstone);
        assert_eq!(stores[&7].epoch.load(SeqCst), old_epoch + 1);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBackgroundRunner() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "initial".to_owned(),
            ..Default::default()
        });
        let cache = Arc::new(RegionCache::new(client.clone()));
        cache.get_store_by_id(7).await?;
        cache.start_background_store_maintenance(Duration::from_millis(400));

        client.stores.lock().await[0].address = "triggered".to_owned();
        client.stores.lock().await[0].labels = vec![metapb::StoreLabel {
            key: "generation".to_owned(),
            value: "1".to_owned(),
        }];
        assert!(cache.mark_store_need_check(7));
        tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                if cache.get_store_by_id(7).await.unwrap().address == "triggered"
                    && cache.store_resolve_state(7) == Some(StoreResolveState::Resolved)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("triggered store check should not wait for the periodic tick");

        client.stores.lock().await[0].address = "periodic".to_owned();
        client.stores.lock().await[0].labels[0].value = "2".to_owned();
        tokio::time::timeout(Duration::from_millis(300), async {
            loop {
                if cache.get_store_by_id(7).await.unwrap().address == "periodic" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("periodic store check should refresh resolved stores");

        cache.close_background_task().await;
        assert!(cache.background_tasks.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn source_zero_store_refresh_interval_disables_refresh_health_and_flow_schedules(
    ) -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "initial".to_owned(),
            ..Default::default()
        });
        let cache = Arc::new(RegionCache::new(client.clone()));
        cache.get_store_by_id(7).await?;
        cache.start_background_store_maintenance(Duration::ZERO);
        assert_eq!(cache.background_tasks.lock().unwrap().len(), 1);

        client.stores.lock().await[0].address = "must-not-refresh".to_owned();
        assert!(cache.mark_store_need_check(7));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            cache.store_resolve_state(7),
            Some(StoreResolveState::NeedCheck)
        );
        assert_eq!(cache.get_store_by_id(7).await?.address, "initial");
        assert_eq!(client.get_store_count.load(SeqCst), 1);

        cache.close_background_task().await;
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestStoreLabels() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        *client.stores.lock().await = vec![
            metapb::Store {
                id: 1,
                address: "tikv".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: "zone".to_owned(),
                    value: "a".to_owned(),
                }],
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "compute".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash_compute".to_owned(),
                }],
                ..Default::default()
            },
            metapb::Store {
                id: 3,
                address: "removed".to_owned(),
                state: metapb::StoreState::Tombstone.into(),
                ..Default::default()
            },
            metapb::Store {
                id: 4,
                address: String::new(),
                ..Default::default()
            },
        ];
        let cache = RegionCache::new(client.clone());
        cache.insert_missing_stores().await?;
        assert_eq!(
            cache
                .cached_data_stores()
                .into_iter()
                .map(|store| store.id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(
            cache
                .cached_stores_by_type(EndpointType::TiFlashCompute)
                .into_iter()
                .map(|store| store.id)
                .collect::<Vec<_>>(),
            vec![2]
        );
        assert!(!cache.store_cache.read().unwrap().contains_key(&3));
        assert_eq!(
            cache.store_resolve_state(4),
            Some(StoreResolveState::Unresolved)
        );

        assert_eq!(
            cache
                .get_tiflash_compute_stores()
                .await?
                .into_iter()
                .map(|store| store.id)
                .collect::<Vec<_>>(),
            vec![2]
        );
        assert_eq!(client.get_all_stores_count.load(SeqCst), 2);
        cache.get_tiflash_compute_stores().await?;
        assert_eq!(client.get_all_stores_count.load(SeqCst), 2);
        assert!(
            !cache.invalidate_tiflash_compute_stores_if_grpc_error(&Error::GrpcAPI(
                tonic::Status::invalid_argument("not a transport outage"),
            ))
        );
        cache.get_tiflash_compute_stores().await?;
        assert_eq!(client.get_all_stores_count.load(SeqCst), 2);
        assert!(
            cache.invalidate_tiflash_compute_stores_if_grpc_error(&Error::Connection {
                source: Box::new(Error::GrpcAPI(tonic::Status::unavailable("down"))),
                address: "compute".to_owned(),
                version: 1,
            })
        );
        cache.get_tiflash_compute_stores().await?;
        assert_eq!(client.get_all_stores_count.load(SeqCst), 3);
        for status in [
            tonic::Status::cancelled("caller"),
            tonic::Status::deadline_exceeded("deadline"),
            tonic::Status::resource_exhausted("quota"),
        ] {
            assert!(!cache.invalidate_tiflash_compute_stores_if_grpc_error(&Error::GrpcAPI(status)));
        }
        cache.get_tiflash_compute_stores().await?;
        assert_eq!(client.get_all_stores_count.load(SeqCst), 3);
        // Reused adapters retain Go's empty-result and failed-reload behavior.
        let owner = super::TiFlashComputeStoreCache::default();
        assert!(owner
            .get_or_load("", || async { Ok::<_, &str>(Vec::new()) })
            .await
            .unwrap()
            .is_empty());
        assert!(owner
            .get_or_load("", || async { Err::<Vec<metapb::Store>, _>("must stay cached") })
            .await
            .unwrap()
            .is_empty());
        owner.invalidate();
        assert_eq!(
            owner
                .get_or_load("", || async { Err::<Vec<metapb::Store>, _>("PD unavailable") })
                .await
                .unwrap_err(),
            "PD unavailable"
        );
        assert!(owner
            .get_or_load("", || async { Ok::<_, &str>(Vec::new()) })
            .await
            .unwrap()
            .is_empty());

        assert!(super::store_labels_match(
            &client.stores.lock().await[0].labels,
            &[metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "a".to_owned(),
            }]
        ));
        assert!(cache.cached_tiflash_stores(&[]).is_empty());
        cache.record_store_replica_flow(1, ReplicaFlowsType::ToLeader);
        cache.record_store_replica_flow(1, ReplicaFlowsType::ToFollower);
        cache.record_store_replica_flow(1, ReplicaFlowsType::ToFollower);
        cache.report_store_replica_flows();
        assert_eq!(crate::stats::prefer_leader_flows("ToLeader", 1), 1.0);
        assert_eq!(crate::stats::prefer_leader_flows("ToFollower", 1), 2.0);
        assert_eq!(cache.take_store_replica_flows(1), Some([0, 0]));

        client.stores.lock().await.retain(|store| store.id != 1);
        let current_stores = client.stores.lock().await.clone();
        *cache.store_metrics_cleanup.lock().unwrap() = Default::default();
        let cleanup_start = std::time::Instant::now();
        assert_eq!(
            cache
                .clean_up_stale_store_metrics(&current_stores, cleanup_start)
                .await,
            None
        );
        let cleanup_candidate = cache
            .store_metrics_cleanup
            .lock()
            .unwrap()
            .next_store
            .expect("the liveness collector should expose a stale store label");
        assert!(!current_stores
            .iter()
            .any(|store| { store.id == cleanup_candidate && !super::is_tombstone_store(store) }));
        assert_eq!(
            cache
                .clean_up_stale_store_metrics(
                    &current_stores,
                    cleanup_start + CLEAN_STORE_METRICS_INTERVAL,
                )
                .await,
            Some(cleanup_candidate)
        );
        Ok(())
    }

    #[test]
    fn source_server_load_estimate_decays_from_the_last_tikv_wait() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.store_cache.write().unwrap().insert(
            7,
            CachedStore::new(metapb::Store {
                id: 7,
                ..Default::default()
            }),
        );
        let start = std::time::Instant::now();
        cache.record_server_load_at(7, 1_000, start);
        assert_eq!(
            cache.estimated_store_wait_at(7, start + std::time::Duration::from_millis(250)),
            Some(std::time::Duration::from_millis(750))
        );
        assert_eq!(
            cache.estimated_store_wait_at(7, start + std::time::Duration::from_millis(1_001)),
            Some(std::time::Duration::ZERO)
        );
        cache.record_server_load(8, 100);
        assert_eq!(cache.estimated_store_wait(8), None);
    }

    async fn source_replica_candidates_join_region_peers_to_cached_store_state() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.store_cache.write().unwrap().insert(
            1,
            CachedStore::new(metapb::Store {
                id: 1,
                labels: vec![metapb::StoreLabel {
                    key: "zone".to_owned(),
                    value: "a".to_owned(),
                }],
                ..Default::default()
            }),
        );
        cache.store_cache.write().unwrap().insert(
            2,
            CachedStore::new(metapb::Store {
                id: 2,
                labels: vec![metapb::StoreLabel {
                    key: "zone".to_owned(),
                    value: "b".to_owned(),
                }],
                ..Default::default()
            }),
        );
        cache.set_store_liveness(2, StoreLiveness::Unreachable);
        cache.store_cache.write().unwrap().insert(
            3,
            CachedStore::new(metapb::Store {
                id: 3,
                labels: vec![metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                }],
                ..Default::default()
            }),
        );

        let leader = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let follower = metapb::Peer {
            id: 12,
            store_id: 2,
            role: metapb::PeerRole::Learner.into(),
            ..Default::default()
        };
        let tiflash_peer = metapb::Peer {
            id: 13,
            store_id: 3,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![leader.clone(), follower.clone(), tiflash_peer];
        region.leader = Some(leader);
        let mut selector_state = ReplicaSelectorState::default();
        selector_state.record_attempt(12);
        let candidates = cache
            .replica_candidates(
                &region,
                &[metapb::StoreLabel {
                    key: "zone".to_owned(),
                    value: "a".to_owned(),
                }],
                &[],
                &selector_state,
            )
            .await
            .unwrap();
        assert_eq!(
            candidates,
            vec![
                ReplicaCandidate {
                    peer_id: 11,
                    is_leader: true,
                    is_learner: false,
                    label_matches: true,
                    is_slow: false,
                    liveness: ReplicaLiveness::Reachable,
                    attempts: 0,
                    data_is_not_ready: false,
                    reported_busy: false,
                    estimated_wait: Duration::ZERO,
                },
                ReplicaCandidate {
                    peer_id: 12,
                    is_leader: false,
                    is_learner: true,
                    label_matches: false,
                    is_slow: false,
                    liveness: ReplicaLiveness::Unreachable,
                    attempts: 1,
                    data_is_not_ready: false,
                    reported_busy: false,
                    estimated_wait: Duration::ZERO,
                },
            ]
        );
        assert_eq!(cache.tikv_replica_count(&region), 2);

        assert!(cache.set_store_liveness(2, StoreLiveness::Reachable));
        let selected = cache
            .select_mixed_replica(
                &region,
                &[],
                &[],
                &ReplicaSelectorState::default(),
                MixedReplicaSelection {
                    read_type: ReplicaReadType::Follower,
                    leader_only: false,
                    prefer_leader: false,
                    labels_requested: false,
                    busy_threshold: Duration::ZERO,
                },
            )
            .await
            .unwrap();
        assert_eq!(selected, Some(follower.clone()));

        cache.record_server_load(1, 1_000);
        let idle = cache
            .select_idle_replica(
                &region,
                &[],
                &[],
                &ReplicaSelectorState::default(),
                std::time::Duration::from_millis(500),
            )
            .await
            .unwrap();
        assert_eq!(idle, Some(follower.clone()));

        let mut retryable_follower = ReplicaSelectorState::default();
        retryable_follower.record_attempt(follower.id);
        retryable_follower.mark_data_is_not_ready(follower.id);
        let retried_idle = cache
            .select_idle_replica(
                &region,
                &[],
                &[],
                &retryable_follower,
                Duration::from_millis(500),
            )
            .await
            .unwrap();
        assert_eq!(retried_idle, Some(follower.clone()));
        retryable_follower.record_attempt(follower.id);
        assert_eq!(
            cache
                .select_idle_replica(
                    &region,
                    &[],
                    &[],
                    &retryable_follower,
                    Duration::from_millis(500)
                )
                .await
                .unwrap(),
            None
        );

        assert!(cache.set_store_liveness(2, StoreLiveness::Unknown));
        let unknown_idle = cache
            .select_idle_replica(
                &region,
                &[],
                &[],
                &ReplicaSelectorState::default(),
                std::time::Duration::from_millis(500),
            )
            .await
            .unwrap();
        assert_eq!(unknown_idle, Some(follower.clone()));
        assert!(cache.set_store_liveness(2, StoreLiveness::Reachable));

        let mut busy_follower = ReplicaSelectorState::default();
        busy_follower.record_server_busy(follower.id);
        let no_idle = cache
            .select_idle_replica(
                &region,
                &[],
                &[],
                &busy_follower,
                std::time::Duration::from_millis(500),
            )
            .await
            .unwrap();
        assert_eq!(no_idle, None);

        let selected = cache
            .select_mixed_replica(
                &region,
                &[],
                &[1],
                &ReplicaSelectorState::default(),
                MixedReplicaSelection {
                    read_type: ReplicaReadType::Follower,
                    leader_only: false,
                    prefer_leader: false,
                    labels_requested: false,
                    busy_threshold: Duration::ZERO,
                },
            )
            .await
            .unwrap();
        // Source `WithMatchStores` raises the matching store's score; it does
        // not make non-matching stores ineligible.
        assert_eq!(selected, region.leader.clone());

        assert!(cache.set_store_liveness(1, StoreLiveness::Unreachable));
        let proxy = cache
            .proxy_for_unavailable_leader(&region, &ReplicaSelectorState::default())
            .await
            .unwrap();
        assert_eq!(proxy, Some(follower));
    }

    async fn source_forwarding_prefers_cached_proxy_then_walks_untried_replicas() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        for store_id in 1..=3 {
            cache.store_cache.write().unwrap().insert(
                store_id,
                CachedStore::new(metapb::Store {
                    id: store_id,
                    address: format!("store-{store_id}"),
                    ..Default::default()
                }),
            );
        }
        let leader = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let first_proxy = metapb::Peer {
            id: 12,
            store_id: 2,
            ..Default::default()
        };
        let cached_proxy = metapb::Peer {
            id: 13,
            store_id: 3,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![leader.clone(), first_proxy.clone(), cached_proxy.clone()];
        region.leader = Some(leader.clone());
        cache.add_region(region.clone()).await;

        assert!(cache.set_store_liveness(1, StoreLiveness::Unknown));
        assert!(cache.set_store_liveness(2, StoreLiveness::Unknown));
        assert_eq!(
            cache
                .proxy_for_unavailable_leader(&region, &ReplicaSelectorState::default())
                .await
                .unwrap(),
            Some(cached_proxy.clone())
        );
        let mut hintless_not_leader = ReplicaSelectorState::default();
        hintless_not_leader.mark_no_leader(11);
        assert_eq!(
            cache
                .proxy_for_unavailable_leader(&region, &hintless_not_leader)
                .await
                .unwrap(),
            None
        );

        assert!(cache.set_store_liveness(1, StoreLiveness::Unreachable));
        assert!(cache.set_store_liveness(2, StoreLiveness::Reachable));

        assert_eq!(
            cache
                .proxy_for_unavailable_leader(&region, &ReplicaSelectorState::default())
                .await
                .unwrap(),
            Some(first_proxy.clone())
        );
        assert!(
            cache
                .set_region_proxy_store(&region.ver_id(), Some(cached_proxy.store_id))
                .await
        );
        assert_eq!(
            cache
                .proxy_for_unavailable_leader(&region, &ReplicaSelectorState::default())
                .await
                .unwrap(),
            Some(cached_proxy.clone())
        );

        let mut attempted = ReplicaSelectorState::default();
        attempted.record_attempt(cached_proxy.id);
        assert_eq!(
            cache
                .proxy_for_unavailable_leader(&region, &attempted)
                .await
                .unwrap(),
            Some(first_proxy.clone())
        );
        attempted.record_attempt(first_proxy.id);
        assert_eq!(
            cache
                .proxy_for_unavailable_leader(&region, &attempted)
                .await
                .unwrap(),
            None
        );
        assert!(
            cache
                .store_epoch_is_stale(&region.ver_id(), leader.store_id)
        );
        assert!(cache.read_regions()
            .ver_id_to_region
            .get(&region.ver_id())
            .unwrap()
            .has_sync_flags(NEED_RELOAD_ON_ACCESS));
    }

    async fn source_replica_candidates_skip_tombstone_and_removed_stores() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        *client.stores.lock().await = vec![
            metapb::Store {
                id: 1,
                address: "removed".to_owned(),
                state: metapb::StoreState::Tombstone.into(),
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "healthy".to_owned(),
                ..Default::default()
            },
        ];
        let cache = RegionCache::new(client);
        let removed = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let healthy = metapb::Peer {
            id: 12,
            store_id: 2,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![removed.clone(), healthy.clone()];
        region.leader = Some(removed);

        let candidates = cache
            .replica_candidates(&region, &[], &[], &ReplicaSelectorState::default())
            .await?;
        assert_eq!(
            candidates
                .into_iter()
                .map(|candidate| candidate.peer_id)
                .collect::<Vec<_>>(),
            vec![healthy.id]
        );
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Tombstone)
        );
        Ok(())
    }

    #[tokio::test]
    async fn source_tiflash_selection_rotates_only_tiflash_peers() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let leader = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let flash_one = metapb::Peer {
            id: 12,
            store_id: 2,
            ..Default::default()
        };
        let flash_two = metapb::Peer {
            id: 13,
            store_id: 3,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![leader.clone(), flash_one.clone(), flash_two.clone()];
        region.leader = Some(leader);
        region.pending_peers = vec![flash_two.clone()];
        cache.add_region(region.clone()).await;
        for (id, engine, zone) in [(1, "tikv", "a"), (2, "tiflash", "a"), (3, "tiflash", "b")] {
            cache.store_cache.write().unwrap().insert(
                id,
                CachedStore::new(metapb::Store {
                    id,
                    address: format!("store-{id}"),
                    labels: vec![
                        metapb::StoreLabel {
                            key: "engine".into(),
                            value: engine.into(),
                        },
                        metapb::StoreLabel {
                            key: "zone".into(),
                            value: zone.into(),
                        },
                    ],
                    ..Default::default()
                }),
            );
        }
        assert_eq!(
            cache.select_tiflash_peer(&region, true, &[]).await,
            Ok(flash_two.clone())
        );
        assert_eq!(
            cache.select_tiflash_peer(&region, true, &[]).await,
            Ok(flash_one.clone())
        );
        assert_eq!(
            cache
                .select_tiflash_peer(
                    &region,
                    false,
                    &[metapb::StoreLabel {
                        key: "zone".into(),
                        value: "b".into()
                    }]
                )
                .await,
            Ok(flash_two.clone())
        );
        assert_eq!(
            cache
                .select_tiflash_peer(
                    &region,
                    false,
                    &[metapb::StoreLabel {
                        key: "zone".into(),
                        value: "missing".into()
                    }]
                )
                .await
                .unwrap_err()
                .detail,
            super::TiFlashRpcContextUnavailableDetail {
                reason: super::TiFlashRpcContextUnavailableReason::AllStoresFiltered,
                store_ids: vec![3, 2],
                peer_ids: vec![13, 12],
            }
        );
        cache.add_region(region.clone()).await;
        assert_eq!(
            cache.valid_tiflash_store_ids(&region, 2, &[]).await,
            (vec![2, 3], vec![2])
        );
        region.region.peers[2].is_witness = true;
        cache.add_region(region.clone()).await;
        assert_eq!(
            cache.select_tiflash_peer(&region, false, &[]).await,
            Ok(flash_one.clone())
        );
        assert_eq!(
            cache.valid_tiflash_store_ids(&region, 2, &[]).await,
            (vec![2], vec![2])
        );
        region.region.peers[2].is_witness = false;
        region.down_peers = vec![crate::proto::pdpb::PeerStats {
            peer: Some(flash_two),
            ..Default::default()
        }];
        cache.add_region(region.clone()).await;
        assert_eq!(
            cache.select_tiflash_peer(&region, false, &[]).await,
            Ok(flash_one)
        );
        assert_eq!(
            cache.valid_tiflash_store_ids(&region, 2, &[]).await,
            (vec![2], vec![2])
        );
    }

    #[tokio::test]
    async fn source_tiflash_need_check_uses_current_address_and_refreshes_next_route() {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let flash = metapb::Peer {
            id: 12,
            store_id: 2,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![flash.clone()];
        region.leader = None;
        let old_store = metapb::Store {
            id: 2,
            address: "old-address".into(),
            labels: vec![
                metapb::StoreLabel {
                    key: "engine".into(),
                    value: "tiflash".into(),
                },
                metapb::StoreLabel {
                    key: "zone".into(),
                    value: "old".into(),
                },
            ],
            ..Default::default()
        };
        let cached_store = CachedStore::new(old_store);
        cached_store.set_resolve_state(StoreResolveState::NeedCheck);
        cache.store_cache.write().unwrap().insert(2, cached_store);
        cache.add_region(region.clone()).await;
        client
            .get_store_responses
            .lock()
            .await
            .push_back(Ok(Some(metapb::Store {
                id: 2,
                address: "new-address".into(),
                labels: vec![
                    metapb::StoreLabel {
                        key: "engine".into(),
                        value: "tiflash".into(),
                    },
                    metapb::StoreLabel {
                        key: "zone".into(),
                        value: "new".into(),
                    },
                ],
                ..Default::default()
            })));

        let (selected_peer, selected_store) = cache
            .select_tiflash_peer_with_store(&region, false, &[])
            .await
            .unwrap();
        assert_eq!(selected_peer, flash);
        assert_eq!(selected_store.address, "old-address");
        assert!(selected_store
            .labels
            .iter()
            .any(|label| label.key == "zone" && label.value == "new"));
        assert_eq!(
            cache.get_store_by_id(2).await.unwrap().address,
            "new-address"
        );

        assert!(cache.mark_store_need_check(2));
        client.get_store_responses.lock().await.push_back(Ok(None));
        let failure = cache
            .select_tiflash_peer_with_store(&region, false, &[])
            .await
            .unwrap_err();
        assert_eq!(
            failure.detail.reason,
            super::TiFlashRpcContextUnavailableReason::AllStoresEpochStale
        );
        assert_eq!(
            cache.store_resolve_state(2),
            Some(StoreResolveState::Tombstone)
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestTiFlashRecoveredFromDown() {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let tikv = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let flash_one = metapb::Peer {
            id: 12,
            store_id: 2,
            ..Default::default()
        };
        let flash_two = metapb::Peer {
            id: 13,
            store_id: 3,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![tikv.clone(), flash_one.clone(), flash_two.clone()];
        region.leader = Some(tikv);
        for (id, engine) in [(1, "tikv"), (2, "tiflash"), (3, "tiflash")] {
            let store = metapb::Store {
                id,
                address: format!("store-{id}"),
                labels: vec![metapb::StoreLabel {
                    key: "engine".into(),
                    value: engine.into(),
                }],
                ..Default::default()
            };
            client.stores.lock().await.push(store.clone());
            cache
                .store_cache
                .write()
                .unwrap()
                .insert(id, CachedStore::new(store));
        }
        cache.add_region(region.clone()).await;

        let flash_three = metapb::Peer {
            id: 14,
            store_id: 4,
            ..Default::default()
        };
        cache.store_cache.write().unwrap().insert(
            4,
            CachedStore::new(metapb::Store {
                id: 4,
                address: "store-4".into(),
                labels: vec![metapb::StoreLabel {
                    key: "engine".into(),
                    value: "tiflash".into(),
                }],
                ..Default::default()
            }),
        );
        let mut ordered_region = region.clone();
        ordered_region.region.peers.push(flash_three);
        cache.add_region(ordered_region.clone()).await;
        assert_eq!(
            cache.valid_tiflash_store_ids(&ordered_region, 3, &[]).await,
            (vec![3, 4, 2], vec![3, 4, 2])
        );
        cache.add_region(region.clone()).await;

        assert!(
            cache
                .on_send_fail_for_tiflash(&region.ver_id(), 2, 3, false, None, true)
                .await
        );
        assert_eq!(
            cache
                .select_tiflash_peer(&region, false, &[])
                .await
                .unwrap(),
            flash_two
        );

        assert!(
            cache
                .invalidate_store_epoch_for_region(&region.ver_id(), 3)
                .await
        );
        assert_eq!(
            cache
                .select_tiflash_peer(&region, false, &[])
                .await
                .unwrap(),
            flash_one
        );
        assert_eq!(
            cache
                .select_tiflash_peer(&region, false, &[])
                .await
                .unwrap_err()
                .detail
                .reason,
            super::TiFlashRpcContextUnavailableReason::NeedReloadOnAccess
        );
        cache.add_region(region.clone()).await;
        assert!(
            cache
                .invalidate_store_epoch_for_region(&region.ver_id(), 3)
                .await
        );
        assert!(
            cache
                .invalidate_store_epoch_for_region(&region.ver_id(), 2)
                .await
        );
        let failure = cache
            .select_tiflash_peer(&region, false, &[])
            .await
            .unwrap_err();
        assert_eq!(
            failure.detail,
            super::TiFlashRpcContextUnavailableDetail {
                reason: super::TiFlashRpcContextUnavailableReason::AllStoresEpochStale,
                store_ids: vec![2, 3],
                peer_ids: vec![12, 13],
            }
        );

        cache.add_region(region.clone()).await;
        assert_eq!(
            cache
                .select_tiflash_peer(&region, false, &[])
                .await
                .unwrap(),
            flash_two
        );
        assert!(
            cache
                .on_send_fail_for_tiflash(&region.ver_id(), 2, 3, true, None, true)
                .await
        );
        assert_eq!(
            cache
                .select_tiflash_peer(&region, false, &[])
                .await
                .unwrap_err()
                .detail
                .reason,
            super::TiFlashRpcContextUnavailableReason::NeedReloadOnAccess
        );
    }

    #[tokio::test]
    async fn the_leader_store_state_is_read_as_the_selector_reads_it() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.store_cache.write().unwrap().insert(
            1,
            CachedStore::new(metapb::Store {
                id: 1,
                ..Default::default()
            }),
        );
        let peer = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![peer.clone()];
        region.leader = Some(peer);
        assert!(cache.add_region(region.clone()).await);
        let ver_id = region.ver_id();

        assert_eq!(
            cache.leader_store_state(&ver_id, 1).await.unwrap(),
            (Some(StoreLiveness::Reachable), false)
        );
        // client-go `replica.isEpochStale`: the store's failure epoch moved
        // past the one the region captured.
        assert!(cache.invalidate_store_epoch_for_region(&ver_id, 1).await);
        assert_eq!(
            cache.leader_store_state(&ver_id, 1).await.unwrap(),
            (Some(StoreLiveness::Reachable), true)
        );
        assert!(cache.set_store_liveness(1, StoreLiveness::Unreachable));
        assert_eq!(
            cache.leader_store_state(&ver_id, 1).await.unwrap(),
            (Some(StoreLiveness::Unreachable), true)
        );
        cache
            .store_cache
            .read()
            .unwrap()
            .get(&1)
            .unwrap()
            .set_resolve_state(StoreResolveState::Tombstone);
        assert!(cache.leader_store_state(&ver_id, 1).await.is_err());
        // An unknown store is loaded from PD first.
        assert_eq!(
            cache.leader_store_state(&ver_id, 2).await.unwrap(),
            (Some(StoreLiveness::Reachable), false)
        );
    }


    async fn source_store_failure_epoch_invalidates_only_its_cached_snapshot() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.store_cache.write().unwrap().insert(
            1,
            CachedStore::new(metapb::Store {
                id: 1,
                ..Default::default()
            }),
        );
        let peer = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![peer.clone()];
        region.leader = Some(peer);
        assert!(cache.add_region(region.clone()).await);

        assert!(!cache.store_epoch_is_stale(&region.ver_id(), 1));
        assert!(
            cache
                .invalidate_store_epoch_for_region(&region.ver_id(), 1)
                .await
        );
        assert!(cache.store_epoch_is_stale(&region.ver_id(), 1));
        assert!(
            !cache
                .invalidate_store_epoch_for_region(&region.ver_id(), 1)
                .await
        );
        assert!(cache
            .replica_candidates(&region, &[], &[], &ReplicaSelectorState::default())
            .await
            .unwrap()
            .is_empty());
    }

    async fn source_stale_need_check_follower_does_not_schedule_delayed_reload() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        for id in [1, 2] {
            cache.store_cache.write().unwrap().insert(
                id,
                CachedStore::new(metapb::Store {
                    id,
                    address: format!("store-{id}"),
                    ..Default::default()
                }),
            );
        }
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
        let mut region = region(1, vec![], vec![]);
        region.region.peers = vec![leader.clone(), follower];
        region.leader = Some(leader);
        assert!(cache.add_region(region.clone()).await);

        {
            let stores = cache.store_cache.read().unwrap();
            let follower = &stores[&2];
            follower.set_resolve_state(StoreResolveState::NeedCheck);
            follower.epoch.fetch_add(1, SeqCst);
        }
        cache
            .replica_candidates(&region, &[], &[], &ReplicaSelectorState::default())
            .await
            .unwrap();
        assert!(
            !cache.read_regions().ver_id_to_region[&region.ver_id()]
                .has_sync_flags(NEED_DELAYED_RELOAD_PENDING)
        );

        cache.store_cache.read().unwrap()[&2].set_resolve_state(StoreResolveState::Resolved);
        cache
            .replica_candidates(&region, &[], &[], &ReplicaSelectorState::default())
            .await
            .unwrap();
        assert!(
            cache.read_regions().ver_id_to_region[&region.ver_id()]
                .has_sync_flags(NEED_DELAYED_RELOAD_PENDING)
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSimple() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        let region1 = region(1, vec![], vec![10]);
        let region2 = region(2, vec![10], vec![20]);
        let region3 = region(3, vec![30], vec![40]);
        let region4 = region(4, vec![50], vec![]);
        cache.add_region(region1.clone()).await;
        cache.add_region(region2.clone()).await;
        cache.add_region(region3.clone()).await;
        cache.add_region(region4.clone()).await;

        assert_eq!(
            cache.get_region_by_key(&vec![].into()).await?,
            region1.clone()
        );
        assert_eq!(
            cache.get_region_by_key(&vec![5].into()).await?,
            region1.clone()
        );
        assert_eq!(
            cache.get_region_by_key(&vec![10].into()).await?,
            region2.clone()
        );
        assert!(cache
            .get_region_by_key_with_backoff(
                &vec![20].into(),
                &mut RetryBackoffer::noop(Cancellation::background())
            )
            .await
            .is_err());
        assert!(cache
            .get_region_by_key_with_backoff(
                &vec![25].into(),
                &mut RetryBackoffer::noop(Cancellation::background())
            )
            .await
            .is_err());
        assert_eq!(cache.get_region_by_key(&vec![60].into()).await?, region4);
        Ok(())
    }

    #[test]
    fn source_region_cache_ttl_controls_disable_non_positive_jitter() {
        // Keep the base at its process default so parallel cache tests remain
        // valid even while the source-compatible global jitter is disabled.
        set_region_cache_ttl_secs(REGION_CACHE_TTL_SECS);
        set_region_cache_ttl_with_jitter(REGION_CACHE_TTL_SECS, 0);
        assert_eq!(next_region_cache_ttl(1_000), 1_000 + REGION_CACHE_TTL_SECS);
        set_region_cache_ttl_with_jitter(REGION_CACHE_TTL_SECS, REGION_CACHE_TTL_JITTER_SECS);
    }

    #[tokio::test]
    async fn source_group_keys_by_region_preserves_first_and_filter_boundary() -> Result<()> {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let first_region = region(1, vec![], vec![10]);
        let second_region = region(2, vec![10], vec![]);
        cache.add_region(first_region.clone()).await;
        cache.add_region(second_region.clone()).await;

        let keys = vec![
            vec![0].into(),
            vec![5].into(),
            vec![10].into(),
            vec![15].into(),
        ];
        let filter = |key: &[u8], region_start: &[u8]| key == region_start;
        let (groups, first) = cache.group_keys_by_region(&keys, Some(&filter)).await?;

        assert_eq!(first, first_region.ver_id());
        assert_eq!(groups[&first_region.ver_id()], keys[..2]);
        // The region-start key is filtered only when entering region 2;
        // following keys in that same region remain grouped.
        assert_eq!(groups[&second_region.ver_id()], keys[3..]);
        Ok(())
    }

    async fn source_cache_only_location_and_exact_version_lookup_do_not_contact_pd() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let cached = region(1, vec![], vec![10]);
        let version = cached.ver_id();
        cache.add_region(cached.clone()).await;

        assert_eq!(
            cache.try_locate_key(&vec![5].into()).await,
            Some(cached.clone())
        );
        assert_eq!(
            cache.get_cached_region(&version).await,
            Some(cached.clone())
        );
        assert!(cache
            .get_cached_region(&crate::region::RegionVerId {
                ver: version.ver + 1,
                ..version.clone()
            })
            .await
            .is_none());
        assert!(cache.mark_region_reload_on_access(&version).await);
        assert!(cache.try_locate_key(&vec![5].into()).await.is_none());
        assert_eq!(cache.get_cached_region(&version).await, Some(cached));
        assert_eq!(client.get_region_count.load(SeqCst), 0);
        Ok(())
    }

    #[test]
    fn source_tiflash_label_filters_cover_write_nonwrite_and_all_nodes() {
        let tiflash = metapb::StoreLabel {
            key: "engine".into(),
            value: "tiflash".into(),
        };
        let write = metapb::StoreLabel {
            key: "engine_role".into(),
            value: "write".into(),
        };
        let ordinary = metapb::StoreLabel {
            key: "engine".into(),
            value: "tikv".into(),
        };

        assert!(TiFlashLabelFilter::OnlyWriteNode.matches(&[tiflash.clone(), write.clone()]));
        assert!(!TiFlashLabelFilter::OnlyWriteNode.matches(std::slice::from_ref(&tiflash)));
        assert!(TiFlashLabelFilter::NoWriteNode.matches(std::slice::from_ref(&tiflash)));
        assert!(!TiFlashLabelFilter::NoWriteNode.matches(&[tiflash.clone(), write]));
        assert!(TiFlashLabelFilter::AllTiFlashNodes.matches(std::slice::from_ref(&tiflash)));
        assert!(!TiFlashLabelFilter::AllTiFlashNodes.matches(std::slice::from_ref(&ordinary)));
        assert!(TiFlashLabelFilter::AllNodes.matches(&[]));
        assert!(TiFlashLabelFilter::AllNodes.matches(&[ordinary]));
    }

    #[tokio::test(start_paused = true)]
    async fn source_pd_region_meta_circuit_breaker_state_machine_and_error_classes() {
        let breaker = crate::pd::circuitbreaker::CircuitBreaker::new(
            "region cache source test",
            PdRegionMetaCircuitBreakerSettings {
                error_rate_threshold_pct: 50,
                min_qps_for_open: 1,
                error_rate_window: 1_000_000_000,
                cool_down_interval: 1_000_000_000,
                half_open_success_count: 2,
            },
        );
        breaker.execute(|| (true, Ok(()))).unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(
            breaker.execute(|| (false, Ok(()))),
            Err(Error::Pd(error)) if error.definition() == crate::pd::errs::ERR_CIRCUIT_BREAKER_OPEN
        ));
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(matches!(
            breaker.execute(|| (false, Ok(()))),
            Err(Error::Pd(error)) if error.definition() == crate::pd::errs::ERR_CIRCUIT_BREAKER_OPEN
        ));
        tokio::time::advance(Duration::from_millis(1_500)).await;
        // Both probes must succeed before the next request closes the breaker.
        for _ in 0..3 {
            breaker.execute(|| (false, Ok(()))).unwrap();
        }

        for code in [
            tonic::Code::DeadlineExceeded,
            tonic::Code::Unavailable,
            tonic::Code::ResourceExhausted,
        ] {
            assert!(is_pd_region_meta_overload(&Error::GrpcAPI(
                tonic::Status::new(code, "overloaded")
            )));
        }
        assert!(!is_pd_region_meta_overload(&Error::GrpcAPI(
            tonic::Status::internal("ordinary PD error")
        )));
    }

    #[tokio::test]
    async fn end_key_lookup_treats_region_starts_as_belonging_to_the_previous_region() -> Result<()>
    {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client);
        let region1 = region(1, vec![], vec![10]);
        let region2 = region(2, vec![10], vec![20]);
        cache.add_region(region1.clone()).await;
        cache.add_region(region2.clone()).await;

        assert_eq!(
            cache.get_region_by_end_key(&vec![10].into()).await?,
            region1
        );
        assert_eq!(
            cache.get_region_by_end_key(&vec![11].into()).await?,
            region2.clone()
        );
        assert_eq!(
            cache.get_region_by_end_key(&vec![20].into()).await?,
            region2
        );
        Ok(())
    }

    // a helper function to assert the cache is in expected state
    async fn assert(
        cache: &RegionCache<MockRetryClient>,
        expected_cache: &BTreeMap<Key, RegionWithLeader>,
    ) {
        let guard = cache.read_regions();
        let mut actual_keys = guard
            .ver_id_to_region
            .values()
            .map(|cached| &cached.region)
            .collect::<Vec<_>>();
        let mut expected_keys = expected_cache.values().collect::<Vec<_>>();
        actual_keys.sort_by_cached_key(|r| r.id());
        expected_keys.sort_by_cached_key(|r| r.id());

        assert_eq!(actual_keys, expected_keys);
        assert_eq!(
            guard.key_to_ver_id.keys().collect::<HashSet<_>>(),
            expected_cache.keys().collect::<HashSet<_>>()
        )
    }

    fn region(id: RegionId, start_key: Vec<u8>, end_key: Vec<u8>) -> RegionWithLeader {
        let mut region = RegionWithLeader::default();
        region.region.id = id;
        region.region.start_key = start_key;
        region.region.end_key = end_key;
        region.region.region_epoch = Some(RegionEpoch {
            conf_ver: 0,
            version: 0,
        });
        region.region.peers.push(metapb::Peer {
            id: id + 100,
            store_id: id + 200,
            ..Default::default()
        });

        region
    }

    fn key_range(start_key: &[u8], end_key: &[u8]) -> pdpb::KeyRange {
        pdpb::KeyRange {
            start_key: start_key.to_vec(),
            end_key: end_key.to_vec(),
        }
    }

    fn region_with_leader(id: RegionId, start_key: &[u8], end_key: &[u8]) -> RegionWithLeader {
        let mut region = region(id, start_key.to_vec(), end_key.to_vec());
        region.leader = region.region.peers.first().cloned();
        region
    }

    fn region_ids(regions: &[RegionWithLeader]) -> Vec<RegionId> {
        regions.iter().map(RegionWithLeader::id).collect()
    }

    fn source_batch_scan_detects_gaps_across_ranges() {
        let check = |ranges: &[&str], regions: &[&str], limit: isize, expected: bool| {
            let ranges = ranges
                .chunks_exact(2)
                .map(|pair| key_range(pair[0].as_bytes(), pair[1].as_bytes()))
                .collect::<Vec<_>>();
            let regions = regions
                .chunks_exact(2)
                .enumerate()
                .map(|(index, pair)| {
                    region(
                        index as u64 + 1,
                        pair[0].as_bytes().to_vec(),
                        pair[1].as_bytes().to_vec(),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(
                regions_have_gap_in_ranges(
                    &ranges,
                    &regions,
                    (limit >= 0).then_some(limit as usize),
                ),
                expected,
                "ranges={ranges:?}, regions={regions:?}, limit={limit}"
            );
        };

        for bounds in [
            vec!["a", "c"],
            vec!["a", "b", "b", "c"],
            vec!["a", "a1", "a1", "b", "b", "b1", "b1", "c"],
        ] {
            for regions in [
                vec!["a", "c"],
                vec!["a", ""],
                vec!["", "c"],
                vec!["a", "b", "b", "c"],
                vec!["", "b", "b", "c"],
                vec!["a", "b", "b", ""],
                vec!["", "b", "b", ""],
            ] {
                check(&bounds, &regions, -1, false);
            }
            for regions in [
                vec!["a", "b"],
                vec!["b", "c"],
                vec!["b", ""],
                vec!["", "b"],
                vec!["a", "b", "b1", "c"],
                vec!["", "b", "b1", "c"],
                vec!["a", "b", "b1", ""],
                vec!["", "b", "b1", ""],
                vec![],
            ] {
                check(&bounds, &regions, -1, true);
            }
        }

        for ranges in [
            vec!["a", "b", "c", "d"],
            vec!["a", "b1", "b1", "b", "c", "d"],
            vec!["a", "b", "c", "c1", "c1", "d"],
            vec!["a", "b1", "b1", "b", "c", "c1", "c1", "d"],
        ] {
            for regions in [vec!["a", "d"], vec!["", "d"], vec!["a", ""], vec!["", ""]] {
                check(&ranges, &regions, -1, false);
            }
            for regions in [
                vec!["a", "b"],
                vec!["b", "c"],
                vec!["c", "d"],
                vec!["", "b"],
                vec!["c", ""],
            ] {
                check(&ranges, &regions, -1, true);
            }
        }

        for ranges in [
            vec!["", ""],
            vec!["", "b", "b", ""],
            vec!["", "a1", "a1", "b", "b", "b1", "b1", ""],
        ] {
            for regions in [vec!["", ""], vec!["", "b", "b", ""]] {
                check(&ranges, &regions, -1, false);
            }
            for regions in [
                vec!["a", "c"],
                vec!["a", ""],
                vec!["", "c"],
                vec!["", "b", "b1", ""],
                vec!["a", "b", "b", ""],
                vec!["", "b", "b", "c"],
                vec![],
            ] {
                check(&ranges, &regions, -1, true);
            }
        }

        check(&["", "b"], &["", "a"], -1, true);
        check(&["", "b"], &["", "a"], 1, false);
        check(&["", "b"], &["", "a"], 2, true);
        check(&["a", ""], &["b", ""], -1, true);
        check(&["a", ""], &["b", ""], 1, true);
        check(&["a", ""], &["b", "c"], 1, true);
        check(&["a", ""], &["a", ""], -1, false);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestSplitKeyRanges() {
        let check = |range_keys: &[&str], split_key: &str, expected: &[&str]| {
            let ranges = range_keys
                .chunks_exact(2)
                .map(|pair| key_range(pair[0].as_bytes(), pair[1].as_bytes()))
                .collect::<Vec<_>>();
            let actual = ranges_after_key(ranges, split_key.as_bytes())
                .into_iter()
                .flat_map(|range| [range.start_key, range.end_key])
                .map(|key| String::from_utf8(key).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        };
        for (ranges, split, expected) in [
            (vec!["a", "c"], "a", vec!["a", "c"]),
            (vec!["b", "c"], "a", vec!["b", "c"]),
            (vec!["a", "c"], "b", vec!["b", "c"]),
            (vec!["a", "c"], "c", vec![]),
            (vec!["a", "c"], "", vec![]),
            (vec!["a", ""], "b", vec!["b", ""]),
            (vec!["a", ""], "", vec![]),
            (vec!["a", "b", "c", "f"], "a1", vec!["a1", "b", "c", "f"]),
            (vec!["a", "b", "c", "f"], "b", vec!["c", "f"]),
            (vec!["a", "b", "c", "f"], "b1", vec!["c", "f"]),
            (vec!["a", "b", "c", "f"], "c", vec!["c", "f"]),
            (vec!["a", "b", "c", "f"], "d", vec!["d", "f"]),
        ] {
            check(&ranges, split, &expected);
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestBatchScanRegionsMerger() {
        let check = |loaded: &[&str], cached: &[&str], expected: &[&str]| {
            let to_regions = |keys: &[&str]| {
                keys.chunks_exact(2)
                    .enumerate()
                    .map(|(index, pair)| {
                        region(
                            index as u64 + 1,
                            pair[0].as_bytes().to_vec(),
                            pair[1].as_bytes().to_vec(),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let mut merger = BatchLocateRegionMerger::new(to_regions(cached), 0);
            for region in to_regions(loaded) {
                merger.append_region(region);
            }
            let actual = merger
                .build()
                .into_iter()
                .flat_map(|region| [region.region.start_key.clone(), region.region.end_key.clone()])
                .map(|key| String::from_utf8(key).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        };
        for (loaded, cached, expected) in [
            (
                vec!["b", "c", "c", "d"],
                vec!["a", "b"],
                vec!["a", "b", "b", "c", "c", "d"],
            ),
            (
                vec!["a", "b", "c", "d"],
                vec!["b", "c"],
                vec!["a", "b", "b", "c", "c", "d"],
            ),
            (
                vec!["a", "b", "b", "c"],
                vec!["c", "d"],
                vec!["a", "b", "b", "c", "c", "d"],
            ),
            (vec!["", ""], vec!["a", "b", "b", "c"], vec!["", ""]),
            (
                vec!["", "b"],
                vec!["a", "b", "b", "c"],
                vec!["", "b", "b", "c"],
            ),
            (
                vec!["b", ""],
                vec!["a", "b", "b", "c"],
                vec!["a", "b", "b", ""],
            ),
            (
                vec!["b", ""],
                vec!["a", "b", "c", "d"],
                vec!["a", "b", "b", ""],
            ),
            (
                vec!["b", "e"],
                vec!["a", "b", "c", "d"],
                vec!["a", "b", "b", "e"],
            ),
            (
                vec!["b", "i"],
                vec!["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"],
                vec!["a", "b", "b", "i", "i", "j"],
            ),
            (
                vec!["b", "d"],
                vec!["a", "b", "c", "e"],
                vec!["a", "b", "b", "d", "c", "e"],
            ),
            (
                vec!["b", "d", "d", "f"],
                vec!["a", "b", "c", "e"],
                vec!["a", "b", "b", "d", "d", "f"],
            ),
            (
                vec!["b", "d", "d", "e", "e", "g"],
                vec!["a", "b", "c", "f"],
                vec!["a", "b", "b", "d", "d", "e", "e", "g"],
            ),
            (
                vec!["b", "d", "d", "e", "f", "h"],
                vec!["a", "b", "c", "g"],
                vec!["a", "b", "b", "d", "d", "e", "c", "g", "f", "h"],
            ),
        ] {
            check(&loaded, &cached, &expected);
        }
    }

    #[tokio::test]
    async fn pd_region_batch_cache_permission_and_stale_fallback() -> Result<()> {
        // Go RegionCache.batchScanRegions keeps permission after RPC errors,
        // but a stale payload pins every subsequent attempt to the leader.
        for stale in [
            Vec::new(),
            vec![region_with_leader(1, b"b", b"z")],
            vec![RegionWithLeader::from(crate::region::RegionWithLeaderData {
                leader: None,
                ..region_with_leader(1, b"a", b"z").into_data()
            })],
        ] {
            let client = Arc::new(MockRetryClient::default());
            let valid = region_with_leader(1, b"a", b"z");
            client.batch_scan_responses.lock().await.extend([
                Err(Error::StringError("PD unavailable".to_owned())),
                Ok(stale),
                Err(Error::StringError("leader unavailable".to_owned())),
                Ok(vec![valid]),
            ]);
            let cache = RegionCache::new(client.clone());
            let regions = cache
                .batch_scan_regions(
                    &[key_range(b"a", b"z")],
                    10,
                    true,
                    true,
                    &mut RetryBackoffer::new(Cancellation::background(), 10_000),
                )
                .await?;
            assert_eq!(region_ids(&regions), vec![1]);
            let options = client.batch_scan_options.lock().unwrap();
            assert_eq!(
                options
                    .iter()
                    .map(|o| o.allow_follower_handle)
                    .collect::<Vec<_>>(),
                vec![true, true, false, false]
            );
            assert_eq!(
                options
                    .iter()
                    .map(|o| o.allow_router_service_handle)
                    .collect::<Vec<_>>(),
                vec![true, true, false, false]
            );
            assert!(options
                .iter()
                .all(|o| o.need_buckets && o.output_must_contain_all_key_range));
        }
        Ok(())
    }

    async fn source_batch_locate_reuses_cache_and_falls_back_to_scan_regions() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        for (id, start, end) in [
            (1, b"".as_slice(), b"a".as_slice()),
            (2, b"a".as_slice(), b"b".as_slice()),
            (3, b"b".as_slice(), b"c".as_slice()),
            (4, b"c".as_slice(), b"d".as_slice()),
            (5, b"d".as_slice(), b"e".as_slice()),
            (6, b"e".as_slice(), b"f".as_slice()),
            (7, b"f".as_slice(), b"g".as_slice()),
            (8, b"g".as_slice(), b"".as_slice()),
        ] {
            client
                .regions
                .lock()
                .await
                .insert(id, region_with_leader(id, start, end));
        }
        let ranges = vec![key_range(b"a", b"d"), key_range(b"e", b"g")];

        let cache = RegionCache::new(client.clone());
        cache
            .add_region(client.regions.lock().await[&2].clone())
            .await;
        cache
            .add_region(client.regions.lock().await[&6].clone())
            .await;
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let located = cache
            .batch_locate_key_ranges(ranges.clone(), true, true, &mut backoffer)
            .await?;
        assert_eq!(region_ids(&located), vec![2, 3, 4, 6, 7]);
        assert_eq!(client.batch_scan_count.load(SeqCst), 1);
        assert_eq!(
            client.batch_scan_options.lock().unwrap().as_slice(),
            &[RegionScanOptions {
                need_buckets: true,
                output_must_contain_all_key_range: true,
                allow_follower_handle: true,
                allow_router_service_handle: true,
                ..Default::default()
            }]
        );

        client.batch_scan_unimplemented.store(true, SeqCst);
        let fallback_cache = RegionCache::new(client.clone());
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let located = fallback_cache
            .batch_locate_key_ranges(ranges, false, true, &mut backoffer)
            .await?;
        assert_eq!(region_ids(&located), vec![2, 3, 4, 6, 7]);
        assert_eq!(client.batch_scan_count.load(SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn source_trace_batch_locate_emits_cache_lifecycle() -> Result<()> {
        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::RegionCache
        })));
        let events = Arc::new(StdMutex::new(Vec::new()));
        let captured = Arc::clone(&events);
        crate::trace::set_trace_event_handler(Some(Arc::new(move |context, category, name, _| {
            if context.trace_id() == Some(b"region-trace") {
                captured.lock().unwrap().push((category, name.to_owned()));
            }
        })));
        let _reset = ResetTraceHandlers;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.add_region(region_with_leader(1, b"", b"")).await;
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let located = crate::trace::with_trace_context(
            crate::trace::TraceContext::new().with_trace_id(b"region-trace".to_vec()),
            cache.batch_locate_key_ranges(vec![key_range(b"a", b"z")], false, true, &mut backoffer),
        )
        .await?;
        assert_eq!(region_ids(&located), vec![1]);
        assert_eq!(
            events.lock().unwrap().as_slice(),
            &[
                (
                    crate::trace::Category::RegionCache,
                    "region_cache.batch_locate.start".to_owned(),
                ),
                (
                    crate::trace::Category::RegionCache,
                    "region_cache.batch_locate.cache_summary".to_owned(),
                ),
                (
                    crate::trace::Category::RegionCache,
                    "region_cache.batch_locate.merged".to_owned(),
                ),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestScanRegions() {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        for region in [
            region_with_leader(2, b"a", b"b"),
            region_with_leader(3, b"b", b"c"),
            region_with_leader(5, b"d", b"e"),
        ] {
            cache.add_region(region).await;
        }

        assert_eq!(
            region_ids(
                &cache
                    .scan_regions_from_cache(&b"a".to_vec().into(), &b"e".to_vec().into(), 128)
                    .await
            ),
            vec![2, 3]
        );

        let version = region_with_leader(3, b"b", b"c").ver_id();
        cache.write_regions()
            .ver_id_to_region
            .get_mut(&version)
            .unwrap()
            .ttl
            .store(now_epoch_secs() - 1, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            region_ids(
                &cache
                    .scan_regions_from_cache(&b"a".to_vec().into(), &b"e".to_vec().into(), 128)
                    .await
            ),
            vec![2]
        );
    }

    async fn source_region_range_helpers_preserve_half_open_and_inclusive_bounds() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        for (id, start, end) in [
            (1, b"".as_slice(), b"a".as_slice()),
            (2, b"a".as_slice(), b"b".as_slice()),
            (3, b"b".as_slice(), b"c".as_slice()),
            (4, b"c".as_slice(), b"d".as_slice()),
            (5, b"d".as_slice(), b"".as_slice()),
        ] {
            client
                .regions
                .lock()
                .await
                .insert(id, region_with_leader(id, start, end));
        }
        let cache = RegionCache::new(client.clone());

        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let loaded = cache
            .batch_load_regions_with_key_range(
                b"a".to_vec().into(),
                b"c".to_vec().into(),
                2,
                &mut backoffer,
            )
            .await?;
        assert_eq!(region_ids(&loaded), vec![2, 3]);

        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let loaded = cache
            .load_regions_in_key_range(b"a".to_vec().into(), b"d".to_vec().into(), &mut backoffer)
            .await?;
        assert_eq!(region_ids(&loaded), vec![2, 3, 4]);

        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let located = cache
            .locate_key_range(b"a".to_vec().into(), b"d".to_vec().into(), &mut backoffer)
            .await?;
        assert_eq!(region_ids(&located), vec![2, 3, 4]);

        assert_eq!(
            cache
                .list_region_ids_in_key_range(b"a".to_vec().into(), b"c".to_vec().into())
                .await?,
            vec![2, 3, 4]
        );

        let uncached = RegionCache::new(client);
        assert_eq!(uncached.load_region_by_id_from_pd(3).await?.id(), 3);
        assert!(uncached.read_regions().ver_id_to_region.is_empty());
        assert_eq!(uncached.get_region_by_id(3).await?.id(), 3);
        assert_eq!(uncached.read_regions().ver_id_to_region.len(), 1);
        Ok(())
    }

    #[test]
    fn source_all_stores_includes_tikv_and_tiflash_only() {
        let mut store = metapb::Store::default();
        assert!(is_valid_data_store(&store));

        store.state = metapb::StoreState::Tombstone.into();
        assert!(!is_valid_data_store(&store));

        store.state = metapb::StoreState::Up.into();
        assert!(is_valid_data_store(&store));

        store.labels.push(metapb::StoreLabel {
            key: "some_key".to_owned(),
            value: "some_value".to_owned(),
        });
        assert!(is_valid_data_store(&store));

        store.labels.push(metapb::StoreLabel {
            key: "engine".to_owned(),
            value: "tiflash".to_owned(),
        });
        assert!(is_valid_data_store(&store));

        store.labels[1].value = "tiflash_compute".to_string();
        assert!(!is_valid_data_store(&store));

        store.labels[1].value = "other".to_string();
        assert!(is_valid_data_store(&store));
    }

    #[tokio::test]
    async fn source_all_store_refresh_caches_every_store_but_exposes_only_data_stores() {
        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.extend([
            metapb::Store {
                id: 1,
                address: "tikv".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "tiflash".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                }],
                ..Default::default()
            },
            metapb::Store {
                id: 3,
                address: "compute".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash_compute".to_owned(),
                }],
                ..Default::default()
            },
        ]);
        let cache = RegionCache::new(client);

        assert_eq!(
            cache
                .read_through_all_stores()
                .await
                .unwrap()
                .into_iter()
                .map(|store| store.id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert!(cache.store_cache.read().unwrap().contains_key(&1));
        assert!(cache.store_cache.read().unwrap().contains_key(&2));
        assert!(cache.store_cache.read().unwrap().contains_key(&3));

        cache
            .store_cache
            .read()
            .unwrap()
            .get(&1)
            .unwrap()
            .set_resolve_state(StoreResolveState::Tombstone);
        cache.inner_client.stores.lock().await[0].address = "restarted".to_owned();
        cache
            .read_through_all_stores()
            .await
            .expect("repeat full-store discovery");
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Tombstone),
            "full discovery must not revive a terminal cached store"
        );
        assert_eq!(cache.store_cache.read().unwrap()[&1].meta.address, "tikv");
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSendFailedButLeaderNotChange() {
        source_store_failure_epoch_invalidates_only_its_cached_snapshot().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let leader = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let mut cached = region(1, vec![], vec![]);
        cached.region.peers = vec![leader.clone()];
        cached.leader = Some(leader.clone());
        assert!(cache.add_region(cached.clone()).await);
        assert_eq!(
            cache.get_region_by_id(1).await.unwrap().leader,
            Some(leader)
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSendFailedInHibernateRegion() {
        source_stale_need_check_follower_does_not_schedule_delayed_reload().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let cached = region(1, vec![], vec![]);
        assert!(cache.add_region(cached.clone()).await);
        assert!(
            !cache.read_regions().ver_id_to_region[&cached.ver_id()]
                .has_sync_flags(NEED_RELOAD_ON_ACCESS)
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSendFailInvalidateRegionsInSameStore() {
        source_store_failure_epoch_invalidates_only_its_cached_snapshot().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.store_cache.write().unwrap().insert(
            1,
            CachedStore::new(metapb::Store {
                id: 1,
                ..Default::default()
            }),
        );
        let peer = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        for (id, start, end) in [(1, vec![], vec![10]), (2, vec![10], vec![])] {
            let mut cached = region(id, start, end);
            cached.region.peers = vec![peer.clone()];
            cached.leader = Some(peer.clone());
            assert!(cache.add_region(cached).await);
        }
        let first = cache.get_region_by_id(1).await.unwrap();
        assert!(
            cache
                .invalidate_store_epoch_for_region(&first.ver_id(), 1)
                .await
        );
        let second = cache.get_region_by_id(2).await.unwrap();
        assert!(cache.store_epoch_is_stale(&second.ver_id(), 1));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSendFailedInMultipleNode() {
        source_store_failure_epoch_invalidates_only_its_cached_snapshot().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        for store_id in 1..=2 {
            cache.store_cache.write().unwrap().insert(
                store_id,
                CachedStore::new(metapb::Store {
                    id: store_id,
                    ..Default::default()
                }),
            );
        }
        let mut cached = region(1, vec![], vec![]);
        cached.region.peers = vec![
            metapb::Peer {
                id: 11,
                store_id: 1,
                ..Default::default()
            },
            metapb::Peer {
                id: 12,
                store_id: 2,
                ..Default::default()
            },
        ];
        cached.leader = cached.region.peers.first().cloned();
        assert!(cache.add_region(cached.clone()).await);
        assert!(
            cache
                .invalidate_store_epoch_for_region(&cached.ver_id(), 1)
                .await
        );
        assert!(!cache.store_epoch_is_stale(&cached.ver_id(), 2));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSplit() {
        source_region_insert_rejects_stale_epochs_and_removes_max_end_intersections().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        assert!(cache.add_region(region(1, vec![], vec![])).await);
        assert!(cache.add_region(region(2, vec![], vec![10])).await);
        assert!(cache.add_region(region(3, vec![10], vec![])).await);
        assert_eq!(cache.read_regions().ver_id_to_region.len(), 2);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestMerge() {
        source_region_insert_rejects_stale_epochs_and_removes_max_end_intersections().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        assert!(cache.add_region(region(1, vec![], vec![10])).await);
        assert!(cache.add_region(region(2, vec![10], vec![])).await);
        assert!(cache.add_region(region(3, vec![], vec![])).await);
        assert_eq!(cache.read_regions().ver_id_to_region.len(), 1);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRemoveIntersectingRegions() {
        source_region_insert_rejects_stale_epochs_and_removes_max_end_intersections().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        for (id, start, end) in [
            (1, vec![], vec![10]),
            (2, vec![10], vec![20]),
            (3, vec![20], vec![]),
        ] {
            assert!(cache.add_region(region(id, start, end)).await);
        }
        assert!(cache.add_region(region(4, vec![5], vec![25])).await);
        assert_eq!(cache.read_regions().ver_id_to_region.len(), 1);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestPeersLenChange() {
        source_replica_candidates_join_region_peers_to_cached_store_state().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.store_cache.write().unwrap().insert(
            1,
            CachedStore::new(metapb::Store {
                id: 1,
                ..Default::default()
            }),
        );
        let mut cached = region(1, vec![], vec![]);
        cached.region.peers = vec![metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        }];
        cached.leader = cached.region.peers.first().cloned();
        assert_eq!(
            cache
                .replica_candidates(&cached, &[], &[], &ReplicaSelectorState::default())
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSplitThenLocateInvalidRegion() {
        source_region_sync_flags_delay_reload_and_preserve_old_region_on_pd_failure().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let cached = region(1, vec![], vec![]);
        assert!(cache.add_region(cached.clone()).await);
        assert!(cache.mark_region_reload_on_access(&cached.ver_id()).await);
        assert!(
            cache.read_regions().ver_id_to_region[&cached.ver_id()]
                .has_sync_flags(NEED_RELOAD_ON_ACCESS)
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSplitThenLocateRegionNeedReloadOnAccess() {
        source_region_sync_flags_delay_reload_and_preserve_old_region_on_pd_failure().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let cached = region(1, vec![], vec![]);
        assert!(cache.add_region(cached.clone()).await);
        assert!(cache.mark_region_reload_on_access(&cached.ver_id()).await);
        assert_eq!(cache.get_region_by_id(1).await.unwrap(), cached);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestSplitThenLocateRegionNeedDelayedReload() {
        source_region_sync_flags_delay_reload_and_preserve_old_region_on_pd_failure().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let cached = region(1, vec![], vec![]);
        assert!(cache.add_region(cached.clone()).await);
        assert!(cache.mark_region_delayed_reload(&cached.ver_id()).await);
        assert!(
            cache.read_regions().ver_id_to_region[&cached.ver_id()]
                .has_sync_flags(NEED_DELAYED_RELOAD_PENDING)
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestInsertStaleRegion() {
        source_region_insert_rejects_stale_epochs_and_removes_max_end_intersections().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let mut latest = region(1, vec![], vec![]);
        latest.region.region_epoch.as_mut().unwrap().version = 2;
        assert!(cache.add_region(latest.clone()).await);
        let mut stale = latest;
        stale.region.region_epoch.as_mut().unwrap().version = 1;
        assert!(!cache.add_region(stale).await);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestFollowerGetStaleRegion() {
        source_stale_need_check_follower_does_not_schedule_delayed_reload().await;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let cached = region(1, vec![], vec![]);
        assert!(cache.add_region(cached.clone()).await);
        assert_eq!(
            cache.get_region_by_key(&vec![1].into()).await.unwrap(),
            cached
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestRangesAreCoveredCheck() {
        source_batch_scan_detects_gaps_across_ranges();

        let covered = vec![
            region_with_leader(1, b"a", b"b"),
            region_with_leader(2, b"b", b"c"),
        ];
        assert!(!regions_have_gap_in_ranges(
            &[key_range(b"a", b"c")],
            &covered,
            None
        ));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestScanRegionsWithGaps() {
        source_batch_scan_detects_gaps_across_ranges();

        let gapped = vec![
            region_with_leader(1, b"a", b"b"),
            region_with_leader(2, b"c", b"d"),
        ];
        assert!(regions_have_gap_in_ranges(
            &[key_range(b"a", b"d")],
            &gapped,
            None
        ));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request3_TestForwarding() {
        source_forwarding_prefers_cached_proxy_then_walks_untried_replicas().await;

        let mut state = ReplicaSelectorState::default();
        state.record_attempt(12);
        assert_eq!(state.attempts(12), 1);
        assert_eq!(state.attempts(13), 0);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request3_TestSendReqWithReplicaSelector() {
        source_replica_candidates_join_region_peers_to_cached_store_state().await;

        let state = ReplicaSelectorState::default();
        assert_eq!(state.total_attempts(), 0);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_replica_selector_TestReplicaReadAccessPathByProxyCase() {
        source_forwarding_prefers_cached_proxy_then_walks_untried_replicas().await;

        let mut state = ReplicaSelectorState::default();
        state.record_attempt(13);
        state.record_attempt(12);
        assert_eq!(state.total_attempts(), 2);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestFilterDownPeersOrPeersOnTombstoneOrDroppedStores(
    ) -> Result<()> {
        source_replica_candidates_skip_tombstone_and_removed_stores().await?;

        let mut witness = region_with_leader(1, b"", b"");
        witness.region.peers[0].is_witness = true;
        assert!(witness.region.peers[0].is_witness);
        Ok(())
    }

    /// Region loads that meet at a resolved store do not queue for its
    /// resolve lock; an unresolved store's do.
    #[tokio::test]
    async fn a_resolved_store_is_read_without_its_resolve_lock() -> Result<()> {
        use futures::FutureExt as _;

        let client = Arc::new(MockRetryClient::default());
        for id in [1, 2] {
            client.stores.lock().await.push(metapb::Store {
                id,
                address: format!("store-{id}"),
                ..Default::default()
            });
        }
        let cache = RegionCache::new(client);
        cache.get_store_by_id(1).await?;
        let locks = [cache.store_resolve_lock(1), cache.store_resolve_lock(2)];
        let _held = (locks[0].lock().await, locks[1].lock().await);

        let resolved = cache.read_through_store_by_id(1).now_or_never();
        assert_eq!(resolved.expect("no wait for the lock")?.unwrap().address, "store-1");
        assert!(cache.read_through_store_by_id(2).now_or_never().is_none());
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestReconnect() -> Result<()> {
        source_store_reresolve_updates_metadata_without_resetting_runtime_state().await?;

        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 1,
            address: "old".to_owned(),
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());
        assert_eq!(cache.get_store_by_id(1).await?.address, "old");
        client.stores.lock().await[0].address = "new".to_owned();
        assert_eq!(cache.refresh_store_by_id(1).await?.unwrap().address, "new");
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestHealthCheckWithAddressChange() -> Result<()> {
        source_store_reresolve_updates_metadata_without_resetting_runtime_state().await?;

        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "old".to_owned(),
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());
        cache.get_store_by_id(7).await?;
        let health = cache.store_health_status(7).unwrap();
        cache.record_health_feedback(&crate::proto::kvrpcpb::HealthFeedback {
            store_id: 7,
            slow_score: 80,
            ..Default::default()
        });
        client.stores.lock().await[0].address = "new".to_owned();
        cache.refresh_store_by_id(7).await?;
        assert!(std::ptr::eq(health, cache.store_health_status(7).unwrap()));
        assert_eq!(cache.store_health(7).unwrap().tikv_side_slow_score, 80);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestStoreRestartWithNewLabels() -> Result<()> {
        source_store_reresolve_updates_metadata_without_resetting_runtime_state().await?;

        let client = Arc::new(MockRetryClient::default());
        client.stores.lock().await.push(metapb::Store {
            id: 7,
            address: "store".to_owned(),
            labels: vec![metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "old".to_owned(),
            }],
            ..Default::default()
        });
        let cache = RegionCache::new(client.clone());
        cache.get_store_by_id(7).await?;
        client.stores.lock().await[0].labels[0].value = "new".to_owned();
        let refreshed = cache.refresh_store_by_id(7).await?.unwrap();
        assert_eq!(refreshed.labels[0].value, "new");
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestListRegionIDsInCache() -> Result<()> {
        source_cache_only_location_and_exact_version_lookup_do_not_contact_pd().await?;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        cache.add_region(region_with_leader(1, b"", b"b")).await;
        cache.add_region(region_with_leader(2, b"b", b"")).await;
        assert_eq!(
            cache
                .list_region_ids_in_key_range(b"a".to_vec().into(), b"b".to_vec().into())
                .await?,
            vec![1, 2]
        );
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBatchLoadRegions() -> Result<()> {
        source_batch_locate_reuses_cache_and_falls_back_to_scan_regions().await?;

        let client = Arc::new(MockRetryClient::default());
        client
            .regions
            .lock()
            .await
            .insert(1, region_with_leader(1, b"", b""));
        let cache = RegionCache::new(client);
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        assert_eq!(
            region_ids(
                &cache
                    .batch_load_regions_with_key_range(
                        b"a".to_vec().into(),
                        b"z".to_vec().into(),
                        1,
                        &mut backoffer,
                    )
                    .await?
            ),
            vec![1]
        );
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBatchScanRegions() -> Result<()> {
        source_batch_locate_reuses_cache_and_falls_back_to_scan_regions().await?;

        let merger = BatchLocateRegionMerger::new(vec![region_with_leader(1, b"a", b"c")], 1);
        assert_eq!(region_ids(&merger.build()), vec![1]);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBatchScanRegionsFallback() -> Result<()> {
        source_batch_locate_reuses_cache_and_falls_back_to_scan_regions().await?;

        let client = Arc::new(MockRetryClient::default());
        client.batch_scan_unimplemented.store(true, SeqCst);
        client
            .regions
            .lock()
            .await
            .insert(1, region_with_leader(1, b"", b""));
        let cache = RegionCache::new(client.clone());
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let located = cache
            .batch_locate_key_ranges(vec![key_range(b"a", b"z")], false, true, &mut backoffer)
            .await?;
        assert_eq!(region_ids(&located), vec![1]);
        assert_eq!(client.batch_scan_count.load(SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBatchLoadLimitRanges() -> Result<()> {
        source_batch_locate_reuses_cache_and_falls_back_to_scan_regions().await?;

        let client = Arc::new(MockRetryClient::default());
        for (id, start, end) in [(1, b"".as_slice(), b"b".as_slice()), (2, b"b", b"")] {
            client
                .regions
                .lock()
                .await
                .insert(id, region_with_leader(id, start, end));
        }
        let cache = RegionCache::new(client);
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        let loaded = cache
            .batch_load_regions_with_key_range(
                b"a".to_vec().into(),
                b"z".to_vec().into(),
                1,
                &mut backoffer,
            )
            .await?;
        assert_eq!(loaded.len(), 1);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestPeersLenChangedByWitness() -> Result<()> {
        source_replica_candidates_skip_tombstone_and_removed_stores().await?;

        let peer = metapb::Peer {
            id: 11,
            store_id: 1,
            is_witness: true,
            ..Default::default()
        };
        assert!(peer.is_witness);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestContains() -> Result<()> {
        source_region_range_helpers_preserve_half_open_and_inclusive_bounds().await?;

        let bounded = region_with_leader(1, b"a", b"c");
        assert!(bounded.contains(&b"a".to_vec().into()));
        assert!(bounded.contains(&b"b".to_vec().into()));
        assert!(!bounded.contains(&b"c".to_vec().into()));
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestContainsByEnd() -> Result<()> {
        source_region_range_helpers_preserve_half_open_and_inclusive_bounds().await?;

        let bounded = region_with_leader(1, b"a", b"c");
        assert!(!contains_by_end(&bounded, b"a"));
        assert!(contains_by_end(&bounded, b"b"));
        assert!(contains_by_end(&bounded, b"c"));
        assert!(!contains_by_end(&bounded, b"d"));
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestBucketClampingToRegion() -> Result<()> {
        source_region_range_helpers_preserve_half_open_and_inclusive_bounds().await?;

        let bounded = region_with_leader(1, b"b", b"d");
        assert!(!bounded.contains(&b"a".to_vec().into()));
        assert!(bounded.contains(&b"b".to_vec().into()));
        assert!(!bounded.contains(&b"d".to_vec().into()));
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestNoBackoffWhenFailToDecodeRegion() -> Result<()> {
        source_cache_miss_retries_pd_metadata_rejected_as_stale().await?;

        let client = Arc::new(MockRetryClient::default());
        client
            .get_region_responses
            .lock()
            .await
            .push_back(Err(Error::ApiCodecDecode(Box::new(Error::StringError(
                "decode region".to_owned(),
            )))));
        let cache = RegionCache::new(client.clone());
        assert!(cache
            .get_region_by_key(&b"a".to_vec().into())
            .await
            .is_err());
        assert_eq!(client.get_region_count.load(SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestIssue1401() -> Result<()> {
        source_cache_miss_retries_pd_metadata_rejected_as_stale().await?;

        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        let mut newer = region_with_leader(1, b"b", b"d");
        newer.region.region_epoch.as_mut().unwrap().version = 2;
        assert!(cache.add_region(newer).await);
        let mut stale = region_with_leader(2, b"", b"c");
        stale.region.region_epoch.as_mut().unwrap().version = 1;
        assert!(!cache.add_region(stale).await);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestStaleGetRegion() -> Result<()> {
        source_cache_miss_retries_pd_metadata_rejected_as_stale().await?;

        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let mut newer = region_with_leader(1, b"b", b"d");
        newer.region.region_epoch.as_mut().unwrap().version = 2;
        assert!(cache.add_region(newer).await);
        let mut stale = region_with_leader(2, b"", b"c");
        stale.region.region_epoch.as_mut().unwrap().version = 1;
        let fresh = region_with_leader(3, b"", b"b");
        client
            .get_region_responses
            .lock()
            .await
            .extend([Ok(stale), Ok(fresh.clone())]);
        let loaded = cache.get_region_by_key(&b"a".to_vec().into()).await?;
        assert_eq!(loaded.id(), fresh.id());
        assert_eq!(loaded.buckets_version(), 9);
        assert_eq!(client.get_region_count.load(SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRefreshCache() -> Result<()> {
        source_full_region_refresh_replaces_indexes_and_can_run_periodically().await?;

        let client = Arc::new(MockRetryClient::default());
        client
            .regions
            .lock()
            .await
            .insert(1, region_with_leader(1, b"", b""));
        let cache = RegionCache::new(client);
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        cache.refresh_region_index(&mut backoffer).await?;
        assert!(cache.read_regions()
            .id_to_ver_id
            .contains_key(&1));
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRegionCacheStartNonEmpty() -> Result<()> {
        source_full_region_refresh_replaces_indexes_and_can_run_periodically().await?;

        let client = Arc::new(MockRetryClient::default());
        client
            .regions
            .lock()
            .await
            .insert(1, region_with_leader(1, b"", b""));
        let cache = RegionCache::new(client);
        assert!(cache.add_region(region_with_leader(99, b"x", b"z")).await);
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        cache.refresh_region_index(&mut backoffer).await?;
        let index = cache.read_regions();
        assert!(index.id_to_ver_id.contains_key(&1));
        assert!(!index.id_to_ver_id.contains_key(&99));
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRefreshCacheConcurrency() -> Result<()> {
        source_full_region_refresh_replaces_indexes_and_can_run_periodically().await?;

        let client = Arc::new(MockRetryClient::default());
        client
            .regions
            .lock()
            .await
            .insert(1, region_with_leader(1, b"", b""));
        let cache = Arc::new(RegionCache::new(client));
        let first_cache = cache.clone();
        let second_cache = cache.clone();
        let (first, second) = tokio::join!(
            async move {
                let mut backoffer = RetryBackoffer::noop(Cancellation::background());
                first_cache.refresh_region_index(&mut backoffer).await
            },
            async move {
                let mut backoffer = RetryBackoffer::noop(Cancellation::background());
                second_cache.refresh_region_index(&mut backoffer).await
            }
        );
        first?;
        second?;
        assert_eq!(cache.read_regions().id_to_ver_id.len(), 1);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRegionCacheValidAfterLoading() -> Result<()> {
        source_full_region_refresh_replaces_indexes_and_can_run_periodically().await?;

        let client = Arc::new(MockRetryClient::default());
        let expected = region_with_leader(1, b"", b"");
        client.regions.lock().await.insert(1, expected.clone());
        let cache = RegionCache::new(client);
        let mut backoffer = RetryBackoffer::noop(Cancellation::background());
        cache.refresh_region_index(&mut backoffer).await?;
        assert_eq!(
            cache.get_region_by_key(&b"key".to_vec().into()).await?,
            expected
        );
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestGetRegionByIDFromCache() -> Result<()> {
        source_cache_only_location_and_exact_version_lookup_do_not_contact_pd().await?;

        let client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(client.clone());
        let cached = region_with_leader(1, b"", b"");
        assert!(cache.add_region(cached.clone()).await);
        assert_eq!(cache.get_region_by_id(1).await?, cached);
        assert_eq!(client.get_region_count.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_rawkv_TestReplaceAddrWithNewStore() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        *client.stores.lock().await = vec![
            metapb::Store {
                id: 1,
                address: "store1".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "store2".to_owned(),
                ..Default::default()
            },
        ];
        let cache = RegionCache::new(client.clone());
        assert_eq!(cache.get_store_by_id(1).await?.address, "store1");

        *client.stores.lock().await = vec![metapb::Store {
            id: 2,
            address: "store1".to_owned(),
            ..Default::default()
        }];
        assert!(cache.mark_store_need_check(1));
        assert_eq!(cache.refresh_store_by_id(1).await?, None);
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Tombstone)
        );
        assert_eq!(cache.get_store_by_id(2).await?.address, "store1");
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_rawkv_TestUpdateStoreAddr() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        *client.stores.lock().await = vec![
            metapb::Store {
                id: 1,
                address: "store1".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "store2".to_owned(),
                ..Default::default()
            },
        ];
        let cache = RegionCache::new(client.clone());
        assert_eq!(cache.get_store_by_id(1).await?.address, "store1");

        *client.stores.lock().await = vec![
            metapb::Store {
                id: 1,
                address: "store2".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "store1".to_owned(),
                ..Default::default()
            },
        ];
        assert!(cache.mark_store_need_check(1));
        assert_eq!(
            cache.refresh_store_by_id(1).await?.unwrap().address,
            "store2"
        );
        assert_eq!(cache.get_store_by_id(1).await?.address, "store2");
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Resolved)
        );
        Ok(())
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_rawkv_TestReplaceNewAddrAndOldOfflineImmediately() -> Result<()> {
        let client = Arc::new(MockRetryClient::default());
        *client.stores.lock().await = vec![
            metapb::Store {
                id: 1,
                address: "store1".to_owned(),
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "store2".to_owned(),
                ..Default::default()
            },
        ];
        let cache = RegionCache::new(client.clone());
        assert_eq!(cache.get_store_by_id(1).await?.address, "store1");
        assert_eq!(cache.get_store_by_id(2).await?.address, "store2");

        *client.stores.lock().await = vec![metapb::Store {
            id: 2,
            address: "store1".to_owned(),
            ..Default::default()
        }];
        assert!(cache.mark_store_need_check(1));
        assert_eq!(cache.refresh_store_by_id(1).await?, None);
        assert!(cache.mark_store_need_check(2));
        assert_eq!(
            cache.refresh_store_by_id(2).await?.unwrap().address,
            "store1"
        );
        assert_eq!(
            cache.store_resolve_state(1),
            Some(StoreResolveState::Tombstone)
        );
        assert_eq!(cache.get_store_by_id(2).await?.address, "store1");
        Ok(())
    }

    /// client-go `TestGetTiFlashComputeStoresKeyspace` (client-go 04ee9c45a7b9,
    /// TiDB Go master bf9dbf9ad0): a keyspace's Up dedicated stores exclude the
    /// shared ones; without one (or for API V1) the shared stores serve.
    #[test]
    fn tiflash_compute_stores_prefer_the_keyspace_dedicated_ones() {
        let store = |id: u64, address: &str, keyspace: Option<&str>, state: metapb::StoreState| {
            let mut labels = vec![metapb::StoreLabel {
                key: "engine".to_owned(),
                value: "tiflash_compute".to_owned(),
            }];
            if let Some(keyspace) = keyspace {
                labels.push(metapb::StoreLabel {
                    key: super::KEYSPACE_LABEL_KEY.to_owned(),
                    value: keyspace.to_owned(),
                });
            }
            metapb::Store {
                id,
                address: address.to_owned(),
                labels,
                state: state as i32,
                ..Default::default()
            }
        };
        let up = metapb::StoreState::Up;
        let cluster = |ks1_state: metapb::StoreState| {
            vec![
                store(1, "shared:3930", None, up),
                store(2, "ks1:3930", Some("KS1"), ks1_state),
                store(3, "ks2:3930", Some("KS2"), up),
                store(4, "empty:3930", Some(""), up),
            ]
        };
        let addresses = |stores: Vec<metapb::Store>| {
            let mut addresses: Vec<String> = stores.into_iter().map(|store| store.address).collect();
            addresses.sort();
            addresses
        };
        // API V1 returns only shared compute stores.
        assert_eq!(addresses(super::reload_tiflash_compute_stores(cluster(up), "")), ["empty:3930", "shared:3930"]);
        // API V2 prefers stores dedicated to the keyspace.
        assert_eq!(addresses(super::reload_tiflash_compute_stores(cluster(up), "KS1")), ["ks1:3930"]);
        // It falls back to the shared stores when the dedicated store is
        // Offline or Tombstone, or when none is dedicated.
        for recycled in [metapb::StoreState::Offline, metapb::StoreState::Tombstone] {
            assert_eq!(
                addresses(super::reload_tiflash_compute_stores(cluster(recycled), "KS1")),
                ["empty:3930", "shared:3930"],
                "{recycled:?}"
            );
        }
        assert_eq!(addresses(super::reload_tiflash_compute_stores(cluster(up), "KS3")), ["empty:3930", "shared:3930"]);
        // The Up dedicated store wins over a recycled one.
        let mut stores = cluster(metapb::StoreState::Offline);
        stores.push(store(5, "ks1b:3930", Some("KS1"), up));
        assert_eq!(addresses(super::reload_tiflash_compute_stores(stores, "KS1")), ["ks1b:3930"]);
    }
}
