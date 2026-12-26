// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `tikv/gc.go`'s lock resolution: every lock of a range at or
//! below a version is resolved region by region through a
//! [`RegionLockResolver`] -- the store's own ([`BaseRegionLockResolver`]),
//! the GC worker's, or a test's.
//!
//! client-go's `RegionLockResolver.GetStore` is absent: a trait object here
//! cannot name the store's PD client type, and callers that need the store
//! hold it themselves.

use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;

use super::lock::LockResolver;
pub use super::lock::SharedBackoffer;
use super::range_task::TaskStat;
use super::Client;
use crate::async_util::Cancellation;
use crate::pd::PdClient;
use crate::proto::kvrpcpb;
use crate::region::{RegionVerId, RegionWithLeader};
use crate::request::{EncodeKeyspace, KeyMode, PlanBuilder};
use crate::retry::{RetryBackoffer, BO_REGION_MISS, BO_TXN_LOCK};
use crate::tikv::READ_TIMEOUT_MEDIUM;
use crate::{Error, Key, Result};

/// client-go `gcResolveLockMaxBackoff`, in milliseconds.
const GC_RESOLVE_LOCK_MAX_BACKOFF: u64 = 100_000;

/// client-go `locate.KeyLocation`: a region and its bounds, as the client
/// sees them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyLocation {
    /// `Region`.
    pub region: RegionVerId,
    /// `StartKey`.
    pub start_key: Vec<u8>,
    /// `EndKey`; empty is the keyspace's end.
    pub end_key: Vec<u8>,
}

impl KeyLocation {
    /// client-go `KeyLocation.Contains`.
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start_key.as_slice() <= key
            && (self.end_key.is_empty() || key < self.end_key.as_slice())
    }
}

/// client-go `RegionLockResolver`: how `ResolveLocksForRange` scans and
/// resolves one region's locks.
#[async_trait]
pub trait RegionLockResolver: Send + Sync {
    /// `Identifier`: the name of this resolver.
    fn identifier(&self) -> String;

    /// `ResolveLocksInOneRegion`: resolves `locks` (sorted by key) of the
    /// region at `location`, answering the location the locks were resolved
    /// in, or `None` when they no longer share one region and the caller
    /// must scan again.
    async fn resolve_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        locks: Vec<kvrpcpb::LockInfo>,
        location: Option<KeyLocation>,
    ) -> Result<Option<KeyLocation>>;

    /// `ScanLocksInOneRegion`: the locks at or below `max_version` from `key`
    /// to `end_key` (empty: no bound) within the first region the range
    /// touches, at most `scan_limit`, and that region's location.
    async fn scan_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        key: &[u8],
        end_key: &[u8],
        max_version: u64,
        scan_limit: u32,
    ) -> Result<(Vec<kvrpcpb::LockInfo>, Option<KeyLocation>)>;
}

/// client-go `BaseRegionLockResolver`: scans with `CmdScanLock` and resolves
/// with the store's lock resolver (`BatchResolveLocks`).
pub struct BaseRegionLockResolver<PdC: PdClient> {
    identifier: String,
    store: Client<PdC>,
}

impl<PdC: PdClient> BaseRegionLockResolver<PdC> {
    /// client-go `NewRegionLockResolver(identifier, store)`.
    pub fn new(identifier: impl Into<String>, store: Client<PdC>) -> Self {
        Self {
            identifier: identifier.into(),
            store,
        }
    }

    /// The store this resolver works on.
    pub fn store(&self) -> &Client<PdC> {
        &self.store
    }

    /// Go `CodecPDClient.decodeRegionKeyInPlace`: clip region bounds to
    /// the store's keyspace before returning logical keys to the resolver.
    fn location(&self, region: &RegionWithLeader) -> Result<KeyLocation> {
        let (start_key, end_key) = match self.store.keyspace() {
            crate::request::Keyspace::Disable
            | crate::request::Keyspace::V1Ttl
            | crate::request::Keyspace::ApiV2NoPrefix => (
                region.region.start_key.clone(),
                region.region.end_key.clone(),
            ),
            crate::request::Keyspace::Enable { keyspace_id } => {
                crate::request::ApiV2Codec::new(KeyMode::Txn, keyspace_id)?
                    .decode_range(&region.region.start_key, &region.region.end_key)?
            }
        };
        Ok(KeyLocation {
            region: region.ver_id(),
            start_key,
            end_key,
        })
    }

    async fn locate_key(&self, key: &[u8]) -> Result<RegionWithLeader> {
        let encoded = Key::from(key.to_vec()).encode_keyspace(self.store.keyspace(), KeyMode::Txn);
        self.store.pd_client().region_for_key(&encoded).await
    }
}

#[async_trait]
impl<PdC: PdClient> RegionLockResolver for BaseRegionLockResolver<PdC> {
    fn identifier(&self) -> String {
        self.identifier.clone()
    }

    /// client-go `batchResolveLocksInOneRegion`.
    async fn resolve_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        locks: Vec<kvrpcpb::LockInfo>,
        location: Option<KeyLocation>,
    ) -> Result<Option<KeyLocation>> {
        let Some(mut resolved_location) = location else {
            return Ok(None);
        };
        // `BatchResolveLocks` of no lock succeeds at once.
        if locks.is_empty() {
            return Ok(Some(resolved_location));
        }
        let pd = self.store.pd_client();
        // client-go's codec client adds the keyspace prefix to each request;
        // the lock resolver takes the keys as the store has them.
        let store_locks = locks.clone().encode_keyspace(self.store.keyspace(), KeyMode::Txn);
        loop {
            // client-go sends to the location's region at its epoch; a region
            // that left the cache answers a region error.
            let region = match pd.region_for_id(resolved_location.region.id).await {
                Ok(region) => Some(region),
                // PD does not know the region: it was merged away.
                Err(Error::RegionNotFoundInResponse { .. }) => None,
                Err(error) => return Err(error),
            };
            let resolved = if let Some(region) =
                region.filter(|region| region.ver_id() == resolved_location.region)
            {
                LockResolver::new(self.store.lock_resolver_context())
                    .batch_resolve_locks(
                        bo,
                        pd.clone(),
                        self.store.keyspace(),
                        self.store.keyspace_name(),
                        store_locks.clone(),
                        region,
                    )
                    .await?
            } else {
                bo.lock().await.backoff(BO_REGION_MISS, "epoch_not_match:<> ".to_owned()).await?;
                false
            };
            if resolved {
                return Ok(Some(resolved_location));
            }
            bo.lock()
                .await
                .backoff(BO_TXN_LOCK, format!("remain locks: {}", locks.len()))
                .await?;
            let region = self.locate_key(&locks[0].key).await?;
            let location = self.location(&region)?;
            if location.contains(&locks[locks.len() - 1].key) {
                resolved_location = location;
            } else {
                return Ok(None);
            }
        }
    }

    /// client-go `scanLocksInOneRegionWithRange`.
    async fn scan_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        key: &[u8],
        end_key: &[u8],
        max_version: u64,
        scan_limit: u32,
    ) -> Result<(Vec<kvrpcpb::LockInfo>, Option<KeyLocation>)> {
        let keyspace = self.store.keyspace();
        loop {
            let region = self.locate_key(key).await?;
            let location = self.location(&region)?;
            let mut req_end_key = location.end_key.clone();
            if !end_key.is_empty() && (req_end_key.is_empty() || end_key < req_end_key.as_slice()) {
                req_end_key = end_key.to_vec();
            }
            // Go `codecV2.EncodeRequest(CmdScanLock)` also bounds an empty
            // end at the next keyspace prefix, rather than scanning tenants.
            let (start_key, end_key) = match keyspace {
                crate::request::Keyspace::Disable
                | crate::request::Keyspace::V1Ttl
                | crate::request::Keyspace::ApiV2NoPrefix => (key.to_vec(), req_end_key),
                crate::request::Keyspace::Enable { keyspace_id } => {
                    crate::request::ApiV2Codec::new(KeyMode::Txn, keyspace_id)?
                        .encode_range(key, &req_end_key)
                }
            };
            let request = kvrpcpb::ScanLockRequest {
                max_version,
                limit: scan_limit,
                start_key,
                end_key,
                ..kvrpcpb::ScanLockRequest::default()
            };
            let sent = PlanBuilder::new(self.store.pd_client(), keyspace, request)
                .keyspace_name_option(self.store.keyspace_name())
                .validate_read_timestamp(self.store.read_timestamp_validator(), max_version, false, "".into())
                .send_req(region, bo, READ_TIMEOUT_MEDIUM)
                .await;
            let response: kvrpcpb::ScanLockResponse = match sent {
                Ok(response) => response,
                Err(Error::RegionError(region_error)) => {
                    let reason = crate::error::protobuf_text(&*region_error).to_string();
                    bo.lock().await.backoff(BO_REGION_MISS, reason).await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if response.error.is_some() {
                return Err(Error::StringError(format!(
                    "unexpected scanlock error: {}",
                    crate::error::protobuf_text(&response)
                )));
            }
            let mut locks = Vec::with_capacity(response.locks.len());
            for lock in response.locks {
                if lock.shared_lock_infos.is_empty() {
                    locks.push(lock);
                } else {
                    // A shared lock expands into its members; the wrapper goes.
                    locks.extend(lock.shared_lock_infos);
                }
            }
            return Ok((locks, Some(location)));
        }
    }
}

/// client-go `ResolveLocksForRange`: every lock at or below `max_version`
/// in `[start_key, end_key)` (empty end: no bound) is resolved through
/// `resolver`, region by region; a region with `scan_limit` locks or more is
/// scanned again from its last lock. Each scan and resolve gets a fresh
/// backoffer from `create_backoffer`. The stat counts the regions completed.
pub async fn resolve_locks_for_range(
    cancellation: Cancellation,
    resolver: &dyn RegionLockResolver,
    max_version: u64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    create_backoffer: &(dyn Fn(Cancellation) -> SharedBackoffer + Send + Sync),
    scan_limit: u32,
) -> (TaskStat, Result<()>) {
    // A scan lock request must return every lock, even several of one
    // transaction, because GC must make sure all locks are cleaned.
    let mut stat = TaskStat::default();
    let mut key = start_key;
    let mut bo = create_backoffer(cancellation.clone());
    loop {
        if cancellation.is_cancelled() {
            return (
                stat,
                Err(Error::StringError("[gc worker] gc job canceled".to_owned())),
            );
        }
        let (locks, location) = match resolver
            .scan_locks_in_one_region(&bo, &key, &end_key, max_version, scan_limit)
            .await
        {
            Ok(scanned) => scanned,
            Err(error) => return (stat, Err(error)),
        };
        let lock_count = locks.len();
        let last_lock_key = locks.last().map(|lock| lock.key.clone());
        let resolved_location = match resolver
            .resolve_locks_in_one_region(&bo, locks, location.clone())
            .await
        {
            Ok(resolved) => resolved,
            Err(error) => return (stat, Err(error)),
        };
        // The locks are not in one region anymore; scan again.
        let Some(resolved_location) = resolved_location else {
            continue;
        };
        if lock_count < scan_limit as usize {
            stat.completed_regions += 1;
            key = location
                .map(|location| location.end_key)
                .unwrap_or_default();
            log::debug!(
                identifier:% = resolver.identifier(),
                regionID = resolved_location.region.id,
                resolvedLocksNum = lock_count;
                "resolve one region finshed "
            );
        } else {
            log::info!(
                identifier:% = resolver.identifier(),
                regionID = resolved_location.region.id,
                resolvedLocksNum = lock_count,
                "scan lock limit" = scan_limit;
                "region has more than limit locks"
            );
            key = last_lock_key.unwrap_or_default();
        }
        if key.is_empty() || (!end_key.is_empty() && key >= end_key) {
            break;
        }
        bo = create_backoffer(cancellation.clone());
    }
    (stat, Ok(()))
}

/// client-go `NewGcResolveLockMaxBackoffer`.
pub fn new_gc_resolve_lock_max_backoffer(cancellation: Cancellation) -> SharedBackoffer {
    SharedBackoffer::new(tokio::sync::Mutex::new(RetryBackoffer::with_variables(
        cancellation,
        GC_RESOLVE_LOCK_MAX_BACKOFF,
        crate::kv::default_variables(),
    )))
}

/// What [`Client::cleanup_locks`] did.
#[derive(Clone, Debug, Default)]
pub struct CleanupLocksResult {
    pub resolved_locks: usize,
}

/// The store's own resolver for [`Client::cleanup_locks`]: it can leave
/// every lock but the async-commit ones alone, and counts what it resolves.
pub(super) struct CleanupLocksResolver<PdC: PdClient> {
    pub(super) base: BaseRegionLockResolver<PdC>,
    pub(super) async_commit_only: bool,
    pub(super) resolved_locks: AtomicUsize,
}

#[async_trait]
impl<PdC: PdClient> RegionLockResolver for CleanupLocksResolver<PdC> {
    fn identifier(&self) -> String {
        self.base.identifier()
    }

    async fn resolve_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        mut locks: Vec<kvrpcpb::LockInfo>,
        location: Option<KeyLocation>,
    ) -> Result<Option<KeyLocation>> {
        if self.async_commit_only {
            locks.retain(|lock| lock.use_async_commit);
        }
        let lock_count = locks.len();
        let resolved = self.base.resolve_locks_in_one_region(bo, locks, location).await?;
        if resolved.is_some() {
            self.resolved_locks.fetch_add(lock_count, Ordering::Relaxed);
        }
        Ok(resolved)
    }

    async fn scan_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        key: &[u8],
        end_key: &[u8],
        max_version: u64,
        scan_limit: u32,
    ) -> Result<(Vec<kvrpcpb::LockInfo>, Option<KeyLocation>)> {
        self.base
            .scan_locks_in_one_region(bo, key, end_key, max_version, scan_limit)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::mock::mocktikv::{bootstrap_with_multi_regions, new_tikv_and_pd_client};
    use crate::store::KvClient as _;
    use crate::{Config, TimestampExt as _};

    /// A store over client-go's mock cluster split at `split_keys`, its RPC
    /// client, and a prewrite leaving a lock of `start_ts` on each key.
    async fn store_with_locks(
        split_keys: &[&[u8]],
        locks: &[&[u8]],
    ) -> (Client<crate::mock::mocktikv::MockPdClient>, u64) {
        let (store, _, start_ts) = store_with_locks_of(split_keys, locks, None).await;
        (store, start_ts)
    }

    async fn region_context(pd: &crate::mock::mocktikv::MockPdClient, key: &[u8]) -> kvrpcpb::Context {
        let region = pd.region_for_key(&key.to_vec().into()).await.unwrap();
        kvrpcpb::Context {
            region_id: region.region.id,
            region_epoch: region.region.region_epoch.clone(),
            peer: region.leader.clone(),
            ..Default::default()
        }
    }

    /// The locks of one transaction with `primary`, or each its own primary.
    async fn store_with_locks_of(
        split_keys: &[&[u8]],
        locks: &[&[u8]],
        primary: Option<&[u8]>,
    ) -> (Client<crate::mock::mocktikv::MockPdClient>, crate::mock::mocktikv::RpcClient, u64) {
        let (rpc, cluster, pd) = new_tikv_and_pd_client("", None).unwrap();
        bootstrap_with_multi_regions(
            &cluster,
            &split_keys
                .iter()
                .map(|key| key.to_vec())
                .collect::<Vec<_>>(),
        );
        let pd = Arc::new(pd);
        let store = Client::new_with_pd_client(pd.clone(), Config::default())
            .await
            .unwrap();
        let start_ts = pd.clone().get_timestamp().await.unwrap().version();
        for key in locks {
            prewrite(&rpc, &pd, key, primary.unwrap_or(key), start_ts).await;
        }
        (store, rpc, start_ts)
    }

    async fn prewrite(
        rpc: &crate::mock::mocktikv::RpcClient,
        pd: &crate::mock::mocktikv::MockPdClient,
        key: &[u8],
        primary: &[u8],
        start_ts: u64,
    ) {
            let prewrite = kvrpcpb::PrewriteRequest {
                context: Some(region_context(pd, key).await),
                mutations: vec![kvrpcpb::Mutation {
                    op: kvrpcpb::Op::Put as i32,
                    key: key.to_vec(),
                    value: b"v".to_vec(),
                    ..Default::default()
                }],
                primary_lock: primary.to_vec(),
                start_version: start_ts,
                lock_ttl: 60_000,
                ..Default::default()
            };
            rpc.dispatch(&prewrite).await.unwrap();
    }

    /// A transaction's lock written after its region was resolved once is
    /// resolved by the next GC: client-go remembers no cleaned region.
    #[tokio::test]
    async fn a_lock_written_after_its_region_was_resolved_is_resolved_next_time() {
        let (store, rpc, start_ts) = store_with_locks_of(&[], &[b"a"], None).await;
        let pd = store.pd_client();
        let resolver = BaseRegionLockResolver::new("test", store);
        for late in [None, Some(b"b")] {
            if let Some(key) = late {
                prewrite(&rpc, &pd, key, b"a", start_ts).await;
            }
            assert_eq!(remaining_locks(&resolver).await, 1);
            let (_, result) = resolve_locks_for_range(
                Cancellation::default(),
                &resolver,
                start_ts,
                Vec::new(),
                Vec::new(),
                &new_gc_resolve_lock_max_backoffer,
                100,
            )
            .await;
            result.unwrap();
            assert_eq!(remaining_locks(&resolver).await, 0);
        }
    }

    async fn remaining_locks(
        resolver: &BaseRegionLockResolver<crate::mock::mocktikv::MockPdClient>,
    ) -> usize {
        let bo = new_gc_resolve_lock_max_backoffer(Cancellation::default());
        let mut count = 0;
        let mut key = Vec::new();
        loop {
            let (locks, location) = resolver
                .scan_locks_in_one_region(&bo, &key, &[], u64::MAX, 100)
                .await
                .unwrap();
            count += locks.len();
            key = location.unwrap().end_key;
            if key.is_empty() {
                return count;
            }
        }
    }

    /// client-go `ResolveLocksForRange` over the base resolver: every lock
    /// below the version is resolved, one region at a time.
    #[tokio::test]
    async fn resolve_locks_for_range_resolves_every_region() {
        let (store, start_ts) = store_with_locks(&[b"m"], &[b"a", b"x"]).await;
        let resolver = BaseRegionLockResolver::new("test", store);
        assert_eq!(remaining_locks(&resolver).await, 2);
        let (stat, result) = resolve_locks_for_range(
            Cancellation::default(),
            &resolver,
            start_ts,
            Vec::new(),
            Vec::new(),
            &new_gc_resolve_lock_max_backoffer,
            100,
        )
        .await;
        result.unwrap();
        assert_eq!(stat.completed_regions, 2);
        assert_eq!(remaining_locks(&resolver).await, 0);
    }

    /// client-go's codec client sends a keyspace's locks with their prefix:
    /// each is resolved to its transaction's outcome where the store has it.
    #[tokio::test]
    async fn a_keyspaces_locks_are_resolved_under_their_own_keys() {
        let keyspace = crate::request::Keyspace::Enable { keyspace_id: 5 };
        let stored = |key: &[u8]| -> Vec<u8> {
            Key::from(key.to_vec()).encode_keyspace(keyspace, KeyMode::Txn).into()
        };
        let (a, x) = (stored(b"a"), stored(b"x"));
        let (store, rpc, start_ts) = store_with_locks_of(&[&stored(b"m")], &[&a, &x], Some(&a)).await;
        let pd = store.pd_client();
        let commit = kvrpcpb::CommitRequest {
            context: Some(region_context(&pd, &a).await),
            start_version: start_ts,
            keys: vec![a.clone()],
            commit_version: start_ts + 1,
            ..Default::default()
        };
        rpc.dispatch(&commit).await.unwrap();
        let resolver = BaseRegionLockResolver::new("test", store.with_keyspace_for_test(keyspace));
        assert_eq!(remaining_locks(&resolver).await, 1);
        let (_, result) = resolve_locks_for_range(
            Cancellation::default(),
            &resolver,
            start_ts,
            Vec::new(),
            Vec::new(),
            &new_gc_resolve_lock_max_backoffer,
            100,
        )
        .await;
        result.unwrap();
        assert_eq!(remaining_locks(&resolver).await, 0);
        let get = kvrpcpb::GetRequest {
            context: Some(region_context(&pd, &x).await),
            key: x.clone(),
            version: start_ts + 1,
            ..Default::default()
        };
        let value = rpc.dispatch(&get).await.unwrap().downcast::<kvrpcpb::GetResponse>().unwrap();
        assert_eq!(value.value, b"v", "the committed transaction's other key is committed too");
    }

    /// A region holding `scan_limit` locks or more is scanned again from its
    /// last lock rather than counted complete.
    #[tokio::test]
    async fn a_region_at_the_scan_limit_is_scanned_again_from_its_last_lock() {
        let (store, start_ts) = store_with_locks(&[], &[b"a", b"b", b"c"]).await;
        let resolver = BaseRegionLockResolver::new("test", store);
        let (stat, result) = resolve_locks_for_range(
            Cancellation::default(),
            &resolver,
            start_ts,
            Vec::new(),
            Vec::new(),
            &new_gc_resolve_lock_max_backoffer,
            2,
        )
        .await;
        result.unwrap();
        assert_eq!(stat.completed_regions, 1);
        assert_eq!(remaining_locks(&resolver).await, 0);
    }

    /// A region merged away between the scan and the resolve, which PD does not
    /// know any more, sends the resolver to look the locks up again.
    #[tokio::test]
    async fn locks_of_a_region_that_is_gone_are_located_again() {
        let (store, _) = store_with_locks(&[], &[b"a"]).await;
        let resolver = BaseRegionLockResolver::new("test", store);
        let bo = new_gc_resolve_lock_max_backoffer(Cancellation::default());
        let (locks, location) = resolver
            .scan_locks_in_one_region(&bo, &[], &[], u64::MAX, 100)
            .await
            .unwrap();
        let actual = location.unwrap();
        let mut gone = actual.clone();
        gone.region.id = u64::MAX;
        let resolved = resolver.resolve_locks_in_one_region(&bo, locks, Some(gone)).await.unwrap();
        assert_eq!(resolved.unwrap().region, actual.region);
        assert_eq!(remaining_locks(&resolver).await, 0);
    }

    /// Locks above the version stay.
    #[tokio::test]
    async fn locks_above_the_version_stay() {
        let (store, start_ts) = store_with_locks(&[], &[b"a"]).await;
        let resolver = BaseRegionLockResolver::new("test", store);
        let (_, result) = resolve_locks_for_range(
            Cancellation::default(),
            &resolver,
            start_ts - 1,
            Vec::new(),
            Vec::new(),
            &new_gc_resolve_lock_max_backoffer,
            100,
        )
        .await;
        result.unwrap();
        assert_eq!(remaining_locks(&resolver).await, 1);
    }

    /// `GCScanLockLimit` is half the resolved cache, as in client-go.
    #[test]
    fn gc_scan_lock_limit_is_half_the_resolved_cache() {
        assert_eq!(crate::tikv::GC_SCAN_LOCK_LIMIT, 1024);
    }
}
