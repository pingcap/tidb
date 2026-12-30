// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `tikv/store_cache_refresh_test.go`. Its
//! `TestStoreCacheRefreshStaleTaskDoesNotStartAfterRecycle` has no
//! counterpart: a task is looked up and used under one lock here.

use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use futures::FutureExt as _;
use tokio::sync::Semaphore;

use super::*;
use crate::pd::{CodecPdClient, GetRegionOp, GetStoreOp, PdRegionCodec};
use crate::proto::keyspacepb;
use crate::region::{RegionId, RegionWithLeader};
use crate::request::KeyMode;
use crate::testutils::{bootstrap_with_multi_stores, new_mock_tikv, MockClient, MockCluster};
use crate::Timestamp;

/// PD as the mock cluster knows it, with what a test looks at or changes in
/// its region batches.
struct ClusterPd {
    cluster: MockCluster,
    batches: Mutex<Vec<(Instant, usize)>>,
    /// Go's `refreshInspectPDClient.onBatch`: the first region's leader.
    first_leader: Option<Option<metapb::Peer>>,
}

fn with_leader(region: metapb::Region, leader: Option<metapb::Peer>) -> RegionWithLeader {
    RegionWithLeader::new(region, leader)
}

#[async_trait]
impl RetryClientTrait for ClusterPd {
    async fn cluster_id(&self) -> u64 {
        1
    }
    async fn get_region(self: Arc<Self>, key: Vec<u8>, _: GetRegionOp) -> Result<RegionWithLeader> {
        let (region, leader, ..) = self.cluster.region_by_key(&key).expect("the cluster covers every key");
        Ok(with_leader(region, leader))
    }
    async fn get_prev_region(self: Arc<Self>, _: Vec<u8>, _: GetRegionOp) -> Result<RegionWithLeader> {
        unreachable!("no refresh looks a region up by its end")
    }
    async fn get_region_by_id(self: Arc<Self>, _: RegionId, _: GetRegionOp) -> Result<RegionWithLeader> {
        unreachable!("no refresh looks a region up by its id")
    }
    async fn batch_scan_regions(
        self: Arc<Self>,
        ranges: Vec<pdpb::KeyRange>,
        limit: usize,
        _: GetRegionOp,
    ) -> Result<Vec<RegionWithLeader>> {
        self.batches.lock().unwrap().push((Instant::now(), limit));
        let mut regions = self.cluster.scan_regions(&ranges[0].start_key, &ranges[0].end_key, limit);
        if let (Some(leader), Some(first)) = (&self.first_leader, regions.first_mut()) {
            return Ok(std::iter::once(with_leader(first.0.clone(), leader.clone()))
                .chain(regions.drain(1..).map(|region| with_leader(region.0, Some(region.1))))
                .collect());
        }
        Ok(regions.into_iter().map(|region| with_leader(region.0, Some(region.1))).collect())
    }
    async fn get_store(self: Arc<Self>, id: StoreId, _: GetStoreOp) -> Result<Option<metapb::Store>> {
        Ok(self.cluster.store(id))
    }
    async fn get_all_stores(self: Arc<Self>, _: GetStoreOp) -> Result<Vec<metapb::Store>> {
        Ok(self.cluster.all_stores())
    }
    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        unreachable!("a refresh reads at the largest version")
    }
    async fn update_safepoint(self: Arc<Self>, _: u64) -> Result<bool> {
        unreachable!("no refresh moves a safe point")
    }
    async fn load_keyspace(&self, _: &str) -> Result<keyspacepb::KeyspaceMeta> {
        unreachable!("no refresh loads a keyspace")
    }
}

/// Go's `refreshInterceptClient`: runs before a Get, and may answer it.
type OnGet = Arc<dyn Fn(kvrpcpb::GetRequest) -> BoxFuture<'static, Option<errorpb::Error>> + Send + Sync>;

struct InterceptClient {
    client: MockClient,
    on_get: Arc<Mutex<Option<OnGet>>>,
}

#[async_trait]
impl ProbeClient for InterceptClient {
    async fn send_get(&self, address: &str, request: kvrpcpb::GetRequest, _: Duration) -> Result<kvrpcpb::GetResponse> {
        let on_get = self.on_get.lock().unwrap().clone();
        if let Some(on_get) = on_get {
            if let Some(error) = on_get(request.clone()).await {
                return Ok(kvrpcpb::GetResponse { region_error: Some(Box::new(error)), ..Default::default() });
            }
        }
        let response = self.client.send_to(address, &request).await?;
        Ok(*response.downcast().expect("a Get's response"))
    }
}

/// A store over a mock cluster of three stores with one region, led by the
/// first and cached.
struct Fixture {
    cluster: MockCluster,
    pd: Arc<ClusterPd>,
    refresher: StoreCacheRefresher<CodecPdClient<ClusterPd>>,
    on_get: Arc<Mutex<Option<OnGet>>>,
    stores: Vec<StoreId>,
    peers: Vec<u64>,
    region: RegionId,
}

impl Fixture {
    async fn new() -> Self {
        let fixture = Self::uncached(None);
        fixture.locate("a").await;
        fixture
    }

    fn uncached(first_leader: Option<Option<metapb::Peer>>) -> Self {
        let (client, cluster, _) = new_mock_tikv("", None).unwrap();
        let (stores, peers, region, _) = bootstrap_with_multi_stores(&cluster, 3);
        let pd = Arc::new(ClusterPd { cluster: cluster.clone(), batches: Mutex::default(), first_leader });
        let on_get = Arc::default();
        let refresher = StoreCacheRefresher {
            region_cache: Arc::new(RegionCache::new(Arc::new(CodecPdClient::new(
                pd.clone(),
                PdRegionCodec::v1(KeyMode::Txn),
            )))),
            client: Arc::new(InterceptClient { client, on_get: Arc::clone(&on_get) }),
            keyspace: Keyspace::Disable,
            cancellation: Cancellation::default(),
            tasks: Arc::default(),
        };
        Self { cluster, pd, refresher, on_get, stores, peers, region }
    }

    fn on_get(&self, on_get: impl Fn(kvrpcpb::GetRequest) -> BoxFuture<'static, Option<errorpb::Error>> + Send + Sync + 'static) {
        *self.on_get.lock().unwrap() = Some(Arc::new(on_get));
    }

    /// Answers the first Get of a region `applies` holds for with `error`.
    fn fail_first_get(&self, applies: impl Fn(RegionId) -> bool + Send + Sync + 'static, error: errorpb::Error) {
        let pending = Mutex::new(Some(error));
        self.on_get(move |request| {
            let region = request.context.expect("a routed Get").region_id;
            let error = applies(region).then(|| pending.lock().unwrap().take()).flatten();
            async move { error }.boxed()
        });
    }

    /// Every Get waits for a permit of the second semaphore, after giving one
    /// to the first.
    fn hold_gets(&self) -> (Arc<Semaphore>, Arc<Semaphore>) {
        let (entered, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
        let held = (Arc::clone(&entered), Arc::clone(&release));
        self.on_get(move |_| {
            let (entered, release) = held.clone();
            async move {
                entered.add_permits(1);
                release.acquire().await.unwrap().forget();
                None
            }
            .boxed()
        });
        (entered, release)
    }

    async fn locate(&self, key: &str) -> RegionWithLeader {
        self.refresher.region_cache.get_region_by_key(&key.as_bytes().to_vec().into()).await.unwrap()
    }

    async fn invalidate(&self, region: &RegionWithLeader) {
        self.refresher.region_cache.invalidate_region_cache(region.ver_id()).await;
    }

    async fn refresh(&self) -> StoreCacheRefreshResult {
        self.refresher.refresh(&Cancellation::background(), self.stores[0]).await
    }

    fn status(&self) -> StoreCacheStatus {
        self.refresher.status(self.stores[0])
    }

    /// Splits `region` at `key`; the right half is led by its peer `leader`.
    fn split(&self, region: RegionId, key: &str, leader: usize) -> (RegionId, Vec<u64>) {
        let (peers, right) = (self.cluster.alloc_ids(3), self.cluster.alloc_id());
        self.cluster.split(region, right, key.as_bytes(), &peers, peers[leader]);
        (right, peers)
    }

    /// The region's leader leaves the first store.
    fn move_leader(&self) {
        self.cluster.change_leader(self.region, self.peers[1]);
    }

    fn cached_leader(&self, region: &RegionWithLeader) -> metapb::Peer {
        self.refresher.region_cache.cached_region(&region.ver_id()).unwrap().leader.clone().unwrap()
    }

    fn peer(&self, index: usize) -> metapb::Peer {
        metapb::Peer { id: self.peers[index], store_id: self.stores[index], ..Default::default() }
    }

    fn tasks(&self) -> usize {
        self.refresher.tasks.lock().len()
    }
}

fn not_leader(leader: metapb::Peer) -> errorpb::Error {
    errorpb::Error {
        not_leader: Some(errorpb::NotLeader { leader: Some(leader), ..Default::default() }),
        ..Default::default()
    }
}

fn epoch_not_match() -> errorpb::Error {
    errorpb::Error { epoch_not_match: Some(errorpb::EpochNotMatch::default()), ..Default::default() }
}

#[track_caller]
fn assert_ready(result: &StoreCacheRefreshResult) {
    assert!(result.ready && result.remaining == 0 && result.failed == 0 && result.errors.is_empty(), "{result:?}");
}

#[track_caller]
fn assert_failed(result: &StoreCacheRefreshResult) {
    assert!(!result.ready && result.failed > 0, "{result:?}");
}

/// client-go `TestStoreCacheRefreshUpdatesLeaderFromNotLeader`, with the
/// request's source and version (`…SetsInternalRequestSource`,
/// `…UsesMaxTimestamp`).
#[tokio::test]
async fn a_refresh_takes_the_leader_from_not_leader() {
    let fixture = Fixture::new().await;
    let region = fixture.locate("a").await;
    assert_eq!(fixture.cached_leader(&region), fixture.peer(0));
    let status = fixture.status();
    assert!(status.matched == 1 && !status.ready, "{status:?}");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&requests);
    fixture.on_get(move |request| {
        seen.lock().unwrap().push(request);
        async { None }.boxed()
    });
    fixture.move_leader();
    let result = fixture.refresh().await;
    assert_ready(&result);
    assert_eq!((result.scanned, result.matched, result.updated), (1, 1, 1));
    assert_eq!(fixture.cached_leader(&region), fixture.peer(1));
    assert_eq!(fixture.tasks(), 0, "a ready refresh drops the store's task");
    let requests = requests.lock().unwrap();
    let [request] = requests.as_slice() else { panic!("{requests:?}") };
    let context = request.context.as_ref().unwrap();
    assert_eq!(context.request_source, "internal_store_cache_refresh");
    assert_eq!((request.version, context.replica_read, context.stale_read), (u64::MAX, false, false));
}

/// client-go `TestStartRefreshStoreCacheAsyncSemantics`.
#[tokio::test]
async fn a_start_joins_the_running_refresh() {
    let fixture = Fixture::new().await;
    let (entered, release) = fixture.hold_gets();
    fixture.move_leader();
    let store = fixture.stores[0];
    let (first, _, owner) = fixture.refresher.start(store);
    assert!(first.in_progress && owner, "{first:?}");
    entered.acquire().await.unwrap().forget();
    for _ in 0..32 {
        let (status, _, owner) = fixture.refresher.start(store);
        assert!(status.in_progress && !owner, "{status:?}");
    }
    release.add_permits(1);
    assert_ready(&fixture.refresh().await);
    assert!(fixture.status().ready);
    assert_eq!(entered.available_permits(), 0, "one refresh, one Get");
}

/// client-go `TestStartRefreshStoreCacheEmptyAndClosed`,
/// `TestStoreCacheRefreshEmptyStoreID`,
/// `TestStoreCacheStatusDoesNotCountOtherStore` and
/// `TestStoreCacheStatusReadDoesNotCreateTasks`.
#[tokio::test]
async fn an_empty_store_is_ready_and_a_closed_one_refuses() {
    let fixture = Fixture::new().await;
    for id in fixture.stores[1]..fixture.stores[1] + 1000 {
        let status = fixture.refresher.status(id);
        assert!(status.ready && status.matched == 0, "{status:?}");
    }
    assert_eq!(fixture.tasks(), 0);
    let status = fixture.refresher.start(77).0;
    assert!(status.in_progress && !status.ready, "even an empty round answers its start: {status:?}");
    assert_ready(&fixture.refresher.refresh(&Cancellation::background(), 77).await);
    assert!(fixture.refresher.status(77).ready);
    fixture.refresher.cancellation.cancel();
    fixture.refresher.tasks.stop().await;
    let closed = fixture.refresher.start(77).0;
    assert!(!closed.ready && !closed.in_progress, "{closed:?}");
    assert!(fixture.refresher.start(0).0.ready);
    let none = fixture.refresher.refresh(&Cancellation::background(), 0).await;
    assert!(none.ready && none.matched == 0, "{none:?}");
}

/// client-go `TestStoreCacheRefreshDoesNotOverrideNewerLeaderDuringRPC`.
#[tokio::test]
async fn a_leader_learned_during_the_get_stays() {
    let fixture = Fixture::new().await;
    let region = fixture.locate("a").await;
    let (cache, id, newer) = (fixture.refresher.region_cache.clone(), region.ver_id(), fixture.peer(2));
    fixture.on_get(move |_| {
        let (cache, id, newer) = (cache.clone(), id.clone(), newer.clone());
        async move {
            cache.update_leader(id, newer).await.unwrap();
            None
        }
        .boxed()
    });
    fixture.move_leader();
    assert_eq!(fixture.refresh().await.updated, 0);
    assert_eq!(fixture.cached_leader(&region), fixture.peer(2));
}

/// client-go `TestStoreCacheRefreshFailedThenExpiredNotReady`,
/// `…RecoverGoneCancelled` and `…ResetClearsFailure`.
#[tokio::test]
async fn a_failure_outlives_its_cache_entry_until_a_reset() {
    let fixture = Fixture::new().await;
    let region = fixture.locate("a").await;
    let result = fixture.refresh().await;
    assert_failed(&result);
    assert_eq!(result.remaining, 1);
    assert_eq!(result.errors, ["still leader or empty NotLeader"]);
    fixture.invalidate(&region).await;
    let still_failed = || {
        let status = fixture.status();
        assert!(status.matched == 0 && status.failed == 1 && !status.ready, "{status:?}");
    };
    still_failed();
    let cancelled = Cancellation::default();
    cancelled.cancel();
    let (extra, _) = fixture
        .refresher
        .recover_gone_unresolved(&cancelled, fixture.stores[0], &mut HashSet::new())
        .await;
    assert!(extra.is_empty());
    still_failed();
    assert_eq!(fixture.refresher.reset(fixture.stores[0]), Ok(()));
    let status = fixture.status();
    assert!(status.ready && status.failed == 0, "{status:?}");
    assert_eq!(fixture.tasks(), 0);
}

/// client-go `TestStoreCacheRefreshConcurrentCallsShareOneJob` and
/// `TestStoreCacheRefreshWaiterGetsOwnRound`.
#[tokio::test]
async fn a_waiter_gets_the_round_it_joined() {
    let fixture = Fixture::new().await;
    let (entered, release) = fixture.hold_gets();
    let (first, joined, second) = tokio::join!(fixture.refresh(), fixture.refresh(), async {
        entered.acquire().await.unwrap().forget();
        // The two attempts after the first Get as well.
        release.add_permits(STORE_CACHE_REFRESH_ATTEMPTS);
        let failed = fixture.refresh().await;
        fixture.move_leader();
        release.add_permits(1);
        (failed, fixture.refresh().await)
    });
    assert_failed(&first);
    assert_eq!((&first, &first), (&joined, &second.0));
    assert_ready(&second.1);
    assert_eq!(entered.available_permits(), STORE_CACHE_REFRESH_ATTEMPTS, "one Get at a time");
}

/// client-go `TestStoreCacheRefreshJobDeadline`.
#[tokio::test]
async fn the_callers_deadline_ends_its_refresh() {
    let fixture = Fixture::new().await;
    let (_entered, _release) = fixture.hold_gets();
    let deadline = Cancellation::background().with_deadline(Instant::now() + Duration::from_millis(20));
    let result = fixture.refresher.refresh(&deadline, fixture.stores[0]).await;
    assert_failed(&result);
    assert_eq!(result.errors, ["context canceled"]);
}

/// client-go `TestStoreCacheRefreshResolvesFailureAfterBusinessMovesLeader`.
#[tokio::test]
async fn a_leader_moved_by_other_requests_resolves_the_failure() {
    let fixture = Fixture::new().await;
    let region = fixture.locate("a").await;
    assert_failed(&fixture.refresh().await);
    fixture.refresher.region_cache.update_leader(region.ver_id(), fixture.peer(1)).await.unwrap();
    assert_ready(&fixture.refresh().await);
    assert!(fixture.status().ready);
}

/// client-go `TestStoreCacheRefreshRecoversAfterRegionVersionReplacement`,
/// `…KeepsFailureIfSplitSiblingStillOnStore` and
/// `…KeepsFailureIfRightHalfUncached`: the failed region was split, and its
/// left half moved.
#[tokio::test]
async fn a_split_region_resolves_only_with_both_halves() {
    for (right_leader, right_cached) in [(1, true), (0, true), (1, false)] {
        let case = format!("right half led by peer {right_leader}, cached: {right_cached}");
        let fixture = Fixture::new().await;
        let old = fixture.locate("a").await;
        assert_failed(&fixture.refresh().await);
        fixture.split(fixture.region, "m", right_leader);
        fixture.move_leader();
        fixture.invalidate(&old).await;
        assert_ne!(fixture.locate("a").await.ver_id(), old.ver_id());
        if right_cached {
            fixture.locate("z").await;
        } else {
            let status = fixture.status();
            assert!(!status.ready && status.failed == 1, "{case}: {status:?}");
        }
        let result = fixture.refresh().await;
        assert_eq!(result.ready, right_leader == 1, "{case}: {result:?}");
    }
}

/// client-go `TestStoreCacheRefreshKeepsFailureIfUncachedSplitSiblingStaysOnStore`.
#[tokio::test]
async fn a_reload_does_not_hide_a_split_sibling_on_the_store() {
    let fixture = Fixture::new().await;
    fixture.fail_first_get(|_| true, epoch_not_match());
    let (right, right_peers) = fixture.split(fixture.region, "m", 0);
    fixture.move_leader();
    assert_failed(&fixture.refresh().await);
    let second = fixture.refresh().await;
    assert_failed(&second);
    assert_eq!(second.remaining, 1);
    fixture.cluster.change_leader(right, right_peers[1]);
    assert_ready(&fixture.refresh().await);
}

/// client-go `TestStoreCacheRefreshReloadAppliedLeftStillWalksUncachedRightSibling`.
#[tokio::test]
async fn a_reloaded_left_half_is_not_probed_alone() {
    let fixture = Fixture::new().await;
    let (left, leader, calls) = (fixture.region, fixture.peer(1), Arc::new(AtomicUsize::new(0)));
    let counted = Arc::clone(&calls);
    fixture.on_get(move |request| {
        let error = (request.context.unwrap().region_id == left)
            .then(|| match counted.fetch_add(1, Ordering::SeqCst) {
                0 => Some(epoch_not_match()),
                1 => Some(not_leader(leader.clone())),
                _ => None,
            })
            .flatten();
        async move { error }.boxed()
    });
    let (right, right_peers) = fixture.split(left, "m", 0);
    let result = fixture.refresh().await;
    assert_failed(&result);
    assert!(result.remaining > 0, "{result:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    fixture.move_leader();
    fixture.cluster.change_leader(right, right_peers[1]);
    assert_ready(&fixture.refresh().await);
}

/// client-go `TestStoreCacheRefreshConvergesAfterMergeReplacesFailedRegion`.
#[tokio::test]
async fn a_merged_region_resolves_the_failure() {
    let fixture = Fixture::new().await;
    let old = fixture.locate("a").await;
    let (right, _) = fixture.split(fixture.region, "m", 0);
    fixture.move_leader();
    fixture.invalidate(&old).await;
    assert_eq!((fixture.locate("a").await.id(), fixture.locate("z").await.id()), (fixture.region, right));
    let not_found = errorpb::Error {
        region_not_found: Some(errorpb::RegionNotFound { region_id: right }),
        ..Default::default()
    };
    fixture.fail_first_get(move |region| region == right, not_found);
    assert_failed(&fixture.refresh().await);
    fixture.cluster.merge(fixture.region, right);
    assert_ready(&fixture.refresh().await);
    let merged = fixture.locate("z").await;
    assert_eq!((merged.id(), merged.end_key().is_empty()), (fixture.region, true));
    assert_eq!(fixture.cached_leader(&merged), fixture.peer(1));
}

/// client-go `TestStoreCacheRefreshSplitRightHalfStaysThenConverges`.
#[tokio::test]
async fn a_right_half_left_behind_converges_once_it_moves() {
    let fixture = Fixture::new().await;
    let old = fixture.locate("a").await;
    assert_failed(&fixture.refresh().await);
    let (right, right_peers) = fixture.split(fixture.region, "m", 0);
    fixture.move_leader();
    fixture.invalidate(&old).await;
    assert_failed(&fixture.refresh().await);
    fixture.cluster.change_leader(right, right_peers[1]);
    assert_ready(&fixture.refresh().await);
}

/// Splits the region `count` times, every part led by the second store.
fn split_many(fixture: &Fixture, count: usize) {
    fixture.move_leader();
    (0..count).fold(fixture.region, |region, index| fixture.split(region, &format!("m{index:03}"), 1).0);
}

/// client-go `TestStoreCacheRefreshManySplitsConverges`.
#[tokio::test]
async fn one_refresh_covers_more_than_a_batch_of_regions() {
    let fixture = Fixture::new().await;
    let region = fixture.locate("a").await;
    assert_failed(&fixture.refresh().await);
    fixture.invalidate(&region).await;
    split_many(&fixture, STORE_CACHE_REFRESH_RECOVER_MAX_SPANS + 1);
    assert_ready(&fixture.refresh().await);
}

/// client-go `TestStoreCacheRefreshRecoveryPacesBatches`.
#[tokio::test]
async fn recovery_paces_its_batches() {
    let fixture = Fixture::uncached(None);
    split_many(&fixture, 2 * STORE_CACHE_REFRESH_RECOVER_MAX_SPANS);
    assert!(fixture.refresher.locate_failed_range(&Cancellation::background(), b"", b"").await);
    let batches = fixture.pd.batches.lock().unwrap().clone();
    assert_eq!(batches.len(), 3, "257 regions take three batches");
    assert!(batches.iter().all(|(_, limit)| *limit == STORE_CACHE_REFRESH_RECOVER_MAX_SPANS));
    assert!(batches.windows(2).all(|pair| pair[1].0 - pair[0].0 >= STORE_CACHE_REFRESH_RECOVER_INTERVAL));
    assert!(fixture.refresher.region_cache.is_work_store_range_resolved(b"", b"", fixture.stores[0]));
}

/// client-go `TestStoreCacheRefreshRecoveryCancelsBetweenBatches`.
#[tokio::test]
async fn recovery_ends_between_batches() {
    let fixture = Fixture::uncached(None);
    split_many(&fixture, STORE_CACHE_REFRESH_RECOVER_MAX_SPANS);
    let cancellation = Cancellation::default();
    let (located, ()) = tokio::join!(fixture.refresher.locate_failed_range(&cancellation, b"", b""), async {
        while fixture.pd.batches.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        cancellation.cancel();
    });
    assert!(located, "the first batch is progress");
    assert_eq!(fixture.pd.batches.lock().unwrap().len(), 1);
    let (_, complete, resolved) = fixture.refresher.region_cache.work_store_range_status(b"", b"", fixture.stores[0]);
    assert_eq!((complete, resolved), (false, false));
}

/// client-go `TestStoreCacheRefreshRecoveryKeepsRegionsWithoutPDLeader`.
#[tokio::test]
async fn recovery_keeps_regions_pd_names_no_leader_of() {
    for leader in [None, Some(metapb::Peer::default())] {
        let fixture = Fixture::uncached(Some(leader.clone()));
        fixture.split(fixture.region, "m", 1);
        assert!(fixture.refresher.locate_failed_range(&Cancellation::background(), b"", b"").await);
        let cache = &fixture.refresher.region_cache;
        let (_, complete, resolved) = cache.work_store_range_status(b"", b"", fixture.stores[0]);
        assert_eq!((complete, resolved), (true, false), "{leader:?}");
        assert_eq!(cache.count_work_store_matches(fixture.stores[0]), 1, "{leader:?}");
    }
}

/// client-go `TestStoreCacheRefreshRetainsUnrelatedFailure`.
#[tokio::test]
async fn another_regions_success_keeps_a_failure() {
    let fixture = Fixture::uncached(None);
    let (other, other_peers) = fixture.split(fixture.region, "m", 0);
    let old = fixture.locate("a").await;
    assert_failed(&fixture.refresh().await);
    fixture.invalidate(&old).await;
    fixture.locate("z").await;
    fixture.cluster.change_leader(other, other_peers[1]);
    assert_failed(&fixture.refresh().await);
    let status = fixture.status();
    assert!(status.failed > 0 && !status.ready, "{status:?}");
}

/// client-go `TestStoreCacheRefreshCloseRefusesAndCancels`.
#[tokio::test]
async fn a_close_ends_the_running_refresh() {
    let fixture = Fixture::new().await;
    let (entered, _release) = fixture.hold_gets();
    let (result, ()) = tokio::join!(fixture.refresh(), async {
        entered.acquire().await.unwrap().forget();
        fixture.refresher.cancellation.cancel();
        fixture.refresher.tasks.stop().await;
    });
    assert_failed(&result);
    assert_eq!(fixture.refresh().await.errors, ["store is closed"]);
}

/// client-go `TestStoreCacheRefreshKeepsFailureAfterCacheTTL` and
/// `TestStoreCacheRefreshRetriesAfterCacheTTLAndConverges`.
#[tokio::test]
async fn an_expired_failure_is_retried() {
    crate::region_cache::set_region_cache_ttl_with_jitter(1, 0);
    let fixture = Fixture::new().await;
    let result = fixture.refresh().await;
    crate::region_cache::set_region_cache_ttl_with_jitter(600, 60);
    assert_failed(&result);
    tokio::time::timeout(Duration::from_secs(10), async {
        while fixture.status().matched > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cached region expires");
    let status = fixture.status();
    assert!(status.failed == 1 && !status.ready, "an expired entry is no success: {status:?}");
    fixture.move_leader();
    assert_ready(&fixture.refresh().await);
}

/// client-go `TestStoreCacheRefreshResetBusyLeavesRunningJob` and
/// `TestStoreCacheRefreshCancelledWaiterDoesNotReset`.
#[tokio::test]
async fn a_running_refresh_survives_a_reset_and_a_cancelled_waiter() {
    let fixture = Fixture::new().await;
    let (entered, release) = fixture.hold_gets();
    let store = fixture.stores[0];
    let (result, ()) = tokio::join!(fixture.refresh(), async {
        entered.acquire().await.unwrap().forget();
        assert_eq!(fixture.refresher.reset(store), Err(StoreCacheRefreshBusy));
        let cancelled = Cancellation::default();
        cancelled.cancel();
        let waited = fixture.refresher.refresh(&cancelled, store).await;
        assert_eq!((waited.ready, waited.errors), (false, vec!["context canceled".to_owned()]));
        assert_eq!(fixture.refresher.reset(store), Err(StoreCacheRefreshBusy));
        release.add_permits(STORE_CACHE_REFRESH_ATTEMPTS);
    });
    assert_failed(&result);
    assert_eq!(result.errors, ["still leader or empty NotLeader"], "it ran to its end");
}

/// client-go `TestStoreCacheRefreshReloadsWhenNotLeaderPeerMissing`.
#[tokio::test]
async fn a_leader_the_cache_does_not_know_reloads_the_region() {
    let fixture = Fixture::new().await;
    let leader = metapb::Peer { id: fixture.cluster.alloc_id(), store_id: fixture.cluster.alloc_id(), ..Default::default() };
    fixture.cluster.add_store(leader.store_id, "store-new", Vec::new());
    fixture.cluster.add_peer(fixture.region, leader.store_id, leader.id);
    fixture.cluster.change_leader(fixture.region, leader.id);
    fixture.fail_first_get(|_| true, not_leader(leader.clone()));
    assert_ready(&fixture.refresh().await);
    assert_eq!(fixture.cached_leader(&fixture.locate("a").await).store_id, leader.store_id);
}

/// client-go `TestStoreCacheRefreshReloadsAfterRegionError`.
#[tokio::test]
async fn a_stale_region_error_reloads_the_region() {
    let errors = [
        epoch_not_match(),
        errorpb::Error { region_not_found: Some(Default::default()), ..Default::default() },
        errorpb::Error { key_not_in_region: Some(Default::default()), ..Default::default() },
        errorpb::Error { mismatch_peer_id: Some(Default::default()), ..Default::default() },
        errorpb::Error { is_witness: Some(Default::default()), ..Default::default() },
    ];
    for error in errors {
        let fixture = Fixture::new().await;
        fixture.fail_first_get(|_| true, error);
        fixture.split(fixture.region, "m", 1);
        fixture.move_leader();
        assert_ready(&fixture.refresh().await);
    }
}

/// client-go `TestStoreCacheRefreshKeepsFailureIfPeerStillMissingAfterReload`:
/// the reloaded region still works on the store, so the first answer stands.
#[tokio::test]
async fn a_leader_still_unknown_after_the_reload_fails() {
    let fixture = Fixture::new().await;
    let unknown = metapb::Peer { id: 99999, store_id: 99999, ..Default::default() };
    fixture.on_get(move |_| {
        let error = not_leader(unknown.clone());
        async move { Some(error) }.boxed()
    });
    let result = fixture.refresh().await;
    assert_failed(&result);
    assert_eq!(result.remaining, 1);
    let peers = fixture.peers.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
    let detail = format!(
        "class=new_leader_peer_not_in_cache region={} store={} peers={peers} not_leader_peer=99999",
        fixture.region, fixture.stores[0]
    );
    assert_eq!(result.errors, [detail]);
}

/// client-go `TestStoreCacheRefreshDoesNotApplyStaleNotLeaderAfterReload`.
#[tokio::test]
async fn a_stale_leader_is_dropped_with_the_region_it_came_for() {
    let fixture = Fixture::new().await;
    let (cluster, region, leader) = (fixture.cluster.clone(), fixture.region, fixture.peers[1]);
    let unknown = metapb::Peer { id: 99999, store_id: 99999, ..Default::default() };
    fixture.on_get(move |_| {
        cluster.change_leader(region, leader);
        let error = not_leader(unknown.clone());
        async move { Some(error) }.boxed()
    });
    assert_ready(&fixture.refresh().await);
    assert_eq!(fixture.cached_leader(&fixture.locate("a").await), fixture.peer(1));
}

/// A region is asked about within the keyspace: client-go's codec clips the
/// region's bounds, which run past it here.
#[tokio::test]
async fn a_keyspaces_region_is_asked_about_inside_it() {
    let mut fixture = Fixture::new().await;
    fixture.refresher.keyspace = Keyspace::Enable { keyspace_id: 5 };
    let keys = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&keys);
    fixture.on_get(move |request| {
        let context = request.context.unwrap();
        seen.lock().unwrap().push((request.key, context.api_version));
        async { None }.boxed()
    });
    fixture.move_leader();
    fixture.refresh().await;
    let (start, _) = Keyspace::Enable { keyspace_id: 5 }.encode_range(b"", b"");
    assert_eq!(keys.lock().unwrap()[0], (start, i32::from(kvrpcpb::ApiVersion::V2)));
}
