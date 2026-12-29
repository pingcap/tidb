// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `tikv/store_cache_refresh.go`: moves the cached regions that
//! still work on a store off it, before the store restarts.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::StreamExt as _;
use tokio::sync::watch;

use super::KvStore;
use crate::async_util::Cancellation;
use crate::pd::{PdClient, RetryClientTrait};
use crate::proto::{errorpb, kvrpcpb, metapb, pdpb};
use crate::region::{RegionVerId, StoreId};
use crate::region_cache::region_cache_store_refresh::{WorkStoreMatch, WorkStoreMatchState};
use crate::region_cache::RegionCache;
use crate::request::Keyspace;
use crate::retry::RetryBackoffer;
use crate::store::Request as _;
use crate::util::request_source::{build_request_source, INTERNAL_TXN_STORE_CACHE_REFRESH};
use crate::{Error, Key, Result};

const STORE_CACHE_REFRESH_WORKERS: usize = 8;
const STORE_CACHE_REFRESH_RPC_TIMEOUT: Duration = Duration::from_secs(3);
const STORE_CACHE_REFRESH_ATTEMPTS: usize = 3;
const STORE_CACHE_REFRESH_BACKOFF: Duration = Duration::from_millis(50);
const STORE_CACHE_REFRESH_JOB_TIMEOUT: Duration = Duration::from_secs(120);
const STORE_CACHE_REFRESH_RECOVER_BACKOFF: u64 = 5000;
const STORE_CACHE_REFRESH_RECOVER_MAX_SPANS: usize = 128;
const STORE_CACHE_REFRESH_RECOVER_INTERVAL: Duration = Duration::from_millis(100);
const MAX_ERRORS: usize = 8;

/// client-go `ErrStoreCacheRefreshBusy`: a reset found a refresh of this
/// store running. That one is left alone; the caller retries after it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("store cache refresh is in progress")]
pub struct StoreCacheRefreshBusy;

/// client-go `StoreCacheStatus`: the cache entries still working on a store.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoreCacheStatus {
    pub store_id: StoreId,
    pub matched: usize,
    pub failed: usize,
    pub ready: bool,
    pub in_progress: bool,
    pub observed_at: i64,
}

/// client-go `StoreCacheRefreshResult`: what a refresh of one store did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoreCacheRefreshResult {
    pub store_id: StoreId,
    pub scanned: usize,
    pub matched: usize,
    pub updated: usize,
    pub failed: usize,
    pub remaining: usize,
    pub ready: bool,
    pub errors: Vec<String>,
    pub observed_at: i64,
}

/// client-go `unresolvedFail`.
#[derive(Clone, Debug)]
struct UnresolvedFail {
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    error: String,
}

/// client-go `refreshRound`: one running refresh, whose result every caller
/// that joined it reads.
#[derive(Clone)]
struct RefreshRound {
    done: watch::Receiver<Option<StoreCacheRefreshResult>>,
    cancellation: Cancellation,
}

/// client-go `storeCacheRefreshTask`: a store's failures and the refresh
/// running for it, if any.
#[derive(Default)]
struct StoreCacheRefreshTask {
    round: Option<RefreshRound>,
    unresolved: HashMap<RegionVerId, UnresolvedFail>,
}

/// client-go `KVStore.refreshTasks`, under one lock: a task is looked up,
/// used and dropped in one step.
#[derive(Default)]
pub(super) struct RefreshTasks(Mutex<HashMap<StoreId, StoreCacheRefreshTask>>);

impl RefreshTasks {
    fn lock(&self) -> MutexGuard<'_, HashMap<StoreId, StoreCacheRefreshTask>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// client-go `stopRefreshTasks`: ends the running refreshes and waits for
    /// them. The store is closed by now, so no other starts.
    pub(super) async fn stop(&self) {
        let rounds: Vec<_> = self.lock().values().filter_map(|task| task.round.clone()).collect();
        for round in &rounds {
            round.cancellation.cancel();
        }
        for mut round in rounds {
            let _ = round.done.wait_for(Option::is_some).await;
        }
        self.lock().clear();
    }
}

/// client-go `probeOutcome`.
#[derive(Clone, Debug, Eq, PartialEq)]
enum ProbeOutcome {
    Applied,
    Moved,
    Failed(String),
}

/// client-go `probeEvent`.
struct ProbeEvent {
    id: RegionVerId,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    outcome: ProbeOutcome,
}

/// What `sendOneShotGet` learned: the leader a NotLeader names, or that the
/// store answered as the leader (or named none).
type ProbeAnswer = std::result::Result<Option<metapb::Peer>, ProbeError>;

struct ProbeError {
    message: String,
    /// client-go `needsRegionReload`.
    reload: bool,
}

/// client-go `client.Client.SendRequest`, for the one request a probe sends.
#[async_trait]
trait ProbeClient: Send + Sync {
    async fn send_get(&self, address: &str, request: kvrpcpb::GetRequest, timeout: Duration) -> Result<kvrpcpb::GetResponse>;
}

#[async_trait]
impl<PdC: PdClient> ProbeClient for KvStore<PdC> {
    async fn send_get(&self, address: &str, mut request: kvrpcpb::GetRequest, timeout: Duration) -> Result<kvrpcpb::GetResponse> {
        let response = self.send_request(address, &mut request, timeout).await?;
        response
            .downcast::<kvrpcpb::GetResponse>()
            .map(|response| *response)
            .map_err(|_| Error::StringError("unexpected response type of a Get".to_owned()))
    }
}

/// What a store's cache refresh needs of the store beside its region cache.
pub struct RefreshedStore {
    client: Arc<dyn ProbeClient>,
    keyspace: Keyspace,
    cancellation: Cancellation,
    tasks: Arc<RefreshTasks>,
}

/// client-go `KVStore`'s store cache refresh, over whichever client its
/// region cache asks.
#[async_trait]
pub trait StoreCacheRefresh: Send + Sync {
    fn reset(&self, store_id: StoreId) -> std::result::Result<(), StoreCacheRefreshBusy>;
    fn status(&self, store_id: StoreId) -> StoreCacheStatus;
    fn start(&self, store_id: StoreId) -> StoreCacheStatus;
    async fn refresh(&self, cancellation: &Cancellation, store_id: StoreId) -> StoreCacheRefreshResult;
}

#[async_trait]
impl<C: RetryClientTrait + Send + Sync + 'static> StoreCacheRefresh for StoreCacheRefresher<C> {
    fn reset(&self, store_id: StoreId) -> std::result::Result<(), StoreCacheRefreshBusy> {
        self.reset(store_id)
    }
    fn status(&self, store_id: StoreId) -> StoreCacheStatus {
        self.status(store_id)
    }
    fn start(&self, store_id: StoreId) -> StoreCacheStatus {
        self.start(store_id).0
    }
    async fn refresh(&self, cancellation: &Cancellation, store_id: StoreId) -> StoreCacheRefreshResult {
        self.refresh(cancellation, store_id).await
    }
}

/// The parts of client-go's `KVStore` its store cache refresh uses.
pub(crate) struct StoreCacheRefresher<C> {
    region_cache: Arc<RegionCache<C>>,
    client: Arc<dyn ProbeClient>,
    keyspace: Keyspace,
    /// The store's own context, ended when it closes.
    cancellation: Cancellation,
    tasks: Arc<RefreshTasks>,
}

impl<C> Clone for StoreCacheRefresher<C> {
    fn clone(&self) -> Self {
        Self {
            region_cache: self.region_cache.clone(),
            client: self.client.clone(),
            keyspace: self.keyspace,
            cancellation: self.cancellation.clone(),
            tasks: self.tasks.clone(),
        }
    }
}

/// Go `time.Now().Unix()`.
fn unix_now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |now| now.as_secs() as i64)
}

/// client-go `sleepCtx`: whether the sleep ended before `cancellation`.
async fn sleep_ctx(cancellation: &Cancellation, duration: Duration) -> bool {
    tokio::select! {
        () = cancellation.cancelled() => false,
        _ = crate::go::transport::sleep(duration) => true,
    }
}

/// client-go `needsRegionReload`.
fn needs_region_reload(error: &errorpb::Error) -> bool {
    error.epoch_not_match.is_some()
        || error.region_not_found.is_some()
        || error.key_not_in_region.is_some()
        || error.mismatch_peer_id.is_some()
        || error.is_witness.is_some()
}

impl<C: RetryClientTrait + Send + Sync + 'static> StoreCacheRefresher<C> {
    pub(crate) fn new(region_cache: Arc<RegionCache<C>>, store: RefreshedStore) -> Self {
        let RefreshedStore { client, keyspace, cancellation, tasks } = store;
        Self { region_cache, client, keyspace, cancellation, tasks }
    }

    /// client-go's codec clips a region to the keyspace when it decodes it;
    /// the keys cached here are as the region has them.
    fn clip(&self, mut found: WorkStoreMatch) -> WorkStoreMatch {
        let (start, end) = self.keyspace.encode_range(&[], &[]);
        if found.start_key < start {
            found.start_key = start;
        }
        if !end.is_empty() && (found.end_key.is_empty() || found.end_key > end) {
            found.end_key = end;
        }
        found
    }

    fn collect_work_store_matches(&self, store_id: StoreId) -> Vec<WorkStoreMatch> {
        self.region_cache
            .collect_work_store_matches(store_id)
            .into_iter()
            .map(|found| self.clip(found))
            .collect()
    }

    /// client-go `dropMovedUnresolvedLocked`: a failure ends only once its
    /// whole key range is cached and works on other stores. A cache entry
    /// that expired is not a success.
    fn drop_moved_unresolved(&self, task: &mut StoreCacheRefreshTask, store_id: StoreId) {
        task.unresolved.retain(|id, failed| match self.region_cache.classify_work_store(id, store_id) {
            WorkStoreMatchState::OnStore => true,
            WorkStoreMatchState::Moved => false,
            WorkStoreMatchState::Gone => {
                !self.region_cache.is_work_store_range_resolved(&failed.start_key, &failed.end_key, store_id)
            }
        });
    }

    /// client-go `ResetStoreCacheRefresh`.
    fn reset(&self, store_id: StoreId) -> std::result::Result<(), StoreCacheRefreshBusy> {
        let mut tasks = self.tasks.lock();
        if tasks.get(&store_id).is_some_and(|task| task.round.is_some()) {
            return Err(StoreCacheRefreshBusy);
        }
        tasks.remove(&store_id);
        Ok(())
    }

    /// client-go `storeCacheStatusLocked`; without a task, a store nobody
    /// refreshed.
    fn status_of(&self, store_id: StoreId, task: Option<&StoreCacheRefreshTask>) -> StoreCacheStatus {
        let matched = self.region_cache.count_work_store_matches(store_id);
        let failed = task.map_or(0, |task| task.unresolved.len());
        let in_progress = task.is_some_and(|task| task.round.is_some());
        StoreCacheStatus {
            store_id,
            matched,
            failed,
            ready: matched == 0 && failed == 0 && !in_progress,
            in_progress,
            observed_at: unix_now(),
        }
    }

    /// client-go `GetStoreCacheStatus`.
    fn status(&self, store_id: StoreId) -> StoreCacheStatus {
        let mut tasks = self.tasks.lock();
        let mut task = tasks.get_mut(&store_id);
        if let Some(task) = &mut task {
            self.drop_moved_unresolved(task, store_id);
        }
        let status = self.status_of(store_id, task.as_deref());
        // client-go `recycleIfIdleReadyLocked`.
        if status.ready {
            tasks.remove(&store_id);
        }
        status
    }

    /// client-go `acquireRefreshRound` and `StartRefreshStoreCache`: starts a
    /// refresh, or joins the running one. The status is the one at the start;
    /// there is no round for store 0 or a closed store.
    fn start(&self, store_id: StoreId) -> (StoreCacheStatus, Option<RefreshRound>, bool) {
        if store_id == 0 {
            return (StoreCacheStatus { ready: true, observed_at: unix_now(), ..Default::default() }, None, false);
        }
        let mut tasks = self.tasks.lock();
        if self.cancellation.is_cancelled() {
            return (StoreCacheStatus { store_id, observed_at: unix_now(), ..Default::default() }, None, false);
        }
        let task = tasks.entry(store_id).or_default();
        if let Some(round) = task.round.clone() {
            return (self.status_of(store_id, Some(task)), Some(round), false);
        }
        let (result, done) = watch::channel(None);
        let round = RefreshRound {
            done,
            cancellation: self.cancellation.with_deadline(Instant::now() + STORE_CACHE_REFRESH_JOB_TIMEOUT),
        };
        task.round = Some(round.clone());
        let status = self.status_of(store_id, Some(task));
        drop(tasks);
        let (refresher, cancellation) = (self.clone(), round.cancellation.clone());
        drop(crate::go::spawn_background(async move {
            refresher.execute_refresh_round(store_id, &cancellation, result).await;
        }));
        (status, Some(round), true)
    }

    /// client-go `RefreshStoreCache`: waits for the refresh it started, or for
    /// the one running. Ending `cancellation` ends a refresh this call
    /// started, else only its wait.
    async fn refresh(&self, cancellation: &Cancellation, store_id: StoreId) -> StoreCacheRefreshResult {
        let failed = |error: String| StoreCacheRefreshResult {
            store_id,
            errors: vec![error],
            observed_at: unix_now(),
            ..Default::default()
        };
        let (status, round, owner) = self.start(store_id);
        let Some(mut round) = round else {
            if store_id == 0 {
                return StoreCacheRefreshResult { ready: true, observed_at: status.observed_at, ..Default::default() };
            }
            return failed("store is closed".to_owned());
        };
        tokio::select! {
            biased;
            _ = round.done.wait_for(Option::is_some) => {}
            () = cancellation.cancelled() => {
                if !owner {
                    return failed(cancellation.err().unwrap_or(Error::ContextCanceled).to_string());
                }
                round.cancellation.cancel();
            }
        }
        match round.done.wait_for(Option::is_some).await.map(|result| result.clone()) {
            Ok(Some(result)) => result,
            _ => failed("store is closed".to_owned()),
        }
    }

    /// client-go `executeRefreshRound`.
    async fn execute_refresh_round(
        &self,
        store_id: StoreId,
        cancellation: &Cancellation,
        done: watch::Sender<Option<StoreCacheRefreshResult>>,
    ) {
        let (mut result, events) = self.run_refresh(cancellation, store_id).await;
        let mut tasks = self.tasks.lock();
        let task = tasks.entry(store_id).or_default();
        for ProbeEvent { id, start_key, end_key, outcome } in events {
            if let ProbeOutcome::Failed(error) = outcome {
                task.unresolved.insert(id, UnresolvedFail { start_key, end_key, error });
            }
        }
        self.drop_moved_unresolved(task, store_id);
        result.failed = task.unresolved.len();
        result.ready = result.remaining == 0 && result.failed == 0;
        result.errors = task
            .unresolved
            .values()
            .filter(|failed| !failed.error.is_empty())
            .take(MAX_ERRORS)
            .map(|failed| failed.error.clone())
            .collect();
        task.round = None;
        if result.ready {
            tasks.remove(&store_id);
        }
        done.send_replace(Some(result));
    }

    /// client-go `runRefresh`: asks the store about every region that works on
    /// it, [`STORE_CACHE_REFRESH_WORKERS`] at a time.
    async fn run_refresh(
        &self,
        cancellation: &Cancellation,
        store_id: StoreId,
    ) -> (StoreCacheRefreshResult, Vec<ProbeEvent>) {
        let mut matches = self.collect_work_store_matches(store_id);
        let mut have: HashSet<_> = matches.iter().map(|found| found.region.clone()).collect();
        let (retried, mut events) = self.recover_gone_unresolved(cancellation, store_id, &mut have).await;
        matches.extend(retried);
        let scanned = matches.len();
        let probed: Vec<_> = futures::stream::iter(matches)
            .map(|found| async move {
                let outcome = match cancellation.err() {
                    Some(error) => ProbeOutcome::Failed(error.to_string()),
                    None => self.probe_work_store_match(cancellation, store_id, found.clone()).await,
                };
                ProbeEvent { id: found.region, start_key: found.start_key, end_key: found.end_key, outcome }
            })
            .buffer_unordered(STORE_CACHE_REFRESH_WORKERS)
            .collect()
            .await;
        let result = StoreCacheRefreshResult {
            store_id,
            scanned,
            matched: scanned,
            updated: probed.iter().filter(|event| event.outcome == ProbeOutcome::Applied).count(),
            remaining: self.region_cache.count_work_store_matches(store_id),
            observed_at: unix_now(),
            ..Default::default()
        };
        events.extend(probed);
        (result, events)
    }

    /// client-go `recoverGoneUnresolved`: loads the ranges of failures whose
    /// cache is gone and that no moved region covers, and answers the regions
    /// found to work on the store.
    async fn recover_gone_unresolved(
        &self,
        cancellation: &Cancellation,
        store_id: StoreId,
        have: &mut HashSet<RegionVerId>,
    ) -> (Vec<WorkStoreMatch>, Vec<ProbeEvent>) {
        let gone: Vec<(RegionVerId, UnresolvedFail)> = self.tasks.lock().get(&store_id).map_or_else(Vec::new, |task| {
            task.unresolved
                .iter()
                .filter(|(id, _)| {
                    !have.contains(*id)
                        && self.region_cache.classify_work_store(id, store_id) == WorkStoreMatchState::Gone
                })
                .map(|(id, failed)| (id.clone(), failed.clone()))
                .collect()
        });
        let moved = |(id, failed): (RegionVerId, UnresolvedFail)| ProbeEvent {
            id,
            start_key: failed.start_key,
            end_key: failed.end_key,
            outcome: ProbeOutcome::Moved,
        };
        let mut events = Vec::new();
        let mut candidates = Vec::new();
        for item in gone {
            if cancellation.is_cancelled() {
                break;
            }
            let (covered_to, complete, resolved) =
                self.region_cache.work_store_range_status(&item.1.start_key, &item.1.end_key, store_id);
            if resolved {
                events.push(moved(item));
            } else if !complete {
                candidates.push((item, covered_to));
            }
            // Fully cached but not resolved: what is left are probes of the
            // store, not another walk from the start key.
        }
        let mut located = false;
        for ((_, failed), start_key) in &candidates {
            if cancellation.is_cancelled() {
                break;
            }
            located |= self.locate_failed_range(cancellation, start_key, &failed.end_key).await;
        }
        // Each candidate is looked at after all the walks, with the splits
        // and merges they found.
        for (item, _) in candidates {
            if self.region_cache.is_work_store_range_resolved(&item.1.start_key, &item.1.end_key, store_id) {
                events.push(moved(item));
            }
        }
        if !located {
            return (Vec::new(), events);
        }
        let mut extra = self.collect_work_store_matches(store_id);
        extra.retain(|found| have.insert(found.region.clone()));
        (extra, events)
    }

    /// client-go `locateFailedRange`: loads the regions of
    /// `[start_key, end_key)`, at most
    /// [`STORE_CACHE_REFRESH_RECOVER_MAX_SPANS`] a batch and an interval
    /// between batches. The answer is whether any was loaded.
    async fn locate_failed_range(&self, cancellation: &Cancellation, start_key: &[u8], end_key: &[u8]) -> bool {
        let mut backoffer = RetryBackoffer::new(cancellation.clone(), STORE_CACHE_REFRESH_RECOVER_BACKOFF);
        let mut progressed = false;
        let mut current = start_key.to_vec();
        while !cancellation.is_cancelled() {
            let range = pdpb::KeyRange { start_key: current.clone(), end_key: end_key.to_vec() };
            let loaded = self
                .region_cache
                .batch_load_regions_with_key_ranges(
                    vec![range],
                    STORE_CACHE_REFRESH_RECOVER_MAX_SPANS,
                    false,
                    false,
                    &mut backoffer,
                )
                .await;
            let Some(last) = loaded.ok().and_then(|mut regions| regions.pop()) else {
                return progressed;
            };
            progressed = true;
            let last_end = &last.region.end_key;
            if last_end.is_empty() || (!end_key.is_empty() && last_end.as_slice() >= end_key) || *last_end <= current {
                return progressed;
            }
            current.clone_from(last_end);
            if !sleep_ctx(cancellation, STORE_CACHE_REFRESH_RECOVER_INTERVAL).await {
                return progressed;
            }
        }
        progressed
    }

    /// client-go `probeWorkStoreMatch`.
    async fn probe_work_store_match(
        &self,
        cancellation: &Cancellation,
        store_id: StoreId,
        mut found: WorkStoreMatch,
    ) -> ProbeOutcome {
        let address = match self.region_cache.shared_store_by_id(store_id).await {
            Ok(store) if !store.address.is_empty() => store.address.clone(),
            Ok(_) => return ProbeOutcome::Failed("missing store address or peer".to_owned()),
            Err(error) => return ProbeOutcome::Failed(error.to_string()),
        };
        let mut last = String::new();
        let mut reloaded = false;
        for attempt in 1..=STORE_CACHE_REFRESH_ATTEMPTS {
            if let Some(error) = cancellation.err() {
                return ProbeOutcome::Failed(error.to_string());
            }
            match self.region_cache.classify_work_store(&found.region, store_id) {
                WorkStoreMatchState::Moved => return ProbeOutcome::Moved,
                WorkStoreMatchState::Gone => {
                    return ProbeOutcome::Failed("cache entry expired or removed".to_owned());
                }
                WorkStoreMatchState::OnStore => {}
            }
            let answer = self.send_one_shot_get(cancellation, &address, &found).await;
            match answer {
                Err(error) if error.reload && !reloaded => last = error.message,
                Ok(Some(leader)) => {
                    match self.region_cache.apply_leader_if_on_store(&found.region, &leader, store_id) {
                        (true, _) => return ProbeOutcome::Applied,
                        (_, true) => return ProbeOutcome::Moved,
                        _ => {}
                    }
                    if reloaded {
                        return ProbeOutcome::Failed(self.peer_miss_detail(
                            &found.region,
                            store_id,
                            &leader,
                            "new_leader_peer_not_in_cache_after_reload",
                        ));
                    }
                    last = self.peer_miss_detail(&found.region, store_id, &leader, "new_leader_peer_not_in_cache");
                }
                Ok(None) | Err(_) => {
                    last = answer.err().map_or_else(|| "still leader or empty NotLeader".to_owned(), |error| error.message);
                    if attempt < STORE_CACHE_REFRESH_ATTEMPTS && !sleep_ctx(cancellation, STORE_CACHE_REFRESH_BACKOFF).await {
                        return ProbeOutcome::Failed(cancellation.err().unwrap_or(Error::ContextCanceled).to_string());
                    }
                    continue;
                }
            }
            // The cached region is stale. A leader it does not know is
            // dropped with it: only the new snapshot is asked about.
            reloaded = true;
            match self.reload_original_match(cancellation, &found, store_id).await {
                Reloaded::Moved => return ProbeOutcome::Moved,
                Reloaded::Unresolved => return ProbeOutcome::Failed(last),
                Reloaded::OnStore(next) => found = next,
            }
        }
        ProbeOutcome::Failed(last)
    }

    /// client-go `reloadOriginalMatch`. A new region at the original start key
    /// does not resolve the failed range: a split sibling may be missing or
    /// still work on the store, so the whole range is loaded and checked.
    async fn reload_original_match(
        &self,
        cancellation: &Cancellation,
        original: &WorkStoreMatch,
        store_id: StoreId,
    ) -> Reloaded {
        self.region_cache.invalidate_region_cache(original.region.clone()).await;
        let mut backoffer = RetryBackoffer::new(cancellation.clone(), STORE_CACHE_REFRESH_RECOVER_BACKOFF);
        let start = Key::from(original.start_key.clone());
        let Ok(located) = self.region_cache.get_region_by_key_with_backoff(&start, &mut backoffer).await else {
            return Reloaded::Unresolved;
        };
        let located = located.ver_id();
        let next = match self.region_cache.classify_work_store(&located, store_id) {
            WorkStoreMatchState::Gone => return Reloaded::Unresolved,
            WorkStoreMatchState::Moved => Reloaded::Moved,
            WorkStoreMatchState::OnStore => match self.region_cache.work_store_match_on_store(&located, store_id) {
                Some(found) => Reloaded::OnStore(self.clip(found)),
                None => return Reloaded::Unresolved,
            },
        };
        let resolved =
            || self.region_cache.is_work_store_range_resolved(&original.start_key, &original.end_key, store_id);
        if !resolved() {
            self.locate_failed_range(cancellation, &original.start_key, &original.end_key).await;
            if !resolved() {
                return Reloaded::Unresolved;
            }
        }
        next
    }

    /// client-go `peerMissDetail`.
    fn peer_miss_detail(&self, id: &RegionVerId, store_id: StoreId, leader: &metapb::Peer, class: &str) -> String {
        let mut detail = format!("class={class} region={} store={store_id}", id.id);
        if let Some(region) = self.region_cache.cached_region(id) {
            let peers: Vec<_> = region.region.peers.iter().map(|peer| peer.id.to_string()).collect();
            let _ = write!(detail, " peers={}", peers.join(","));
        }
        let _ = write!(detail, " not_leader_peer={}", leader.id);
        detail
    }

    /// client-go `sendOneShotGet`: one Get at the largest version to the
    /// store itself, with no routing or retry.
    async fn send_one_shot_get(&self, cancellation: &Cancellation, address: &str, found: &WorkStoreMatch) -> ProbeAnswer {
        let failed = |error: Error| ProbeError { message: error.to_string(), reload: false };
        let mut request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                region_id: found.region.id,
                region_epoch: Some(metapb::RegionEpoch { conf_ver: found.region.conf_ver, version: found.region.ver }),
                peer: Some(found.peer.clone()),
                request_source: build_request_source(true, INTERNAL_TXN_STORE_CACHE_REFRESH, ""),
                ..Default::default()
            }),
            key: found.start_key.clone(),
            version: u64::MAX,
            ..Default::default()
        };
        request.set_api_version(self.keyspace.api_version());
        request.set_keyspace_id(self.keyspace.context_keyspace_id());
        let response = tokio::select! {
            response = self.client.send_get(address, request, STORE_CACHE_REFRESH_RPC_TIMEOUT) => response.map_err(failed)?,
            () = cancellation.cancelled() => {
                return Err(failed(cancellation.err().unwrap_or(Error::ContextCanceled)));
            }
        };
        let Some(error) = response.region_error else {
            return Ok(None);
        };
        if let Some(not_leader) = error.not_leader {
            return Ok(not_leader.leader);
        }
        let message = if error.message.is_empty() {
            crate::error::protobuf_text(&*error).to_string()
        } else {
            error.message.clone()
        };
        Err(ProbeError { message, reload: needs_region_reload(&error) })
    }
}

/// What `reloadOriginalMatch` found in the region's place.
enum Reloaded {
    Moved,
    OnStore(WorkStoreMatch),
    Unresolved,
}

impl<PdC: PdClient> KvStore<PdC> {
    /// `None` for a store whose PD client keeps no region cache, as a test's.
    fn store_cache_refresher(&self) -> Option<Box<dyn StoreCacheRefresh>> {
        self.inner.pd_client().store_cache_refresher(RefreshedStore {
            client: Arc::new(self.clone()),
            keyspace: self.inner.keyspace(),
            cancellation: self.runtime.cancellation.clone(),
            tasks: self.runtime.refresh_tasks.clone(),
        })
    }

    /// client-go `KVStore.ResetStoreCacheRefresh`: drops the failures kept for
    /// `store_id`, unless a refresh of it is running. It marks nothing
    /// successful: it is for the rollout after one that gave up waiting.
    pub fn reset_store_cache_refresh(&self, store_id: StoreId) -> std::result::Result<(), StoreCacheRefreshBusy> {
        self.store_cache_refresher().map_or(Ok(()), |refresher| refresher.reset(store_id))
    }

    /// client-go `KVStore.GetStoreCacheStatus`: the unexpired cached regions
    /// that work on `store_id`, and the failures of earlier refreshes.
    pub fn get_store_cache_status(&self, store_id: StoreId) -> StoreCacheStatus {
        self.store_cache_refresher().map_or_else(|| nothing_cached(store_id), |refresher| refresher.status(store_id))
    }

    /// client-go `KVStore.StartRefreshStoreCache`: starts a refresh in the
    /// background, or joins the one running, and answers the status it starts
    /// from.
    pub fn start_refresh_store_cache(&self, store_id: StoreId) -> StoreCacheStatus {
        self.store_cache_refresher().map_or_else(|| nothing_cached(store_id), |refresher| refresher.start(store_id))
    }

    /// client-go `KVStore.RefreshStoreCache`: asks the store with a Get about
    /// each cached region that works on it, and moves the region to the
    /// leader its NotLeader names.
    pub async fn refresh_store_cache(&self, cancellation: &Cancellation, store_id: StoreId) -> StoreCacheRefreshResult {
        match self.store_cache_refresher() {
            Some(refresher) => refresher.refresh(cancellation, store_id).await,
            None => StoreCacheRefreshResult { store_id, ready: true, observed_at: unix_now(), ..Default::default() },
        }
    }
}

/// The status of a store no cached region works on.
fn nothing_cached(store_id: StoreId) -> StoreCacheStatus {
    StoreCacheStatus { store_id, ready: true, observed_at: unix_now(), ..Default::default() }
}

#[cfg(test)]
mod tests;
