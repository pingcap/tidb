//! Shared state from client-go's `internal/locate` package.
//!
//! The public source-shaped cache and sender façades live in `region_cache`,
//! `region_request`, and `tikv`; this module owns their private selector,
//! health, flow-accounting, and slow-score state.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;

use crate::retry::RetryConfig;

use crate::kv::ReplicaReadType;
use rand::seq::IndexedRandom;

pub(crate) const SLOW_SCORE_THRESHOLD: u64 = 80;
const SLOW_SCORE_INITIAL: u64 = 1;
const SLOW_SCORE_MAX: u64 = 100;
const SLOW_SCORE_INITIAL_TIMEOUT_US: u64 = 500_000;
const SLOW_SCORE_MAX_TIMEOUT_US: u64 = 30_000_000;
const SLIDING_WINDOW_SIZE: usize = 10;
const TIKV_SLOW_SCORE_DECAY_PER_SECOND: f64 = 20.0 / 60.0;
const TIKV_SLOW_SCORE_THRESHOLD: i64 = 80;
const TIKV_SLOW_SCORE_UPDATE_INTERVAL: Duration = Duration::from_millis(100);
const TIKV_SLOW_SCORE_ACTIVE_UPDATE_INTERVAL: Duration = Duration::from_secs(15);

/// client-go's private `accessMode`, used to index region-cache stores.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum AccessMode {
    TiKvOnly = 0,
    TiFlashOnly = 1,
    #[cfg(test)]
    NumAccessMode = 2,
}

impl fmt::Display for AccessMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TiKvOnly => formatter.write_str("TiKvOnly"),
            Self::TiFlashOnly => formatter.write_str("TiFlashOnly"),
            #[cfg(test)]
            Self::NumAccessMode => write!(formatter, "{}", *self as u8),
        }
    }
}

/// client-go's private `replicaFlowsType` used by store flow accounting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
#[doc(hidden)]
pub enum ReplicaFlowsType {
    ToLeader = 0,
    ToFollower = 1,
    NumReplicaFlowsType = 2,
}

impl fmt::Display for ReplicaFlowsType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ToLeader => formatter.write_str("ToLeader"),
            Self::ToFollower => formatter.write_str("ToFollower"),
            Self::NumReplicaFlowsType => write!(formatter, "{}", *self as u8),
        }
    }
}

/// Fixed-size moving count/value window from `slow_score.go`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct CountSlidingWindow {
    average: u64,
    sum: u64,
    history: Vec<u64>,
}

impl CountSlidingWindow {
    pub(crate) const fn average(&self) -> u64 {
        self.average
    }

    #[cfg(test)]
    pub(crate) const fn sum(&self) -> u64 {
        self.sum
    }

    /// Appends a value and returns the source relative gradient.
    pub(crate) fn append(&mut self, value: u64) -> f64 {
        let previous_average = self.average;
        if self.history.len() < SLIDING_WINDOW_SIZE {
            self.sum = self.sum.wrapping_add(value);
        } else {
            self.sum = self.sum.wrapping_sub(self.history[0]).wrapping_add(value);
            self.history.remove(0);
        }
        self.history.push(value);
        self.average = self.sum / self.history.len() as u64;
        if previous_average > 0 && value != previous_average {
            (value as f64 - previous_average as f64) / previous_average as f64
        } else {
            1e-6
        }
    }
}

/// Concurrent request counters plus the single-tick moving windows used to
/// derive client-side store slow scores. `record` may run concurrently with
/// another request; the periodic `update` serializes window mutation.
#[derive(Debug)]
#[doc(hidden)]
pub struct SlowScoreStat {
    average_score: AtomicU64,
    average_timecost_us: AtomicU64,
    interval_timecost_us: AtomicU64,
    interval_update_count: AtomicU64,
    timecost_window: Mutex<CountSlidingWindow>,
    update_count_window: Mutex<CountSlidingWindow>,
}

impl Default for SlowScoreStat {
    fn default() -> Self {
        Self {
            average_score: AtomicU64::new(0),
            average_timecost_us: AtomicU64::new(0),
            interval_timecost_us: AtomicU64::new(0),
            interval_update_count: AtomicU64::new(0),
            timecost_window: Mutex::new(CountSlidingWindow::default()),
            update_count_window: Mutex::new(CountSlidingWindow::default()),
        }
    }
}

impl SlowScoreStat {
    pub fn score(&self) -> u64 {
        self.average_score.load(Ordering::Acquire)
    }

    pub fn is_slow(&self) -> bool {
        self.score() >= SLOW_SCORE_THRESHOLD
    }

    /// Records one request duration, preserving source microsecond rounding.
    pub fn record(&self, timecost: Duration) {
        self.interval_update_count.fetch_add(1, Ordering::AcqRel);
        if self.average_timecost_us.load(Ordering::Acquire) == 0 {
            self.average_score
                .store(SLOW_SCORE_INITIAL, Ordering::Release);
            self.average_timecost_us
                .store(SLOW_SCORE_INITIAL_TIMEOUT_US, Ordering::Release);
            self.interval_timecost_us.store(
                u64::try_from(timecost.as_micros()).unwrap_or(u64::MAX),
                Ordering::Release,
            );
            return;
        }
        let timecost_us = u64::try_from(timecost.as_micros()).unwrap_or(u64::MAX);
        if timecost_us >= SLOW_SCORE_MAX_TIMEOUT_US {
            self.average_score.store(SLOW_SCORE_MAX, Ordering::Release);
            return;
        }
        self.interval_timecost_us
            .fetch_add(timecost_us, Ordering::AcqRel);
    }

    /// Performs client-go's periodic slow-score update.
    pub fn update(&self) {
        if self.average_timecost_us.load(Ordering::Acquire) == 0 {
            self.average_score
                .store(SLOW_SCORE_INITIAL, Ordering::Release);
            self.average_timecost_us
                .store(SLOW_SCORE_INITIAL_TIMEOUT_US, Ordering::Release);
            return;
        }

        let average_timecost = self.average_timecost_us.load(Ordering::Acquire);
        let update_count = self.interval_update_count.load(Ordering::Acquire);
        let interval_timecost = self.interval_timecost_us.load(Ordering::Acquire);
        let (update_gradient, timecost_gradient, window_average) = if update_count > 0 {
            let interval_average = interval_timecost / update_count;
            let update_gradient = self
                .update_count_window
                .lock()
                .unwrap()
                .append(update_count);
            let mut timecost_window = self.timecost_window.lock().unwrap();
            let timecost_gradient = timecost_window.append(interval_average);
            (
                update_gradient,
                timecost_gradient,
                timecost_window.average(),
            )
        } else {
            (1.0, 1.0, self.timecost_window.lock().unwrap().average())
        };

        let average_score = self.average_score.load(Ordering::Acquire);
        let score = if update_gradient + 0.1 <= 1e-9 && timecost_gradient - 0.1 >= 1e-9 {
            let rise_ratio = (timecost_gradient / update_gradient).abs().min(5.43);
            (average_score as f64 * rise_ratio + 1.0)
                .min(SLOW_SCORE_MAX as f64)
                .ceil() as u64
        } else {
            let cost_score = (1.0 + update_gradient.abs())
                .clamp(SLOW_SCORE_INITIAL as f64, 2.71)
                .ceil() as u64;
            if average_score <= SLOW_SCORE_INITIAL + cost_score {
                SLOW_SCORE_INITIAL
            } else {
                average_score - cost_score
            }
        };
        let _ = self.average_score.compare_exchange(
            average_score,
            score,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        let _ = self.average_timecost_us.compare_exchange(
            average_timecost,
            window_average,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.interval_timecost_us.store(0, Ordering::Release);
        self.interval_update_count.store(0, Ordering::Release);
    }

    pub fn mark_already_slow(&self) {
        self.average_score.store(SLOW_SCORE_MAX, Ordering::Release);
    }

    #[cfg(test)]
    fn reset(&mut self) {
        *self = Self {
            average_score: AtomicU64::new(SLOW_SCORE_INITIAL),
            ..Default::default()
        };
    }
}

/// Client-go store-owned health state, shared by topology and request views.
#[derive(Debug)]
#[doc(hidden)]
pub struct StoreHealthStatus {
    /// Go `storeID`, reported when the slow flag flips.
    store_id: u64,
    client_side_slow_score: SlowScoreStat,
    tikv_side_slow_score: TikvSideSlowScore,
    is_slow: AtomicBool,
    noisy_groups: NoisyGroups,
    accepted_feedback: Mutex<Option<AcceptedFeedback>>,
}

#[derive(Debug, Default)]
struct TikvSideSlowScore {
    // Go reads these fields independently without taking the writer mutex.
    // ArcSwap retains the immutable Instant while a reader observes it.
    has_feedback: AtomicBool,
    score: AtomicI64,
    last_update: ArcSwapOption<Instant>,
    feedback: Mutex<()>,
}

impl TikvSideSlowScore {
    fn elapsed_since_update(&self, now: Instant) -> Option<Duration> {
        self.last_update
            .load()
            .as_ref()
            .map(|last| now.saturating_duration_since(**last))
    }

    fn needs_refreshing(&self, now: Instant) -> bool {
        self.elapsed_since_update(now)
            .is_some_and(|elapsed| elapsed >= TIKV_SLOW_SCORE_ACTIVE_UPDATE_INTERVAL)
    }

    fn record(&self, score: i64, now: Instant) {
        // Preserve Go's pre-lock score comparison: an unchanged score refreshes
        // its timestamp even inside the changed-score rate-limit window.
        if self.score.load(Ordering::Acquire) == score {
            if score > 1 {
                let _update = match self.feedback.try_lock() {
                    Err(TryLockError::WouldBlock) => return,
                    result => result.unwrap(),
                };
                self.last_update.store(Some(Arc::new(now)));
            }
            return;
        }
        if self
            .elapsed_since_update(now)
            .is_some_and(|elapsed| elapsed < TIKV_SLOW_SCORE_UPDATE_INTERVAL)
        {
            return;
        }
        let _update = match self.feedback.try_lock() {
            Err(TryLockError::WouldBlock) => return,
            result => result.unwrap(),
        };
        self.has_feedback.store(true, Ordering::Release);
        // Another writer may have refreshed the timestamp before we locked.
        if self
            .elapsed_since_update(now)
            .is_some_and(|elapsed| elapsed < TIKV_SLOW_SCORE_UPDATE_INTERVAL)
        {
            return;
        }
        self.score.store(score, Ordering::Release);
        self.last_update.store(Some(Arc::new(now)));
    }

    fn decay(&self, now: Instant) {
        // The active callback can publish fresh feedback. Check before trying
        // the write lock, and again under it, just as Go's periodic tick does.
        if !self.needs_refreshing(now) {
            return;
        }
        let _update = match self.feedback.try_lock() {
            Err(TryLockError::WouldBlock) => return,
            result => result.unwrap(),
        };
        let Some(elapsed) = self.elapsed_since_update(now) else {
            return;
        };
        if elapsed < TIKV_SLOW_SCORE_ACTIVE_UPDATE_INTERVAL {
            return;
        }
        let score = self.score.load(Ordering::Acquire);
        if score < 1 {
            return;
        }
        let score = ((score as f64 - TIKV_SLOW_SCORE_DECAY_PER_SECOND * elapsed.as_secs_f64())
            .round() as i64)
            .max(1);
        self.score.store(score, Ordering::Release);
        self.last_update.store(Some(Arc::new(now)));
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[doc(hidden)]
pub struct HealthStatusDetail {
    pub client_side_slow_score: i64,
    pub tikv_side_slow_score: i64,
}

impl std::fmt::Display for HealthStatusDetail {
    /// Go `HealthStatusDetail.String()`.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{{ ClientSideSlowScore: {}, TiKVSideSlowScore: {} }}",
            self.client_side_slow_score, self.tikv_side_slow_score
        )
    }
}

impl HealthStatusDetail {
    pub fn is_slow(self) -> bool {
        self.client_side_slow_score as u64 >= SLOW_SCORE_THRESHOLD
            || self.tikv_side_slow_score >= TIKV_SLOW_SCORE_THRESHOLD
    }
}

impl Default for StoreHealthStatus {
    fn default() -> Self {
        Self::new(0)
    }
}

impl StoreHealthStatus {
    /// Go `newStoreHealthStatus(storeID)`.
    pub fn new(store_id: u64) -> Self {
        Self {
            store_id,
            client_side_slow_score: SlowScoreStat::default(),
            tikv_side_slow_score: TikvSideSlowScore::default(),
            is_slow: AtomicBool::new(false),
            noisy_groups: NoisyGroups::default(),
            accepted_feedback: Mutex::new(None),
        }
    }
}

/// client-go `healthFeedbackFreshDuration`: how long an accepted feedback's
/// sequence number, and the resource groups it blames, are trusted.
pub(crate) const HEALTH_FEEDBACK_FRESH_DURATION: Duration = Duration::from_secs(5);

/// client-go `noisyReport`: the resource groups a store said overload it, and
/// when this client adopted the statement.
#[derive(Debug)]
struct NoisyReport {
    groups: Vec<String>,
    at: Instant,
}

/// client-go `noisyGroups`: the resource groups a store blames for its own
/// overload, from its last `HealthFeedback`. Empty until the first report,
/// which means unknown, not "nobody is noisy".
#[derive(Debug, Default)]
pub(crate) struct NoisyGroups {
    report: ArcSwapOption<NoisyReport>,
}

impl NoisyGroups {
    /// Adopts the reported groups as of `now`; none clears the set.
    pub(crate) fn replace(&self, groups: &[String], now: Instant) {
        self.report
            .store(Some(Arc::new(NoisyReport { groups: groups.to_vec(), at: now })));
    }

    /// Whether the store named `group` recently enough for the report to
    /// still be trusted. `now` is read only when a report names it.
    pub(crate) fn contains(&self, group: &str, now: impl FnOnce() -> Instant) -> bool {
        if group.is_empty() {
            return false;
        }
        let report = self.report.load();
        report.as_ref().is_some_and(|report| {
            report.groups.iter().any(|name| name == group)
                && now().saturating_duration_since(report.at) < HEALTH_FEEDBACK_FRESH_DURATION
        })
    }
}

/// client-go `Store.feedbackMu`'s baseline: the last accepted feedback.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AcceptedFeedback {
    pub(crate) seq: u64,
    pub(crate) at: Instant,
}

impl AcceptedFeedback {
    /// client-go `acceptHealthFeedback`: whether feedback `seq` is new to
    /// `baseline`, which it then becomes. A store that numbers none sends 0,
    /// always accepted and never the baseline; an old number is accepted again
    /// once the baseline is stale, so a restarted store is heard.
    pub(crate) fn accept(baseline: &mut Option<Self>, seq: u64, now: Instant) -> bool {
        if seq == 0 {
            return true;
        }
        if baseline.is_some_and(|last| {
            seq <= last.seq
                && now.saturating_duration_since(last.at) < HEALTH_FEEDBACK_FRESH_DURATION
        }) {
            return false;
        }
        *baseline = Some(Self { seq, at: now });
        true
    }
}

impl StoreHealthStatus {
    /// client-go `Store.recordHealthFeedback`: a feedback older than the last
    /// accepted one is dropped; an absent group report leaves the last one.
    pub(crate) fn record_health_feedback(
        &self,
        feedback: &crate::proto::kvrpcpb::HealthFeedback,
        now: Instant,
    ) {
        let mut accepted = self.accepted_feedback.lock().unwrap_or_else(|e| e.into_inner());
        if !AcceptedFeedback::accept(&mut accepted, feedback.feedback_seq_no, now) {
            return;
        }
        self.record_tikv_slow_score(i64::from(feedback.slow_score), now);
        if let Some(noisy) = &feedback.noisy_groups {
            self.noisy_groups.replace(&noisy.names, now);
        }
    }

    /// client-go `storeBlamesRequestGroup`: whether the store's last health
    /// feedback names the request's own resource group as overloading it.
    pub(crate) fn blames(&self, resource_group: &str) -> bool {
        self.noisy_groups.contains(resource_group, Instant::now)
    }
}

impl StoreHealthStatus {
    pub fn is_slow(&self) -> bool {
        self.is_slow.load(Ordering::Acquire)
    }

    pub fn detail(&self) -> HealthStatusDetail {
        HealthStatusDetail {
            client_side_slow_score: self.client_side_slow_score.score() as i64,
            tikv_side_slow_score: self.tikv_side_slow_score.score.load(Ordering::Acquire),
        }
    }

    /// client-go `clientSideSlowScore.intervalUpdCount`.
    #[cfg(test)]
    pub(crate) fn client_side_samples(&self) -> u64 {
        self.client_side_slow_score.interval_update_count.load(Ordering::Relaxed)
    }

    pub fn record_client_side_latency(&self, timecost: Duration) {
        self.client_side_slow_score.record(timecost);
        self.update_slow_flag();
    }

    pub fn mark_already_slow(&self) {
        self.client_side_slow_score.mark_already_slow();
        self.update_slow_flag();
    }

    pub(crate) fn needs_active_feedback(&self, now: Instant) -> bool {
        self.tikv_side_slow_score
            .has_feedback
            .load(Ordering::Acquire)
            && self.tikv_side_slow_score.score.load(Ordering::Acquire) > 1
            && self.tikv_side_slow_score.needs_refreshing(now)
    }

    /// Source `updateTiKVServerSideSlowScore`; contended updates are skipped.
    pub fn record_tikv_slow_score(&self, score: i64, now: Instant) {
        self.tikv_side_slow_score.record(score, now);
        self.update_slow_flag();
    }

    /// Source periodic update when no active-feedback callback is available.
    pub fn tick(&self, now: Instant) {
        self.client_side_slow_score.update();
        if self.needs_active_feedback(now) {
            self.tikv_side_slow_score.decay(now);
        }
        self.update_slow_flag();
    }

    /// Keep the source tick lifecycle around the cache's asynchronous callback:
    /// client score, unlocked feedback request, possible decay, then slow flag.
    pub(crate) async fn tick_with_feedback(
        &self,
        now: Instant,
        feedback: impl Future<Output = ()>,
    ) {
        self.client_side_slow_score.update();
        if self.needs_active_feedback(now) {
            feedback.await;
            self.tikv_side_slow_score.decay(now);
        }
        self.update_slow_flag();
    }

    #[cfg(test)]
    pub(crate) fn lock_feedback_for_test(&self) -> std::sync::MutexGuard<'_, ()> {
        self.tikv_side_slow_score.feedback.lock().unwrap()
    }

    /// Go `updateSlowFlag`.
    fn update_slow_flag(&self) {
        let detail = self.detail();
        let is_slow = detail.is_slow();
        if self.is_slow.swap(is_slow, Ordering::AcqRel) != is_slow {
            log::info!(
                storeID = self.store_id,
                isSlow = is_slow,
                healthDetail:% = detail;
                "store health status changed"
            );
        }
    }
}

const SCORE_NOT_ATTEMPTED: u8 = 1 << 0;
const SCORE_NORMAL_PEER: u8 = 1 << 1;
const SCORE_PREFER_LEADER: u8 = 1 << 2;
const SCORE_LABEL_MATCHES: u8 = 1 << 3;
const SCORE_NOT_SLOW: u8 = 1 << 4;

/// Input snapshot for source `ReplicaSelectMixedStrategy` scoring. Store
/// resolution supplies these facts; keeping it value-based lets selection stay
/// deterministic and independent from cache locks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub enum ReplicaLiveness {
    Reachable,
    Unreachable,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct ReplicaCandidate {
    pub peer_id: u64,
    pub is_leader: bool,
    pub is_learner: bool,
    pub label_matches: bool,
    pub is_slow: bool,
    pub liveness: ReplicaLiveness,
    pub attempts: u8,
    pub data_is_not_ready: bool,
    pub reported_busy: bool,
    pub estimated_wait: Duration,
}

/// Per-request state kept by client-go's `replicaSelector`. It is distinct
/// from the stable user configuration: retry-plan clones retain it for one
/// logical request, while the next user request starts empty.
/// A request's [`ReplicaSelectorState`], allocated only once a send
/// records something in it (a retry, a busy or exhausted replica). A plan
/// and each of its region shards start with none: client-go builds its
/// `replicaSelector` per `SendReqCtx`, and a request answered cleanly the
/// first time never writes to it, so it no longer pays an allocation and a
/// free (and the copy of six sets) per plan and per shard.
#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct ReplicaSelectorSlot(Option<Box<ReplicaSelectorState>>);

impl ReplicaSelectorSlot {
    /// Forgets every recorded attempt: a new selector.
    pub(crate) fn reset(&mut self) {
        self.0 = None;
    }
}

impl std::ops::Deref for ReplicaSelectorSlot {
    type Target = ReplicaSelectorState;

    fn deref(&self) -> &ReplicaSelectorState {
        static EMPTY: std::sync::LazyLock<ReplicaSelectorState> =
            std::sync::LazyLock::new(ReplicaSelectorState::default);
        self.0.as_deref().unwrap_or(&EMPTY)
    }
}

impl std::ops::DerefMut for ReplicaSelectorSlot {
    fn deref_mut(&mut self) -> &mut ReplicaSelectorState {
        self.0.get_or_insert_with(Box::default)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[doc(hidden)]
pub struct ReplicaSelectorState {
    attempts: ReplicaAttempts,
    deadline_exceeded: HashSet<u64>,
    data_is_not_ready: HashSet<u64>,
    leader_busy_peer_id: Option<u64>,
    leader_busy_count: u8,
    leader_busy_probed: bool,
    suspect_not_leader: HashSet<u64>,
    force_leader: bool,
    /// Source `req.SetReplicaReadType(ReplicaReadLeader)`: the reply changed
    /// the request itself, not only where the selector sends it.
    request_is_leader_read: bool,
    no_leader: HashSet<u64>,
    server_busy: HashSet<u64>,
    busy_threshold_disabled: bool,
    /// Source `regionInvalidatedForRetry`: this request's own RegionNotFound
    /// invalidated the region, and its one retry may still use it.
    region_invalidated_for_retry: bool,
    /// That retry goes out with the flags of the attempt it repeats
    /// (`onRegionNotFound` leaves `req.StaleRead` as it is).
    leader_retry_is_stale_read: bool,
    /// Source `pinnedByNoisyReply`: a busy or timed-out attempt landed on a
    /// store that blames the request's own resource group.
    pinned_by_noisy_reply: bool,
    pending_backoffs: HashMap<u64, PendingBackoff>,
}

/// client-go `replica.attempts` and `replica.attemptedTime` of the replicas
/// one request tried. A region has a few peers: they are kept inline, so a
/// send records its attempt without allocating.
#[derive(Clone, Debug, Default)]
struct ReplicaAttempts {
    inline: [ReplicaAttempt; INLINE_REPLICAS],
    len: usize,
    overflow: Vec<ReplicaAttempt>,
}

const INLINE_REPLICAS: usize = 5;

/// A tried peer: its attempt count and attempted time, each present once
/// recorded (as the per-peer entries of a map).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ReplicaAttempt {
    peer_id: u64,
    attempts: Option<u8>,
    attempted_time: Option<Duration>,
}

impl ReplicaAttempts {
    fn entries(&self) -> impl Iterator<Item = &ReplicaAttempt> {
        self.inline[..self.len].iter().chain(self.overflow.iter())
    }

    fn get(&self, peer_id: u64) -> Option<&ReplicaAttempt> {
        self.entries().find(|entry| entry.peer_id == peer_id)
    }

    fn entry(&mut self, peer_id: u64) -> &mut ReplicaAttempt {
        if let Some(index) = self.inline[..self.len].iter().position(|entry| entry.peer_id == peer_id) {
            return &mut self.inline[index];
        }
        if let Some(index) = self.overflow.iter().position(|entry| entry.peer_id == peer_id) {
            return &mut self.overflow[index];
        }
        let fresh = ReplicaAttempt {
            peer_id,
            ..Default::default()
        };
        if self.len < INLINE_REPLICAS {
            self.inline[self.len] = fresh;
            self.len += 1;
            &mut self.inline[self.len - 1]
        } else {
            self.overflow.push(fresh);
            self.overflow.last_mut().expect("just pushed")
        }
    }
}

/// Equal when the same peers carry the same records, in any order (the maps
/// these replace compared so).
impl PartialEq for ReplicaAttempts {
    fn eq(&self, other: &Self) -> bool {
        let recorded = |entry: &&ReplicaAttempt| entry.attempts.is_some() || entry.attempted_time.is_some();
        self.entries().filter(recorded).count() == other.entries().filter(recorded).count()
            && self
                .entries()
                .filter(recorded)
                .all(|entry| other.get(entry.peer_id) == Some(entry))
    }
}

impl Eq for ReplicaAttempts {}

const MAX_REPLICA_ATTEMPTS: u8 = 10;
const MAX_REPLICA_ATTEMPT_TIME: Duration = Duration::from_secs(50);

/// What a route depends on of the request itself.
#[derive(Clone, Copy, Debug, Default)]
pub struct RouteRequest<'a> {
    /// client-go `isReadReq`.
    pub is_read: bool,
    /// The resource group the request runs in; empty for none.
    pub resource_group: &'a str,
    /// client-go `SendReqCtx`'s `et`: the kind of store the request goes to.
    pub endpoint_type: crate::store::EndpointType,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PendingBackoff {
    config: RetryConfig,
    reason: String,
}

impl ReplicaSelectorState {
    pub fn attempts(&self, peer_id: u64) -> u8 {
        self.attempts
            .get(peer_id)
            .and_then(|entry| entry.attempts)
            .unwrap_or_default()
    }

    pub fn data_is_not_ready(&self, peer_id: u64) -> bool {
        self.data_is_not_ready.contains(&peer_id)
    }

    pub(crate) fn attempted_time(&self, peer_id: u64) -> Duration {
        self.attempts
            .get(peer_id)
            .and_then(|entry| entry.attempted_time)
            .unwrap_or_default()
    }

    pub(crate) fn record_attempt(&mut self, peer_id: u64) {
        self.region_invalidated_for_retry = false;
        let entry = self.attempts.entry(peer_id);
        entry.attempts = Some(entry.attempts.map_or(1, |attempts| attempts.saturating_add(1)));
    }

    /// Source records wall-clock RPC duration against both the logical target
    /// and a forwarding proxy. Saturation keeps a pathological duration from
    /// wrapping the selector's 50-second exhaustion boundary.
    pub(crate) fn record_attempted_time(&mut self, peer_id: u64, duration: Duration) {
        let entry = self.attempts.entry(peer_id);
        entry.attempted_time = Some(
            entry
                .attempted_time
                .map_or(duration, |elapsed| elapsed.saturating_add(duration)),
        );
    }

    pub(crate) fn is_exhausted(
        &self,
        peer_id: u64,
        max_attempts: u8,
        max_attempt_time: Option<Duration>,
    ) -> bool {
        self.attempts(peer_id) >= max_attempts
            || max_attempt_time.is_some_and(|limit| self.attempted_time(peer_id) >= limit)
    }

    pub(crate) fn mark_deadline_exceeded(&mut self, peer_id: u64) {
        self.deadline_exceeded.insert(peer_id);
    }

    pub(crate) fn deadline_exceeded(&self, peer_id: u64) -> bool {
        self.deadline_exceeded.contains(&peer_id)
    }

    pub(crate) fn has_deadline_exceeded(&self) -> bool {
        !self.deadline_exceeded.is_empty()
    }

    /// The source leader strategy permits ten sends or fifty cumulative RPC
    /// seconds, unless a selector-local error flag makes the peer unsuitable.
    pub(crate) fn is_leader_candidate(&self, peer_id: u64) -> bool {
        !self.is_exhausted(
            peer_id,
            MAX_REPLICA_ATTEMPTS,
            Some(MAX_REPLICA_ATTEMPT_TIME),
        ) && !self.deadline_exceeded(peer_id)
            && !self.has_no_leader(peer_id)
    }

    /// Source leader selection treats the busy-probe suspicion as a
    /// temporary skip layered on top of ordinary leader eligibility. Keeping
    /// the predicates separate is important because the mixed strategy may
    /// clear the suspicion and restore an otherwise healthy cached leader.
    pub(crate) fn is_leader_selectable(&self, peer_id: u64) -> bool {
        self.is_leader_candidate(peer_id) && !self.should_probe_busy_leader(peer_id)
    }

    pub(crate) fn mark_data_is_not_ready(&mut self, peer_id: u64) {
        self.data_is_not_ready.insert(peer_id);
    }

    pub(crate) fn total_attempts(&self) -> u32 {
        self.attempts
            .entries()
            .filter_map(|entry| entry.attempts)
            .map(u32::from)
            .sum()
    }

    /// Source stale reads probe an untried leader on their second selector
    /// attempt. `total_attempts == 1` corresponds to entering that attempt.
    pub(crate) fn should_probe_stale_leader(&self, leader_peer_id: u64) -> bool {
        self.total_attempts() == 1 && self.attempts(leader_peer_id) == 0
    }

    /// Source client-go#2028 workaround: two zero-wait busy replies from the
    /// cached leader make the next leader read probe a follower for a
    /// `NotLeader` hint. The counter is owned by the current cached leader.
    pub(crate) fn record_busy_leader(&mut self, leader_peer_id: u64) {
        if self.leader_busy_probed {
            return;
        }
        if self.leader_busy_peer_id != Some(leader_peer_id) {
            self.leader_busy_peer_id = Some(leader_peer_id);
            self.leader_busy_count = 0;
        }
        self.leader_busy_count = self.leader_busy_count.saturating_add(1);
        if self.leader_busy_count >= 2 {
            self.suspect_not_leader.insert(leader_peer_id);
            self.leader_busy_probed = true;
        }
    }

    pub(crate) fn should_probe_busy_leader(&self, leader_peer_id: u64) -> bool {
        self.suspect_not_leader.contains(&leader_peer_id)
    }

    /// Clears source's selector-local suspicion after every follower probe is
    /// exhausted. The shared region cache remains valid and the old leader is
    /// retried with the ordinary server-busy backoff behavior.
    pub(crate) fn restore_suspect_leader(&mut self, leader_peer_id: u64) -> bool {
        self.suspect_not_leader.remove(&leader_peer_id) && self.is_leader_candidate(leader_peer_id)
    }

    /// A concrete replacement leader switches client-go's selector to
    /// leader-read mode when that peer has not already been exhausted.
    pub(crate) fn record_not_leader(&mut self, target_peer_id: u64, leader_peer_id: u64) {
        self.no_leader.insert(target_peer_id);

        // `replica.onUpdateLeader` gives an exhausted hinted leader one final
        // chance, then clears only the NotLeader/suspect flags.
        if self.is_exhausted(
            leader_peer_id,
            MAX_REPLICA_ATTEMPTS,
            Some(MAX_REPLICA_ATTEMPT_TIME),
        ) {
            let entry = self.attempts.entry(leader_peer_id);
            entry.attempts = Some(MAX_REPLICA_ATTEMPTS - 1);
            entry.attempted_time = None;
        }
        self.no_leader.remove(&leader_peer_id);
        self.suspect_not_leader.remove(&leader_peer_id);
    }

    /// The hinted leader takes the rest of the request (client-go
    /// `onNotLeader`), unless this request has already spent it.
    pub(crate) fn follow_hinted_leader(&mut self, leader_peer_id: u64) {
        if self.is_leader_candidate(leader_peer_id) {
            self.force_leader = true;
        }
    }

    /// Source `replicaReadType = ReplicaReadLeader`, set by a reply that
    /// sends the rest of the request to the leader: the request's own read
    /// type no longer routes it.
    pub(crate) fn reads_leader(&self) -> bool {
        self.force_leader
    }

    fn read_from_leader(&mut self) {
        self.force_leader = true;
        self.request_is_leader_read = true;
    }

    /// Source `req.ReplicaReadType`, which is the request's own until a reply
    /// turns the request into a leader read.
    pub(crate) fn request_is_leader_read(&self) -> bool {
        self.request_is_leader_read
    }

    #[cfg(test)]
    pub(crate) fn should_force_leader(&self, leader_peer_id: u64) -> bool {
        self.force_leader && self.is_leader_selectable(leader_peer_id)
    }

    /// A hintless NotLeader reply marks only the current selector's attempted
    /// peer. After the source scheduling backoff, leader-read selection must
    /// not immediately send to that known non-leader again.
    pub(crate) fn mark_no_leader(&mut self, peer_id: u64) {
        self.no_leader.insert(peer_id);
    }

    /// Whether this request already received a hintless NotLeader from the peer.
    /// Embedded cache adapters use the same state to bypass forwarding; they
    /// must not reconstruct a second request history.
    pub fn has_no_leader(&self, peer_id: u64) -> bool {
        self.no_leader.contains(&peer_id)
    }

    /// Source `onRegionNotFound` invalidates the shared region immediately
    /// but gives this selector one chance to retry an untried cached leader.
    /// This differs from flashback, which also clears the busy threshold.
    pub(crate) fn force_leader_after_region_not_found(
        &mut self,
        leader_peer_id: u64,
        stale_read: bool,
    ) -> bool {
        if self.attempts(leader_peer_id) != 0 {
            return false;
        }
        self.read_from_leader();
        self.region_invalidated_for_retry = true;
        self.leader_retry_is_stale_read = stale_read;
        true
    }

    /// Whether the leader reads this request now makes are stale reads.
    pub(crate) fn leader_retry_is_stale_read(&self) -> bool {
        self.leader_retry_is_stale_read
    }

    /// Whether the next attempt may use a region that is no longer valid.
    pub(crate) fn region_invalidated_for_retry(&self) -> bool {
        self.region_invalidated_for_retry
    }

    /// Source `pinRetryToLeader`: a busy or timed-out attempt on a store that
    /// blames the request's own resource group. A follower read would come
    /// back to the same leader as a ReadIndex, so the retries stay there.
    pub(crate) fn pin_retry_to_leader(&mut self) {
        self.read_from_leader();
        self.leader_retry_is_stale_read = false;
        self.disable_busy_threshold();
        self.pinned_by_noisy_reply = true;
    }

    pub(crate) fn is_pinned_by_noisy_reply(&self) -> bool {
        self.pinned_by_noisy_reply
    }

    pub(crate) fn record_server_busy(&mut self, peer_id: u64) {
        self.server_busy.insert(peer_id);
    }

    pub fn is_server_busy(&self, peer_id: u64) -> bool {
        self.server_busy.contains(&peer_id)
    }

    /// Source `canFastRetry`: a busy reply is answered by the next replica at
    /// once, unless the retry would go to the same leader. Suspecting the
    /// leader of having moved does not count: its probe waits too.
    pub(crate) fn can_fast_retry(
        &self,
        read_type: crate::kv::ReplicaReadType,
        leader_peer_id: Option<u64>,
        leader_unreachable: bool,
    ) -> bool {
        if !self.reads_leader() && !matches!(read_type, crate::kv::ReplicaReadType::Leader) {
            return true;
        }
        leader_unreachable
            || !leader_peer_id
                .is_some_and(|leader| self.is_leader_candidate(leader) && !self.is_server_busy(leader))
    }

    pub(crate) fn disable_busy_threshold(&mut self) {
        self.busy_threshold_disabled = true;
    }

    pub(crate) fn busy_threshold_disabled(&self) -> bool {
        self.busy_threshold_disabled
    }

    /// Defers a fast-retry delay until the selector returns to the same
    /// logical store. A newer error for that store replaces the old one.
    pub(crate) fn add_pending_backoff(
        &mut self,
        store_id: u64,
        config: RetryConfig,
        reason: String,
    ) {
        self.pending_backoffs
            .insert(store_id, PendingBackoff { config, reason });
    }

    pub(crate) fn take_pending_backoff(&mut self, store_id: u64) -> Option<(RetryConfig, String)> {
        self.pending_backoffs
            .remove(&store_id)
            .map(|pending| (pending.config, pending.reason))
    }

    /// Source charges one pending delay when selection is exhausted: the
    /// class with the largest base delay wins. It deliberately leaves the map
    /// intact because this selector terminates immediately afterward.
    pub(crate) fn largest_pending_backoff(&self) -> Option<(RetryConfig, String)> {
        self.pending_backoffs
            .values()
            .max_by_key(|pending| pending.config.base_ms)
            .map(|pending| (pending.config, pending.reason.clone()))
    }

    #[cfg(test)]
    pub(crate) fn pending_backoff_count(&self) -> usize {
        self.pending_backoffs.len()
    }

    /// Source `onFlashbackInProgress` abandons a replica read and retries
    /// through the leader without a busy threshold.
    pub(crate) fn force_leader_after_flashback(&mut self) {
        self.read_from_leader();
        self.disable_busy_threshold();
    }

    /// Source stale-read retries switch to a normal replica read once the
    /// leader has already been attempted and is neither timed out nor busy.
    pub(crate) fn should_retry_stale_as_replica(&self, leader_peer_id: u64) -> bool {
        self.attempts(leader_peer_id) > 0
            && !self.deadline_exceeded(leader_peer_id)
            && !self.is_server_busy(leader_peer_id)
    }
}

/// Pure source scoring policy for follower/mixed/prefer-leader reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct MixedReplicaSelection {
    pub read_type: ReplicaReadType,
    pub leader_only: bool,
    pub prefer_leader: bool,
    pub labels_requested: bool,
    pub busy_threshold: Duration,
}

/// client-go's tests' `randIntn = func(n int) int { return 0 }`.
#[cfg(test)]
pub(crate) static PICK_FIRST_TIED_REPLICA: AtomicBool = AtomicBool::new(false);

impl MixedReplicaSelection {
    /// Returns the highest source score and all tied candidates. Callers pick
    /// one tied candidate randomly, as client-go does, after this lock-free
    /// calculation.
    pub(crate) fn highest_scored<'a>(
        self,
        replicas: &'a [ReplicaCandidate],
    ) -> (u8, Vec<&'a ReplicaCandidate>) {
        let mut score = 0;
        let mut selected = Vec::new();
        for replica in replicas {
            let Some(candidate_score) = self.score(replica) else {
                continue;
            };
            if candidate_score > score {
                score = candidate_score;
                selected.clear();
                selected.push(replica);
            } else if candidate_score == score {
                selected.push(replica);
            }
        }
        (score, selected)
    }

    /// Source `ReplicaSelectMixedStrategy.next` tie behavior. The source
    /// deliberately randomizes only candidates with the same highest score.
    pub fn choose(self, replicas: &[ReplicaCandidate]) -> Option<ReplicaCandidate> {
        let (_, tied) = self.highest_scored(replicas);
        #[cfg(test)]
        if PICK_FIRST_TIED_REPLICA.load(Ordering::Relaxed) {
            return tied.first().copied().copied();
        }
        tied.choose(&mut rand::rng()).copied().copied()
    }

    fn score(self, replica: &ReplicaCandidate) -> Option<u8> {
        self.is_candidate(replica)
            .then(|| self.calculate_score(replica))
    }

    /// Source candidate eligibility, including the one DataIsNotReady retry.
    pub fn is_candidate(self, replica: &ReplicaCandidate) -> bool {
        let max_attempts = if replica.data_is_not_ready && !replica.is_leader {
            2
        } else {
            1
        };
        if replica.liveness == ReplicaLiveness::Unreachable
            || replica.attempts >= max_attempts
            || (self.leader_only && !replica.is_leader)
        {
            return false;
        }
        // Source's prefer-leader compatibility rule excludes slow followers.
        if self.prefer_leader && !replica.is_leader && replica.is_slow {
            return false;
        }

        if !self.busy_threshold.is_zero()
            && (replica.is_leader
                || replica.reported_busy
                || replica.estimated_wait > self.busy_threshold)
        {
            return false;
        }
        true
    }

    /// Source five-bit score, independently of candidate eligibility.
    pub fn calculate_score(self, replica: &ReplicaCandidate) -> u8 {
        let mut score = 0;
        if replica.label_matches {
            score |= SCORE_LABEL_MATCHES;
        }
        if replica.is_leader {
            if self.prefer_leader {
                if replica.is_slow {
                    score |= SCORE_NORMAL_PEER;
                } else {
                    score |= SCORE_PREFER_LEADER;
                }
            } else if matches!(
                self.read_type,
                ReplicaReadType::Mixed | ReplicaReadType::PreferLeader
            ) {
                if self.labels_requested {
                    score |= SCORE_PREFER_LEADER;
                } else {
                    score |= SCORE_NORMAL_PEER;
                }
            }
        } else if !matches!(self.read_type, ReplicaReadType::Learner) || replica.is_learner {
            score |= SCORE_NORMAL_PEER;
        }
        if !replica.is_slow {
            score |= SCORE_NOT_SLOW;
        }
        if replica.attempts == 0 {
            score |= SCORE_NOT_ATTEMPTED;
        }
        score
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// client-go keeps `attempts` and `attemptedTime` on each tried replica:
    /// every peer's records stay its own however many peers a request tries,
    /// and two selectors that tried the same peers alike are equal.
    #[test]
    #[allow(non_snake_case)]
    fn source_go_noisy_groups_TestNoisyGroupsReplaceAndLookup() {
        let noisy = NoisyGroups::default();
        let now = Instant::now();
        let names = |names: &[&str]| names.iter().map(|&name| name.to_owned()).collect::<Vec<_>>();
        // Nothing reported yet says nothing about anyone.
        assert!(!noisy.contains("uds_006", || now));

        noisy.replace(&names(&["uds_006", "uds_007"]), now);
        assert!(noisy.contains("uds_006", || now));
        assert!(noisy.contains("uds_007", || now));
        assert!(!noisy.contains("uds_008", || now));
        assert!(!noisy.contains("", || now));

        // A report replaces the one before it.
        noisy.replace(&names(&["uds_008"]), now);
        assert!(!noisy.contains("uds_006", || now));
        assert!(noisy.contains("uds_008", || now));
        noisy.replace(&[], now);
        assert!(!noisy.contains("uds_008", || now));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_noisy_groups_TestNoisyGroupsFreshness() {
        let noisy = NoisyGroups::default();
        let now = Instant::now();
        noisy.replace(&["uds_006".to_owned()], now);
        assert!(noisy.contains("uds_006", || now));
        let last = now + HEALTH_FEEDBACK_FRESH_DURATION - Duration::from_millis(1);
        assert!(noisy.contains("uds_006", || last));
        // Feedback that stops arriving stops meaning anything.
        assert!(!noisy.contains("uds_006", || now + HEALTH_FEEDBACK_FRESH_DURATION));
        assert!(!noisy.contains("uds_006", || now + Duration::from_secs(60)));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_noisy_groups_TestAcceptHealthFeedbackOrder() {
        let mut last = None;
        let now = Instant::now();
        let ms = Duration::from_millis;
        // The first feedback sets the baseline; a higher sequence advances it.
        assert!(AcceptedFeedback::accept(&mut last, 100, now));
        assert!(AcceptedFeedback::accept(&mut last, 102, now + ms(1000)));
        // A duplicate and one overtaken on another connection are dropped.
        assert!(!AcceptedFeedback::accept(&mut last, 102, now + ms(1001)));
        assert!(!AcceptedFeedback::accept(&mut last, 101, now + ms(1001)));
        assert_eq!(last.unwrap().seq, 102);
        // An unset sequence is applied without moving the baseline.
        assert!(AcceptedFeedback::accept(&mut last, 0, now + ms(2000)));
        assert_eq!(last.unwrap().seq, 102);
        assert!(!AcceptedFeedback::accept(&mut last, 101, now + ms(2000)));
        // Past the freshness bound a lower sequence is taken: TiKV restarted.
        let later = now + ms(1000) + HEALTH_FEEDBACK_FRESH_DURATION;
        assert!(AcceptedFeedback::accept(&mut last, 7, later));
        assert_eq!(last.unwrap().seq, 7);
        assert!(!AcceptedFeedback::accept(&mut last, 6, later));
    }

    fn noisy_feedback(seq: u64, groups: Option<&[&str]>) -> crate::proto::kvrpcpb::HealthFeedback {
        crate::proto::kvrpcpb::HealthFeedback {
            store_id: 1,
            feedback_seq_no: seq,
            slow_score: 1,
            noisy_groups: groups.map(|groups| crate::proto::kvrpcpb::NoisyGroups {
                names: groups.iter().map(|&group| group.to_owned()).collect(),
            }),
            ..Default::default()
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_noisy_groups_TestRecordHealthFeedbackDropsStaleFeedback() {
        let store = StoreHealthStatus::new(1);
        let now = Instant::now();
        // Report 103 names no groups but is the store's newest word, so the
        // overtaken report 102 is dropped whole.
        store.record_health_feedback(&noisy_feedback(101, Some(&["uds_006"])), now);
        store.record_health_feedback(&noisy_feedback(103, None), now);
        store.record_health_feedback(&noisy_feedback(102, Some(&[])), now);
        assert!(store.blames("uds_006"));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_noisy_groups_TestRecordHealthFeedbackNoisyGroups() {
        let store = StoreHealthStatus::new(1);
        let now = Instant::now();
        // A store that does not report the set leaves what is known as it is.
        store.record_health_feedback(&noisy_feedback(0, None), now);
        assert!(!store.blames("uds_006"));
        store.record_health_feedback(&noisy_feedback(100, Some(&["uds_006"])), now);
        assert!(store.blames("uds_006"));
        store.record_health_feedback(&noisy_feedback(101, None), now);
        assert!(store.blames("uds_006"));
        // Only a store that reports the set may clear it, by reporting empty.
        store.record_health_feedback(&noisy_feedback(102, Some(&[])), now);
        assert!(!store.blames("uds_006"));
        // A report that was overtaken on another connection arrives late.
        store.record_health_feedback(&noisy_feedback(101, Some(&["uds_006"])), now);
        assert!(!store.blames("uds_006"));
    }

    #[test]
    fn each_tried_replica_keeps_its_attempts_and_time() {
        let mut state = ReplicaSelectorState::default();
        for peer in 1..=7 {
            for _ in 0..peer {
                state.record_attempt(peer);
            }
            state.record_attempted_time(peer, Duration::from_millis(peer));
        }
        for peer in 1..=7 {
            assert_eq!(state.attempts(peer), peer as u8);
            assert_eq!(state.attempted_time(peer), Duration::from_millis(peer));
        }
        assert_eq!(state.attempts(8), 0);
        assert_eq!(state.total_attempts(), (1..=7).sum::<u32>());

        let mut reversed = ReplicaSelectorState::default();
        for peer in (1..=7).rev() {
            reversed.record_attempted_time(peer, Duration::from_millis(peer));
            for _ in 0..peer {
                reversed.record_attempt(peer);
            }
        }
        assert_eq!(state, reversed);
        reversed.record_attempt(3);
        assert_ne!(state, reversed);

        // A peer with only an attempt differs from one with an attempt and a
        // recorded zero time, as the maps' entries did.
        let mut attempt_only = ReplicaSelectorState::default();
        attempt_only.record_attempt(1);
        let mut with_time = attempt_only.clone();
        with_time.record_attempted_time(1, Duration::ZERO);
        assert_ne!(attempt_only, with_time);

        // `replica.onUpdateLeader`: an exhausted hinted leader keeps one
        // last attempt and loses its attempted time.
        let mut exhausted = ReplicaSelectorState::default();
        for _ in 0..MAX_REPLICA_ATTEMPTS {
            exhausted.record_attempt(2);
        }
        exhausted.record_attempted_time(2, Duration::from_secs(1));
        exhausted.record_not_leader(1, 2);
        exhausted.follow_hinted_leader(2);
        assert_eq!(exhausted.attempts(2), MAX_REPLICA_ATTEMPTS - 1);
        assert_eq!(exhausted.attempted_time(2), Duration::ZERO);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestNextGenReadFeaturesDisabled() {
        assert_eq!(AccessMode::TiKvOnly.to_string(), "TiKvOnly");
        assert_eq!(AccessMode::TiFlashOnly.to_string(), "TiFlashOnly");
        assert_eq!(AccessMode::NumAccessMode.to_string(), "2");
        assert_eq!(ReplicaFlowsType::ToLeader.to_string(), "ToLeader");
        assert_eq!(ReplicaFlowsType::ToFollower.to_string(), "ToFollower");
        assert_eq!(ReplicaFlowsType::NumReplicaFlowsType.to_string(), "2");
    }

    #[test]
    fn source_sliding_window_keeps_the_last_ten_values() {
        let mut window = CountSlidingWindow::default();
        assert_eq!(window.append(10), 1e-6);
        assert_eq!(window.average(), 10);
        assert_eq!(window.append(20), 1.0);
        for value in 30..=110 {
            window.append(value);
        }
        assert_eq!(window.sum(), (101u64..=110).sum::<u64>());
        assert_eq!(window.average(), (101..=110).sum::<u64>() / 10);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestSlowScoreStat() {
        let stat = SlowScoreStat::default();
        for _ in 0..10 {
            stat.record(Duration::from_micros(100));
        }
        stat.update();
        assert_eq!(stat.score(), SLOW_SCORE_INITIAL);

        stat.record(Duration::from_micros(1_000));
        stat.update();
        assert_eq!(stat.score(), 7);

        stat.mark_already_slow();
        assert!(stat.is_slow());
    }

    #[test]
    fn source_too_slow_request_forces_the_maximum_score() {
        let mut stat = SlowScoreStat::default();
        stat.record(Duration::from_micros(1));
        stat.record(Duration::from_secs(30));
        assert_eq!(stat.score(), SLOW_SCORE_MAX);
        stat.reset();
        assert_eq!(stat.score(), SLOW_SCORE_INITIAL);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestTiKVSideSlowScore() {
        let health = StoreHealthStatus::default();
        let start = Instant::now();

        health.record_tikv_slow_score(80, start);
        assert_eq!(health.detail().tikv_side_slow_score, 80);
        assert!(health.is_slow());

        // Go ignores a changed score in its 100-ms update window.
        health.record_tikv_slow_score(1, start + Duration::from_millis(99));
        assert_eq!(health.detail().tikv_side_slow_score, 80);

        health.record_tikv_slow_score(40, start + Duration::from_millis(100));
        assert_eq!(health.detail().tikv_side_slow_score, 40);
        assert!(!health.is_slow());

        health.tick(start + Duration::from_secs(15) + Duration::from_millis(100));
        assert_eq!(health.detail().tikv_side_slow_score, 35);
        health.tick(start + Duration::from_secs(15 * 200));
        assert_eq!(health.detail().tikv_side_slow_score, 1);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestStoreHealthStatus() {
        let health = StoreHealthStatus::default();
        assert!(!health.is_slow());
        health.record_client_side_latency(Duration::from_micros(100));
        assert_eq!(health.detail().client_side_slow_score, 1);
        health.mark_already_slow();
        assert_eq!(health.detail().client_side_slow_score, 100);
        assert!(health.is_slow());
    }

    #[test]
    fn health_feedback_and_tick_skip_a_concurrent_update() {
        let health = std::sync::Arc::new(StoreHealthStatus::default());
        let start = Instant::now();
        health.record_tikv_slow_score(80, start);
        let update = health.lock_feedback_for_test();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let worker_health = health.clone();
        let worker = std::thread::spawn(move || {
            let fresh = worker_health.needs_active_feedback(start + Duration::from_secs(14));
            let due = worker_health.needs_active_feedback(start + Duration::from_secs(15));
            worker_health.record_tikv_slow_score(100, start + Duration::from_secs(1));
            worker_health.tick(start + Duration::from_secs(60));
            finished_tx.send((fresh, due)).unwrap();
        });
        let finished = finished_rx.recv_timeout(Duration::from_secs(1));
        drop(update);
        worker.join().unwrap();
        assert!(
            finished.is_ok(),
            "Go skips contended health updates without waiting"
        );
        assert_eq!(
            finished.unwrap(),
            (false, true),
            "Go admits overdue feedback before trying the update lock"
        );
        assert_eq!(health.detail().tikv_side_slow_score, 80);
        health.tick(start + Duration::from_secs(60));
        assert_eq!(health.detail().tikv_side_slow_score, 60);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaSelectorLeaderBusyProbe() {
        let mut state = ReplicaSelectorState::default();
        state.record_busy_leader(1);
        assert!(!state.should_probe_busy_leader(1));
        // A leader change before the probe restarts the count.
        state.record_busy_leader(2);
        assert!(!state.should_probe_busy_leader(1));
        assert!(!state.should_probe_busy_leader(2));
        state.record_busy_leader(2);
        assert!(state.should_probe_busy_leader(2));

        // The probe is selector-global. A hinted leader clears its replica
        // flag, but this request never fires a second probe.
        state.record_not_leader(1, 2);
        state.follow_hinted_leader(2);
        assert!(!state.should_probe_busy_leader(2));
        state.record_busy_leader(2);
        state.record_busy_leader(2);
        assert!(!state.should_probe_busy_leader(2));

        let mut direct = ReplicaSelectorState::default();
        direct.record_busy_leader(1);
        assert!(!direct.should_probe_busy_leader(1));
        direct.record_busy_leader(1);
        assert!(direct.should_probe_busy_leader(1));
        assert!(!direct.should_probe_busy_leader(2));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByTryIdleReplicaCase() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.record_attempt(1);
        state.record_busy_leader(1);
        state.record_busy_leader(1);

        // Go's `isLeaderCandidate` deliberately ignores the temporary
        // suspect flag; only leader selection applies that extra skip.
        assert!(state.is_leader_candidate(1));
        assert!(!state.is_leader_selectable(1));
        assert!(state.restore_suspect_leader(1));
        assert!(state.is_leader_selectable(1));

        let mut exhausted = ReplicaSelectorState::default();
        for _ in 0..10 {
            exhausted.record_attempt(1);
        }
        exhausted.record_busy_leader(1);
        exhausted.record_busy_leader(1);
        assert!(!exhausted.restore_suspect_leader(1));
        assert!(!exhausted.should_probe_busy_leader(1));
        assert!(!exhausted.is_leader_candidate(1));
    }

    #[test]
    fn source_busy_threshold_state_excludes_peers_and_can_fall_back_to_leader() {
        let mut state = ReplicaSelectorState::default();
        state.record_server_busy(2);
        assert!(state.is_server_busy(2));
        assert!(!state.busy_threshold_disabled());
        state.disable_busy_threshold();
        assert!(state.busy_threshold_disabled());
    }

    #[test]
    fn source_region_not_found_forces_only_an_untried_leader() {
        let mut state = ReplicaSelectorState::default();
        assert!(state.force_leader_after_region_not_found(1, false));
        assert!(state.should_force_leader(1));

        state.record_attempt(1);
        assert!(!state.force_leader_after_region_not_found(1, false));
        assert!(state.should_force_leader(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestPendingBackoff() {
        use crate::retry::{
            BO_REGION_SCHEDULING, BO_TIKV_DISK_FULL, BO_TIKV_RPC, BO_TIKV_SERVER_BUSY,
        };

        let mut state = ReplicaSelectorState::default();
        assert_eq!(state.take_pending_backoff(1), None);
        assert_eq!(state.largest_pending_backoff(), None);

        state.add_pending_backoff(0, BO_REGION_SCHEDULING, "err-0".to_owned());
        state.add_pending_backoff(1, BO_TIKV_RPC, "err-1".to_owned());
        state.add_pending_backoff(2, BO_TIKV_DISK_FULL, "err-2".to_owned());
        state.add_pending_backoff(1, BO_TIKV_SERVER_BUSY, "err-3".to_owned());
        assert_eq!(state.pending_backoff_count(), 3);

        assert_eq!(
            state.take_pending_backoff(0),
            Some((BO_REGION_SCHEDULING, "err-0".to_owned()))
        );
        assert_eq!(state.pending_backoff_count(), 2);
        assert_eq!(state.take_pending_backoff(10), None);
        assert_eq!(
            state.largest_pending_backoff(),
            Some((BO_TIKV_SERVER_BUSY, "err-3".to_owned()))
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_state_TestRegionCacheStaleRead() {
        let mut state = ReplicaSelectorState::default();
        assert!(!state.should_retry_stale_as_replica(1));
        state.record_attempt(1);
        assert!(state.should_retry_stale_as_replica(1));

        state.mark_deadline_exceeded(1);
        assert!(!state.should_retry_stale_as_replica(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_state_TestRegionCacheStaleReadUsingAsyncAPI() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        assert!(state.should_retry_stale_as_replica(1));

        state.record_server_busy(1);
        assert!(!state.should_retry_stale_as_replica(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestUpdateLeader() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.record_not_leader(1, 2);
        state.follow_hinted_leader(2);
        assert!(state.has_no_leader(1));
        assert!(state.should_force_leader(2));
        assert_eq!(state.attempts(2), 0);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestUpdateLeader2() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.record_not_leader(1, 3);
        state.follow_hinted_leader(3);
        assert!(state.should_force_leader(3));
        assert!(!state.should_force_leader(1));
        assert!(!state.has_no_leader(2));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestUpdateLeader3() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        for _ in 0..MAX_REPLICA_ATTEMPTS {
            state.record_attempt(2);
        }
        state.record_not_leader(1, 2);
        state.follow_hinted_leader(2);
        assert!(state.should_force_leader(2));
        assert_eq!(state.attempts(2), MAX_REPLICA_ATTEMPTS - 1);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestLabelSelectorTiKVPeer() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let local_follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            label_matches: true,
            ..leader
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: true,
            busy_threshold: Duration::ZERO,
        };
        let candidates = [leader, local_follower];
        let (_, selected) = selection.highest_scored(&candidates);
        assert_eq!(selected, [&local_follower]);

        let leader_only = MixedReplicaSelection {
            read_type: ReplicaReadType::Leader,
            leader_only: true,
            ..selection
        };
        assert_eq!(leader_only.choose(&[leader, local_follower]), Some(leader));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestFollowerReadFallback() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let failed = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            attempts: 1,
            ..leader
        };
        let fallback = ReplicaCandidate {
            peer_id: 3,
            is_leader: false,
            ..leader
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Follower,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(
            selection.choose(&[leader, failed, fallback]),
            Some(fallback)
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestMixedReadFallback() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 1,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            attempts: 0,
            ..leader
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[leader, follower]), Some(follower));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_cache_TestSwitchPeerWhenNoLeader() {
        let mut state = ReplicaSelectorState::default();
        for peer_id in 1..=3 {
            state.mark_no_leader(peer_id);
            assert!(state.has_no_leader(peer_id));
        }
        assert_eq!(state.total_attempts(), 0);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestSwitchPeerWhenNoLeader() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.mark_no_leader(1);
        assert!(!state.is_leader_candidate(1));
        assert!(state.is_leader_candidate(2));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestSwitchPeerWhenNoLeaderErrorWithNewLeaderInfo() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.record_not_leader(1, 2);
        state.follow_hinted_leader(2);
        assert!(state.should_force_leader(2));
        state.record_attempt(2);
        assert_eq!(state.total_attempts(), 2);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestReplicaReadFallbackToLeaderRegionError() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(2);
        state.mark_data_is_not_ready(2);
        assert!(state.should_probe_stale_leader(1));
        state.record_attempt(1);
        assert!(!state.should_probe_stale_leader(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestLearnerReplicaSelector() {
        let voter = ReplicaCandidate {
            peer_id: 1,
            is_leader: false,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let learner = ReplicaCandidate {
            peer_id: 2,
            is_learner: true,
            ..voter
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Learner,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[voter, learner]), Some(learner));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestPreferLeader() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            ..leader
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::PreferLeader,
            leader_only: false,
            prefer_leader: true,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[leader, follower]), Some(leader));

        let unreachable_leader = ReplicaCandidate {
            liveness: ReplicaLiveness::Unreachable,
            ..leader
        };
        assert_eq!(
            selection.choose(&[unreachable_leader, follower]),
            Some(follower)
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestReplicaSelector() {
        let mut state = ReplicaSelectorState::default();
        assert_eq!(state.total_attempts(), 0);
        state.record_attempt(2);
        state.record_attempted_time(2, Duration::from_millis(20));
        assert_eq!(state.attempts(2), 1);
        assert_eq!(state.attempted_time(2), Duration::from_millis(20));
        assert!(state.is_leader_candidate(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestLoadBasedReplicaRead() {
        let busy_leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: true,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let idle_follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            is_slow: false,
            ..busy_leader
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(
            selection.choose(&[busy_leader, idle_follower]),
            Some(idle_follower)
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestReplicaReadWithFlashbackInProgress() {
        let mut state = ReplicaSelectorState::default();
        state.record_server_busy(1);
        state.force_leader_after_flashback();
        assert!(state.should_force_leader(1));
        assert!(state.busy_threshold_disabled());
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestAccessFollowerAfter1TiKVDown() {
        let down = ReplicaCandidate {
            peer_id: 1,
            is_leader: false,
            is_learner: false,
            label_matches: true,
            is_slow: false,
            liveness: ReplicaLiveness::Unreachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let leader = ReplicaCandidate {
            peer_id: 2,
            is_leader: true,
            label_matches: false,
            liveness: ReplicaLiveness::Reachable,
            ..down
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: true,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[down, leader]), Some(leader));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestDoNotTryUnreachableLeader() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Unreachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let local_follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            label_matches: true,
            liveness: ReplicaLiveness::Reachable,
            ..leader
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: true,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(
            selection.choose(&[leader, local_follower]),
            Some(local_follower)
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestStaleReadTryFollowerAfterTimeout() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        assert!(state.should_retry_stale_as_replica(1));
        assert_eq!(state.total_attempts(), 1);

        let follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            is_learner: false,
            label_matches: true,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: true,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[follower]), Some(follower));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestLeaderStuck() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.record_attempted_time(1, Duration::from_secs(49));
        assert!(state.is_leader_candidate(1));
        state.record_attempted_time(1, Duration::from_secs(1));
        assert!(!state.is_leader_candidate(1));

        state.record_not_leader(1, 2);
        state.follow_hinted_leader(2);
        assert!(state.should_force_leader(2));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaSelectorBasic() {
        let mut state = ReplicaSelectorState::default();
        assert_eq!(state.attempts(1), 0);
        assert_eq!(state.attempted_time(1), Duration::ZERO);
        assert!(!state.has_deadline_exceeded());
        state.record_attempt(1);
        state.record_attempted_time(1, Duration::from_millis(1));
        assert_eq!(state.attempts(1), 1);
        assert_eq!(state.total_attempts(), 1);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaSelectorCalculateScore() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let matching_follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            label_matches: true,
            ..leader
        };
        let attempted_match = ReplicaCandidate {
            peer_id: 3,
            attempts: 1,
            ..matching_follower
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: true,
            busy_threshold: Duration::ZERO,
        };
        let candidates = [leader, matching_follower, attempted_match];
        let (score, selected) = selection.highest_scored(&candidates);
        assert_eq!(
            score,
            SCORE_LABEL_MATCHES | SCORE_NORMAL_PEER | SCORE_NOT_SLOW | SCORE_NOT_ATTEMPTED
        );
        assert_eq!(selected, [&matching_follower]);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestCanFastRetry() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.record_not_leader(1, 2);
        state.follow_hinted_leader(2);
        assert!(state.should_force_leader(2));

        state.mark_deadline_exceeded(2);
        assert!(!state.should_force_leader(2));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByCase() {
        for read_type in [
            ReplicaReadType::Leader,
            ReplicaReadType::Follower,
            ReplicaReadType::Mixed,
        ] {
            let mut state = ReplicaSelectorState::default();
            state.record_attempt(2);
            state.mark_data_is_not_ready(2);
            assert_eq!(state.attempts(2), 1);
            assert!(state.data_is_not_ready(2));
            assert!(state.should_probe_stale_leader(1));

            let selection = MixedReplicaSelection {
                read_type,
                leader_only: matches!(read_type, ReplicaReadType::Leader),
                prefer_leader: false,
                labels_requested: false,
                busy_threshold: Duration::ZERO,
            };
            let leader = ReplicaCandidate {
                peer_id: 1,
                is_leader: true,
                is_learner: false,
                label_matches: false,
                is_slow: false,
                liveness: ReplicaLiveness::Reachable,
                attempts: 0,
                data_is_not_ready: false,
                reported_busy: false,
                estimated_wait: Duration::ZERO,
            };
            assert!(selection.choose(&[leader]).is_some());
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByCaseUsingAsyncAPI() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(2);
        state.mark_data_is_not_ready(2);
        let retryable = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: state.attempts(2),
            data_is_not_ready: state.data_is_not_ready(2),
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Follower,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[retryable]), Some(retryable));
        state.record_attempt(2);
        assert_eq!(
            selection.choose(&[ReplicaCandidate {
                attempts: state.attempts(2),
                ..retryable
            }]),
            None
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByCase2() {
        let mut state = ReplicaSelectorState::default();
        assert!(state.force_leader_after_region_not_found(1, false));
        assert!(state.should_force_leader(1));
        state.record_attempt(1);
        assert!(!state.force_leader_after_region_not_found(1, false));

        let mut flashback = ReplicaSelectorState::default();
        flashback.force_leader_after_flashback();
        assert!(flashback.should_force_leader(1));
        assert!(flashback.busy_threshold_disabled());
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByCase2UsingAsyncAPI() {
        let mut state = ReplicaSelectorState::default();
        state.mark_no_leader(1);
        assert!(state.has_no_leader(1));
        assert!(!state.is_leader_candidate(1));
        assert!(state.is_leader_candidate(2));

        state.record_not_leader(1, 3);
        state.follow_hinted_leader(3);
        assert!(state.should_force_leader(3));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByBasicCase() {
        let reachable = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let unknown = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            liveness: ReplicaLiveness::Unknown,
            ..reachable
        };
        let unreachable = ReplicaCandidate {
            peer_id: 3,
            is_leader: false,
            liveness: ReplicaLiveness::Unreachable,
            ..reachable
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Mixed,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        let candidates = [reachable, unknown, unreachable];
        let (_, selected) = selection.highest_scored(&candidates);
        assert_eq!(selected, [&reachable, &unknown]);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByBasicCaseUsingAsyncAPI() {
        let unknown = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Unknown,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Follower,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[unknown]), Some(unknown));
        assert_eq!(
            selection.choose(&[ReplicaCandidate {
                liveness: ReplicaLiveness::Unreachable,
                ..unknown
            }]),
            None
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByLeaderCase() {
        let mut state = ReplicaSelectorState::default();
        for _ in 0..2 {
            state.record_attempt(1);
            state.record_busy_leader(1);
        }
        assert!(state.should_probe_busy_leader(1));
        assert!(!state.is_leader_selectable(1));
        assert!(state.restore_suspect_leader(1));

        state.record_not_leader(1, 3);
        state.follow_hinted_leader(3);
        assert!(state.should_force_leader(3));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByLeaderCaseUsingAsyncAPI() {
        let mut state = ReplicaSelectorState::default();
        for _ in 0..MAX_REPLICA_ATTEMPTS - 1 {
            state.record_attempt(1);
        }
        assert!(state.is_leader_candidate(1));
        state.record_attempt(1);
        assert!(!state.is_leader_candidate(1));

        state.record_not_leader(1, 2);
        state.follow_hinted_leader(2);
        assert!(state.should_force_leader(2));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByFollowerCase() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let failed = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            attempts: 1,
            ..leader
        };
        let next = ReplicaCandidate {
            peer_id: 3,
            is_leader: false,
            ..leader
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Follower,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[leader, failed, next]), Some(next));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByFollowerCaseUsingAsyncAPI() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(2);
        state.mark_data_is_not_ready(2);
        assert!(state.should_probe_stale_leader(1));
        state.record_attempt(2);
        assert!(!state.should_probe_stale_leader(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByMixedAndPreferLeaderCase() {
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            ..leader
        };
        for (read_type, prefer_leader) in [
            (ReplicaReadType::Mixed, false),
            (ReplicaReadType::PreferLeader, true),
        ] {
            let selection = MixedReplicaSelection {
                read_type,
                leader_only: false,
                prefer_leader,
                labels_requested: false,
                busy_threshold: Duration::ZERO,
            };
            if prefer_leader {
                assert_eq!(selection.choose(&[leader, follower]), Some(leader));
            } else {
                let candidates = [leader, follower];
                let (_, selected) = selection.highest_scored(&candidates);
                assert_eq!(selected, [&leader, &follower]);
            }
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByMixedAndPreferLeaderCaseUsingAsyncAPI()
    {
        let slow_follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            is_learner: false,
            label_matches: true,
            is_slow: true,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let leader = ReplicaCandidate {
            peer_id: 1,
            is_leader: true,
            label_matches: false,
            is_slow: false,
            ..slow_follower
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::PreferLeader,
            leader_only: false,
            prefer_leader: true,
            labels_requested: true,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(selection.choose(&[slow_follower, leader]), Some(leader));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByStaleReadCase() {
        let mut state = ReplicaSelectorState::default();
        assert!(!state.should_retry_stale_as_replica(1));
        state.record_attempt(1);
        assert!(state.should_retry_stale_as_replica(1));

        let mut busy = state.clone();
        busy.record_server_busy(1);
        assert!(!busy.should_retry_stale_as_replica(1));
        state.mark_deadline_exceeded(1);
        assert!(!state.should_retry_stale_as_replica(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByFlashbackInProgressCase() {
        let mut state = ReplicaSelectorState::default();
        state.force_leader_after_flashback();
        assert!(state.should_force_leader(1));
        assert!(state.busy_threshold_disabled());
        assert!(!state.is_server_busy(1));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAccessPathByLearnerCase() {
        let voter = ReplicaCandidate {
            peer_id: 1,
            is_leader: false,
            is_learner: false,
            label_matches: false,
            is_slow: false,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let learner = ReplicaCandidate {
            peer_id: 2,
            is_learner: true,
            ..voter
        };
        let down_learner = ReplicaCandidate {
            peer_id: 3,
            liveness: ReplicaLiveness::Unreachable,
            ..learner
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::Learner,
            leader_only: false,
            prefer_leader: false,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(
            selection.choose(&[voter, learner, down_learner]),
            Some(learner)
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaReadAvoidSlowStore() {
        let slow_follower = ReplicaCandidate {
            peer_id: 2,
            is_leader: false,
            is_learner: false,
            label_matches: false,
            is_slow: true,
            liveness: ReplicaLiveness::Reachable,
            attempts: 0,
            data_is_not_ready: false,
            reported_busy: false,
            estimated_wait: Duration::ZERO,
        };
        let healthy_follower = ReplicaCandidate {
            peer_id: 3,
            is_slow: false,
            ..slow_follower
        };
        let selection = MixedReplicaSelection {
            read_type: ReplicaReadType::PreferLeader,
            leader_only: false,
            prefer_leader: true,
            labels_requested: false,
            busy_threshold: Duration::ZERO,
        };
        assert_eq!(
            selection.choose(&[slow_follower, healthy_follower]),
            Some(healthy_follower)
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestReplicaFlag() {
        let mut state = ReplicaSelectorState::default();
        state.record_attempt(1);
        state.mark_deadline_exceeded(1);
        state.mark_data_is_not_ready(2);
        state.mark_no_leader(3);
        state.record_server_busy(4);
        assert!(state.deadline_exceeded(1));
        assert!(state.data_is_not_ready(2));
        assert!(state.has_no_leader(3));
        assert!(state.is_server_busy(4));
        assert!(!state.is_leader_candidate(1));
        assert!(!state.is_leader_candidate(3));
    }
}
