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

//! Transcreation of Go `pkg/util/memory/tracker.go`'s tracker core. See the
//! module doc for the in-progress package scope and documented deferrals.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, Ordering::SeqCst};
use std::sync::{Arc, OnceLock, Weak};

// Go's `sync.Mutex` costs nothing to create or drop and suspends the calling
// goroutine on contention rather than OS-blocking its worker thread; actions
// (such as parallel HashAgg spill wait) and memory arbitration can suspend
// while a tracker mutex is held.
use tidb_goruntime::sync::{Mutex, MutexGuard};

use super::action::ArcAction;
use super::{
    ArbitrateHelper, ArbitrationContext, ArbitrationPriority, ArbitratorStopReason, CancelChannel,
    ConcurrentBudget, MemArbitrator,
};
use tidb_sqlkiller::{KillSignal, SqlKiller};

#[track_caller]
fn lock_unpoison<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Go `Tracker.Killer`, a pointer that is nil until a session sets it: the
/// killer is created on first use, so the trackers an executor creates per
/// row container or per iteration never allocate one.
#[derive(Default)]
pub struct TrackerKiller(OnceLock<Arc<SqlKiller>>);

impl std::ops::Deref for TrackerKiller {
    type Target = Arc<SqlKiller>;

    fn deref(&self) -> &Arc<SqlKiller> {
        self.0.get_or_init(Default::default)
    }
}

/// Atomic pointer to the session tracker currently consuming the most memory.
pub struct AtomicTracker {
    slot: Mutex<Option<Arc<Tracker>>>,
}

impl AtomicTracker {
    const fn new() -> Self {
        Self {
            slot: Mutex::new(None),
        }
    }

    /// Loads the current tracker.
    pub fn load(&self) -> Option<Arc<Tracker>> {
        lock_unpoison(&self.slot).clone()
    }

    /// Atomically replaces `old` with `new` using pointer identity.
    pub fn compare_and_swap(&self, old: Option<&Arc<Tracker>>, new: Option<Arc<Tracker>>) -> bool {
        let mut slot = lock_unpoison(&self.slot);
        let matches = match (&*slot, old) {
            (Some(current), Some(old)) => Arc::ptr_eq(current, old),
            (None, None) => true,
            _ => false,
        };
        if matches {
            *slot = new;
        }
        matches
    }
}

/// Process-wide top-memory session tracker.
pub static MEM_USAGE_TOP1_TRACKER: AtomicTracker = AtomicTracker::new();

/// Go `EnableGCAwareMemoryTrack` is used to turn on/off the GC-aware memory
/// track (`tidb_enable_gc_aware_memory_track`).
pub static ENABLE_GC_AWARE_MEMORY_TRACK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Consumption is buffered until it exceeds this (Go `TrackMemWhenExceeds`,
/// 100MB).
pub const TRACK_MEM_WHEN_EXCEEDS: i64 = 104_857_600;
/// The default memory quota for a query (Go `DefMemQuotaQuery`, 1GB).
pub const DEF_MEM_QUOTA_QUERY: i64 = 1_073_741_824;

/// `LabelForSQLText`.
pub const LABEL_FOR_SQL_TEXT: i64 = -1;
/// `LabelForIndexWorker`: an index lookup's index worker, charged with the
/// index-side responses it holds.
pub const LABEL_FOR_INDEX_WORKER: i64 = -2;
/// `LabelForSession`: the root tracker of one session, which is the tracker
/// `tidb_mem_quota_query` is the limit OF.
pub const LABEL_FOR_SESSION: i64 = -27;
/// `LabelForMemDB`.
pub const LABEL_FOR_MEM_DB: i64 = -28;
/// `LabelForCursorFetch`: rows retained by an eager prepared cursor.
pub const LABEL_FOR_CURSOR_FETCH: i64 = -29;
/// `LabelForCTEStorage`: rows retained by a common-table-expression producer.
pub const LABEL_FOR_CTE_STORAGE: i64 = -19;
/// `LabelForGlobalAnalyzeMemory`.
pub const LABEL_FOR_GLOBAL_ANALYZE_MEMORY: i64 = -25;
/// `LabelForChunkList`: an in-memory `chunk.List`.
pub const LABEL_FOR_CHUNK_LIST: i64 = -7;
/// Go `LabelForOuterList`.
pub const LABEL_FOR_OUTER_LIST: i64 = -16;
/// Go `LabelForInnerList`.
pub const LABEL_FOR_INNER_LIST: i64 = -3;
/// Go `LabelForApplyCache`.
pub const LABEL_FOR_APPLY_CACHE: i64 = -17;
/// `LabelForGlobalSimpleLRUCache`.
pub const LABEL_FOR_GLOBAL_SIMPLE_LRU_CACHE: i64 = -8;
/// `LabelForChunkDataInDiskByRows`: the row-addressed spill file.
pub const LABEL_FOR_CHUNK_DATA_IN_DISK_BY_ROWS: i64 = -9;
/// `LabelForRowContainer`.
pub const LABEL_FOR_ROW_CONTAINER: i64 = -10;
/// Go `LabelForBuildSideResult`: a join's build-side row container.
pub const LABEL_FOR_BUILD_SIDE_RESULT: i64 = -13;
/// `LabelForGlobalStorage`: process-wide local temporary-storage accounting.
pub const LABEL_FOR_GLOBAL_STORAGE: i64 = -11;
/// `LabelForChunkDataInDiskByChunks`: the chunk-addressed spill file.
pub const LABEL_FOR_CHUNK_DATA_IN_DISK_BY_CHUNKS: i64 = -30;
/// `LabelForIndexJoinInnerWorker`: an index join's inner worker, charged
/// with each task's lookup keys and inner ranges.
pub const LABEL_FOR_INDEX_JOIN_INNER_WORKER: i64 = -20;

const SOFT_SCALE: f64 = 0.8;

/// How a session root transports a pending SQL-killer signal across a memory
/// accounting boundary.
///
/// Go unwinds through `Tracker.Consume`, which is the default and remains the
/// exact contract for standalone trackers. The Rust executor uses typed
/// `Result` propagation instead, so its session owner selects [`Deferred`]
/// and reads the same killer at its statement boundary.
///
/// [`Deferred`]: KillSignalTransport::Deferred
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum KillSignalTransport {
    /// Panic from `Consume`, matching Go's tracker contract.
    #[default]
    Panic = 0,
    /// Preserve the signal for the statement boundary to return as a typed
    /// execution error.
    Deferred = 1,
}

/// What one `Tracker::consume_inner` did.
enum Consumed {
    /// The bytes are accounted; whether a hard limit was reached.
    Accounted { hard_limit_reached: bool },
    /// The session root's killer held a signal (Go's panic from `Consume`).
    Killed(crate::KillStop),
}

const BYTE_SIZE_GB: i64 = 1 << 30;
const BYTE_SIZE_MB: i64 = 1 << 20;
const BYTE_SIZE_KB: i64 = 1 << 10;
const BYTE_SIZE: i64 = 1;

enum SlotAction {
    /// Default hard-limit `LogOnExceed`, materialized lazily only on first
    /// trigger or inspection (mirroring Go `StatementContext.cache.LogOnExceed`,
    /// which avoids heap-allocating a `LogOnExceed` when a tracker never exceeds
    /// its quota).
    DefaultLog,
    Explicit(Option<ArcAction>),
}

impl SlotAction {
    fn materialize(&mut self) -> &mut Option<ArcAction> {
        if matches!(self, Self::DefaultLog) {
            *self = Self::Explicit(Some(Arc::new(super::LogOnExceed::default())));
        }
        match self {
            Self::Explicit(action) => action,
            Self::DefaultLog => unreachable!(),
        }
    }
}

struct ActionSlot {
    action: Mutex<SlotAction>,
}

impl Default for ActionSlot {
    fn default() -> Self {
        Self::empty()
    }
}

impl ActionSlot {
    const fn default_log() -> Self {
        Self {
            action: Mutex::new(SlotAction::DefaultLog),
        }
    }

    const fn empty() -> Self {
        Self {
            action: Mutex::new(SlotAction::Explicit(None)),
        }
    }

    /// Go's `tryAction`: drop finished links, then fire.
    fn try_action(&self, tracker: &Arc<Tracker>) {
        let mut guard = lock_unpoison(&self.action);
        if matches!(&*guard, SlotAction::Explicit(None)) {
            return;
        }
        let slot = guard.materialize();
        while let Some(action) = slot.clone() {
            if !action.is_finished() {
                break;
            }
            *slot = action.get_fallback();
        }
        if let Some(action) = slot.as_ref() {
            action.action(tracker);
        }
    }
}

struct TrackerArbitrationHelper {
    killer: Arc<SqlKiller>,
    heap_inuse: AtomicI64,
}

impl ArbitrateHelper for TrackerArbitrationHelper {
    fn stop(&self, reason: ArbitratorStopReason) -> bool {
        self.killer
            .send_kill_signal_with_reason(KillSignal::KilledByMemArbitrator, reason.as_str());
        true
    }

    fn heap_inuse(&self) -> i64 {
        self.heap_inuse.load(SeqCst)
    }

    fn finish(&self) {}

    /// Go `memArbitrator.Done`: the killer's current kill-event channel.
    fn done(&self) -> Option<CancelChannel> {
        Some(CancelChannel::from_kill_event(self.killer.get_kill_event_chan()))
    }
}

enum TrackerArbitrationBudget {
    Small { used: i64 },
    Big(BigBudget),
}

/// Go `memArbitrator.budget.mu`: the statement's big budget. `used` is the
/// bytes the statement holds (Go `bigUsed`), `capacity` what its root pool
/// has been granted, and `grow_threshold` (95% of the capacity, Go's
/// `bigB.Used`) the point past which the next grant is requested, so a
/// statement asks the arbitrator a handful of times rather than once per
/// chunk: each request is a round trip to the arbitrator thread, and on a
/// saturated box each round trip costs a scheduler quantum (TPC-H Q21 spent
/// 1.7 s of a 3.9 s query in 1,300 such waits when every shortfall was
/// pulled exactly).
struct BigBudget {
    budget: Arc<ConcurrentBudget>,
    used: i64,
    capacity: i64,
    grow_threshold: i64,
}

/// Go `memArbitrator.AwaitAlloc`: the time the statement spent waiting
/// for its root pool's grants, and the grant in progress.
#[derive(Default)]
struct AwaitAlloc {
    /// Total time spent waiting for memory allocation in nanoseconds.
    total_dur: AtomicI64,
    /// Start time of the last allocation attempt in nanoseconds.
    start_utime: AtomicI64,
    /// Size of the last allocation attempt in bytes; 0 means no allocation
    /// attempt is in progress.
    size: AtomicI64,
}

impl AwaitAlloc {
    fn now_unix_nano() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .try_into()
            .unwrap_or(i64::MAX)
    }

    /// The bracket Go's `growBigBudget` / `reserveBigBudget` put around
    /// `upper.Pool.allocate(extra)`.
    fn timed<T>(&self, extra: i64, allocate: impl FnOnce() -> T) -> T {
        let start = Self::now_unix_nano();
        self.start_utime.store(start, SeqCst);
        self.size.store(extra, SeqCst);
        let result = allocate();
        let duration = Self::now_unix_nano() - start;
        self.start_utime.store(0, SeqCst);
        self.size.store(0, SeqCst);
        if duration > 0 {
            self.total_dur.fetch_add(duration, SeqCst);
        }
        result
    }
}

/// One statement's registration in the process memory arbitrator.
///
/// Go keeps the fast small-budget path until a statement becomes material,
/// then moves its current usage into a private root pool. The mutex is local
/// to one statement and only active while the arbitrator is enabled; it keeps
/// that state transition atomic without exposing Go's racy intermediate
/// `intoBigBudget` state to Rust callers.
struct TrackerArbitration {
    arbitrator: Arc<MemArbitrator>,
    uid: u64,
    helper: Arc<TrackerArbitrationHelper>,
    context: Arc<ArbitrationContext>,
    reserve_size: i64,
    /// Go `digestID`: identifies the statement's digest profile, whose
    /// recorded peak seeds the next run's reservation.
    digest_id: u64,
    /// Go `prevMaxMem`: the digest profile's recorded peak, when known.
    prev_max_mem: i64,
    budget: Mutex<TrackerArbitrationBudget>,
    /// Go `AwaitAlloc`, shared with the tracker, which keeps it past detach
    /// as Go's tracker keeps its `memArbitrator`.
    await_alloc: Arc<AwaitAlloc>,
}

impl TrackerArbitration {
    fn now_unix_sec() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            .try_into()
            .unwrap_or(i64::MAX)
    }

    fn transition_to_big(&self, state: &mut TrackerArbitrationBudget) -> bool {
        let TrackerArbitrationBudget::Small { used } = state else {
            return true;
        };
        let used = (*used).max(0);
        self.arbitrator.get_await_free_budgets(self.uid, |small| {
            small.report_heap_inuse(-used);
            let _ = small.budget.consume_quota(Self::now_unix_sec(), -used);
        });

        let Ok(pool) = self.arbitrator.emplace_root_pool(self.uid) else {
            self.helper.stop(ArbitratorStopReason::StandardCancel);
            return false;
        };
        if !self
            .arbitrator
            .restart_entry_by_context(pool.clone(), Some(Arc::clone(&self.context)))
        {
            self.helper.stop(ArbitratorStopReason::StandardCancel);
            return false;
        }
        let Some(entry) = pool.entry else {
            self.helper.stop(ArbitratorStopReason::StandardCancel);
            return false;
        };
        let budget = Arc::new(ConcurrentBudget::new(Arc::clone(entry.pool())));
        let mut big = BigBudget {
            budget,
            used,
            capacity: 0,
            grow_threshold: 0,
        };
        // Go `intoBigBudget`: the explicit reservation, else the digest
        // profile's previous peak, else the arbitrator's suggested initial
        // capacity once the statement is past the small-pool limit.
        let reserved = if self.reserve_size > 0 {
            self.reserve_big_budget(&mut big, self.reserve_size)
        } else if self.prev_max_mem > 0 {
            self.reserve_big_budget(&mut big, self.prev_max_mem)
        } else if used > self.arbitrator.pool_alloc_profile().small_pool_limit {
            match self.arbitrator.suggest_pool_init_cap() {
                0 => true,
                init_cap => self.reserve_big_budget(&mut big, init_cap),
            }
        } else {
            true
        };
        if !reserved {
            self.helper.stop(ArbitratorStopReason::StandardCancel);
            return false;
        }
        if big.used > big.grow_threshold && !self.grow_big_budget(&mut big) {
            self.helper.stop(ArbitratorStopReason::StandardCancel);
            return false;
        }
        self.helper.heap_inuse.store(used, SeqCst);
        *state = TrackerArbitrationBudget::Big(big);
        true
    }

    /// Go `reserveBigBudget`: grants `new_cap` with 5.3% headroom and sets
    /// the grow threshold to 95% of the new capacity.
    fn reserve_big_budget(&self, big: &mut BigBudget, new_cap: i64) -> bool {
        let extra = (new_cap * 1053 / 1000)
            .max(big.grow_threshold)
            .max(big.capacity)
            .max(big.used * 1053 / 1000)
            - big.capacity;
        if self.await_alloc.timed(extra, || big.budget.grow(extra)).is_err() {
            return false;
        }
        big.capacity += extra;
        big.grow_threshold = big.capacity * 95 / 100;
        true
    }

    /// Go `growBigBudget`: when `used` passes the threshold, request enough
    /// for `used * 2.718` (at least the pool's alignment, at most the
    /// profile's maximum unit, never less than the shortfall).
    fn grow_big_budget(&self, big: &mut BigBudget) -> bool {
        if big.used <= big.grow_threshold {
            return true;
        }
        let profile = self.arbitrator.pool_alloc_profile();
        let align = big.budget.pool().alloc_align_size();
        let mut extra = (((big.used * 2783) >> 10) - big.capacity).max(align);
        extra = extra.min(profile.max_pool_alloc_unit);
        extra = extra.max(big.used - big.capacity);
        if self.await_alloc.timed(extra, || big.budget.grow(extra)).is_err() {
            return false;
        }
        big.capacity += extra;
        big.grow_threshold = (big.capacity * 95 / 100).max(big.used);
        true
    }

    /// Go `Tracker.consume`'s arbitrator step. Without `enforce` (Go
    /// `ReplaceBytesUsedForCleanup`) the usage is only accounted: the small
    /// budget pulls nothing from upstream and never turns big, and the big
    /// budget never grows.
    fn consume(&self, delta: i64, enforce: bool) {
        let mut state = lock_unpoison(&self.budget);
        match &mut *state {
            TrackerArbitrationBudget::Small { used } => {
                *used += delta;
                let mut exhausted = self.arbitrator.get_await_free_budgets(self.uid, |small| {
                    small.report_heap_inuse(delta);
                    if enforce {
                        return small
                            .budget
                            .consume_quota(Self::now_unix_sec(), delta)
                            .is_err();
                    }
                    if delta > 0 {
                        let now = Self::now_unix_sec();
                        if small.budget.get_last_used_time_sec() != now {
                            small.budget.set_last_used_time_sec(now);
                        }
                    }
                    small.budget.used.fetch_add(delta, SeqCst);
                    false
                });
                if enforce
                    && (*used > self.arbitrator.pool_alloc_profile().small_pool_limit
                        || exhausted.take().unwrap_or(true))
                {
                    let _ = self.transition_to_big(&mut state);
                }
            }
            TrackerArbitrationBudget::Big(big) => {
                // Go `Tracker.Consume`: `addBigBudgetUsed(bs)`, and a grow
                // only when a positive delta crosses the threshold.
                big.used += delta;
                if enforce && delta > 0 && big.used > big.grow_threshold && !self.grow_big_budget(big) {
                    self.helper.stop(ArbitratorStopReason::StandardCancel);
                }
                self.helper.heap_inuse.store(big.used, SeqCst);
            }
        }
    }

    fn finish(&self, exception: bool, max_consumed: i64) {
        let mut state = lock_unpoison(&self.budget);
        match &mut *state {
            TrackerArbitrationBudget::Small { used } => {
                let used = *used;
                self.arbitrator.get_await_free_budgets(self.uid, |small| {
                    small.report_heap_inuse(-used);
                    let _ = small.budget.consume_quota(Self::now_unix_sec(), -used);
                });
            }
            TrackerArbitrationBudget::Big(big) => {
                // Go `reset`: a clean finish records the statement's peak in
                // its digest profile, which seeds the next run's reservation.
                if !exception && self.digest_id != 0 {
                    self.arbitrator.update_digest_profile_cache(
                        self.digest_id,
                        max_consumed,
                        Self::now_unix_sec(),
                    );
                }
                big.budget.stop();
                self.arbitrator
                    .reset_root_pool_by_id(self.uid, max_consumed, !exception);
            }
        }
        self.helper.heap_inuse.store(0, SeqCst);
    }
}

/// Go's `mu.children` map, keyed by label. A fixed hasher: the map is
/// created with every tracker, and std's random one reads thread-local keys
/// each time (Go's map is nil until the first child attaches). Labels are
/// small integers: one multiply mixes them (SipHash is for untrusted keys).
type Children = HashMap<i64, Vec<Arc<Tracker>>, std::hash::BuildHasherDefault<LabelHasher>>;

/// FxHash's mix for one integer key.
#[derive(Default)]
struct LabelHasher(u64);

impl std::hash::Hasher for LabelHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_u64(u64::from(byte));
        }
    }

    fn write_i64(&mut self, value: i64) {
        self.write_u64(value as u64);
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95);
    }
}

/// The hierarchical memory tracker (Go `Tracker`). Always used behind an
/// [`Arc`], mirroring Go's `*Tracker`.
pub struct Tracker {
    /// Read on every consume walk up the tree: swapped without a lock, so
    /// the walk reads it without one.
    parent: arc_swap::ArcSwapWeak<Tracker>,
    // Published with the parent so unattached trackers can skip it.
    has_parent: AtomicBool,
    /// The parent again, held strongly, when it is a global tracker (which
    /// keeps no children, so no cycle): the consume walk reads it through
    /// a guard instead of upgrading a count every session writes.
    global_parent: arc_swap::ArcSwapOption<Tracker>,
    children: Mutex<Children>,
    action_for_hard_limit: ActionSlot,
    action_for_soft_limit: ActionSlot,
    bytes_limit: AtomicI64,
    label: AtomicI64,
    bytes_consumed: AtomicI64,
    bytes_released: AtomicI64,
    max_consumed: AtomicI64,
    /// The session this tracker is bound to.
    pub session_id: AtomicU64,
    /// Whether this tracker is the session's root tracker.
    pub is_root_tracker_of_sess: AtomicBool,
    is_global: bool,
    /// The query killer polled during consumption (Go `Killer`).
    pub killer: TrackerKiller,
    kill_signal_transport: AtomicU8,
    // Updated under the arbitration lock at registration and removal.
    has_arbitration: AtomicBool,
    arbitration: Mutex<Option<Arc<TrackerArbitration>>>,
    /// Go `t.MemArbitrator.AwaitAlloc` of the last `InitMemArbitrator`.
    await_alloc: Mutex<Option<Arc<AwaitAlloc>>>,
    /// Set once `await_alloc` is: a statement that never met the arbitrator
    /// (every one without a memory quota arbitration) reads its arbitration
    /// time and allocation attempt without the lock.
    has_await_alloc: AtomicBool,
}

// std's mutexes were unwind-safe and every lock here ignores poisoning, so
// a tracker stays usable across a caught panic exactly as before.
impl std::panic::RefUnwindSafe for Tracker {}
impl std::panic::UnwindSafe for Tracker {}

impl std::fmt::Debug for Tracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tracker")
            .field("label", &self.label())
            .field("bytes_consumed", &self.bytes_consumed())
            .finish_non_exhaustive()
    }
}

impl Tracker {
    /// Creates a memory tracker; `bytes_limit <= 0` means no limit (Go
    /// `NewTracker`, whose default hard-limit action is `LogOnExceed`).
    pub fn new(label: i64, bytes_limit: i64) -> Arc<Tracker> {
        Self::new_inner(label, bytes_limit, false)
    }

    /// Creates a global tracker (Go `NewGlobalTracker`): children are not
    /// recorded, avoiding mutex contention on process-wide trackers.
    pub fn new_global(label: i64, bytes_limit: i64) -> Arc<Tracker> {
        Self::new_inner(label, bytes_limit, true)
    }

    fn build(label: i64, bytes_limit: i64, is_global: bool) -> Tracker {
        Tracker {
            parent: arc_swap::ArcSwapWeak::new(Weak::new()),
            has_parent: AtomicBool::new(false),
            global_parent: arc_swap::ArcSwapOption::empty(),
            children: Mutex::new(Children::default()),
            action_for_hard_limit: ActionSlot::default_log(),
            action_for_soft_limit: ActionSlot::empty(),
            // Go NewTracker retains the initial limit even when it is disabled.
            bytes_limit: AtomicI64::new(bytes_limit),
            label: AtomicI64::new(label),
            bytes_consumed: AtomicI64::new(0),
            bytes_released: AtomicI64::new(0),
            max_consumed: AtomicI64::new(0),
            session_id: AtomicU64::new(0),
            is_root_tracker_of_sess: AtomicBool::new(false),
            is_global,
            killer: TrackerKiller::default(),
            kill_signal_transport: AtomicU8::new(KillSignalTransport::Panic as u8),
            has_arbitration: AtomicBool::new(false),
            arbitration: Mutex::new(None),
            await_alloc: Mutex::new(None),
            has_await_alloc: AtomicBool::new(false),
        }
    }

    fn new_inner(label: i64, bytes_limit: i64, is_global: bool) -> Arc<Tracker> {
        Arc::new(Self::build(label, bytes_limit, is_global))
    }

    fn can_clear_orphan_subtree(self: &Arc<Self>) -> bool {
        let children = lock_unpoison(&self.children);
        let mut child_weak_refs = 0usize;
        for list in children.values() {
            for child in list {
                if Arc::strong_count(child) != 1 {
                    return false;
                }
                if child.has_parent.load(SeqCst)
                    && std::ptr::eq(child.parent.load().as_ptr(), Arc::as_ptr(self))
                {
                    child_weak_refs += 1;
                }
                if !child.can_clear_orphan_subtree() {
                    return false;
                }
                if child.has_arbitration.load(SeqCst) {
                    return false;
                }
            }
        }
        Arc::weak_count(self) == child_weak_refs && Arc::strong_count(self) == 1
    }

    fn try_clear_orphan_children(self: &Arc<Self>) -> bool {
        let dropped = {
            let mut children = lock_unpoison(&self.children);
            let mut child_weak_refs = 0usize;
            for list in children.values() {
                for child in list {
                    if Arc::strong_count(child) != 1 {
                        return false;
                    }
                    if child.has_parent.load(SeqCst)
                        && std::ptr::eq(child.parent.load().as_ptr(), Arc::as_ptr(self))
                    {
                        child_weak_refs += 1;
                    }
                    if !child.can_clear_orphan_subtree() {
                        return false;
                    }
                    if child.has_arbitration.load(SeqCst) {
                        return false;
                    }
                }
            }
            if Arc::weak_count(self) != child_weak_refs
                || Arc::strong_count(self) != 1
                || self.has_parent.load(SeqCst)
                || self.has_arbitration.load(SeqCst)
            {
                return false;
            }
            std::mem::take(&mut *children)
        };
        drop(dropped);
        true
    }

    /// Re-initializes a cached `Arc<Tracker>` in place (Go `memory.InitTracker`
    /// on a `StatementContext.cache.{MemTracker, DiskTracker}` already zeroed by
    /// `StatementContext.Reset`; `pkg/sessionctx/stmtctx/stmtctx.go:428-434, 663, 1078-1088`
    /// and `pkg/util/memory/tracker.go:147-166`).
    ///
    /// Succeeds only when `slot` has no parent attachment, no active arbitrator
    /// registration, and no other strong or weak handles. Overwriting
    /// `*tracker = Self::build(...)` guarantees at compile time that every field
    /// of `Tracker` — including `action_for_hard_limit`, `killer`, `arbitration`,
    /// and `await_alloc` — is exhaustively reset to the exact initial state of
    /// [`Tracker::new`]. Returns `false` without mutating `slot` or its children
    /// if `slot` is a global tracker or any live observer, parent, arbitrator,
    /// or child handle remains.
    pub fn init_in_place(slot: &mut Arc<Self>, label: i64, bytes_limit: i64) -> bool {
        if slot.is_global || Arc::strong_count(slot) != 1 {
            return false;
        }
        if slot.has_parent.load(SeqCst) || slot.has_arbitration.load(SeqCst) {
            return false;
        }
        if Arc::weak_count(slot) > 0 && !slot.try_clear_orphan_children() {
            return false;
        }
        let Some(tracker) = Arc::get_mut(slot) else {
            return false;
        };
        // Re-check under exclusive ownership (`strong == 1 && weak == 0`) so a
        // concurrent `Weak::upgrade` that attached a global parent or arbitrator
        // before dropping its handle cannot be silently overwritten.
        if tracker.is_global
            || tracker.has_parent.load(SeqCst)
            || tracker.has_arbitration.load(SeqCst)
        {
            return false;
        }
        *tracker = Self::build(label, bytes_limit, false);
        true
    }

    /// Selects the owner-level transport for SQL-killer failures discovered
    /// while memory is consumed.
    pub fn set_kill_signal_transport(&self, transport: KillSignalTransport) {
        self.kill_signal_transport.store(transport as u8, SeqCst);
    }

    fn kill_signal_transport(&self) -> KillSignalTransport {
        if self.kill_signal_transport.load(SeqCst) == KillSignalTransport::Deferred as u8 {
            KillSignalTransport::Deferred
        } else {
            KillSignalTransport::Panic
        }
    }

    /// Registers this statement root with the server-owned global memory
    /// arbitrator. The caller supplies the session-root killer because that is
    /// the signal every operator below this statement observes.
    pub fn init_mem_arbitrator(
        self: &Arc<Self>,
        arbitrator: Arc<MemArbitrator>,
        killer: Arc<SqlKiller>,
        priority: ArbitrationPriority,
        wait_averse: bool,
        reserve_size: i64,
        digest_key: &str,
    ) -> bool {
        let uid = self.session_id();
        if uid == 0 {
            return false;
        }
        // Go `InitMemArbitrator`: the digest profile's recorded peak seeds
        // the reservation unless an explicit reservation was requested.
        let digest_id = if digest_key.is_empty() {
            0
        } else {
            super::arbitrator_utils::hash_str(digest_key)
        };
        let prev_max_mem = if reserve_size == 0 && digest_id != 0 {
            arbitrator
                .get_digest_profile_cache(digest_id, TrackerArbitration::now_unix_sec())
                .unwrap_or(0)
        } else {
            0
        };
        let helper = Arc::new(TrackerArbitrationHelper {
            killer,
            heap_inuse: AtomicI64::new(0),
        });
        let context = ArbitrationContext::new(
            None,
            Some(helper.clone()),
            priority,
            wait_averse,
            true,
        );
        let registration = Arc::new(TrackerArbitration {
            arbitrator,
            uid,
            helper,
            context,
            reserve_size: reserve_size.max(0),
            digest_id,
            prev_max_mem,
            budget: Mutex::new(TrackerArbitrationBudget::Small { used: 0 }),
            await_alloc: Arc::new(AwaitAlloc::default()),
        });
        *lock_unpoison(&self.await_alloc) = Some(Arc::clone(&registration.await_alloc));
        self.has_await_alloc.store(true, SeqCst);

        let previous = {
            let mut active = lock_unpoison(&self.arbitration);
            let previous = active.replace(Arc::clone(&registration));
            self.has_arbitration.store(true, SeqCst);
            previous
        };
        if let Some(previous) = previous {
            previous.finish(true, 0);
        }
        if reserve_size > 0
            || prev_max_mem
                > registration
                    .arbitrator
                    .pool_alloc_profile()
                    .small_pool_limit
        {
            let mut state = lock_unpoison(&registration.budget);
            let _ = registration.transition_to_big(&mut state);
        }
        true
    }

    /// Releases this statement's arbitrator budget before the tracker leaves
    /// the session tree.
    pub fn detach_mem_arbitrator(&self, exception: bool) -> bool {
        // Go `if m := t.MemArbitrator; m == nil { return false }`: the flag
        // is set with the registration, under its lock, by the statement's
        // own setup; without one there is nothing to take or finish.
        if !self.has_arbitration.load(SeqCst) {
            return false;
        }
        let registration = {
            let mut active = lock_unpoison(&self.arbitration);
            let registration = active.take();
            self.has_arbitration.store(false, SeqCst);
            registration
        };
        let Some(registration) = registration else {
            return false;
        };
        registration.finish(exception, self.max_consumed());
        true
    }

    /// Go `MemArbitration` returns the time cost of memory arbitration.
    #[must_use]
    pub fn mem_arbitration(&self) -> std::time::Duration {
        if !self.has_await_alloc.load(SeqCst) {
            return std::time::Duration::ZERO;
        }
        lock_unpoison(&self.await_alloc).as_ref().map_or(std::time::Duration::ZERO, |await_alloc| {
            std::time::Duration::from_nanos(await_alloc.total_dur.load(SeqCst).max(0) as u64)
        })
    }

    /// Go `WaitArbitrate` returns the start time (Unix nanoseconds) and size
    /// of the allocation attempt in progress.
    #[must_use]
    pub fn wait_arbitrate(&self) -> (i64, i64) {
        if !self.has_await_alloc.load(SeqCst) {
            return (0, 0);
        }
        lock_unpoison(&self.await_alloc).as_ref().map_or((0, 0), |await_alloc| {
            (await_alloc.start_utime.load(SeqCst), await_alloc.size.load(SeqCst))
        })
    }

    /// Go `CheckBytesLimit` (test helper).
    pub fn check_bytes_limit(&self, val: i64) -> bool {
        self.get_bytes_limit() == val
    }

    /// Sets the byte limit; `<= 0` means no limit (Go `SetBytesLimit`).
    pub fn set_bytes_limit(&self, bytes_limit: i64) {
        self.bytes_limit
            .store(if bytes_limit > 0 { bytes_limit } else { -1 }, SeqCst);
    }

    /// The hard byte limit; `<= 0` means no limit (Go `GetBytesLimit`).
    pub fn get_bytes_limit(&self) -> i64 {
        self.bytes_limit.load(SeqCst)
    }

    /// Whether consumption reached the hard limit (Go `CheckExceed`).
    pub fn check_exceed(&self) -> bool {
        let hard = self.get_bytes_limit();
        self.bytes_consumed.load(SeqCst) >= hard && hard > 0
    }

    /// Sets the hard-limit action (Go `SetActionOnExceed`).
    pub fn set_action_on_exceed(&self, a: Option<ArcAction>) {
        *lock_unpoison(&self.action_for_hard_limit.action) = SlotAction::Explicit(a);
    }

    /// Sets a new hard-limit action with the old one as fallback, merged by
    /// priority (Go `FallbackOldAndSetNewAction`).
    pub fn fallback_old_and_set_new_action(&self, a: ArcAction) {
        let mut guard = lock_unpoison(&self.action_for_hard_limit.action);
        let slot = guard.materialize();
        *slot = rearrange_fallback(Some(a), slot.take());
    }

    /// The soft-limit variant (Go `FallbackOldAndSetNewActionForSoftLimit`).
    pub fn fallback_old_and_set_new_action_for_soft_limit(&self, a: ArcAction) {
        let mut guard = lock_unpoison(&self.action_for_soft_limit.action);
        let slot = guard.materialize();
        *slot = rearrange_fallback(Some(a), slot.take());
    }

    /// Go `GetFallbackForTest`.
    pub fn get_fallback_for_test(&self, ignore_finished: bool) -> Option<ArcAction> {
        let mut guard = lock_unpoison(&self.action_for_hard_limit.action);
        let slot = guard.materialize();
        if let Some(a) = slot.clone() {
            if a.is_finished() && ignore_finished {
                *slot = a.get_fallback();
            }
        }
        slot.clone()
    }

    /// Unbinds both actions (Go `UnbindActions`).
    pub fn unbind_actions(&self) {
        *lock_unpoison(&self.action_for_soft_limit.action) = SlotAction::Explicit(None);
        *lock_unpoison(&self.action_for_hard_limit.action) = SlotAction::Explicit(None);
    }

    /// Removes one action from the hard-limit chain by identity (Go
    /// `UnbindActionFromHardLimit`).
    pub fn unbind_action_from_hard_limit(&self, to_unbind: &ArcAction) {
        let mut guard = lock_unpoison(&self.action_for_hard_limit.action);
        let SlotAction::Explicit(slot) = &mut *guard else {
            return;
        };
        let mut prev: Option<ArcAction> = None;
        let mut current = slot.clone();
        while let Some(a) = current {
            if Arc::ptr_eq(&a, to_unbind) {
                match &prev {
                    None => *slot = a.get_fallback(),
                    Some(p) => p.set_fallback(a.get_fallback()),
                }
                break;
            }
            prev = Some(a.clone());
            current = a.get_fallback();
        }
    }

    /// The tracker's label (Go `Label`).
    pub fn label(&self) -> i64 {
        self.label.load(SeqCst)
    }

    /// Re-labels the tracker, re-attaching under its parent (Go `SetLabel`).
    pub fn set_label(self: &Arc<Self>, label: i64) {
        let parent = self.get_parent();
        self.detach();
        self.label.store(label, SeqCst);
        if let Some(parent) = parent {
            self.attach_to(&parent);
        }
    }

    /// Attaches this tracker as a child (Go `AttachTo`); consumption bubbles
    /// into the new ancestry, out of the old one.
    pub fn attach_to(self: &Arc<Self>, parent: &Arc<Tracker>) {
        if parent.is_global {
            self.attach_to_global_tracker(parent);
            return;
        }
        if let Some(old) = self.get_parent() {
            old.remove(self);
        }
        lock_unpoison(&parent.children)
            .entry(self.label())
            .or_default()
            .push(Arc::clone(self));
        self.set_parent(Some(parent));
        parent.account(self.bytes_consumed());
    }

    /// Detaches from the parent (Go `Detach`). A detach from a session root
    /// tracker (except the MemDB child) clears the root's actions and resets
    /// its killer, exactly as the source does at statement end.
    pub fn detach(self: &Arc<Self>) {
        let Some(parent) = self.get_parent() else {
            return;
        };
        if parent.is_global {
            self.detach_from_global_tracker();
            return;
        }
        if parent.is_root_tracker_of_sess.load(SeqCst) && self.label() != LABEL_FOR_MEM_DB {
            parent.unbind_actions();
            parent.killer.reset();
        }
        parent.remove(self);
        self.set_parent(None);
    }

    fn remove(self: &Arc<Self>, old_child: &Arc<Tracker>) {
        let label = old_child.label();
        let mut found = false;
        {
            let mut children = lock_unpoison(&self.children);
            if let Some(list) = children.get_mut(&label) {
                if let Some(i) = list.iter().position(|c| Arc::ptr_eq(c, old_child)) {
                    // Go deletes the emptied label; the list is kept here (every
                    // reader walks the lists, so an empty one reads as none): a
                    // statement's tracker attaches and detaches under the same
                    // label every statement, and would reallocate it each time.
                    list.remove(i);
                    found = true;
                }
            }
        }
        if found {
            old_child.set_parent(None);
            self.account(-old_child.bytes_consumed());
        }
    }

    /// Replaces a child in place (Go `ReplaceChild`).
    pub fn replace_child(
        self: &Arc<Self>,
        old_child: &Arc<Tracker>,
        new_child: Option<&Arc<Tracker>>,
    ) {
        let Some(new_child) = new_child else {
            self.remove(old_child);
            return;
        };
        if old_child.label() != new_child.label() {
            self.remove(old_child);
            new_child.attach_to(self);
            return;
        }

        let mut new_consumed = new_child.bytes_consumed();
        new_child.set_parent(Some(self));

        {
            let mut children = lock_unpoison(&self.children);
            if let Some(list) = children.get_mut(&old_child.label()) {
                if let Some(i) = list.iter().position(|c| Arc::ptr_eq(c, old_child)) {
                    new_consumed -= old_child.bytes_consumed();
                    old_child.set_parent(None);
                    list[i] = Arc::clone(new_child);
                }
            }
        }
        self.account(new_consumed);
    }

    /// Go `Consume` from a tracker-tree change (attach, detach, replacing a
    /// child): the bytes move with the child, and a kill pending at that
    /// moment reaches the operator at its next consumption or check instead
    /// of unwinding the tree change.
    fn account(self: &Arc<Self>, bs: i64) {
        let _ = self.consume_inner(bs, true);
    }

    /// Consumes (or, negative, releases) memory, bubbling through every
    /// ancestor and firing hard/soft-limit actions on the deepest exceeding
    /// tracker (Go `Consume`). A positive consumption whose session root's
    /// killer holds a signal is Go's panic: under
    /// [`KillSignalTransport::Panic`] it panics, under
    /// [`KillSignalTransport::Deferred`] it is the `Err` the operator returns
    /// where Go's panic unwinds it.
    #[must_use = "a positive consumption reports the statement's kill, as Go's Consume panics"]
    pub fn consume(self: &Arc<Self>, bs: i64) -> Result<(), crate::KillStop> {
        match self.consume_inner(bs, true) {
            Consumed::Killed(error) => Err(error),
            Consumed::Accounted { .. } => Ok(()),
        }
    }

    /// Consumes bytes and reports whether this operation reached the hard
    /// limit of this tracker or any ancestor.
    ///
    /// Disk spilling uses the result to return TiDB's local-temporary-space
    /// error without reproducing Go's panic-based quota transport. Accounting
    /// and configured tracker actions remain identical to [`Self::consume`].
    #[must_use]
    pub fn consume_and_check_exceed(self: &Arc<Self>, bs: i64) -> bool {
        match self.consume_inner(bs, true) {
            Consumed::Killed(_) => false,
            Consumed::Accounted { hard_limit_reached } => hard_limit_reached,
        }
    }

    /// Go `Tracker.consume`: `enforce` false accounts the bytes without
    /// checking kill signals, running quota actions or reserving memory.
    fn consume_inner(self: &Arc<Self>, bs: i64, enforce: bool) -> Consumed {
        if bs == 0 {
            return Consumed::Accounted {
                hard_limit_reached: false,
            };
        }
        let mut root_exceed: Option<Arc<Tracker>> = None;
        let mut root_exceed_soft: Option<Arc<Tracker>> = None;
        let mut session_root: Option<Arc<Tracker>> = None;
        let mut hard_limit_reached = false;

        // One level of Go's walk: its arbitration, the session root, the
        // bytes, the limits and the peak.
        let mut level = |tracker: &Arc<Tracker>| {
            if tracker.has_arbitration.load(SeqCst) {
                if let Some(arbitration) = lock_unpoison(&tracker.arbitration).as_ref() {
                    arbitration.consume(bs, enforce);
                }
            }
            if tracker.is_root_tracker_of_sess.load(SeqCst) {
                session_root = Some(Arc::clone(tracker));
            }
            let consumed = tracker.bytes_consumed.fetch_add(bs, SeqCst) + bs;
            let hard = tracker.get_bytes_limit();
            if hard > 0 {
                let used = consumed + tracker.bytes_released.load(SeqCst);
                let soft = (hard as f64 * SOFT_SCALE) as i64;
                if used >= hard {
                    hard_limit_reached = true;
                    root_exceed = Some(Arc::clone(tracker));
                }
                if soft > 0 && used >= soft {
                    root_exceed_soft = Some(Arc::clone(tracker));
                }
            }
            // maxConsumed CAS loop.
            loop {
                let max_now = tracker.max_consumed.load(SeqCst);
                let consumed_now = tracker.bytes_consumed.load(SeqCst);
                if consumed_now > max_now
                    && tracker
                        .max_consumed
                        .compare_exchange(max_now, consumed_now, SeqCst, SeqCst)
                        .is_err()
                {
                    continue;
                }
                break;
            }
        };
        let mut parent;
        let mut tracker = self;
        let global = loop {
            level(tracker);
            if !tracker.has_parent.load(SeqCst) {
                break None;
            }
            // A global parent (which has no parent of its own) is read
            // through its guard below: no count taken on it.
            let global = tracker.global_parent.load();
            if global.is_some() {
                break Some(global);
            }
            let Some(next) = tracker.get_parent() else {
                break None;
            };
            parent = next;
            tracker = &parent;
        };
        if let Some(global) = global.as_ref().and_then(|global| global.as_ref()) {
            level(global);
        }
        drop(level);

        if bs > 0 {
            if !super::using_global_mem_arbitration() {
                if let Some(root) = &session_root {
                    let mem_usage = root.bytes_consumed();
                    let min_size = super::SERVER_MEMORY_LIMIT_SESS_MIN_SIZE.load(SeqCst);
                    if mem_usage as u64 >= min_size {
                        let mut old = MEM_USAGE_TOP1_TRACKER.load();
                        while old.as_ref().is_none_or(|tracker| tracker.less_than(root)) {
                            if MEM_USAGE_TOP1_TRACKER
                                .compare_and_swap(old.as_ref(), Some(Arc::clone(root)))
                            {
                                break;
                            }
                            old = MEM_USAGE_TOP1_TRACKER.load();
                        }
                    }
                }
            }
            if !enforce {
                return Consumed::Accounted { hard_limit_reached };
            }
            if let Some(root) = &session_root {
                if root.kill_signal_transport() == KillSignalTransport::Panic {
                    if let Some(err) = root.killer.handle_signal() {
                        std::panic::panic_any(err.to_string());
                    }
                } else if let Some(stop) = crate::KillStop::from_killer(&root.killer) {
                    // Go's panic leaves before the limit actions run.
                    return Consumed::Killed(stop);
                }
            }
            if let Some(root) = root_exceed {
                root.action_for_hard_limit.try_action(&root);
            }
            if let Some(root) = root_exceed_soft {
                root.action_for_soft_limit.try_action(&root);
            }
        }
        Consumed::Accounted { hard_limit_reached }
    }

    /// Go `HandleKillSignal`.
    pub fn handle_kill_signal(self: &Arc<Self>) {
        let mut session_root: Option<Arc<Tracker>> = None;
        let mut cursor = Some(Arc::clone(self));
        while let Some(tracker) = cursor {
            if tracker.is_root_tracker_of_sess.load(SeqCst) {
                session_root = Some(Arc::clone(&tracker));
            }
            cursor = tracker.get_parent();
        }
        if let Some(root) = session_root {
            if let Some(err) = root.killer.handle_signal() {
                std::panic::panic_any(err.to_string());
            }
        }
    }

    /// Buffers consumption, flushing at `TRACK_MEM_WHEN_EXCEEDS` (Go
    /// `BufferedConsume`; single-threaded by contract).
    pub fn buffered_consume(self: &Arc<Self>, buffered: &mut i64, bytes: i64) -> Result<(), crate::KillStop> {
        *buffered += bytes;
        if *buffered >= TRACK_MEM_WHEN_EXCEEDS {
            let flushed = std::mem::take(buffered);
            self.consume(flushed)?;
        }
        Ok(())
    }

    /// Releases tracked memory (Go `Release`). Under
    /// [`ENABLE_GC_AWARE_MEMORY_TRACK`] Go adds the bytes to `bytesReleased`
    /// of the analyze tracker up the chain (`recordRelease`) and takes them
    /// back in a finalizer, when its collector frees the released object.
    /// Here the object is freed as it is released, so the two cancel at
    /// once and `bytes_released` is what it was: the switch changes nothing
    /// a reader can see.
    pub fn release(self: &Arc<Self>, bytes: i64) {
        if bytes == 0 {
            return;
        }
        // A release never checks the killer (Go `Consume`'s `bs > 0`).
        let _ = self.consume_inner(-bytes, true);
    }

    /// Go `BufferedRelease`.
    pub fn buffered_release(self: &Arc<Self>, buffered: &mut i64, bytes: i64) {
        *buffered += bytes;
        if *buffered >= TRACK_MEM_WHEN_EXCEEDS {
            self.release(*buffered);
            *buffered = 0;
        }
    }

    /// Consumed bytes (Go `BytesConsumed`).
    pub fn bytes_consumed(&self) -> i64 {
        self.bytes_consumed.load(SeqCst)
    }

    /// Released bytes (Go `BytesReleased`).
    pub fn bytes_released(&self) -> i64 {
        self.bytes_released.load(SeqCst)
    }

    /// Max bytes consumed during execution (Go `MaxConsumed`).
    pub fn max_consumed(&self) -> i64 {
        self.max_consumed.load(SeqCst)
    }

    /// Go `ResetMaxConsumed`.
    pub fn reset_max_consumed(&self) {
        self.max_consumed.store(self.bytes_consumed(), SeqCst);
    }

    /// Go `SearchTrackerWithoutLock` (self or first child with the label).
    pub fn search_tracker_without_lock(self: &Arc<Self>, label: i64) -> Option<Arc<Tracker>> {
        if self.label() == label {
            return Some(Arc::clone(self));
        }
        lock_unpoison(&self.children)
            .get(&label)
            .and_then(|list| list.first().cloned())
    }

    /// Go `SearchTrackerConsumedMoreThanNBytes`.
    pub fn search_tracker_consumed_more_than_n_bytes(&self, limit: i64) -> Vec<Arc<Tracker>> {
        let children = lock_unpoison(&self.children);
        let mut res = Vec::new();
        for list in children.values() {
            for tracker in list {
                if tracker.bytes_consumed() > limit {
                    res.push(Arc::clone(tracker));
                }
            }
        }
        res
    }

    /// The string representation of the tracker tree (Go `String`).
    pub fn tree_string(&self) -> String {
        let mut buffer = String::from("\n");
        self.to_string_indent("", &mut buffer);
        buffer
    }

    fn to_string_indent(&self, indent: &str, buffer: &mut String) {
        let _ = writeln!(buffer, "{indent}\"{}\"{{", self.label());
        let limit = self.get_bytes_limit();
        if limit > 0 {
            let _ = writeln!(buffer, "{indent}  \"quota\": {}", format_bytes(limit));
        }
        let _ = writeln!(
            buffer,
            "{indent}  \"consumed\": {}",
            format_bytes(self.bytes_consumed())
        );
        let children = lock_unpoison(&self.children);
        let mut labels: Vec<i64> = children.keys().copied().collect();
        labels.sort_unstable();
        let deeper = format!("{indent}  ");
        for label in labels {
            for child in &children[&label] {
                child.to_string_indent(&deeper, buffer);
            }
        }
        drop(children);
        buffer.push_str(indent);
        buffer.push_str("}\n");
    }

    /// Whether this tracker consumed less than `other` (Go `LessThan`).
    pub fn less_than(&self, other: &Tracker) -> bool {
        self.bytes_consumed() < other.bytes_consumed()
    }

    /// Go `AttachToGlobalTracker`; panics on a non-global parent like the
    /// source.
    pub fn attach_to_global_tracker(self: &Arc<Self>, global: &Arc<Tracker>) {
        assert!(global.is_global, "Attach to a non-GlobalTracker");
        if let Some(parent) = self.get_parent() {
            if parent.is_global {
                parent.account(-self.bytes_consumed());
            } else {
                parent.remove(self);
            }
        }
        self.set_parent(Some(global));
        global.account(self.bytes_consumed());
    }

    /// Go `DetachFromGlobalTracker`; panics on a non-global parent.
    pub fn detach_from_global_tracker(self: &Arc<Self>) {
        let Some(parent) = self.get_parent() else {
            return;
        };
        assert!(parent.is_global, "Detach from a non-GlobalTracker");
        parent.account(-self.bytes_consumed());
        self.set_parent(None);
    }

    /// Go `ReplaceBytesUsed`.
    pub fn replace_bytes_used(self: &Arc<Self>, bytes: i64) -> Result<(), crate::KillStop> {
        self.consume(bytes - self.bytes_consumed())
    }

    /// Go `ReplaceBytesUsedForCleanup`: reconciles previously allocated
    /// memory during teardown. It updates accounting without checking kill
    /// signals, running quota actions, or reserving additional memory from
    /// the arbitrator. It must not be used to admit new allocations;
    /// subsequent `consume` calls enforce limits as usual. Like
    /// `replace_bytes_used`, concurrent replacements are not supported.
    pub fn replace_bytes_used_for_cleanup(self: &Arc<Self>, bytes: i64) {
        let _ = self.consume_inner(bytes - self.bytes_consumed(), false);
    }

    /// Go `Reset`: detach, zero consumption, drop children (label and limit
    /// survive).
    pub fn reset(self: &Arc<Self>) {
        self.detach();
        // Lowering the usage never checks the killer.
        let _ = self.replace_bytes_used(0);
        lock_unpoison(&self.children).clear();
    }

    fn get_parent(&self) -> Option<Arc<Tracker>> {
        if self.has_parent.load(SeqCst) {
            self.parent.load().upgrade()
        } else {
            None
        }
    }

    fn set_parent(&self, parent: Option<&Arc<Tracker>>) {
        self.parent.store(parent.map(Arc::downgrade).unwrap_or_default());
        self.global_parent.store(parent.filter(|parent| parent.is_global).cloned());
        self.has_parent.store(parent.is_some(), SeqCst);
    }

    /// The session ID (Go reads `SessionID` directly).
    pub fn session_id(&self) -> u64 {
        self.session_id.load(SeqCst)
    }

    /// Children snapshot (Go `GetChildrenForTest`).
    pub fn get_children_for_test(&self) -> Vec<Arc<Tracker>> {
        lock_unpoison(&self.children)
            .values()
            .flat_map(|list| list.iter().cloned())
            .collect()
    }

    /// Go `CountAllChildrenMemUse`.
    pub fn count_all_children_mem_use(self: &Arc<Self>) -> HashMap<String, i64> {
        let mut map = HashMap::new();
        count_child_mem(self, "", &mut map);
        map
    }
}

fn count_child_mem(t: &Arc<Tracker>, family: &str, map: &mut HashMap<String, i64>) {
    let name = if family.is_empty() {
        format!("[{}]", t.label())
    } else {
        format!("{family} <- [{}]", t.label())
    };
    *map.entry(name.clone()).or_insert(0) += t.bytes_consumed();
    let children = lock_unpoison(&t.children);
    for list in children.values() {
        for child in list {
            count_child_mem(child, &name, map);
        }
    }
}

/// Merges two action chains by priority, descending (Go `reArrangeFallback`).
fn rearrange_fallback(a: Option<ArcAction>, b: Option<ArcAction>) -> Option<ArcAction> {
    let (Some(mut a), Some(mut b)) = (a.clone(), b.clone()) else {
        return a.or(b);
    };
    if a.get_priority() < b.get_priority() {
        std::mem::swap(&mut a, &mut b);
    }
    a.set_fallback(rearrange_fallback(a.get_fallback(), Some(b)));
    Some(a)
}

/// Converts a byte count to a readable string (Go `BytesToString`).
pub fn bytes_to_string(num_bytes: i64) -> String {
    let gb = num_bytes as f64 / BYTE_SIZE_GB as f64;
    if gb > 1.0 {
        return format!("{gb} GB");
    }
    let mb = num_bytes as f64 / BYTE_SIZE_MB as f64;
    if mb > 1.0 {
        return format!("{mb} MB");
    }
    let kb = num_bytes as f64 / BYTE_SIZE_KB as f64;
    if kb > 1.0 {
        return format!("{kb} KB");
    }
    format!("{num_bytes} Bytes")
}

/// Formats bytes with pruned precision (Go `FormatBytes`).
pub fn format_bytes(num_bytes: i64) -> String {
    if num_bytes <= BYTE_SIZE_KB {
        return bytes_to_string(num_bytes);
    }
    let (unit, unit_str) = byte_unit(num_bytes);
    if unit == BYTE_SIZE {
        return bytes_to_string(num_bytes);
    }
    let v = num_bytes as f64 / unit as f64;
    let decimal = if num_bytes % unit == 0 {
        0
    } else if v < 10.0 {
        2
    } else {
        1
    };
    format!("{v:.decimal$} {unit_str}")
}

fn byte_unit(b: i64) -> (i64, &'static str) {
    if b > BYTE_SIZE_GB {
        (BYTE_SIZE_GB, "GB")
    } else if b > BYTE_SIZE_MB {
        (BYTE_SIZE_MB, "MB")
    } else if b > BYTE_SIZE_KB {
        (BYTE_SIZE_KB, "KB")
    } else {
        (BYTE_SIZE, "Bytes")
    }
}

#[cfg(test)]
mod tests {

    /// Go `growBigBudget` / `reserveBigBudget`'s bracket: the attempt is
    /// visible while it waits, and its duration is added once it returns.
    #[test]
    fn await_alloc_records_the_attempt_in_progress_and_its_duration() {
        let await_alloc = super::AwaitAlloc::default();
        let observed = await_alloc.timed(4096, || {
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
            (
                await_alloc.start_utime.load(std::sync::atomic::Ordering::SeqCst),
                await_alloc.size.load(std::sync::atomic::Ordering::SeqCst),
            )
        });
        assert!(observed.0 > 0);
        assert_eq!(observed.1, 4096);
        assert_eq!(await_alloc.start_utime.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(await_alloc.size.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(await_alloc.total_dur.load(std::sync::atomic::Ordering::SeqCst) >= 5_000_000);
    }
    use tidb_goruntime::chan as mpsc;
    use std::time::Duration;

    use super::super::action::{
        ActionOnExceed, ActionWithPriority, ArcAction, BaseOomAction, LogOnExceed,
        DEF_CURSOR_FETCH_SPILL_PRIORITY, DEF_PANIC_PRIORITY, DEF_SPILL_PRIORITY,
    };
    use super::*;

    /// Go's test `mockAction`: first call marks it, later calls delegate to
    /// the fallback.
    #[derive(Default)]
    struct MockAction {
        base: BaseOomAction,
        called: AtomicBool,
        priority: i64,
    }

    impl MockAction {
        fn with_priority(priority: i64) -> Arc<MockAction> {
            Arc::new(MockAction {
                priority,
                ..Default::default()
            })
        }
        fn called(&self) -> bool {
            self.called.load(SeqCst)
        }
    }

    impl ActionOnExceed for MockAction {
        fn action(&self, t: &Arc<Tracker>) {
            if self.called() {
                if let Some(fallback) = self.base.get_fallback() {
                    fallback.action(t);
                }
                return;
            }
            self.called.store(true, SeqCst);
        }
        fn set_fallback(&self, a: Option<ArcAction>) {
            self.base.set_fallback(a);
        }
        fn get_fallback(&self) -> Option<ArcAction> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            self.priority
        }
        fn set_finished(&self) {
            self.base.set_finished();
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    struct BlockingAction {
        base: BaseOomAction,
        entered: Mutex<Option<mpsc::Sender<()>>>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl ActionOnExceed for BlockingAction {
        fn action(&self, _tracker: &Arc<Tracker>) {
            if let Some(entered) = lock_unpoison(&self.entered).take() {
                entered.send(()).unwrap();
            }
            lock_unpoison(&self.release).recv().unwrap();
        }

        fn set_fallback(&self, action: Option<ArcAction>) {
            self.base.set_fallback(action);
        }

        fn get_fallback(&self) -> Option<ArcAction> {
            self.base.get_fallback()
        }

        fn get_priority(&self) -> i64 {
            DEF_SPILL_PRIORITY
        }

        fn set_finished(&self) {
            self.base.set_finished();
        }

        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    // Go `TestSetLabel` + `TestSetLabel2`.
    #[test]
    fn set_label() {
        let tracker = Tracker::new(1, -1);
        assert_eq!(tracker.label(), 1);
        assert_eq!(tracker.bytes_consumed(), 0);
        assert_eq!(tracker.get_bytes_limit(), -1);
        assert!(tracker.get_parent().is_none());
        tracker.set_label(2);
        assert_eq!(tracker.label(), 2);
        assert!(tracker.get_parent().is_none());

        let parent = Tracker::new(1, -1);
        let child = Tracker::new(2, -1);
        child.attach_to(&parent);
        child.consume(10).unwrap();
        assert_eq!(parent.bytes_consumed(), 10);
        child.set_label(10);
        assert_eq!(parent.bytes_consumed(), 10);
        child.detach();
        assert_eq!(parent.bytes_consumed(), 0);
    }

    // Go `TestConsume` (concurrent).
    /// Go `Tracker.Consume` panics with the session killer's error on a
    /// positive consumption, before the limit actions run; under the
    /// Deferred transport that panic is the `Err` the operator returns. A
    /// release never checks the killer.
    #[test]
    fn a_deferred_kill_is_the_consumption_error() {
        let root = Tracker::new(LABEL_FOR_SESSION, 100);
        root.is_root_tracker_of_sess.store(true, SeqCst);
        root.set_kill_signal_transport(KillSignalTransport::Deferred);
        let leaf = Tracker::new(LABEL_FOR_MEM_DB, -1);
        leaf.attach_to(&root);
        let hard_action = MockAction::with_priority(0);
        root.set_action_on_exceed(Some(hard_action.clone()));
        leaf.consume(10).unwrap();
        root.killer.send_kill_signal(KillSignal::QueryInterrupted);

        assert!(leaf.consume(200).is_err(), "a positive consumption reports the kill");
        assert_eq!(root.bytes_consumed(), 210, "the bytes are accounted first");
        assert!(!hard_action.called(), "the kill leaves before the limit actions run");
        assert!(leaf.consume(-200).is_ok(), "a release never checks the killer");
        leaf.release(5);
        assert_eq!(root.bytes_consumed(), 5);
    }

    #[test]
    fn consume_concurrent() {
        let tracker = Tracker::new(1, -1);
        tracker.consume(100).unwrap();
        assert_eq!(tracker.bytes_consumed(), 100);

        let mut handles = Vec::new();
        for _ in 0..10 {
            let t = Arc::clone(&tracker);
            handles.push(std::thread::spawn(move || t.consume(10)));
            let t = Arc::clone(&tracker);
            handles.push(std::thread::spawn(move || t.consume(-10)));
        }
        for h in handles {
            h.join().unwrap().unwrap();
        }
        assert_eq!(tracker.bytes_consumed(), 100);
    }

    #[test]
    fn updated_byte_limit_sets_both_action_thresholds() {
        let tracker = Tracker::new(1, -9);
        assert_eq!(tracker.get_bytes_limit(), -9);
        let hard = MockAction::with_priority(0);
        let soft = MockAction::with_priority(0);
        tracker.set_action_on_exceed(Some(hard.clone()));
        tracker.fallback_old_and_set_new_action_for_soft_limit(soft.clone());

        tracker.set_bytes_limit(100);
        assert!(!tracker.consume_and_check_exceed(79));
        assert!(!soft.called());
        assert!(!tracker.consume_and_check_exceed(1));
        assert!(soft.called());
        assert!(!hard.called());
        assert!(tracker.consume_and_check_exceed(20));
        assert!(hard.called());

        tracker.set_bytes_limit(0);
        assert_eq!(tracker.get_bytes_limit(), -1);
        assert!(!tracker.consume_and_check_exceed(1));
        assert_eq!(tracker.max_consumed(), 101);
    }

    #[test]
    fn child_can_outlive_and_replace_a_dropped_parent() {
        let child = Tracker::new(2, -1);
        {
            let parent = Tracker::new(1, -1);
            child.attach_to(&parent);
            child.consume(8).unwrap();
            assert_eq!(parent.bytes_consumed(), 8);
        }
        assert!(child.get_parent().is_none());
        child.consume(4).unwrap();
        let new_parent = Tracker::new(1, -1);
        child.attach_to(&new_parent);
        assert_eq!(new_parent.bytes_consumed(), 12);
        child.detach();
        assert!(child.get_parent().is_none());
        assert_eq!(new_parent.bytes_consumed(), 0);
    }

    #[test]
    fn standalone_session_tracker_keeps_source_panic_transport() {
        let root = Tracker::new(LABEL_FOR_SESSION, -1);
        root.is_root_tracker_of_sess.store(true, SeqCst);
        let child = Tracker::new(1, -1);
        child.attach_to(&root);
        root.killer.send_kill_signal(KillSignal::QueryInterrupted);

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            child.consume(1).unwrap();
        }));
        assert!(panicked.is_err());
    }

    // Go `TestRelease`'s flag-off path (the GC-aware flag-on path is Go
    // finalizer machinery, documented unported).
    #[test]
    fn release_flag_off() {
        let parent = Tracker::new_global(LABEL_FOR_GLOBAL_ANALYZE_MEMORY, -1);
        let tracker = Tracker::new(1, -1);
        tracker.attach_to_global_tracker(&parent);
        tracker.consume(100).unwrap();
        assert_eq!(tracker.bytes_consumed(), 100);
        assert_eq!(parent.bytes_consumed(), 100);
        tracker.release(100);
        assert_eq!(tracker.bytes_consumed(), 0);
        assert_eq!(parent.bytes_consumed(), 0);
        assert_eq!(tracker.bytes_released(), 0);
        assert_eq!(parent.bytes_released(), 0);
    }

    // Go `TestBufferedConsumeAndRelease`'s buffering thresholds.
    #[test]
    fn buffered_consume_and_release() {
        let parent = Tracker::new_global(LABEL_FOR_GLOBAL_ANALYZE_MEMORY, -1);
        let tracker = Tracker::new(1, -1);
        tracker.attach_to_global_tracker(&parent);

        let mut buffered = 0_i64;
        tracker.buffered_consume(&mut buffered, TRACK_MEM_WHEN_EXCEEDS / 2).unwrap();
        assert_eq!(tracker.bytes_consumed(), 0);
        tracker.buffered_consume(&mut buffered, TRACK_MEM_WHEN_EXCEEDS / 2).unwrap();
        assert_eq!(tracker.bytes_consumed(), TRACK_MEM_WHEN_EXCEEDS);

        let mut buffered_release = 0_i64;
        tracker.buffered_release(&mut buffered_release, TRACK_MEM_WHEN_EXCEEDS / 2);
        assert_eq!(parent.bytes_consumed(), TRACK_MEM_WHEN_EXCEEDS);
        tracker.buffered_release(&mut buffered_release, TRACK_MEM_WHEN_EXCEEDS / 2);
        assert_eq!(parent.bytes_consumed(), 0);
    }

    // Go `TestReplaceBytesUsedForCleanup`.
    #[test]
    fn replace_bytes_used_for_cleanup() {
        let previous_top = MEM_USAGE_TOP1_TRACKER.load();
        MEM_USAGE_TOP1_TRACKER.compare_and_swap(previous_top.as_ref(), None);
        let previous_min_size = super::super::SERVER_MEMORY_LIMIT_SESS_MIN_SIZE.swap(1, SeqCst);

        let ancestor = Tracker::new(1, -1);
        let root = Tracker::new(LABEL_FOR_SESSION, 100);
        root.is_root_tracker_of_sess.store(true, SeqCst);
        root.attach_to(&ancestor);
        let leaf = Tracker::new(LABEL_FOR_MEM_DB, -1);
        leaf.attach_to(&root);
        let hard_action = MockAction::with_priority(0);
        let soft_action = MockAction::with_priority(0);
        root.set_action_on_exceed(Some(hard_action.clone()));
        root.fallback_old_and_set_new_action_for_soft_limit(soft_action.clone());
        root.killer.send_kill_signal(KillSignal::QueryInterrupted);

        let no_panic = |f: &dyn Fn()| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).expect("must not panic");
        };
        no_panic(&|| leaf.replace_bytes_used_for_cleanup(200));
        for tracker in [&leaf, &root, &ancestor] {
            assert_eq!(tracker.bytes_consumed(), 200);
            assert_eq!(tracker.max_consumed(), 200);
        }
        assert_eq!(root.killer.get_kill_signal(), KillSignal::QueryInterrupted);
        assert!(!hard_action.called());
        assert!(!soft_action.called());
        if !super::super::using_global_mem_arbitration() {
            assert!(Arc::ptr_eq(&MEM_USAGE_TOP1_TRACKER.load().unwrap(), &root));
        }

        // Repeated and decreasing snapshots must not lose accounting or clear the kill.
        no_panic(&|| {
            leaf.replace_bytes_used_for_cleanup(80);
            leaf.replace_bytes_used_for_cleanup(80);
        });
        for tracker in [&leaf, &root, &ancestor] {
            assert_eq!(tracker.bytes_consumed(), 80);
            assert_eq!(tracker.max_consumed(), 200);
        }
        let expected = root.killer.handle_signal().unwrap().to_string();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| leaf.consume(1)))
            .expect_err("an ordinary consume panics with the pending kill");
        assert_eq!(panicked.downcast_ref::<String>(), Some(&expected));
        assert_eq!(root.killer.get_kill_signal(), KillSignal::QueryInterrupted);

        // Cleanup must not disable checks for subsequent ordinary accounting calls.
        root.killer.reset();
        leaf.replace_bytes_used(201).unwrap();
        assert!(hard_action.called());
        assert!(soft_action.called());
        root.killer.send_kill_signal(KillSignal::QueryInterrupted);
        no_panic(&|| leaf.replace_bytes_used_for_cleanup(40));
        leaf.detach();
        assert_eq!(leaf.bytes_consumed(), 40);
        assert_eq!(root.bytes_consumed(), 0);
        assert_eq!(ancestor.bytes_consumed(), 0);
        assert_eq!(root.max_consumed(), 201);
        assert_eq!(root.killer.get_kill_signal(), KillSignal::QueryInterrupted);

        let top = MEM_USAGE_TOP1_TRACKER.load();
        MEM_USAGE_TOP1_TRACKER.compare_and_swap(top.as_ref(), previous_top);
        super::super::SERVER_MEMORY_LIMIT_SESS_MIN_SIZE.store(previous_min_size, SeqCst);
    }

    // Go `TestReplaceBytesUsedForCleanupWithMemArbitrator`.
    #[test]
    fn replace_bytes_used_for_cleanup_with_mem_arbitrator() {
        struct Recorder;
        impl crate::RecordMemState for Recorder {
            fn load(&self) -> Result<Option<crate::RuntimeMemStateV1>, String> {
                Ok(None)
            }
            fn store(&self, _: &crate::RuntimeMemStateV1) -> Result<(), String> {
                Ok(())
            }
        }
        let g = MemArbitrator::new(10 << 30, 4, 3, 0, Box::new(Recorder));
        assert!(g.auto_run(
            crate::MemArbitratorActions::default(),
            crate::DEF_AWAIT_FREE_POOL_ALLOC_ALIGN_SIZE,
            4,
            crate::DEF_TASK_TICK_DUR,
        ));
        g.set_work_mode(crate::ArbitratorWorkMode::Standard);

        let root = Tracker::new(LABEL_FOR_SESSION, -1);
        root.is_root_tracker_of_sess.store(true, SeqCst);
        root.session_id.store(12278, SeqCst);
        let leaf = Tracker::new(LABEL_FOR_MEM_DB, -1);
        leaf.attach_to(&root);
        assert!(root.init_mem_arbitrator(
            Arc::clone(&g),
            Arc::clone(&root.killer),
            crate::ArbitrationPriority::Medium,
            false,
            0,
            "",
        ));
        let m = lock_unpoison(&root.arbitration).clone().unwrap();
        let small_capacity = || {
            g.get_await_free_budgets(m.uid, |small| small.budget.approx_capacity())
                .unwrap()
        };
        let small_used = || match &*lock_unpoison(&m.budget) {
            TrackerArbitrationBudget::Small { used } => Some(*used),
            TrackerArbitrationBudget::Big(_) => None,
        };
        let big = || match &*lock_unpoison(&m.budget) {
            TrackerArbitrationBudget::Big(big) => Some((big.used, big.capacity)),
            TrackerArbitrationBudget::Small { .. } => None,
        };
        let no_panic = |f: &dyn Fn()| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).expect("must not panic");
        };
        let capacity = small_capacity();
        root.killer.send_kill_signal(KillSignal::QueryInterrupted);
        no_panic(&|| leaf.replace_bytes_used_for_cleanup(1));
        assert_eq!(small_capacity(), capacity);

        // Accounting can cross a budget boundary during cleanup without attempting
        // reservation or small-to-big conversion, both of which can interrupt cleanup.
        let used = g.pool_alloc_profile().small_pool_limit + 1;
        let last_used_time = TrackerArbitration::now_unix_sec();
        no_panic(&|| leaf.replace_bytes_used_for_cleanup(used));
        assert_eq!(small_used(), Some(used));
        assert_eq!(leaf.bytes_consumed(), used);
        assert_eq!(root.bytes_consumed(), used);
        assert_eq!(small_capacity(), capacity);
        assert!(
            g.get_await_free_budgets(m.uid, |small| small.budget.get_last_used_time_sec())
                .unwrap()
                >= last_used_time
        );
        assert_eq!(root.killer.get_kill_signal(), KillSignal::QueryInterrupted);

        root.killer.reset();
        leaf.consume(1).unwrap();
        assert_eq!(small_used(), None);
        let (big_used, big_capacity) = big().unwrap();
        assert_eq!(big_used, used + 1);
        // Go `RestartEntryByContext` takes `Done()` as the pool turns big: the
        // killer's channel after the reset, which the next kill closes.
        let cancel = g
            .get_root_pool_entry(m.uid)
            .unwrap()
            .ctx
            .cancel_ch
            .lock()
            .unwrap()
            .clone()
            .expect("the killer's kill-event channel");
        assert!(!cancel.is_closed());

        let used = big_capacity + 1;
        leaf.replace_bytes_used_for_cleanup(used);
        assert_eq!(big(), Some((used, big_capacity)));
        assert_eq!(root.bytes_consumed(), used);
        leaf.consume(1).unwrap();
        let (big_used, grown) = big().unwrap();
        assert!(grown > big_capacity);
        assert_eq!(big_used, used + 1);

        root.killer.send_kill_signal(KillSignal::QueryInterrupted);
        assert!(cancel.is_closed());
        root.killer.reset();

        leaf.replace_bytes_used_for_cleanup(0);
        assert_eq!(big().unwrap().0, 0);
        assert_eq!(root.bytes_consumed(), 0);
        assert!(root.detach_mem_arbitrator(true));
        leaf.replace_bytes_used_for_cleanup(1);
        assert_eq!(big().unwrap().0, 0);
        assert_eq!(root.bytes_consumed(), 1);

        leaf.replace_bytes_used_for_cleanup(0);
        leaf.detach();
        g.set_work_mode(crate::ArbitratorWorkMode::Disable);
        assert!(g.stop());
    }

    // Go `TestOOMAction`.
    #[test]
    fn oom_action() {
        // No panic without an action able to panic.
        let tracker = Tracker::new(1, 100);
        tracker.consume(10_000).unwrap();

        let tracker = Tracker::new(1, 100);
        let action = MockAction::with_priority(0);
        tracker.set_action_on_exceed(Some(action.clone()));
        assert!(!action.called());
        tracker.consume(10_000).unwrap();
        assert!(action.called());

        // Fallback ordering.
        let action1 = MockAction::with_priority(0);
        let action2 = MockAction::with_priority(0);
        tracker.set_action_on_exceed(Some(action1.clone()));
        tracker.fallback_old_and_set_new_action(action2.clone());
        assert!(!action1.called() && !action2.called());
        tracker.consume(10_000).unwrap();
        assert!(action2.called() && !action1.called());
        tracker.consume(10_000).unwrap();
        assert!(action1.called() && action2.called());

        // Soft limit chain plus hard limit.
        let tracker = Tracker::new(1, 100);
        let action1 = MockAction::with_priority(0);
        let action2 = MockAction::with_priority(0);
        let action3 = MockAction::with_priority(0);
        tracker.set_action_on_exceed(Some(action1.clone()));
        tracker.fallback_old_and_set_new_action_for_soft_limit(action2.clone());
        tracker.fallback_old_and_set_new_action_for_soft_limit(action3.clone());
        tracker.consume(80).unwrap();
        assert!(action3.called() && !action2.called() && !action1.called());
        tracker.consume(20).unwrap();
        assert!(action3.called() && action2.called() && action1.called());

        // Finished links drop out of the chain.
        let a: Vec<Arc<MockAction>> = (0..5).map(|_| MockAction::with_priority(0)).collect();
        tracker.set_action_on_exceed(Some(a[0].clone()));
        for action in &a[1..] {
            tracker.fallback_old_and_set_new_action(action.clone());
        }
        let head = tracker.get_fallback_for_test(false).unwrap();
        assert!(Arc::ptr_eq(&head, &(a[4].clone() as ArcAction)));
        let fb = head.get_fallback().unwrap();
        assert!(Arc::ptr_eq(&fb, &(a[3].clone() as ArcAction)));
        a[3].set_finished();
        let fb = head.get_fallback().unwrap();
        assert!(Arc::ptr_eq(&fb, &(a[2].clone() as ArcAction)));
        a[2].set_finished();
        a[1].set_finished();
        let fb = head.get_fallback().unwrap();
        assert!(Arc::ptr_eq(&fb, &(a[0].clone() as ArcAction)));
    }

    // Go `TestAttachTo`.
    #[test]
    fn attach_to() {
        let old_parent = Tracker::new(1, -1);
        let new_parent = Tracker::new(2, -1);
        let child = Tracker::new(3, -1);
        child.consume(100).unwrap();
        child.attach_to(&old_parent);
        assert_eq!(child.bytes_consumed(), 100);
        assert_eq!(old_parent.bytes_consumed(), 100);
        assert!(Arc::ptr_eq(&child.get_parent().unwrap(), &old_parent));
        assert_eq!(old_parent.get_children_for_test().len(), 1);

        child.attach_to(&new_parent);
        assert_eq!(child.bytes_consumed(), 100);
        assert_eq!(old_parent.bytes_consumed(), 0);
        assert_eq!(new_parent.bytes_consumed(), 100);
        assert!(Arc::ptr_eq(&child.get_parent().unwrap(), &new_parent));
        assert_eq!(new_parent.get_children_for_test().len(), 1);
        assert_eq!(old_parent.get_children_for_test().len(), 0);
    }

    // Go `TestDetach`.
    #[test]
    fn detach() {
        let parent = Tracker::new(1, -1);
        let child = Tracker::new(2, -1);
        child.consume(100).unwrap();
        child.attach_to(&parent);
        assert_eq!(parent.bytes_consumed(), 100);
        assert_eq!(parent.get_children_for_test().len(), 1);

        child.detach();
        assert_eq!(child.bytes_consumed(), 100);
        assert_eq!(parent.bytes_consumed(), 0);
        assert_eq!(parent.get_children_for_test().len(), 0);
        assert!(child.get_parent().is_none());
    }

    // Go `TestReplaceChild`.
    #[test]
    fn replace_child() {
        let old_child = Tracker::new(1, -1);
        old_child.consume(100).unwrap();
        let new_child = Tracker::new(2, -1);
        new_child.consume(500).unwrap();
        let parent = Tracker::new(3, -1);

        old_child.attach_to(&parent);
        assert_eq!(parent.bytes_consumed(), 100);

        parent.replace_child(&old_child, Some(&new_child));
        assert_eq!(parent.bytes_consumed(), 500);
        assert_eq!(parent.get_children_for_test().len(), 1);
        assert!(Arc::ptr_eq(&new_child.get_parent().unwrap(), &parent));
        assert!(old_child.get_parent().is_none());

        parent.replace_child(&old_child, None);
        assert_eq!(parent.bytes_consumed(), 500);
        assert_eq!(parent.get_children_for_test().len(), 1);

        parent.replace_child(&new_child, None);
        assert_eq!(parent.bytes_consumed(), 0);
        assert_eq!(parent.get_children_for_test().len(), 0);
        assert!(new_child.get_parent().is_none());

        let node1 = Tracker::new(1, -1);
        let node2 = Tracker::new(2, -1);
        let node3 = Tracker::new(3, -1);
        node2.attach_to(&node1);
        node3.attach_to(&node2);
        node3.consume(100).unwrap();
        assert_eq!(node1.bytes_consumed(), 100);
        node2.replace_child(&node3, None);
        assert_eq!(node2.bytes_consumed(), 0);
        assert_eq!(node1.bytes_consumed(), 0);
    }

    // Go `TestToString` (the exact tree rendering).
    #[test]
    fn to_string_tree() {
        let parent = Tracker::new(1, -1);
        let c1 = Tracker::new(2, 1000);
        let c2 = Tracker::new(3, -1);
        let c3 = Tracker::new(4, -1);
        let c4 = Tracker::new(5, -1);
        c1.attach_to(&parent);
        c2.attach_to(&parent);
        c3.attach_to(&parent);
        c4.attach_to(&parent);
        c1.consume(100).unwrap();
        c2.consume(2 * 1024).unwrap();
        c3.consume(3 * 1024 * 1024).unwrap();
        c4.consume(4 * 1024 * 1024 * 1024).unwrap();

        let expected = "\n\"1\"{\n  \"consumed\": 4.00 GB\n  \"2\"{\n    \"quota\": 1000 Bytes\n    \"consumed\": 100 Bytes\n  }\n  \"3\"{\n    \"consumed\": 2 KB\n  }\n  \"4\"{\n    \"consumed\": 3 MB\n  }\n  \"5\"{\n    \"consumed\": 4 GB\n  }\n}\n";
        assert_eq!(parent.tree_string(), expected);
    }

    // Go `TestMaxConsumed`.
    #[test]
    fn max_consumed() {
        let r = Tracker::new(1, -1);
        let c1 = Tracker::new(2, -1);
        let c2 = Tracker::new(3, -1);
        let cc1 = Tracker::new(4, -1);
        c1.attach_to(&r);
        c2.attach_to(&r);
        cc1.attach_to(&c1);

        let ts = [&r, &c1, &c2, &cc1];
        let (mut consumed, mut max_consumed) = (0_i64, 0_i64);
        for _ in 0..10 {
            let tracker = ts[tidb_fastrand::uint32_n(4) as usize];
            let mut b = i64::from(tidb_fastrand::uint32_n(1000)) - 500;
            if consumed + b < 0 {
                b = -consumed;
            }
            consumed += b;
            tracker.consume(b).unwrap();
            max_consumed = max_consumed.max(consumed);
            assert_eq!(r.bytes_consumed(), consumed);
            assert_eq!(r.max_consumed(), max_consumed);
        }
    }

    // Go `TestGlobalTracker` (including both panic contracts).
    #[test]
    fn global_tracker() {
        let r = Tracker::new_global(1, -1);
        let c1 = Tracker::new(2, -1);
        let c2 = Tracker::new(3, -1);
        c1.consume(100).unwrap();
        c2.consume(200).unwrap();

        c1.attach_to_global_tracker(&r);
        c2.attach_to_global_tracker(&r);
        assert_eq!(r.bytes_consumed(), 300);
        assert!(Arc::ptr_eq(&c1.get_parent().unwrap(), &r));
        assert_eq!(r.get_children_for_test().len(), 0);

        c1.detach_from_global_tracker();
        c2.detach_from_global_tracker();
        assert_eq!(r.bytes_consumed(), 0);
        assert!(c1.get_parent().is_none());

        let common = Tracker::new(4, -1);
        let c1_clone = Arc::clone(&c1);
        let common_clone = Arc::clone(&common);
        let panicked = std::panic::catch_unwind(move || {
            c1_clone.attach_to_global_tracker(&common_clone);
        });
        assert!(panicked.is_err(), "attach to non-global must panic");

        c1.attach_to(&common);
        assert_eq!(common.bytes_consumed(), 100);
        c1.attach_to_global_tracker(&r);
        assert_eq!(common.bytes_consumed(), 0);
        assert_eq!(r.bytes_consumed(), 100);

        c2.attach_to(&common);
        let c2_clone = Arc::clone(&c2);
        let panicked = std::panic::catch_unwind(move || {
            c2_clone.detach_from_global_tracker();
        });
        assert!(panicked.is_err(), "detach from non-global must panic");
    }

    // Go `TestFormatBytesWithPrune`, including its parseByte input builder.
    #[test]
    fn format_bytes_with_prune() {
        fn parse_byte(s: &str) -> i64 {
            let (num, unit): (String, String) =
                s.chars().partition(|c| c.is_ascii_digit() || *c == '.');
            let unit = match unit.trim() {
                "GB" => BYTE_SIZE_GB,
                "MB" => BYTE_SIZE_MB,
                "KB" => BYTE_SIZE_KB,
                "Bytes" => BYTE_SIZE,
                other => panic!("invalid byte unit: {other}"),
            };
            (num.parse::<f64>().unwrap() * unit as f64) as i64
        }
        let cases = [
            ("0 Bytes", "0 Bytes"),
            ("1 Bytes", "1 Bytes"),
            ("9 Bytes", "9 Bytes"),
            ("10 Bytes", "10 Bytes"),
            ("999 Bytes", "999 Bytes"),
            ("1 KB", "1024 Bytes"),
            ("1.123 KB", "1.12 KB"),
            ("1.023 KB", "1.02 KB"),
            ("1.003 KB", "1.00 KB"),
            ("10.456 KB", "10.5 KB"),
            ("10.956 KB", "11.0 KB"),
            ("999.056 KB", "999.1 KB"),
            ("999.988 KB", "1000.0 KB"),
            ("1.123 MB", "1.12 MB"),
            ("1.023 MB", "1.02 MB"),
            ("1.003 MB", "1.00 MB"),
            ("10.456 MB", "10.5 MB"),
            ("10.956 MB", "11.0 MB"),
            ("999.056 MB", "999.1 MB"),
            ("999.988 MB", "1000.0 MB"),
            ("1.123 GB", "1.12 GB"),
            ("1.023 GB", "1.02 GB"),
            ("1.003 GB", "1.00 GB"),
            ("10.456 GB", "10.5 GB"),
            ("10.956 GB", "11.0 GB"),
            ("9.412345 MB", "9.41 MB"),
            ("10.412345 MB", "10.4 MB"),
            ("5.999 GB", "6.00 GB"),
            ("100.46 KB", "100.5 KB"),
            ("18.399999618530273 MB", "18.4 MB"),
            ("9.15999984741211 MB", "9.16 MB"),
        ];
        for (input, want) in cases {
            assert_eq!(format_bytes(parse_byte(input)), want, "input: {input}");
        }
    }

    // Go `TestOOMActionPriority`: 100 shuffled actions fire in strict
    // priority order, one per consume.
    #[test]
    fn oom_action_priority() {
        let tracker = Tracker::new(1, 1);
        tracker.set_action_on_exceed(None);
        const N: usize = 100;
        let actions: Vec<Arc<MockAction>> = (0..N)
            .map(|i| MockAction::with_priority(i as i64))
            .collect();

        let mut shuffle: Vec<usize> = Vec::with_capacity(N);
        for i in 0..N {
            shuffle.push(i);
            let pos = tidb_fastrand::uint32_n(i as u32 + 1) as usize;
            shuffle.swap(i, pos);
        }
        for &i in &shuffle {
            tracker.fallback_old_and_set_new_action(actions[i].clone());
        }
        for i in (0..N).rev() {
            tracker.consume(100).unwrap();
            for (j, action) in actions.iter().enumerate() {
                assert_eq!(action.called(), j >= i, "i={i} j={j}");
            }
        }
    }

    #[test]
    fn priority_wrapper_delegates_state_and_unbinds_by_wrapper_identity() {
        let tracker = Tracker::new(1, 1);
        let inner = MockAction::with_priority(DEF_SPILL_PRIORITY);
        let fallback = MockAction::with_priority(DEF_PANIC_PRIORITY);
        let inner_action: ArcAction = inner.clone();
        let wrapped: ArcAction = Arc::new(ActionWithPriority::new(
            inner_action,
            DEF_CURSOR_FETCH_SPILL_PRIORITY,
        ));
        assert_eq!(wrapped.get_priority(), DEF_CURSOR_FETCH_SPILL_PRIORITY);

        wrapped.set_fallback(Some(fallback.clone()));
        assert!(Arc::ptr_eq(
            &wrapped.get_fallback().expect("delegated fallback"),
            &(fallback.clone() as ArcAction)
        ));
        wrapped.set_fallback(None);
        tracker.set_action_on_exceed(Some(fallback.clone()));
        tracker.fallback_old_and_set_new_action(wrapped.clone());
        assert!(Arc::ptr_eq(
            &tracker
                .get_fallback_for_test(false)
                .expect("wrapper registered"),
            &wrapped
        ));
        tracker.unbind_action_from_hard_limit(&wrapped);
        let remaining = tracker
            .get_fallback_for_test(false)
            .expect("fallback remains after exact wrapper unbind");
        assert!(Arc::ptr_eq(&remaining, &(fallback.clone() as ArcAction)));

        wrapped.set_finished();
        assert!(inner.is_finished());
    }

    /// Go `Tracker.Consume` holds `actionMuForHardLimit` through `Action`, so
    /// removing an action cannot return while that action is still running.
    #[test]
    fn unbind_waits_for_the_running_hard_limit_action() {
        let tracker = Tracker::new(1, 1);
        let (entered_tx, entered_rx) = mpsc::unbounded();
        let (release_tx, release_rx) = mpsc::unbounded();
        let action: ArcAction = Arc::new(BlockingAction {
            base: BaseOomAction::default(),
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(release_rx),
        });
        tracker.set_action_on_exceed(Some(Arc::clone(&action)));

        let consuming_tracker = Arc::clone(&tracker);
        let consume = std::thread::spawn(move || consuming_tracker.consume(1));
        entered_rx.recv().unwrap();

        let unbinding_tracker = Arc::clone(&tracker);
        let unbinding_action = Arc::clone(&action);
        let (unbound_tx, unbound_rx) = mpsc::unbounded();
        let unbind = std::thread::spawn(move || {
            unbinding_tracker.unbind_action_from_hard_limit(&unbinding_action);
            unbound_tx.send(()).unwrap();
        });

        assert!(unbound_rx.recv_timeout(Duration::from_millis(50)).is_err());
        release_tx.send(()).unwrap();
        consume.join().unwrap().unwrap();
        unbound_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        unbind.join().unwrap();
        assert!(tracker.get_fallback_for_test(false).is_none());
    }

    /// Go's deferred action-slot unlock keeps the tracker usable when an
    /// action callback panics and its caller recovers.
    #[test]
    fn hard_limit_action_slot_recovers_after_action_panic() {
        let tracker = Tracker::new(1, 1);
        let action = Arc::new(LogOnExceed::default());
        action.set_log_hook(Box::new(|_| panic!("injected action panic")));
        tracker.set_action_on_exceed(Some(action));

        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tracker.consume(1).unwrap();
        }))
        .is_err());
        tracker.consume(1).unwrap();
        tracker.unbind_actions();
        assert!(tracker.get_fallback_for_test(false).is_none());
    }

    #[test]
    fn init_in_place_exhaustively_resets_and_guards_live_handles() {
        let mut slot = Tracker::new(10, 100);
        let ptr = Arc::as_ptr(&slot);

        // Mutate every observable tracker dimension, including firing a custom action,
        // lowering the bytes_limit, setting session_id/root flags, killer state, and
        // attaching both a dead child and a live child.
        slot.session_id.store(77, SeqCst);
        slot.is_root_tracker_of_sess.store(true, SeqCst);
        slot.set_kill_signal_transport(KillSignalTransport::Deferred);
        let fired = Arc::new(AtomicU64::new(0));
        let fired_clone = Arc::clone(&fired);
        let custom = Arc::new(LogOnExceed::default());
        custom.set_log_hook(Box::new(move |_| {
            fired_clone.fetch_add(1, SeqCst);
        }));
        slot.set_action_on_exceed(Some(custom));
        let _ = slot.consume(150);
        assert_eq!(fired.load(SeqCst), 1);
        slot.killer.send_kill_signal(KillSignal::QueryInterrupted);
        slot.set_bytes_limit(-1);

        // Live grandchild blocks init_in_place without mutating the tracker.
        let live_child = Tracker::new(20, -1);
        live_child.attach_to(&slot);
        let live_grandchild = Tracker::new(21, -1);
        live_grandchild.attach_to(&live_child);
        drop(live_child);
        assert!(!Tracker::init_in_place(&mut slot, LABEL_FOR_SQL_TEXT, -1));
        assert_eq!(slot.session_id(), 77);
        assert!(slot.search_tracker_without_lock(20).and_then(|c| c.search_tracker_without_lock(21)).is_some());

        // Dropping the last external grandchild handle lets orphan pruning clear
        // the unreachable subtree and re-initialize the slot in place.
        drop(live_grandchild);
        assert!(Tracker::init_in_place(&mut slot, LABEL_FOR_SQL_TEXT, 50));
        assert_eq!(Arc::as_ptr(&slot), ptr);
        assert_eq!(slot.label(), LABEL_FOR_SQL_TEXT);
        assert_eq!(slot.get_bytes_limit(), 50);
        assert_eq!(slot.bytes_consumed(), 0);
        assert_eq!(slot.max_consumed(), 0);
        assert_eq!(slot.session_id(), 0);
        assert!(!slot.is_root_tracker_of_sess.load(SeqCst));
        assert_eq!(slot.kill_signal_transport(), KillSignalTransport::Panic);
        assert!(slot.killer.handle_signal().is_none());
        assert!(slot.search_tracker_without_lock(20).is_none());
        // Fresh default hard-limit LogOnExceed is restored and un-fired.
        let default_action = slot
            .get_fallback_for_test(false)
            .expect("fresh default LogOnExceed after init_in_place");
        assert!(!default_action.is_finished());

        // An extra strong clone or parent attachment refuses init_in_place.
        let extra = Arc::clone(&slot);
        assert!(!Tracker::init_in_place(&mut slot, 1, -1));
        drop(extra);

        let global = Tracker::new_global(99, -1);
        slot.attach_to_global_tracker(&global);
        assert!(!Tracker::init_in_place(&mut slot, 1, -1));
        slot.detach_from_global_tracker();
        assert!(Tracker::init_in_place(&mut slot, 1, -1));
        assert_eq!(Arc::as_ptr(&slot), ptr);
    }

    #[test]
    fn init_in_place_preserves_children_on_failure_and_guards_weak_and_arbitration() {
        // 1. An external Weak to `slot` must refuse init_in_place without
        // pruning orphan children or desynchronizing `bytes_consumed`.
        let mut slot = Tracker::new(10, -1);
        let orphan = Tracker::new(20, -1);
        orphan.attach_to(&slot);
        orphan.consume(64).unwrap();
        drop(orphan);
        let weak_slot = Arc::downgrade(&slot);
        assert!(!Tracker::init_in_place(&mut slot, 11, -1));
        assert_eq!(slot.bytes_consumed(), 64);
        assert!(
            slot.search_tracker_without_lock(20).is_some(),
            "orphan child must remain intact when init_in_place returns false"
        );
        drop(weak_slot);

        // 2. An orphan sibling alongside a live sibling must not be pruned when
        // init_in_place fails.
        let live_sibling = Tracker::new(21, -1);
        live_sibling.attach_to(&slot);
        live_sibling.consume(32).unwrap();
        assert!(!Tracker::init_in_place(&mut slot, 11, -1));
        assert_eq!(slot.bytes_consumed(), 96);
        assert!(slot.search_tracker_without_lock(20).is_some());
        assert!(slot.search_tracker_without_lock(21).is_some());

        // 3. An external Weak to a child must also block init_in_place without
        // dropping any sibling children.
        let weak_sibling = Arc::downgrade(&live_sibling);
        drop(live_sibling);
        assert!(!Tracker::init_in_place(&mut slot, 11, -1));
        assert_eq!(slot.bytes_consumed(), 96);
        assert!(slot.search_tracker_without_lock(20).is_some());
        assert!(slot.search_tracker_without_lock(21).is_some());
        drop(weak_sibling);

        // Once all external strong/weak handles are gone, init_in_place succeeds.
        let ptr = Arc::as_ptr(&slot);
        assert!(Tracker::init_in_place(&mut slot, 11, 128));
        assert_eq!(Arc::as_ptr(&slot), ptr);
        assert_eq!(slot.bytes_consumed(), 0);
        assert!(slot.get_children_for_test().is_empty());

        // 4. Active arbitrator registration blocks init_in_place until detached.
        struct NoopRecorder;
        impl crate::RecordMemState for NoopRecorder {
            fn load(&self) -> Result<Option<crate::RuntimeMemStateV1>, String> {
                Ok(None)
            }
            fn store(&self, _: &crate::RuntimeMemStateV1) -> Result<(), String> {
                Ok(())
            }
        }
        let arb = MemArbitrator::new(10 << 30, 4, 3, 0, Box::new(NoopRecorder));
        assert!(arb.auto_run(
            crate::MemArbitratorActions::default(),
            crate::DEF_AWAIT_FREE_POOL_ALLOC_ALIGN_SIZE,
            4,
            crate::DEF_TASK_TICK_DUR,
        ));
        arb.set_work_mode(crate::ArbitratorWorkMode::Standard);
        slot.session_id.store(42, SeqCst);
        assert!(slot.init_mem_arbitrator(
            Arc::clone(&arb),
            Arc::clone(&slot.killer),
            crate::ArbitrationPriority::Medium,
            false,
            0,
            "",
        ));
        assert!(!Tracker::init_in_place(&mut slot, 12, -1));
        assert!(slot.has_arbitration.load(SeqCst));
        assert!(slot.detach_mem_arbitrator(false));
        assert!(Tracker::init_in_place(&mut slot, 12, -1));
        assert_eq!(Arc::as_ptr(&slot), ptr);
        arb.set_work_mode(crate::ArbitratorWorkMode::Disable);
        assert!(arb.stop());
    }

    #[test]
    fn lazy_default_log_action_preserves_fallback_and_unbind_semantics() {
        let tracker = Tracker::new(1, 10);
        // Unbinding an unrelated action from an unmaterialized default slot is a no-op.
        let other: ArcAction = Arc::new(LogOnExceed::default());
        tracker.unbind_action_from_hard_limit(&other);
        assert!(tracker.get_fallback_for_test(false).is_some());

        // Fallback merges above the default LogOnExceed.
        let tracker2 = Tracker::new(2, 10);
        let custom = Arc::new(LogOnExceed::default());
        custom.set_log_hook(Box::new(|_| {}));
        tracker2.fallback_old_and_set_new_action(Arc::clone(&custom) as ArcAction);
        let head = tracker2.get_fallback_for_test(false).unwrap();
        assert!(Arc::ptr_eq(&head, &(custom.clone() as ArcAction)));
        assert!(head.get_fallback().is_some());

        // Explicit replace followed by unbind never resurrects DefaultLog.
        let tracker3 = Tracker::new(3, 10);
        tracker3.set_action_on_exceed(None);
        assert!(tracker3.get_fallback_for_test(false).is_none());
        tracker3.unbind_actions();
        assert!(tracker3.get_fallback_for_test(false).is_none());
    }

    /// Regression test: two goroutines sharing a worker thread both exceed the
    /// tracker soft limit while the first suspends inside its OOM action (e.g.
    /// parallel HashAgg `wait_for_the_end_of_spill` on a `tidb_goruntime::sync::Condvar`).
    /// `ActionSlot`'s mutex must suspend the second goroutine rather than
    /// OS-blocking the worker thread, otherwise the first goroutine can never
    /// resume after `notify_all()` to release the lock.
    #[test]
    fn same_worker_goroutines_do_not_deadlock_on_suspending_action() {
        struct SuspendingSpillAction {
            base: BaseOomAction,
            in_spilling: tidb_goruntime::sync::Mutex<bool>,
            done_cv: tidb_goruntime::sync::Condvar,
            entered: mpsc::Sender<()>,
        }

        impl ActionOnExceed for SuspendingSpillAction {
            fn action(&self, _tracker: &Arc<Tracker>) {
                let mut spilling = self.in_spilling.lock().unwrap();
                if *spilling {
                    let _ = self.entered.send(());
                    while *spilling {
                        spilling = self.done_cv.wait(spilling).unwrap();
                    }
                }
            }
            fn set_fallback(&self, action: Option<ArcAction>) {
                self.base.set_fallback(action);
            }
            fn get_fallback(&self) -> Option<ArcAction> {
                self.base.get_fallback()
            }
            fn get_priority(&self) -> i64 {
                DEF_SPILL_PRIORITY
            }
            fn set_finished(&self) {
                self.base.set_finished();
            }
            fn is_finished(&self) -> bool {
                self.base.is_finished()
            }
        }

        let tracker = Tracker::new(1, 10);
        let (entered_tx, entered_rx) = mpsc::unbounded();
        let action = Arc::new(SuspendingSpillAction {
            base: BaseOomAction::default(),
            in_spilling: tidb_goruntime::sync::Mutex::new(true),
            done_cv: tidb_goruntime::sync::Condvar::new(),
            entered: entered_tx,
        });
        tracker.fallback_old_and_set_new_action_for_soft_limit(Arc::clone(&action) as ArcAction);

        let (done_tx, done_rx) = mpsc::unbounded();
        let t1 = Arc::clone(&tracker);
        let d1 = done_tx.clone();
        let _parent = tidb_goruntime::proc::spawn(1024 * 1024, move || {
            let t2 = Arc::clone(&t1);
            let d2 = done_tx;
            // `proc::go` places the child goroutine on the same worker, matching
            // `cop_iterator::spawn_cop_worker`.
            let _sibling = tidb_goruntime::proc::go(1024 * 1024, move || {
                t2.consume(9).unwrap();
                let _ = d2.send(2usize);
            })
            .expect("spawn sibling goroutine");
            t1.consume(9).unwrap();
            let _ = d1.send(1usize);
        })
        .expect("spawn parent goroutine");

        // Wait until one goroutine enters the action and suspends on `done_cv`.
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("first goroutine must enter suspending action");
        // Give the sibling goroutine on the same worker time to hit `ActionSlot::try_action`.
        std::thread::sleep(Duration::from_millis(100));

        // Finish spilling and wake the suspended goroutine.
        {
            let mut spilling = action.in_spilling.lock().unwrap();
            *spilling = false;
            action.done_cv.notify_all();
        }

        let first = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("first goroutine deadlocked waiting on ActionSlot");
        let second = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("second goroutine deadlocked waiting on ActionSlot");
        assert_ne!(first, second);
    }
}
