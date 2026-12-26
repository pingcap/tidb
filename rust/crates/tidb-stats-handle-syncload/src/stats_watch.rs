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

//! The statistics supply line into a node: a shared, atomically swapped table
//! of canonical [`tidb_stats::Table`] values,
//! plumbing only -- no estimation logic lives here.
//!
//! # Shape
//!
//! [`StatsCacheImpl`] is the table authority, matching Go's statistics handle.
//! The accompanying `Arc<StatsSnapshot>` is only a statement-facing index of
//! the exact `Arc<Table>` objects already published by that cache; refresh and
//! sync-load never mutate a second table representation. Replacing the index
//! whole lets an in-flight statement retain the table pointers it already
//! obtained while later statements observe the cache update.
//!
//! # Absent stats is a first-class state
//!
//! A table can be in exactly one of three states here:
//!
//! * Not a key in the map at all: this node has not attempted to load that
//!   table's statistics yet.
//! * [`TableStatsState::Pseudo`]: the cluster was asked and had no
//!   `mysql.stats_meta` row for the table -- never analyzed. This is Go's
//!   `HistogramFromStorageWithPriority`/`StatsMetaCountAndModifyCount`
//!   returning nothing, which is exactly what makes Go's estimator fall back
//!   to `statistics.PseudoTable` (`pkg/statistics/handle/storage/read.go`,
//!   `pkg/statistics/pseudo.go`). This crate must preserve that distinction
//!   rather than inventing a zero-row histogram, so the estimator (a parallel
//!   unit) can make the same fallback decision Go makes.
//! * [`TableStatsState::Loaded`]: real statistics, current as of
//!   `tidb_stats::Table::version`.
//!
//! # Refresh cadence
//!
//! Go's stats handle re-reads `mysql.stats_meta` on a plain ticker at
//! `statsLease` (`pkg/domain/domain.go`'s `UpdateStatsWorker`, wired from
//! `NewDomain`'s `statsLease` parameter, commonly `3s`) -- there is no etcd
//! key for a stats change the way `/tidb/ddl/global_schema_version` notifies
//! schema changes and `/tidb/privilege` notifies grants (checked: neither
//! `pkg/statistics/handle` nor `pkg/domain/domain.go`'s stats worker touch an
//! `etcdCli.Watch`; `ANALYZE` becomes visible to a follower only when its own
//! next tick re-reads `stats_meta.version`). [`StatsReloader`] is therefore
//! tick-only, matching Go's real mechanism rather than inventing a watch Go
//! does not have.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_goruntime::proc::JoinHandle;
use std::time::{Duration, Instant};

use tidb_stats_handle_storage::cluster_stats_load::ClusterStatsItem;
use tidb_stats::{Column, CopyIntent, Index, Table};
use tidb_stats_handle_cache::{
    CacheUpdate, StatsCacheImpl, StatsRefreshSource, UpdateError, UpdateOptions,
};

/// One table's statistics state, as this node currently knows it.
///
/// See the module doc for why a missing map entry, [`Self::Pseudo`], and
/// [`Self::Loaded`] are three different things.
#[derive(Clone, Debug)]
pub enum TableStatsState {
    /// The cluster has no `mysql.stats_meta` row for this table: never
    /// analyzed. Not the same as a table with zero rows analyzed -- that
    /// table would have a `stats_meta` row and simply no histograms.
    Pseudo,
    /// Loaded statistics, current as of `Table::version`.
    Loaded(Arc<Table>),
}

impl TableStatsState {
    /// `mysql.stats_meta.version`, when this table's stats were loaded rather
    /// than pseudo.
    #[must_use]
    pub fn version(&self) -> Option<u64> {
        match self {
            Self::Pseudo => None,
            Self::Loaded(stats) => Some(stats.version),
        }
    }

    /// The loaded statistics, when this table is not pseudo.
    #[must_use]
    pub fn loaded(&self) -> Option<&Arc<Table>> {
        match self {
            Self::Pseudo => None,
            Self::Loaded(stats) => Some(stats),
        }
    }
}

/// The statistics every table this node has attempted to load has, as of one
/// snapshot. Keyed by physical table ID.
pub type StatsSnapshot = BTreeMap<i64, TableStatsState>;

/// How many of a snapshot's known tables are loaded vs pseudo -- the receipt
/// a node's ready/reload event reports so a consumer can assert the supply
/// line actually delivered something.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatsReceipt {
    /// Tables with real, loaded statistics.
    pub loaded: usize,
    /// Tables the cluster reports as never analyzed.
    pub pseudo: usize,
}

impl StatsReceipt {
    /// The number of tables this snapshot has attempted at all.
    #[must_use]
    pub fn total(&self) -> usize {
        self.loaded + self.pseudo
    }
}

/// Counts a snapshot's [`TableStatsState`]s into a [`StatsReceipt`].
#[must_use]
pub fn receipt_of(snapshot: &StatsSnapshot) -> StatsReceipt {
    let mut receipt = StatsReceipt::default();
    for state in snapshot.values() {
        match state {
            TableStatsState::Loaded(_) => receipt.loaded += 1,
            TableStatsState::Pseudo => receipt.pseudo += 1,
        }
    }
    receipt
}

/// Go's statistics cache plus a statement-facing index of its table objects.
pub struct SharedStats {
    cache: StatsCacheImpl,
    published: Published,
}

/// The snapshot statements read: loaded without a lock or a reference
/// count shared by every core (every statement's plan-cache check reads it),
/// replaced by one writer at a time.
struct Published {
    current: arc_swap::ArcSwap<StatsSnapshot>,
    writer: Mutex<()>,
}

/// A writer's view of the snapshot in force: assigning a new one publishes
/// it when the writer lets go.
struct PublishedWrite<'a> {
    _writer: tidb_goruntime::sync::MutexGuard<'a, ()>,
    snapshot: Arc<StatsSnapshot>,
    cell: &'a arc_swap::ArcSwap<StatsSnapshot>,
}

impl Published {
    fn new(snapshot: Arc<StatsSnapshot>) -> Self {
        Self { current: arc_swap::ArcSwap::new(snapshot), writer: Mutex::new(()) }
    }

    /// The writer's lock, as `RwLock::write` returned it (a poisoned lock
    /// still yields the writer).
    fn write(&self) -> std::sync::LockResult<PublishedWrite<'_>> {
        let (writer, poisoned) = match self.writer.lock() {
            Ok(writer) => (writer, false),
            Err(poisoned) => (poisoned.into_inner(), true),
        };
        let write = PublishedWrite { _writer: writer, snapshot: self.current.load_full(), cell: &self.current };
        if poisoned {
            Err(std::sync::PoisonError::new(write))
        } else {
            Ok(write)
        }
    }
}

impl std::ops::Deref for PublishedWrite<'_> {
    type Target = Arc<StatsSnapshot>;

    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

impl std::ops::DerefMut for PublishedWrite<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.snapshot
    }
}

impl Drop for PublishedWrite<'_> {
    fn drop(&mut self) {
        // Under the writer's lock: the next writer starts from this one.
        if !Arc::ptr_eq(&self.cell.load(), &self.snapshot) {
            self.cell.store(Arc::clone(&self.snapshot));
        }
    }
}

impl std::fmt::Debug for SharedStats {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedStats")
            .field("cache_len", &self.cache.len())
            .field("receipt", &self.receipt())
            .finish_non_exhaustive()
    }
}

impl SharedStats {
    /// Publishes an initial snapshot, normally the node's startup load.
    pub fn new(snapshot: StatsSnapshot) -> Result<Self, String> {
        let cache = StatsCacheImpl::new()?;
        cache.update_stats_cache(CacheUpdate {
            updated: snapshot
                .values()
                .filter_map(TableStatsState::loaded)
                .cloned()
                .collect(),
            deleted: Vec::new(),
            options: UpdateOptions::default(),
        });
        let result = Self {
            cache,
            published: Published::new(Arc::new(snapshot)),
        };
        result.publish_cache_objects();
        Ok(result)
    }

    /// The statistics in force now. A poisoned lock still yields the value: a
    /// panicking publisher cannot leave the node unable to plan queries.
    #[must_use]
    pub fn load(&self) -> Arc<StatsSnapshot> {
        self.published.current.load_full()
    }

    /// `f` over the loaded table `physical_id` of the snapshot in force,
    /// borrowed: no reference to the snapshot or the table is taken.
    pub fn with_loaded_table<R>(&self, physical_id: i64, f: impl FnOnce(&Arc<Table>) -> R) -> Option<R> {
        self.published.current.load().get(&physical_id).and_then(TableStatsState::loaded).map(f)
    }

    /// Go `StatsCache.WaitForAsyncUpdates`: the cache's buffered admissions
    /// are applied, so a later `Get` sees them and a later put of a table
    /// still queued is an update rather than a second admission (which the
    /// LFU rejects, keeping the first object).
    pub fn wait_for_async_updates(&self) {
        self.cache.wait_for_async_updates();
    }

    /// Go `StatsCache.Get`: the canonical cache object, which may be the
    /// `PseudoTable` a cache miss cached (see
    /// [`Self::get_physical_table_stats`]).
    #[must_use]
    pub fn get(&self, table_id: i64) -> Option<Arc<Table>> {
        self.cache.get(table_id)
    }

    /// Go `Handle.getStatsByPhysicalID` with a `TableInfo`: the published
    /// table, or on a cache miss Go's `PseudoTable`, which Go also caches
    /// (`UpdateStatsCache`) unless `cacheable` is false (a temporary table or
    /// a system schema's) or the table is partitioned and the cache already
    /// holds 64 tables.
    ///
    /// The cached `PseudoTable` stays out of the statement-facing index,
    /// where a table without loaded statistics already reads as Go's
    /// `PseudoTable`; `None` is that answer. What the cached object changes
    /// is the next `StatsCacheImpl.Update`: as Go's `TableStatsFromStorage`
    /// copies it, the columns and indexes it holds stay in the table, and
    /// an ANALYZE then turns them into evicted metadata items. Without it,
    /// a stats pass that read the table before any histogram row existed
    /// cached a table holding none, and every later pass kept them out.
    pub fn get_physical_table_stats(
        &self,
        physical_id: i64,
        partitioned: bool,
        cacheable: bool,
        pseudo_table: impl FnOnce() -> Table,
    ) -> Option<Arc<Table>> {
        if let Some(table) = self
            .load()
            .get(&physical_id)
            .and_then(TableStatsState::loaded)
        {
            return Some(Arc::clone(table));
        }
        if self.cache.contains_table(physical_id)
            || (partitioned && self.cache.len() >= 64)
            || !cacheable
        {
            return None;
        }
        let mut table = pseudo_table();
        table.hist_coll.physical_id = physical_id;
        self.cache.update_stats_cache(CacheUpdate {
            updated: vec![Arc::new(table)],
            deleted: Vec::new(),
            options: UpdateOptions::default(),
        });
        None
    }

    /// The `PseudoTable` [`Self::get_physical_table_stats`] cached for
    /// `physical_id`, while it is still pseudo: the object Go's
    /// `getStatsByPhysicalID` returns on every later statement.
    #[must_use]
    pub fn cached_pseudo_table(&self, physical_id: i64) -> Option<Arc<Table>> {
        self.cache.get(physical_id).filter(|table| table.hist_coll.pseudo)
    }

    /// Go `StatsHandle.GetNextCheckVersionWithOffset` over the canonical
    /// cache owned by this shared statistics image.
    #[must_use]
    pub fn get_next_check_version_with_offset(&self, lease: Duration) -> u64 {
        self.cache.get_next_check_version_with_offset(lease)
    }

    /// Replaces the published snapshot atomically.
    pub fn store(&self, snapshot: StatsSnapshot) {
        self.store_with_version_policy(snapshot, false);
    }

    /// Go ANALYZE's targeted cache publication: replace table objects without
    /// advancing the cache lifecycle version in quota mode.
    pub fn store_after_analyze(&self, snapshot: StatsSnapshot) {
        self.store_with_version_policy(snapshot, true);
    }

    /// Runs pinned Go `StatsCacheImpl.Update` and republishes its canonical
    /// table objects into the statement-facing index.
    ///
    /// Loaded entries outside `tracked_ids` are retained because Go's cache
    /// update is incremental (and explicit temporary-table ANALYZE may own
    /// such an entry); obsolete pseudo attempts are removed. The DDL
    /// subscriber remains responsible for deleting dropped loaded tables.
    pub fn update_from_source<S>(
        &self,
        source: &S,
        physical_ids: Vec<i64>,
        tracked_ids: &[i64],
        is_cancelled: impl Fn() -> bool,
    ) -> Result<bool, UpdateError<S::Error>>
    where
        S: StatsRefreshSource,
    {
        self.cache
            .update_from_source(source, physical_ids, is_cancelled)?;

        let tracked = tracked_ids.iter().copied().collect::<BTreeSet<_>>();
        let mut guard = self
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut next = guard.as_ref().clone();
        next.retain(|table_id, state| tracked.contains(table_id) || state.loaded().is_some());
        for table_id in tracked_ids {
            next.insert(*table_id, published_state(self.cache.peek(*table_id)));
        }
        let changed = snapshots_differ_by_object(guard.as_ref(), &next);
        if changed {
            *guard = Arc::new(next);
        }
        Ok(changed)
    }

    fn store_with_version_policy(&self, snapshot: StatsSnapshot, skip_move_forward: bool) {
        let mut guard = match self.published.write() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let deleted = guard
            .iter()
            .filter_map(|(table_id, state)| {
                matches!(state, TableStatsState::Loaded(_))
                    .then_some(*table_id)
                    .filter(|table_id| {
                        !matches!(snapshot.get(table_id), Some(TableStatsState::Loaded(_)))
                    })
            })
            .collect();
        let updated = snapshot
            .iter()
            .filter_map(|(table_id, state)| {
                let next = state.loaded()?;
                let unchanged = guard
                    .get(table_id)
                    .and_then(TableStatsState::loaded)
                    .is_some_and(|current| Arc::ptr_eq(current, next));
                (!unchanged).then(|| Arc::clone(next))
            })
            .collect();
        self.cache.update_stats_cache(CacheUpdate {
            updated,
            deleted,
            options: UpdateOptions { skip_move_forward },
        });
        *guard = Arc::new(self.snapshot_with_cache_objects(snapshot));
    }

    /// Publishes one table's freshly analyzed statistics (an explicit
    /// temporary-table ANALYZE) into the cache and the statement index, under
    /// the publish lock.
    ///
    /// Building the next snapshot from an earlier `load()` and storing it
    /// back would treat every table another publisher added in between as
    /// deleted, leaving it pseudo until its meta version moved again.
    pub fn publish_analyzed_table(&self, table_id: i64, table: Arc<Table>) {
        let mut guard = match self.published.write() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        self.cache.update_stats_cache(CacheUpdate {
            updated: vec![Arc::clone(&table)],
            deleted: Vec::new(),
            options: UpdateOptions {
                skip_move_forward: true,
            },
        });
        let mut next = guard.as_ref().clone();
        next.insert(table_id, TableStatsState::Loaded(table));
        *guard = Arc::new(self.snapshot_with_cache_objects(next));
    }

    /// Go sync-load's `updateCachedItem`: copy the cached table, replace only
    /// the requested column/index, and atomically publish a new cache image.
    /// Applies Go sync-load's cache update with the current schema metadata.
    /// A fully loaded item is never downgraded, and a metadata-only request
    /// does not replace an item already present.
    /// Go `statsSyncLoad.handleOneItemTask` for a column storage never
    /// analyzed: publish Go's `statistics.EmptyColumn` so planning estimates
    /// the column as pseudo instead of asking to load it again.
    pub fn publish_empty_column(
        &self,
        table_id: i64,
        column_id: i64,
        table_info: &tidb_model::table_info::TableInfo,
    ) -> bool {
        let empty = ClusterStatsItem {
            id: column_id,
            is_index: false,
            stats_ver: 0,
            flag: 0,
            load_status: tidb_stats::StatsLoadedStatus::default(),
            histogram: tidb_stats::Histogram {
                id: column_id,
                ..tidb_stats::Histogram::default()
            },
            topn: None,
            cms: None,
            fm_sketch: None,
        };
        self.update_item(table_id, empty, table_info)
    }

    /// Installs one loaded item's statistics into table `table_id`'s entry.
    pub fn update_item(
        &self,
        table_id: i64,
        item: ClusterStatsItem,
        table_info: &tidb_model::table_info::TableInfo,
    ) -> bool {
        let mut guard = match self.published.write() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let Some(current) = self.cache.get(table_id) else {
            return false;
        };
        let full_loaded = item.load_status.is_full_load();
        let mut table = current.copy_as(if item.is_index {
            CopyIntent::IndexMapWritable
        } else {
            CopyIntent::ColumnMapWritable
        });
        if item.is_index {
            let replacement = if let Some(existing) = current.hist_coll.get_index(item.id) {
                // Go returns true for an already-satisfied index request even
                // though it does not publish another table.
                if existing.is_full_load() || !full_loaded {
                    return true;
                }
                Index {
                    cmsketch: item.cms.clone(),
                    top_n: item.topn.clone(),
                    fm_sketch: None,
                    info: existing.info.clone(),
                    histogram: item.histogram.clone(),
                    stats_loaded_status: item.load_status,
                    stats_version: item.stats_ver,
                    physical_id: existing.physical_id,
                }
            } else {
                let Some(replacement) = item.to_index(table_id, table_info) else {
                    return false;
                };
                replacement
            };
            table.hist_coll.set_index(item.id, replacement);
            if item.stats_ver > 0 {
                if let Some(existence) = &table.existence_map {
                    existence
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert_index(item.id, true);
                }
                table.hist_coll.stats_version = i32::try_from(item.stats_ver).unwrap_or(i32::MAX);
            }
        } else {
            let available =
                item.stats_ver != 0 || item.histogram.ndv > 0 || item.histogram.null_count > 0;
            let replacement = if let Some(existing) = current.hist_coll.get_column(item.id) {
                if existing.is_full_load() || !full_loaded {
                    return false;
                }
                Column {
                    cmsketch: item.cms.clone(),
                    top_n: item.topn.clone(),
                    fm_sketch: None,
                    info: existing.info.clone(),
                    histogram: item.histogram.clone(),
                    stats_loaded_status: item.load_status,
                    physical_id: existing.physical_id,
                    stats_version: item.stats_ver,
                    is_handle: existing.is_handle,
                }
            } else {
                let Some(replacement) = item.to_column(table_id, table_info) else {
                    return false;
                };
                replacement
            };
            table.hist_coll.set_column(item.id, replacement);
            if let Some(existence) = &table.existence_map {
                existence
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert_column(item.id, available);
            }
            if item.stats_ver > 0 {
                table.hist_coll.stats_version = i32::try_from(item.stats_ver).unwrap_or(i32::MAX);
            }
        }
        let table = Arc::new(table);
        self.cache.update_stats_cache(CacheUpdate {
            updated: vec![Arc::clone(&table)],
            deleted: Vec::new(),
            options: UpdateOptions::default(),
        });
        let mut snapshot = guard.as_ref().clone();
        snapshot.insert(table_id, published_state(Some(table)));
        *guard = Arc::new(snapshot);
        true
    }

    fn snapshot_with_cache_objects(&self, mut snapshot: StatsSnapshot) -> StatsSnapshot {
        for (table_id, state) in &mut snapshot {
            if matches!(state, TableStatsState::Loaded(_)) {
                let table = self
                    .cache
                    .peek(*table_id)
                    .expect("a published loaded table must remain in the statistics cache");
                *state = published_state(Some(table));
            }
        }
        snapshot
    }

    fn publish_cache_objects(&self) {
        let mut guard = self
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let snapshot = guard.as_ref().clone();
        *guard = Arc::new(self.snapshot_with_cache_objects(snapshot));
    }

    /// The receipt for the snapshot in force now.
    #[must_use]
    pub fn receipt(&self) -> StatsReceipt {
        receipt_of(&self.load())
    }

    /// Go Domain's periodic health observation over the shared statistics cache.
    pub fn update_stats_healthy_metrics(&self) {
        self.cache.update_stats_healthy_metrics();
    }

    /// Go Domain's memory tick asks the cache owner to enforce its current cost.
    pub fn trigger_evict(&self) {
        self.cache.trigger_evict();
        self.republish_from_cache();
    }

    /// Go `Cache().SetStatsCacheCapacity`: the cache evicts down to the new
    /// quota (0 means 20% of the total memory).
    pub fn set_stats_cache_capacity(&self, capacity: i64) {
        self.cache.set_stats_cache_capacity(capacity);
        self.republish_from_cache();
    }

    /// Re-reads every published table from the cache. Go's statements `Get`
    /// their tables from the cache, so an LFU eviction -- which replaces an
    /// entry with a copy whose column and index statistics were dropped --
    /// is what the next statement plans with, and the memory is released.
    /// Eviction runs in the cache's callbacks, so a pass publishes what the
    /// cache holds by then; a table the cache no longer holds reads as
    /// pseudo, as Go's `Get` returning nil does.
    fn republish_from_cache(&self) {
        let mut guard = self
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut next = guard.as_ref().clone();
        for (table_id, state) in &mut next {
            if matches!(state, TableStatsState::Loaded(_)) {
                *state = published_state(self.cache.peek(*table_id));
            }
        }
        if snapshots_differ_by_object(guard.as_ref(), &next) {
            *guard = Arc::new(next);
        }
    }
}

/// The statement-facing state of a canonical cache object. Go's cached
/// `PseudoTable` (see [`SharedStats::get_physical_table_stats`]) indexes as
/// [`TableStatsState::Pseudo`], the state statements already read as that
/// table, as does a table the cache does not hold.
fn published_state(table: Option<Arc<Table>>) -> TableStatsState {
    match table {
        Some(table) if !table.hist_coll.pseudo => TableStatsState::Loaded(table),
        _ => TableStatsState::Pseudo,
    }
}

/// Why a stats reload thread could not be started or stopped.
#[derive(Debug)]
pub enum StatsReloadError {
    /// A zero tick would spin the reload thread against PD without pause.
    ZeroInterval,
    /// The reload thread could not be created.
    Spawn(std::io::Error),
    /// The reload thread panicked.
    WorkerPanicked,
}

impl std::fmt::Display for StatsReloadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ZeroInterval => formatter.write_str("stats reload interval must be nonzero"),
            Self::Spawn(error) => write!(formatter, "failed to spawn stats reloader: {error}"),
            Self::WorkerPanicked => formatter.write_str("stats reloader panicked"),
        }
    }
}

impl std::error::Error for StatsReloadError {}

#[derive(Debug, Default)]
struct StatsReloadCounters {
    passes: AtomicU64,
    reloads: AtomicU64,
    failures: AtomicU64,
}

/// What the reload thread has done so far, for tests and for operators.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatsReloadStats {
    /// Passes that ran to a decision, successful or not.
    pub passes: u64,
    /// Passes that found at least one table's `version` had moved and
    /// published the re-read snapshot.
    pub reloads: u64,
    /// Passes whose read failed; the previously published snapshot stays in
    /// force.
    pub failures: u64,
}

#[derive(Debug, Default)]
struct StatsReloadSignal {
    shutdown: bool,
}

/// The result of one statistics reload read/update pass.
pub enum StatsReloadReadResult {
    /// The source proved that no cache object moved.
    Unchanged,
    /// Startup produced a complete initial snapshot for publication.
    Publish(StatsSnapshot),
    /// Pinned `StatsCacheImpl.Update` already updated the shared canonical
    /// cache and statement-facing index incrementally.
    Updated,
}

/// One reload pass's source step.
///
/// Kept as an injectable closure, the same way
/// [`tidb_infoschema_issyncer::catalog_watch::ReloadPass`] and `PrivilegeReloadRead` are, so the
/// thread's condvar/shutdown machinery can be tested without PD or TiKV.
pub type StatsReloadRead =
    Box<dyn FnMut() -> Result<StatsReloadReadResult, String> + Send + 'static>;

/// Re-reads a node's tracked tables' statistics on a plain tick.
///
/// See the module doc for why this has no watch/nudge half the way
/// [`tidb_infoschema_issyncer::catalog_watch::Syncer`] does: Go's own stats refresh is
/// tick-only.
#[derive(Debug)]
pub struct StatsReloader {
    signal: Arc<(Mutex<StatsReloadSignal>, Condvar)>,
    stats: Arc<StatsReloadCounters>,
    worker: Option<JoinHandle<()>>,
}

impl StatsReloader {
    /// A lifecycle guard with no worker, used when Go's stats lease is
    /// negative and `UpdateTableStatsLoop` deliberately skips
    /// `loadStatsWorker`.
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            signal: Arc::new((Mutex::new(StatsReloadSignal::default()), Condvar::new())),
            stats: Arc::new(StatsReloadCounters::default()),
            worker: None,
        }
    }

    /// Starts the reload thread ticking every `interval`, publishing into
    /// `shared` whenever a pass's read reports a snapshot that differs from
    /// the one currently published.
    pub fn spawn(
        shared: Arc<SharedStats>,
        interval: Duration,
        read: StatsReloadRead,
    ) -> Result<Self, StatsReloadError> {
        Self::spawn_impl(shared, interval, read, false, None)
    }

    /// Starts the reload thread with one immediate pass before its first
    /// tick, matching Go's `loadStatsWorker` call to `initStats`.
    pub fn spawn_with_initial_pass(
        shared: Arc<SharedStats>,
        interval: Duration,
        read: StatsReloadRead,
    ) -> Result<Self, StatsReloadError> {
        Self::spawn_impl(shared, interval, read, true, None)
    }

    /// Releases the shared InitStatsDone boundary only after the initial read
    /// and cache publication, including a skipped or failed initial pass.
    pub fn spawn_with_initial_pass_notify(
        shared: Arc<SharedStats>,
        interval: Duration,
        read: StatsReloadRead,
        initialized: Option<AsyncStatsLoaderInit>,
    ) -> Result<Self, StatsReloadError> {
        Self::spawn_impl(shared, interval, read, true, initialized)
    }

    fn spawn_impl(
        shared: Arc<SharedStats>,
        interval: Duration,
        mut read: StatsReloadRead,
        initial_pass: bool,
        initialized: Option<AsyncStatsLoaderInit>,
    ) -> Result<Self, StatsReloadError> {
        if interval.is_zero() {
            return Err(StatsReloadError::ZeroInterval);
        }
        let signal = Arc::new((Mutex::new(StatsReloadSignal::default()), Condvar::new()));
        let stats = Arc::new(StatsReloadCounters::default());
        let worker_signal = Arc::clone(&signal);
        let worker_stats = Arc::clone(&stats);
        let worker = tidb_goruntime::go::Builder::new()
            .name("stats-reloader".to_owned())
            .spawn(tidb_util::misc::recovered("domain", "loadStatsWorker", move || {
                let (lock, condvar) = &*worker_signal;
                if initial_pass {
                    // Go `initStats` recovers a panic and closes InitStatsDone
                    // either way: the server must not wait for it forever.
                    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        run_one_stats_reload_pass(&shared, read.as_mut(), &worker_stats);
                    })) {
                        tidb_logutil::bg_logger().error(
                            "panic when initiating stats",
                            &[tidb_logutil::panic_field("r", &*panic), tidb_logutil::zap_stack()],
                        );
                    }
                }
                if let Some(initialized) = initialized {
                    initialized.finish();
                }
                loop {
                    // Waiting on the condvar rather than sleeping is what
                    // makes shutdown prompt: a stop does not wait out the
                    // interval.
                    let mut state = match lock.lock() {
                        Ok(state) => state,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    if !state.shutdown {
                        state = match condvar.wait_timeout(state, interval) {
                            Ok((state, _)) => state,
                            Err(poisoned) => poisoned.into_inner().0,
                        };
                    }
                    let stopping = state.shutdown;
                    drop(state);
                    if stopping {
                        return;
                    }
                    run_one_stats_reload_pass(&shared, read.as_mut(), &worker_stats);
                }
            }))
            .map_err(StatsReloadError::Spawn)?;
        Ok(Self {
            signal,
            stats,
            worker: Some(worker),
        })
    }

    /// What the thread has done so far.
    #[must_use]
    pub fn stats(&self) -> StatsReloadStats {
        StatsReloadStats {
            passes: self.stats.passes.load(Ordering::Acquire),
            reloads: self.stats.reloads.load(Ordering::Acquire),
            failures: self.stats.failures.load(Ordering::Acquire),
        }
    }

    /// Stops the thread and waits for it, reporting a panicking worker.
    ///
    /// Idempotent: [`Drop`] calls it, so an explicit call is only needed when
    /// the caller wants to observe the failure.
    pub fn shutdown(&mut self) -> Result<(), StatsReloadError> {
        let (lock, condvar) = &*self.signal;
        {
            let mut state = match lock.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.shutdown = true;
        }
        condvar.notify_all();
        match self.worker.take() {
            Some(worker) => worker.join().map_err(|_| StatsReloadError::WorkerPanicked),
            None => Ok(()),
        }
    }
}

impl Drop for StatsReloader {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

/// Lifecycle guard for Go Domain's independent asynchronous histogram loader.
#[derive(Debug)]
pub struct AsyncStatsLoader {
    signal: Arc<(Mutex<AsyncStatsLoadSignal>, Condvar)>,
    worker: Option<JoinHandle<()>>,
}

#[derive(Debug, Default)]
struct AsyncStatsLoadSignal {
    shutdown: bool,
    initialized: bool,
}

/// The completion side of Go's `InitStatsDone` boundary.
#[derive(Clone, Debug)]
pub struct AsyncStatsLoaderInit {
    signal: Arc<(Mutex<AsyncStatsLoadSignal>, Condvar)>,
}

impl AsyncStatsLoaderInit {
    /// Whether Go InitStatsDone has been released after initial publication.
    pub fn is_complete(&self) -> bool {
        self.signal
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .initialized
    }
    /// Releases the asynchronous histogram worker after the initial statistics
    /// pass finishes, fails, or is skipped.
    pub fn finish(&self) {
        let (lock, condvar) = &*self.signal;
        {
            let mut state = match lock.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.initialized = true;
        }
        condvar.notify_all();
    }
}

impl AsyncStatsLoader {
    /// Shares the existing initialization gate with other Domain workers.
    pub fn initialization(&self) -> AsyncStatsLoaderInit {
        AsyncStatsLoaderInit {
            signal: Arc::clone(&self.signal),
        }
    }
    /// A disabled guard when Go does not start this worker (a non-positive
    /// statistics lease).
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            signal: Arc::new((Mutex::new(AsyncStatsLoadSignal::default()), Condvar::new())),
            worker: None,
        }
    }

    /// Starts Go `Domain.asyncLoadHistogram`'s independent lease ticker before
    /// waiting for `InitStatsDone`.
    ///
    /// `time.Ticker` retains one expired tick while Go waits for initialization,
    /// so the worker runs immediately after [`AsyncStatsLoaderInit::finish`] if
    /// an interval has already elapsed.
    pub fn spawn_waiting_for_init(
        interval: Duration,
        mut load: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<(Self, AsyncStatsLoaderInit), StatsReloadError> {
        if interval.is_zero() {
            return Err(StatsReloadError::ZeroInterval);
        }
        let signal = Arc::new((Mutex::new(AsyncStatsLoadSignal::default()), Condvar::new()));
        let worker_signal = Arc::clone(&signal);
        let worker = tidb_goruntime::go::Builder::new()
            .name("async-stats-loader".to_owned())
            .spawn(tidb_util::misc::recovered("domain", "asyncLoadStats", move || {
                let (lock, condvar) = &*worker_signal;
                let mut next_tick = Instant::now() + interval;
                let mut tick_pending = false;
                loop {
                    let mut state = match lock.lock() {
                        Ok(state) => state,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    while !state.shutdown {
                        let now = Instant::now();
                        if now >= next_tick {
                            tick_pending = true;
                            while next_tick <= now {
                                next_tick += interval;
                            }
                        }
                        if state.initialized && tick_pending {
                            break;
                        }
                        state = if tick_pending {
                            match condvar.wait(state) {
                                Ok(state) => state,
                                Err(poisoned) => poisoned.into_inner(),
                            }
                        } else {
                            let wait = next_tick.saturating_duration_since(Instant::now());
                            match condvar.wait_timeout(state, wait) {
                                Ok((state, _)) => state,
                                Err(poisoned) => poisoned.into_inner().0,
                            }
                        };
                    }
                    let stopping = state.shutdown;
                    drop(state);
                    if stopping {
                        return;
                    }
                    tick_pending = false;
                    load();
                }
            }))
            .map_err(StatsReloadError::Spawn)?;
        let init = AsyncStatsLoaderInit {
            signal: Arc::clone(&signal),
        };
        Ok((
            Self {
                signal,
                worker: Some(worker),
            },
            init,
        ))
    }

    /// Stops and joins the asynchronous loader.
    pub fn shutdown(&mut self) -> Result<(), StatsReloadError> {
        let (lock, condvar) = &*self.signal;
        {
            let mut state = match lock.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.shutdown = true;
        }
        condvar.notify_all();
        match self.worker.take() {
            Some(worker) => worker.join().map_err(|_| StatsReloadError::WorkerPanicked),
            None => Ok(()),
        }
    }
}

impl Drop for AsyncStatsLoader {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

/// Whether two snapshots' loaded versions differ, table by table.
///
/// A table whose presence/absence or `Pseudo`/`Loaded` state itself changed
/// counts as a difference too -- a table analyzed for the first time since
/// the last pass must publish just as much as a table whose version moved.
fn snapshots_differ(current: &StatsSnapshot, next: &StatsSnapshot) -> bool {
    if current.len() != next.len() {
        return true;
    }
    current
        .iter()
        .any(|(table_id, state)| match next.get(table_id) {
            Some(next_state) => state.version() != next_state.version(),
            // A table dropped from the tracked set between passes.
            None => true,
        })
}

fn snapshots_differ_by_object(current: &StatsSnapshot, next: &StatsSnapshot) -> bool {
    if current.len() != next.len() {
        return true;
    }
    current.iter().any(|(table_id, state)| {
        let Some(next_state) = next.get(table_id) else {
            return true;
        };
        match (state, next_state) {
            (TableStatsState::Pseudo, TableStatsState::Pseudo) => false,
            (TableStatsState::Loaded(left), TableStatsState::Loaded(right)) => {
                !Arc::ptr_eq(left, right)
            }
            _ => true,
        }
    })
}

/// Runs one Go-shaped load-worker pass. Startup may publish its initial
/// snapshot; later passes have already applied `StatsCacheImpl.Update` and
/// report only whether a canonical table object moved.
fn run_one_stats_reload_pass(
    shared: &SharedStats,
    read: &mut dyn FnMut() -> Result<StatsReloadReadResult, String>,
    stats: &StatsReloadCounters,
) {
    stats.passes.fetch_add(1, Ordering::AcqRel);
    match read() {
        // The ordered stats_meta read proved nothing moved, so the published
        // index stays unchanged.
        Ok(StatsReloadReadResult::Unchanged) => {}
        Ok(StatsReloadReadResult::Publish(next)) => {
            let current = shared.load();
            if snapshots_differ(&current, &next) {
                shared.store(next);
                stats.reloads.fetch_add(1, Ordering::AcqRel);
            }
        }
        Ok(StatsReloadReadResult::Updated) => {
            stats.reloads.fetch_add(1, Ordering::AcqRel);
        }
        // Go `loadStatsWorker`'s line for a failed `statsHandle.Update`; a
        // successful reload logs nothing.
        Err(message) => {
            stats.failures.fetch_add(1, Ordering::AcqRel);
            tidb_logutil::bg_logger().warn(
                "update stats info failed",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(message))],
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use tidb_goruntime::chan as mpsc;
    use tidb_goruntime::sync::RwLock;
    use std::time::Instant;

    use tidb_stats::histogram::Histogram;
    use tidb_stats::{ColAndIdxExistenceMap, HistColl, Table};
    use tidb_stats_handle_cache::StatsMetaRow;

    use super::*;

    /// Readers see the snapshot in force until a writer lets go of the one
    /// it assigned, then that one, as under the lock they replaced; a writer
    /// that assigns nothing publishes nothing.
    #[test]
    fn a_writer_publishes_its_snapshot_when_it_lets_go() {
        let published = Published::new(Arc::new(StatsSnapshot::new()));
        let first = published.current.load_full();
        {
            let mut writer = published.write().unwrap();
            let mut next = writer.as_ref().clone();
            next.insert(7, TableStatsState::Pseudo);
            *writer = Arc::new(next);
            assert!(Arc::ptr_eq(&published.current.load_full(), &first), "not before the writer lets go");
        }
        let second = published.current.load_full();
        assert!(second.contains_key(&7));
        drop(published.write().unwrap());
        assert!(Arc::ptr_eq(&published.current.load_full(), &second), "an untouched writer publishes nothing");
    }

    #[test]
    fn initialization_releases_consumers_after_publication_and_after_errors() {
        for fail in [false, true] {
            let shared = Arc::new(SharedStats::new(Default::default()).unwrap());
            let observed = Arc::clone(&shared);
            let (sampled, samples) = mpsc::unbounded();
            let (mut async_loader, init) = AsyncStatsLoader::spawn_waiting_for_init(
                Duration::from_millis(1),
                Box::new(move || {
                    let _ = sampled.send(observed.load().contains_key(&42));
                }),
            )
            .unwrap();
            let (entered, entry) = mpsc::unbounded();
            let (release, blocked) = mpsc::unbounded();
            let mut reloader = StatsReloader::spawn_with_initial_pass_notify(
                shared,
                Duration::from_secs(3600),
                Box::new(move || {
                    entered.send(()).unwrap();
                    blocked.recv().unwrap();
                    if fail {
                        Err("initial read failure".to_owned())
                    } else {
                        Ok(StatsReloadReadResult::Publish(
                            [loaded_at(42, 1)].into_iter().collect(),
                        ))
                    }
                }),
                Some(init.clone()),
            )
            .unwrap();
            entry.recv_timeout(Duration::from_secs(2)).unwrap();
            assert!(!init.is_complete());
            assert!(samples.recv_timeout(Duration::from_millis(20)).is_err());
            release.send(()).unwrap();
            assert_eq!(samples.recv_timeout(Duration::from_secs(2)).unwrap(), !fail);
            assert!(init.is_complete());
            reloader.shutdown().unwrap();
            async_loader.shutdown().unwrap();
        }
    }

    /// What the cache holds after an eviction (a copy with its column and
    /// index statistics dropped) is what statements read next, as Go's
    /// readers `Get` from the cache.
    #[test]
    fn an_eviction_reaches_the_published_statistics() {
        let shared = SharedStats::new(StatsSnapshot::from([loaded_at(1, 10)])).unwrap();
        let (_, replacement) = loaded_at(1, 10);
        let replacement = replacement.loaded().unwrap().clone();
        shared.cache.update_stats_cache(CacheUpdate {
            updated: vec![Arc::clone(&replacement)],
            deleted: Vec::new(),
            options: UpdateOptions {
                skip_move_forward: true,
            },
        });
        // The LFU admits writes asynchronously, and replacing a resident table
        // exits the old one, which (Go `onExit`) triggers an eviction pass.
        // Wait for both before asserting: the published statistics are the
        // table the cache holds once eviction settled, whichever copy it is.
        shared.cache.wait_for_async_updates();
        shared.trigger_evict();
        shared.cache.wait_for_async_updates();
        shared.trigger_evict();
        let published = shared.load();
        assert!(Arc::ptr_eq(
            published.get(&1).and_then(TableStatsState::loaded).unwrap(),
            &shared.get(1).expect("the cache holds table 1"),
        ));
    }

    /// Publishing reads every table from the cache, and does so all the time.
    /// Were that a use of the table, the cache would hold no table less used
    /// than its eviction trigger and reject the trigger: a smaller quota, or
    /// too many tables, would evict nothing.
    #[test]
    fn publishing_is_no_use_that_keeps_a_table_from_eviction() {
        const QUOTA: i64 = 1000;
        let shared = shared_stats((1..=8).map(|id| table_with_topn(id, 10)).collect());
        assert!(shared.cache.mem_consumed() > QUOTA);
        for _ in 0..200 {
            shared.republish_from_cache();
        }
        shared.cache.wait_for_async_updates();
        shared.set_stats_cache_capacity(QUOTA);
        shared.cache.wait_for_async_updates();
        shared.trigger_evict();
        assert!(shared.cache.mem_consumed() <= QUOTA, "{} bytes held", shared.cache.mem_consumed());
        let published = shared.load();
        let evicted = |state: &TableStatsState| {
            state.loaded().unwrap().hist_coll.get_column(1).unwrap().is_all_evicted()
        };
        assert!(published.values().any(evicted), "an eviction reaches the statements");
    }

    fn table_with_topn(table_id: i64, version: u64) -> (i64, TableStatsState) {
        let (_, state) = loaded_at(table_id, version);
        let table = state.loaded().unwrap().as_ref().clone();
        let mut top_n = tidb_stats::TopN::new(20);
        for value in 0..20_u8 {
            top_n.append(&[value; 32], 5);
        }
        table.hist_coll.set_column(
            1,
            Column {
                info: Some(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    id: 1,
                    ..tidb_model::ColumnInfo::default()
                })),
                histogram: Histogram { id: 1, ndv: 20, ..Histogram::default() },
                top_n: Some(top_n),
                stats_loaded_status: tidb_stats::StatsLoadedStatus::full_load(),
                stats_version: 2,
                physical_id: table_id,
                ..Column::default()
            },
        );
        (table_id, TableStatsState::Loaded(Arc::new(table)))
    }

    /// A table another publisher added after the analyzing statement read
    /// the snapshot stays loaded when the analyzed table is published.
    #[test]
    fn publishing_an_analyzed_table_keeps_tables_published_meanwhile() {
        let shared = SharedStats::new(StatsSnapshot::from([loaded_at(1, 10)])).unwrap();
        shared.store(StatsSnapshot::from([loaded_at(1, 10), loaded_at(2, 20)]));
        let (_, analyzed) = loaded_at(3, 30);
        shared.publish_analyzed_table(3, analyzed.loaded().unwrap().clone());
        let published = shared.load();
        for table_id in [1, 2, 3] {
            assert!(
                published
                    .get(&table_id)
                    .and_then(TableStatsState::loaded)
                    .is_some(),
                "table {table_id} lost"
            );
        }
    }

    fn loaded_at(table_id: i64, version: u64) -> (i64, TableStatsState) {
        (
            table_id,
            TableStatsState::Loaded(Arc::new(Table {
                existence_map: Some(Arc::new(RwLock::new(ColAndIdxExistenceMap::new(0, 0)))),
                hist_coll: HistColl::new(table_id, 0, 0, 0, 0),
                version,
                last_analyze_version: 0,
                last_stats_hist_version: 0,
                table_info_update_ts: 0,
                is_pk_handle: false,
            })),
        )
    }

    fn item(id: i64, status: tidb_stats::StatsLoadedStatus) -> ClusterStatsItem {
        ClusterStatsItem {
            id,
            is_index: false,
            stats_ver: 2,
            flag: 0,
            load_status: status,
            histogram: Histogram {
                id,
                ndv: 10,
                last_update_version: 42,
                ..Histogram::default()
            },
            topn: None,
            cms: None,
            fm_sketch: None,
        }
    }

    fn shared_stats(snapshot: StatsSnapshot) -> SharedStats {
        tidb_vardef::STATS_CACHE_MEM_QUOTA.store(1024 * 1024, std::sync::atomic::Ordering::SeqCst);
        let shared = SharedStats::new(snapshot).expect("statistics cache");
        // The LFU admits the initial tables asynchronously; a later Put of a
        // key whose admission is still queued is rejected (Go ristretto's
        // `itemNew` for a tracked key). Go's cache tests wait before reusing
        // a key (`WaitForAsyncUpdates`).
        shared.cache.wait_for_async_updates();
        shared
    }

    struct RefreshSource {
        rows: Vec<StatsMetaRow>,
        loaded: Arc<Table>,
        loads: Mutex<usize>,
    }

    impl StatsRefreshSource for RefreshSource {
        type Error = ();

        fn lease(&self) -> Duration {
            Duration::ZERO
        }

        fn stats_meta_rows(
            &self,
            _after_version: u64,
            _physical_ids: &[i64],
        ) -> Result<Vec<StatsMetaRow>, Self::Error> {
            Ok(self.rows.clone())
        }

        fn table_info_update_ts(&self, physical_id: i64) -> Option<u64> {
            (physical_id == 1).then_some(0)
        }

        fn table_stats_from_storage(
            &self,
            _physical_id: i64,
        ) -> Result<Option<Arc<Table>>, Self::Error> {
            *self.loads.lock().unwrap() += 1;
            Ok(Some(Arc::clone(&self.loaded)))
        }
    }

    fn table_info() -> tidb_model::table_info::TableInfo {
        tidb_model::table_info::TableInfo {
            id: 1,
            columns: tidb_model::GoSharedPointerSlice::from_handles(vec![Some(
                tidb_model::GoShared::new(tidb_model::column::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("a"),
                    field_type: tidb_datatype::FieldType::new(
                        tidb_datatype::FieldTypeCode::LongLong,
                    ),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::column::ColumnInfo::default()
                }),
            )]),
            indices: vec![tidb_model::index::IndexInfo {
                id: 2,
                name: tidb_ast::CiString::new("idx_a"),
                state: tidb_model::SchemaState::PUBLIC,
                columns: vec![tidb_model::index::IndexColumn {
                    name: tidb_ast::CiString::new("a"),
                    offset: 0,
                    ..tidb_model::index::IndexColumn::default()
                }]
                .into(),
                ..tidb_model::index::IndexInfo::default()
            }]
            .into(),
            ..tidb_model::table_info::TableInfo::default()
        }
    }

    #[test]
    fn a_published_snapshot_replaces_the_previous_one_whole() {
        let shared = shared_stats(StatsSnapshot::from([loaded_at(1, 10)]));
        let held = shared.load();
        shared.store(StatsSnapshot::from([loaded_at(1, 20)]));
        // The in-flight reader keeps its own version; the next reader sees
        // the new one -- the whole consistency contract of the swap.
        assert_eq!(held[&1].version(), Some(10));
        assert_eq!(shared.load()[&1].version(), Some(20));
    }

    #[test]
    fn analyze_publication_does_not_advance_the_cache_lifecycle_version() {
        let shared = shared_stats(StatsSnapshot::from([loaded_at(1, 10)]));
        assert_eq!(shared.get_next_check_version_with_offset(Duration::ZERO), 10);
        shared.store_after_analyze(StatsSnapshot::from([loaded_at(1, 20)]));
        assert_eq!(shared.load()[&1].version(), Some(20));
        assert_eq!(shared.get_next_check_version_with_offset(Duration::ZERO), 10);
    }

    #[test]
    fn published_snapshots_reference_the_cache_objects_and_drop_deleted_tables() {
        let shared = shared_stats(StatsSnapshot::from([loaded_at(1, 10)]));
        let published = shared.load()[&1].loaded().unwrap().clone();
        let cached = shared.cache.get(1).expect("cached table");
        assert!(Arc::ptr_eq(&published, &cached));

        shared.store(StatsSnapshot::from([(1, TableStatsState::Pseudo)]));
        assert!(matches!(shared.load()[&1], TableStatsState::Pseudo));
        // A pending admission may land after the delete; Go's cache tests
        // wait for buffered writes before reading.
        shared.cache.wait_for_async_updates();
        assert!(shared.cache.get(1).is_none());
    }

    #[test]
    fn sync_load_replaces_only_the_evicted_item_without_mutating_held_snapshots() {
        let table = match loaded_at(1, 42).1 {
            TableStatsState::Loaded(table) => table.as_ref().clone(),
            TableStatsState::Pseudo => unreachable!(),
        };
        let evicted = item(1, tidb_stats::StatsLoadedStatus::all_evicted());
        table.hist_coll.set_column(
            1,
            Column {
                info: Some(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("a".to_owned()),
                    ..tidb_model::ColumnInfo::default()
                })),
                histogram: evicted.histogram,
                stats_loaded_status: evicted.load_status,
                stats_version: evicted.stats_ver,
                physical_id: 1,
                ..Column::default()
            },
        );
        let shared = shared_stats(StatsSnapshot::from([(
            1,
            TableStatsState::Loaded(Arc::new(table)),
        )]));
        let held = shared.load();

        let table_info = table_info();
        assert!(shared.update_item(
            1,
            item(1, tidb_stats::StatsLoadedStatus::full_load()),
            &table_info,
        ));
        assert!(held[&1]
            .loaded()
            .unwrap()
            .hist_coll
            .get_column(1)
            .unwrap()
            .is_all_evicted());
        assert!(shared.load()[&1]
            .loaded()
            .unwrap()
            .hist_coll
            .get_column(1)
            .unwrap()
            .is_full_load());
        assert!(!shared.update_item(
            1,
            item(1, tidb_stats::StatsLoadedStatus::all_evicted()),
            &table_info,
        ));
        assert!(shared.load()[&1]
            .loaded()
            .unwrap()
            .hist_coll
            .get_column(1)
            .unwrap()
            .is_full_load());
    }

    #[test]
    fn sync_load_installs_go_empty_column_for_known_unanalyzed_metadata() {
        let table = match loaded_at(1, 42).1 {
            TableStatsState::Loaded(table) => table.as_ref().clone(),
            TableStatsState::Pseudo => unreachable!(),
        };
        table
            .existence_map
            .as_ref()
            .unwrap()
            .write()
            .unwrap()
            .insert_column(1, false);
        let shared = shared_stats(StatsSnapshot::from([(
            1,
            TableStatsState::Loaded(Arc::new(table)),
        )]));
        let table_info = table_info();
        let empty = ClusterStatsItem {
            id: 1,
            is_index: false,
            stats_ver: 0,
            flag: 0,
            load_status: tidb_stats::StatsLoadedStatus::default(),
            histogram: Histogram {
                id: 1,
                ..Histogram::default()
            },
            topn: None,
            cms: None,
            fm_sketch: None,
        };

        assert!(shared.update_item(1, empty, &table_info));
        let current = shared.load();
        let current = current[&1].loaded().unwrap();
        assert!(current.hist_coll.get_column(1).is_some());
        let (column, load_needed, analyzed) = current.column_load_needed(1, true);
        assert!(column.is_none());
        assert!(!load_needed);
        assert!(!analyzed);
    }

    #[test]
    fn sync_load_inserts_analyzed_column_without_a_resident_object() {
        let table = match loaded_at(1, 42).1 {
            TableStatsState::Loaded(table) => table.as_ref().clone(),
            TableStatsState::Pseudo => unreachable!(),
        };
        table
            .existence_map
            .as_ref()
            .unwrap()
            .write()
            .unwrap()
            .insert_column(1, true);
        let shared = shared_stats(StatsSnapshot::from([(
            1,
            TableStatsState::Loaded(Arc::new(table)),
        )]));
        let table_info = table_info();

        assert!(shared.update_item(
            1,
            item(1, tidb_stats::StatsLoadedStatus::full_load()),
            &table_info,
        ));
        let current = shared.load();
        let current = current[&1].loaded().unwrap();
        let (column, load_needed, analyzed) = current.column_load_needed(1, true);
        assert!(column.unwrap().is_full_load());
        assert!(!load_needed);
        assert!(analyzed);
    }

    #[test]
    fn sync_load_inserts_analyzed_index_without_a_resident_object() {
        let table = match loaded_at(1, 42).1 {
            TableStatsState::Loaded(table) => table.as_ref().clone(),
            TableStatsState::Pseudo => unreachable!(),
        };
        table
            .existence_map
            .as_ref()
            .unwrap()
            .write()
            .unwrap()
            .insert_index(2, true);
        let shared = shared_stats(StatsSnapshot::from([(
            1,
            TableStatsState::Loaded(Arc::new(table)),
        )]));
        let table_info = table_info();
        let mut index = item(2, tidb_stats::StatsLoadedStatus::full_load());
        index.is_index = true;

        assert!(shared.update_item(1, index, &table_info));
        let current = shared.load();
        let current = current[&1].loaded().unwrap();
        let (index, load_needed) = current.index_load_needed(2);
        assert!(index.unwrap().is_full_load());
        assert!(!load_needed);
    }

    #[test]
    fn a_table_absent_from_the_map_is_distinct_from_pseudo() {
        let snapshot = StatsSnapshot::from([(1, TableStatsState::Pseudo)]);
        assert!(snapshot.contains_key(&1));
        assert!(!snapshot.contains_key(&2));
        assert_eq!(snapshot[&1].version(), None);
    }

    #[test]
    fn a_receipt_counts_loaded_and_pseudo_tables_separately() {
        let snapshot = StatsSnapshot::from([loaded_at(1, 5), (2, TableStatsState::Pseudo)]);
        let receipt = receipt_of(&snapshot);
        assert_eq!(
            receipt,
            StatsReceipt {
                loaded: 1,
                pseudo: 1
            }
        );
        assert_eq!(receipt.total(), 2);
    }

    /// Pinned root handletest `TestVersion`: once the cache watermark/table
    /// is at version four, a manually regressed version-one row neither loads
    /// payload nor replaces the previously published table.
    #[test]
    fn an_older_stats_version_cannot_move_the_shared_cache_backward() {
        let shared = shared_stats(StatsSnapshot::from([loaded_at(1, 4)]));
        let published = shared.load();
        let source = RefreshSource {
            rows: vec![StatsMetaRow {
                version: 1,
                physical_id: 1,
                count: 2,
                ..StatsMetaRow::default()
            }],
            loaded: match loaded_at(1, 1).1 {
                TableStatsState::Loaded(table) => table,
                TableStatsState::Pseudo => unreachable!(),
            },
            loads: Mutex::new(0),
        };

        assert!(!shared
            .update_from_source(&source, Vec::new(), &[1], || false)
            .unwrap());
        assert!(Arc::ptr_eq(&published, &shared.load()));
        assert_eq!(shared.load()[&1].version(), Some(4));
        assert_eq!(*source.loads.lock().unwrap(), 0);
    }

    #[test]
    fn a_histogram_carrying_table_still_reports_its_version() {
        // Guards against the receipt/version accessors only ever having been
        // exercised on an empty canonical table.
        let hist_coll = HistColl::new(9, 100, 3, 1, 0);
        hist_coll.set_column(
            1,
            Column {
                info: Some(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("a".to_owned()),
                    ..tidb_model::ColumnInfo::default()
                })),
                histogram: Histogram {
                    id: 1,
                    ndv: 10,
                    last_update_version: 42,
                    ..Histogram::default()
                },
                stats_loaded_status: tidb_stats::StatsLoadedStatus::full_load(),
                stats_version: 2,
                physical_id: 9,
                ..Column::default()
            },
        );
        let stats = Table {
            existence_map: None,
            hist_coll,
            version: 42,
            last_analyze_version: 42,
            last_stats_hist_version: 42,
            table_info_update_ts: 0,
            is_pk_handle: false,
        };
        let state = TableStatsState::Loaded(Arc::new(stats));
        assert_eq!(state.version(), Some(42));
        assert!(state.loaded().is_some());
    }

    #[test]
    fn a_zero_interval_is_refused_rather_than_spinning() {
        let error = StatsReloader::spawn(
            Arc::new(shared_stats(StatsSnapshot::new())),
            Duration::ZERO,
            Box::new(|| Ok(StatsReloadReadResult::Publish(StatsSnapshot::new()))),
        )
        .unwrap_err();
        assert!(matches!(error, StatsReloadError::ZeroInterval));
    }

    #[test]
    fn a_negative_go_lease_has_no_reload_worker() {
        let mut reloader = StatsReloader::disabled();
        assert_eq!(reloader.stats(), StatsReloadStats::default());
        reloader.shutdown().unwrap();
        assert_eq!(reloader.stats(), StatsReloadStats::default());
    }

    #[test]
    fn async_histogram_loading_has_an_independent_ticker_and_shutdown() {
        let (sender, receiver) = mpsc::unbounded();
        let (mut loader, init) = AsyncStatsLoader::spawn_waiting_for_init(
            Duration::from_millis(5),
            Box::new(move || {
                let _ = sender.send(());
            }),
        )
        .unwrap();

        init.finish();
        receiver.recv_timeout(Duration::from_secs(1)).unwrap();
        loader.shutdown().unwrap();
        while receiver.try_recv().is_ok() {}
        assert!(matches!(
            receiver.recv_timeout(Duration::from_millis(20)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }

    #[test]
    fn async_histogram_ticker_retains_one_tick_while_init_is_running() {
        let (sender, receiver) = mpsc::unbounded();
        let (mut loader, init) = AsyncStatsLoader::spawn_waiting_for_init(
            Duration::from_millis(5),
            Box::new(move || {
                let _ = sender.send(());
            }),
        )
        .unwrap();

        tidb_goruntime::proc::sleep(Duration::from_millis(20));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        init.finish();
        receiver.recv_timeout(Duration::from_millis(20)).unwrap();
        loader.shutdown().unwrap();
    }

    /// Go `initStats` recovers a panic and closes `InitStatsDone` either way,
    /// and `loadStatsWorker` goes on to its ticks.
    #[test]
    fn a_panicking_initial_pass_still_ends_the_initialization() {
        let shared = Arc::new(shared_stats(StatsSnapshot::new()));
        let (ticks, ticked) = mpsc::unbounded();
        let (mut loader, init) = AsyncStatsLoader::spawn_waiting_for_init(
            Duration::from_millis(5),
            Box::new(move || {
                let _ = ticks.send(());
            }),
        )
        .unwrap();
        let (sender, receiver) = mpsc::unbounded();
        let mut first = true;
        let mut reloader = StatsReloader::spawn_with_initial_pass_notify(
            Arc::clone(&shared),
            Duration::from_millis(5),
            Box::new(move || {
                if std::mem::take(&mut first) {
                    panic!("initial pass");
                }
                let _ = sender.send(());
                Ok(StatsReloadReadResult::Unchanged)
            }),
            Some(init),
        )
        .unwrap();
        ticked.recv_timeout(Duration::from_secs(5)).unwrap();
        receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        reloader.shutdown().unwrap();
        loader.shutdown().unwrap();
    }

    #[test]
    fn go_load_worker_runs_initial_pass_before_first_tick() {
        let previous_quota = tidb_vardef::STATS_CACHE_MEM_QUOTA
            .swap(1024 * 1024, std::sync::atomic::Ordering::SeqCst);
        let shared = Arc::new(shared_stats(StatsSnapshot::new()));
        let (sender, receiver) = mpsc::unbounded();
        let mut reloader = StatsReloader::spawn_with_initial_pass(
            Arc::clone(&shared),
            Duration::from_secs(60),
            Box::new(move || {
                sender.send(()).unwrap();
                Ok(StatsReloadReadResult::Unchanged)
            }),
        )
        .unwrap();
        receiver.recv_timeout(Duration::from_secs(1)).unwrap();
        reloader.shutdown().unwrap();
        assert_eq!(reloader.stats().passes, 1);
        tidb_vardef::STATS_CACHE_MEM_QUOTA
            .store(previous_quota, std::sync::atomic::Ordering::SeqCst);
    }

    #[test]
    fn the_thread_publishes_only_when_a_version_moves_and_stops_promptly_on_shutdown() {
        let shared = Arc::new(shared_stats(StatsSnapshot::from([loaded_at(1, 1)])));
        let (sender, receiver) = mpsc::unbounded();
        let mut version = 1u64;
        let mut reloader = StatsReloader::spawn(
            Arc::clone(&shared),
            Duration::from_millis(5),
            Box::new(move || {
                version += 1;
                sender.send(version).unwrap();
                Ok(StatsReloadReadResult::Publish(StatsSnapshot::from([
                    loaded_at(1, version),
                ])))
            }),
        )
        .unwrap();

        assert_eq!(receiver.recv().unwrap(), 2);
        assert_eq!(receiver.recv().unwrap(), 3);

        let stopping = Instant::now();
        reloader.shutdown().unwrap();
        assert!(stopping.elapsed() < Duration::from_secs(5));
        assert!(shared.load()[&1].version().unwrap() >= 2);
        assert!(reloader.stats().reloads >= 2);
        drop(receiver);
    }

    #[test]
    fn a_proven_unchanged_pass_costs_no_reload_and_publishes_nothing() {
        let shared = Arc::new(shared_stats(StatsSnapshot::from([loaded_at(7, 3)])));
        let published = shared.load();
        let stats = Arc::new(StatsReloadCounters::default());
        // The version probe answered "nothing moved" without re-reading any
        // statistics -- the whole cost of this pass was the probe itself.
        let mut read: Box<dyn FnMut() -> Result<StatsReloadReadResult, String>> =
            Box::new(|| Ok(StatsReloadReadResult::Unchanged));
        run_one_stats_reload_pass(&shared, read.as_mut(), &stats);
        assert!(Arc::ptr_eq(&published, &shared.load()));
        assert_eq!(stats.passes.load(Ordering::Acquire), 1);
        assert_eq!(stats.reloads.load(Ordering::Acquire), 0);
    }

    #[test]
    fn an_unchanged_read_publishes_nothing() {
        let shared = Arc::new(shared_stats(StatsSnapshot::from([loaded_at(7, 3)])));
        let published = shared.load();
        let stats = Arc::new(StatsReloadCounters::default());
        let mut read: Box<dyn FnMut() -> Result<StatsReloadReadResult, String>> = Box::new(|| {
            Ok(StatsReloadReadResult::Publish(StatsSnapshot::from([
                loaded_at(7, 3),
            ])))
        });
        run_one_stats_reload_pass(&shared, read.as_mut(), &stats);
        assert!(Arc::ptr_eq(&published, &shared.load()));
        assert_eq!(stats.passes.load(Ordering::Acquire), 1);
        assert_eq!(stats.reloads.load(Ordering::Acquire), 0);
    }

    #[test]
    fn a_failed_pass_keeps_the_previous_snapshot_published() {
        let shared = Arc::new(shared_stats(StatsSnapshot::from([loaded_at(7, 3)])));
        let stats = Arc::new(StatsReloadCounters::default());
        let mut read: Box<dyn FnMut() -> Result<StatsReloadReadResult, String>> =
            Box::new(|| Err("snapshot read failed".to_owned()));
        run_one_stats_reload_pass(&shared, read.as_mut(), &stats);
        assert_eq!(shared.load()[&7].version(), Some(3));
        assert_eq!(stats.failures.load(Ordering::Acquire), 1);
    }

    #[test]
    fn a_newly_analyzed_table_publishes_even_though_no_prior_version_moved() {
        // A table that goes from `Pseudo` to `Loaded` between passes has no
        // "previous version" to compare against; the presence/state change
        // itself must count as a difference.
        let shared = Arc::new(shared_stats(StatsSnapshot::from([(
            1,
            TableStatsState::Pseudo,
        )])));
        let stats = Arc::new(StatsReloadCounters::default());
        let mut read: Box<dyn FnMut() -> Result<StatsReloadReadResult, String>> = Box::new(|| {
            Ok(StatsReloadReadResult::Publish(StatsSnapshot::from([
                loaded_at(1, 1),
            ])))
        });
        run_one_stats_reload_pass(&shared, read.as_mut(), &stats);
        assert_eq!(shared.load()[&1].version(), Some(1));
        assert_eq!(stats.reloads.load(Ordering::Acquire), 1);
    }

    #[test]
    fn dropping_the_reloader_stops_its_thread() {
        let shared = Arc::new(shared_stats(StatsSnapshot::new()));
        let (sender, receiver) = mpsc::unbounded();
        let reloader = StatsReloader::spawn(
            Arc::clone(&shared),
            Duration::from_millis(5),
            Box::new(move || {
                let _ = sender.send(());
                Ok(StatsReloadReadResult::Publish(StatsSnapshot::new()))
            }),
        )
        .unwrap();
        receiver.recv().unwrap();
        drop(reloader);
        while receiver.recv_timeout(Duration::from_millis(200)).is_ok() {}
        assert!(receiver.recv_timeout(Duration::from_millis(200)).is_err());
    }

    /// Go `Handle.getStatsByPhysicalID`: a miss caches `PseudoTable` under
    /// the physical ID -- never for a temporary or system table, nor for a
    /// partitioned table once the cache holds 64 -- and the statement index
    /// keeps reading the table as pseudo, also after a pass over it.
    #[test]
    fn a_stats_miss_caches_go_pseudo_table_outside_the_statement_index() {
        let info = tidb_model::TableInfo {
            id: 1,
            columns: vec![tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            }]
            .into(),
            ..tidb_model::TableInfo::default()
        };
        let pseudo = || tidb_stats::pseudo_table(&info, false, true);

        let shared = shared_stats(StatsSnapshot::new());
        assert!(shared
            .get_physical_table_stats(5, false, false, pseudo)
            .is_none());
        assert!(shared.get(5).is_none());
        assert!(shared
            .get_physical_table_stats(5, false, true, pseudo)
            .is_none());
        let cached = shared.get(5).expect("the miss caches PseudoTable");
        assert!(cached.hist_coll.pseudo);
        assert_eq!(cached.hist_coll.physical_id, 5);
        assert!(cached.hist_coll.get_column(1).is_some());
        assert!(shared.load().get(&5).is_none());
        // A later miss finds the cached object and caches nothing new.
        assert!(shared
            .get_physical_table_stats(5, false, true, pseudo)
            .is_none());
        assert!(Arc::ptr_eq(&shared.get(5).unwrap(), &cached));

        // A pass that finds no `stats_meta` row publishes the tracked table
        // as pseudo, not as the cached PseudoTable object.
        let source = RefreshSource {
            rows: Vec::new(),
            loaded: cached.clone(),
            loads: Mutex::new(0),
        };
        shared
            .update_from_source(&source, Vec::new(), &[5], || false)
            .unwrap();
        assert!(matches!(
            shared.load().get(&5),
            Some(TableStatsState::Pseudo)
        ));

        let full = shared_stats(StatsSnapshot::from_iter(
            (100..164).map(|table_id| loaded_at(table_id, 1)),
        ));
        assert!(full
            .get_physical_table_stats(7, true, true, pseudo)
            .is_none());
        assert!(full.get(7).is_none());
        assert!(full
            .get_physical_table_stats(7, false, true, pseudo)
            .is_none());
        assert!(full.get(7).is_some());
    }
}
