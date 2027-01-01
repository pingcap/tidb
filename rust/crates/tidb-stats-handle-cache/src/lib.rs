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

//! Go `pkg/statistics/handle/cache`: the node's cache of full statistics
//! tables, and [`Cache::update`], which follows `mysql.stats_meta`.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use tidb_datatype::DatumRow as _;
use tidb_gocontext::Context;
use tidb_goruntime::sync::Mutex;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::table_info::TableInfo;
use tidb_sqlescape::SqlArg;
use tidb_sqlexec::SqlExecError;
use tidb_stats::{CopyIntent, PseudoStatsTable, Table};
use tidb_stats_handle_cache_internal_lfu::Lfu;
use tidb_stats_handle_cache_metrics as metrics;
use tidb_stats_handle_metrics as handle_metrics;
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_terror::MysqlError;

/// Go `types.CacheUpdate`.
#[derive(Clone, Debug, Default)]
pub struct CacheUpdate {
    /// Full table values to insert or replace.
    pub updated: Vec<Arc<Table>>,
    /// Physical table IDs to delete.
    pub deleted: Vec<i64>,
    /// Cache-update policy.
    pub options: UpdateOptions,
}

/// Go `types.UpdateOptions`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct UpdateOptions {
    /// Whether this targeted update must leave the lifecycle max version unchanged.
    pub skip_move_forward: bool,
}

/// Go `statsCache`: the full-table cache, an LFU cache sized by
/// `tidb_stats_cache_mem_quota`, and its lifecycle maximum version.
pub struct StatsCache {
    inner: Lfu,
    max_table_stats_version: AtomicU64,
}

/// The cached tables that are not pseudo, by physical ID.
pub type LoadedTables = BTreeMap<i64, Arc<Table>>;

/// Go `Cache`: the node's replaceable cache of statistics tables.
///
/// Go's statements `Get` their tables from the LFU cache, which copies a
/// shared count and takes a lock on every read. A statement here borrows the
/// table from `loaded`, an index of the very objects the cache holds, which
/// every change of the cache brings up to date.
pub struct Cache {
    inner: ArcSwap<StatsCache>,
    loaded: ArcSwap<LoadedTables>,
    /// Held by whoever replaces `loaded`, and across a read, a change and a
    /// write of one table (Go's `mutexForStatsCache`).
    writer: Mutex<()>,
}

impl std::fmt::Debug for Cache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Cache").field("len", &self.len()).finish_non_exhaustive()
    }
}

impl tidb_stats_handle_types::stats_cache::PhysicalTableStatsGetter for Cache {
    fn get_physical_table_stats(&self, physical_id: i64, table: &TableInfo, db: &str) -> Option<Arc<Table>> {
        let cacheable = table.temp_table_type == tidb_model::TempTableType::NONE
            && !tidb_filter::is_system_schema(&tidb_hack::go_to_lower(db));
        Cache::get_physical_table_stats(self, physical_id, table.partition.is_some(), cacheable, || {
            tidb_stats::pseudo_table(table, false, true)
        })
    }
}

impl tidb_stats_handle_types::stats_cache::NonPseudoPhysicalTableStatsGetter for Cache {
    fn get_non_pseudo_physical_table_stats(&self, physical_id: i64) -> Option<Arc<Table>> {
        self.get(physical_id)
    }
}

#[allow(clippy::len_without_is_empty)]
impl Cache {
    /// Go `cache.New`.
    ///
    /// # Errors
    ///
    /// The LFU cache could not be built.
    pub fn new() -> Result<Self, String> {
        Ok(Self::with_cache(StatsCache::new()?))
    }

    fn with_cache(cache: StatsCache) -> Self {
        Self {
            inner: ArcSwap::from_pointee(cache),
            loaded: ArcSwap::default(),
            writer: Mutex::new(()),
        }
    }

    /// Brings the index in line with what the cache holds for `ids`. An
    /// unchanged table costs no new index.
    fn publish(&self, ids: impl IntoIterator<Item = i64>) {
        let _writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        self.publish_locked(ids);
    }

    fn publish_locked(&self, ids: impl IntoIterator<Item = i64>) {
        let current = self.loaded.load_full();
        let cache = self.inner.load_full();
        let mut next: Option<LoadedTables> = None;
        for id in ids {
            // [`Self::get`], uncounted: no statement asked, and a table that
            // looks used is not evicted.
            let table = (!Self::get_returns_nil())
                .then(|| cache.inner.peek(id))
                .flatten()
                .filter(|table| !table.hist_coll.pseudo);
            let published = next.as_ref().unwrap_or(&current).get(&id);
            if published.map(Arc::as_ptr) == table.as_ref().map(Arc::as_ptr) {
                continue;
            }
            let next = next.get_or_insert_with(|| current.as_ref().clone());
            match table {
                Some(table) => next.insert(id, table),
                None => next.remove(&id),
            };
        }
        if let Some(next) = next {
            self.loaded.store(Arc::new(next));
        }
    }

    /// [`Self::publish`] for every table: those the cache holds, and those
    /// the index still names.
    fn publish_all(&self) {
        let cached = self.values().into_iter().map(|table| table.hist_coll.physical_id);
        let ids: std::collections::BTreeSet<i64> = self.loaded.load().keys().copied().chain(cached).collect();
        self.publish(ids);
    }

    /// `f` over the loaded table `physical_id`, borrowed: no reference to the
    /// index or the table is taken.
    pub fn with_loaded_table<R>(&self, physical_id: i64, f: impl FnOnce(&Arc<Table>) -> R) -> Option<R> {
        self.loaded.load().get(&physical_id).map(f)
    }

    /// Go `Handle.GetPhysicalTableStats` read in place: `f` over the table,
    /// borrowed on a hit; `None` for a table that has only Go's
    /// `PseudoTable`, which [`Self::get_physical_table_stats`] then caches.
    /// `schema` is asked for the table's facts on a miss only.
    pub fn with_physical_table_stats<R>(
        &self,
        physical_id: i64,
        schema: impl FnOnce() -> Option<Arc<PseudoStatsTable>>,
        f: impl FnOnce(&Arc<Table>) -> R,
    ) -> Option<R> {
        if let Some(table) = self.loaded.load().get(&physical_id) {
            return Some(f(table));
        }
        let schema = schema()?;
        self.get_physical_table_stats(physical_id, schema.partitioned, schema.cacheable, || {
            tidb_stats::pseudo_table(&schema.info.read(), false, true)
        })
        .map(|table| f(&table))
    }

    /// The tables statements read now.
    #[must_use]
    pub fn loaded_tables(&self) -> Arc<LoadedTables> {
        self.loaded.load_full()
    }

    /// Go `Handle.getStatsByPhysicalID` with a `TableInfo`: the loaded
    /// table, or on a cache miss Go's `PseudoTable`, which Go also caches
    /// (`UpdateStatsCache`) unless `cacheable` is false (a temporary table or
    /// a system schema's) or the table is partitioned and the cache already
    /// holds 64 tables.
    ///
    /// `None` stands for that `PseudoTable`. What the cached object changes
    /// is the next [`Self::update`]: as Go's `TableStatsFromStorage`
    /// copies it, the columns and indexes it holds stay in the table, and
    /// an ANALYZE then turns them into evicted metadata items. Without it,
    /// an update that read the table before any histogram row existed
    /// cached a table holding none, and every later one kept them out.
    pub fn get_physical_table_stats(
        &self,
        physical_id: i64,
        partitioned: bool,
        cacheable: bool,
        pseudo_table: impl FnOnce() -> Table,
    ) -> Option<Arc<Table>> {
        if let Some(table) = self.with_loaded_table(physical_id, Arc::clone) {
            return Some(table);
        }
        if self.contains_table(physical_id) || (partitioned && self.len() >= 64) || !cacheable {
            return None;
        }
        let mut table = pseudo_table();
        table.hist_coll.physical_id = physical_id;
        self.update_stats_cache(CacheUpdate { updated: vec![Arc::new(table)], ..CacheUpdate::default() });
        None
    }

    /// The `PseudoTable` [`Self::get_physical_table_stats`] cached for
    /// `physical_id`, while it is still pseudo: the object Go's
    /// `getStatsByPhysicalID` returns on every later statement.
    #[must_use]
    pub fn cached_pseudo_table(&self, physical_id: i64) -> Option<Arc<Table>> {
        self.get(physical_id).filter(|table| table.hist_coll.pseudo)
    }

    /// Go `Update`: reads the tables whose `mysql.stats_meta` rows moved
    /// since the last update (only `table_and_partition_ids` when not empty)
    /// and caches their statistics, over the tables of `is`.
    ///
    /// # Errors
    ///
    /// The `mysql.stats_meta` read that failed, or `ctx` ended. A table whose
    /// own statistics cannot be read is logged and skipped.
    pub fn update(
        &self,
        ctx: &Context,
        pool: &dyn StatsSessionPool,
        lease: Duration,
        is: &SessionExtendedInfoSchema,
        table_and_partition_ids: Vec<i64>,
    ) -> Result<(), SqlExecError> {
        let start = Instant::now();
        let updated = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.update_recovered(ctx, pool, lease, is, table_and_partition_ids)
        }))
        .unwrap_or_else(|payload| {
            tidb_util::misc::recover("stats", "StatsCacheImpl.Update", payload);
            // The load worker does not restart after a panic: as an error it
            // is logged and tried again at the next tick.
            Err("panic in StatsCacheImpl.Update".into())
        });
        metrics::stats_delta_load_histogram().observe(start.elapsed().as_secs_f64());
        // Once for all the batches, those before a failure included.
        self.publish_all();
        updated
    }

    fn update_recovered(
        &self,
        ctx: &Context,
        pool: &dyn StatsSessionPool,
        lease: Duration,
        is: &SessionExtendedInfoSchema,
        mut table_and_partition_ids: Vec<i64>,
    ) -> Result<(), SqlExecError> {
        let last_version = self.get_next_check_version_with_offset(lease);
        let only_for_analyzed_tables = !table_and_partition_ids.is_empty();
        let mut query = stats_meta_query_head(only_for_analyzed_tables);
        // Sorted and deduplicated, and as strings: the SQL executor only
        // accepts string arrays for IN clauses.
        table_and_partition_ids.sort_unstable();
        table_and_partition_ids.dedup();
        let ids: Vec<String> = table_and_partition_ids.iter().map(i64::to_string).collect();
        let id_bytes: Vec<&[u8]> = ids.iter().map(|id| id.as_bytes()).collect();
        let mut args = vec![SqlArg::Unsigned(last_version)];
        if only_for_analyzed_tables {
            query.push_str("and table_id in (%?) ");
            args.push(SqlArg::Strings(&id_bytes));
        }
        query.push_str("order by version");
        let mut rows = Vec::new();
        pool.call_with_sctx(
            &mut |sctx| {
                (rows, _) = tidb_stats_handle_util::exec_rows(sctx, &query, &args)?;
                Ok(())
            },
            &[],
        )?;

        let mut tables = CacheOfBatchUpdate::new(BATCH_SIZE_OF_UPDATE_BATCH, |updated: &[Arc<Table>], deleted: &[i64]| {
            // Analyzed tables are updated out of turn, so the versions
            // between them and the last update must still be read.
            self.apply(&CacheUpdate {
                updated: updated.to_vec(),
                deleted: deleted.to_vec(),
                options: UpdateOptions { skip_move_forward: only_for_analyzed_tables },
            });
        });
        for row in &rows {
            if let Some(error) = ctx.err() {
                return Err(Box::new(error));
            }
            let (version, physical_id) = (row.get_uint64(0), row.get_int64(1));
            let (modify_count, count, snapshot) = (row.get_int64(2), row.get_int64(3), row.get_uint64(4));
            // NULL, on a row an earlier release wrote, reads as 0.
            let latest_hist_update_version = row.get_uint64(5);

            let Some(table_info) = is.physical_table_info_by_id(physical_id) else {
                tidb_stats_handle_logutil::stats_logger().debug(
                    "unknown physical ID in stats meta table, maybe it has been dropped",
                    &[tidb_log::Field::int("ID", physical_id)],
                );
                tables.add_to_delete(physical_id);
                continue;
            };
            let update_ts = table_info.read().update_ts;
            let old = self.get(physical_id);
            if old.as_ref().is_some_and(|old| old.version >= version && old.table_info_update_ts == update_ts) {
                continue;
            }
            let reusable = old.filter(|old| {
                latest_hist_update_version > 0 && old.last_stats_hist_version >= latest_hist_update_version
            });
            let mut table = if let Some(old) = reusable {
                // Only the counts moved: the histograms are the cached ones.
                old.copy_as(CopyIntent::MetaOnly)
            } else {
                // A copy, so that no schema lock is held over the statements.
                let table_info = table_info.read().clone();
                match self.table_stats_from_storage(pool, lease, &table_info, physical_id, false, 0) {
                    Ok(Some(table)) => table,
                    Ok(None) => {
                        tables.add_to_delete(physical_id);
                        continue;
                    }
                    // A DDL may have changed this table: go on with the next.
                    Err(error) => {
                        tidb_stats_handle_logutil::stats_logger().warn(
                            "error occurred when read table stats",
                            &[
                                tidb_log::Field::string("table", table_info.name.original()),
                                tidb_logutil::zap_error(&error.message),
                            ],
                        );
                        continue;
                    }
                }
            };
            table.version = version;
            table.last_stats_hist_version = latest_hist_update_version;
            table.hist_coll.realtime_count = count;
            table.hist_coll.modify_count = modify_count;
            table.table_info_update_ts = update_ts;
            // A table analyzed while it was empty has no histogram to take
            // the version from.
            if table.last_analyze_version == 0 && snapshot != 0 {
                table.last_analyze_version = snapshot;
            }
            tables.add_to_update(Arc::new(table));
        }
        tables.flush();
        Ok(())
    }

    /// Go `TableStatsFromStorage`: the statistics of a table read in one
    /// wrapped transaction, over the cached table (a cached `PseudoTable`
    /// included).
    ///
    /// # Errors
    ///
    /// A statement that failed.
    pub fn table_stats_from_storage(
        &self,
        pool: &dyn StatsSessionPool,
        lease: Duration,
        table_info: &TableInfo,
        physical_id: i64,
        load_all: bool,
        snapshot: u64,
    ) -> Result<Option<Table>, MysqlError> {
        let cached = self.get(physical_id);
        let mut table = None;
        pool.call_with_sctx(
            &mut |sctx| {
                table = tidb_stats_handle_storage::read::table_stats_from_storage(
                    sctx,
                    snapshot,
                    table_info,
                    physical_id,
                    load_all,
                    lease,
                    cached.as_deref(),
                )?;
                Ok(())
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )?;
        Ok(table)
    }

    /// Go `GetNextCheckVersionWithOffset`.
    pub fn get_next_check_version_with_offset(&self, lease: Duration) -> u64 {
        let nanos = i64::try_from(lease.as_nanos()).unwrap_or(i64::MAX);
        let offset =
            tidb_stats_handle_util::duration_to_ts(nanos.saturating_mul(i64::from(tidb_stats_handle_util::LEASE_OFFSET)));
        self.max_table_stats_version().saturating_sub(offset)
    }

    /// Go `Replace`: closes the cache in force and serves `cache`.
    pub fn replace(&self, cache: Arc<StatsCache>) {
        self.inner.swap(cache).close();
        metrics::cost_gauge().set(self.mem_consumed() as f64);
        self.publish_all();
    }

    /// Go `UpdateStatsCache`: applies the updates and deletions to the
    /// current cache in place.
    ///
    /// The LFU admits a new table in the background and rejects a second
    /// write of a table it has not admitted yet, keeping the older one, as
    /// Go's does. A test build waits for the admission, so tests see what
    /// they wrote last.
    pub fn update_stats_cache(&self, update: CacheUpdate) {
        self.apply(&update);
        self.publish(update.ids());
    }

    /// The LFU's half of [`Self::update_stats_cache`].
    fn apply(&self, update: &CacheUpdate) {
        let cache = self.inner.load_full();
        cache.update(&update.updated, &update.deleted, update.options.skip_move_forward);
        if tidb_intest::in_test() {
            cache.wait_for_async_updates();
        }
    }

    /// Go's `statsCache.Get(tableID)`, `tbl.CopyAs(intent)`, the change, then
    /// `statsCache.UpdateStatsCache`, under the lock Go calls
    /// `mutexForStatsCache`. A change that answers `Err` publishes nothing,
    /// and its value is the answer; `false` for a table the cache lacks.
    pub fn update_table(
        &self,
        table_id: i64,
        intent: CopyIntent,
        change: impl FnOnce(&mut Table) -> Result<(), bool>,
    ) -> bool {
        let _writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(current) = self.get(table_id) else {
            return false;
        };
        let mut table = current.copy_as(intent);
        if let Err(answer) = change(&mut table) {
            return answer;
        }
        self.apply(&CacheUpdate { updated: vec![Arc::new(table)], ..CacheUpdate::default() });
        self.publish_locked([table_id]);
        true
    }

    /// Go `Close`.
    pub fn close(&self) {
        self.inner.load().close();
    }

    /// Go `Clear`. Construction failure leaves the current cache untouched.
    pub fn clear(&self) {
        match StatsCache::new() {
            Ok(cache) => self.replace(Arc::new(cache)),
            Err(error) => tidb_stats_handle_logutil::stats_logger()
                .warn("create stats cache failed", &[tidb_logutil::zap_error(error)]),
        }
    }

    /// Go `MemConsumed`.
    pub fn mem_consumed(&self) -> i64 {
        self.inner.load().cost()
    }

    /// Go `Get`: the cached object, which may be a `PseudoTable` (see
    /// [`Self::get_physical_table_stats`]).
    #[must_use]
    #[inline]
    pub fn get(&self, table_id: i64) -> Option<Arc<Table>> {
        if Self::get_returns_nil() {
            return None;
        }
        self.inner.load().get(table_id)
    }

    /// Go `Get` when only the presence of cached statistics is needed.
    #[must_use]
    #[inline]
    pub fn contains_table(&self, table_id: i64) -> bool {
        if Self::get_returns_nil() {
            return false;
        }
        let found = self.inner.load().inner.contains_table(table_id);
        metrics::record_lookup(found);
        found
    }

    fn get_returns_nil() -> bool {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/statistics/handle/cache/StatsCacheGetNil").is_some()
    }

    /// Go `Put` for each of `tables`, then `WaitForAsyncUpdates`.
    pub fn put_tables(&self, tables: Vec<Arc<Table>>) {
        let cache = self.inner.load_full();
        for table in &tables {
            cache.put(table.hist_coll.physical_id, Arc::clone(table));
        }
        cache.wait_for_async_updates();
        self.publish(tables.iter().map(|table| table.hist_coll.physical_id));
    }

    /// Go `TriggerEvict`. An eviction replaces an entry with a copy whose
    /// column and index statistics were dropped: the next statement plans
    /// with it, and the memory is released.
    pub fn trigger_evict(&self) {
        self.inner.load_full().trigger_evict();
        self.publish_all();
    }

    /// Go `WaitForAsyncUpdates`: the buffered admissions are applied, so a
    /// later [`Self::get`] sees them and a later write of a table still
    /// queued is an update rather than a second admission (which the LFU
    /// rejects, keeping the first object).
    pub fn wait_for_async_updates(&self) {
        self.inner.load_full().wait_for_async_updates();
    }

    /// Go `MaxTableStatsVersion`.
    #[inline]
    pub fn max_table_stats_version(&self) -> u64 {
        self.inner.load().version()
    }

    /// Go `Values`.
    pub fn values(&self) -> Vec<Arc<Table>> {
        self.inner.load().values()
    }

    /// Go `Len`.
    pub fn len(&self) -> usize {
        self.inner.load().len()
    }

    /// Go `SetStatsCacheCapacity`: the cache evicts down to the new quota (0
    /// means 20% of the total memory).
    pub fn set_stats_cache_capacity(&self, capacity: i64) {
        self.inner.load_full().set_capacity(capacity);
        self.publish_all();
    }

    /// Go `UpdateStatsHealthyMetrics`.
    pub fn update_stats_healthy_metrics(&self) {
        let mut buckets = [0_i64; handle_metrics::STATS_HEALTHY_BUCKET_COUNT];
        for table in self.values() {
            buckets[handle_metrics::STATS_HEALTHY_BUCKET_TOTAL] += 1;
            if table.hist_coll.pseudo {
                buckets[handle_metrics::STATS_HEALTHY_BUCKET_PSEUDO] += 1;
                continue;
            }
            if !table.meet_auto_analyze_min_cnt() && !table.is_analyzed() {
                buckets[handle_metrics::STATS_HEALTHY_BUCKET_UNNEEDED_ANALYZE] += 1;
                continue;
            }
            let (healthy, available) = table.stats_healthy();
            if available {
                buckets[stats_healthy_bucket_index(healthy)] += 1;
            }
        }
        for (index, gauge) in handle_metrics::stats_healthy_gauges()
            .into_iter()
            .enumerate()
        {
            gauge.set(buckets[index] as f64);
        }
    }
}

fn stats_healthy_bucket_index(healthy: i64) -> usize {
    debug_assert!((0..=100).contains(&healthy));
    handle_metrics::HEALTHY_BUCKET_CONFIGS
        .iter()
        .find(|config| config.upper_bound > 0 && healthy < config.upper_bound)
        .map_or(handle_metrics::STATS_HEALTHY_BUCKET_100_TO_100, |config| {
            config.index
        })
}

/// Go `Update`'s query head: a reload of specific tables reads `stats_meta`
/// through `tbl`, a full one through `idx_ver`. (Go's schema has no `tbl`
/// index, so that hint only warns on the internal session.)
fn stats_meta_query_head(only_for_analyzed_tables: bool) -> String {
    let index = if only_for_analyzed_tables { "tbl" } else { "idx_ver" };
    format!(
        "SELECT /*+ use_index(mysql.stats_meta, {index}) */ version, table_id, modify_count, count, snapshot, last_stats_histograms_version from mysql.stats_meta where version > %? "
    )
}

impl CacheUpdate {
    /// Every physical ID the update touches.
    fn ids(&self) -> impl Iterator<Item = i64> + '_ {
        self.updated.iter().map(|table| table.hist_coll.physical_id).chain(self.deleted.iter().copied())
    }
}

/// Go `batchSizeOfUpdateBatch`.
const BATCH_SIZE_OF_UPDATE_BATCH: usize = 10;

/// Go `cacheOfBatchUpdate`.
struct CacheOfBatchUpdate<F> {
    operation: F,
    updated: Vec<Arc<Table>>,
    deleted: Vec<i64>,
    batch_size: usize,
}

impl<F> CacheOfBatchUpdate<F>
where
    F: FnMut(&[Arc<Table>], &[i64]),
{
    fn new(batch_size: usize, operation: F) -> Self {
        Self {
            operation,
            updated: Vec::with_capacity(batch_size),
            deleted: Vec::with_capacity(batch_size),
            batch_size,
        }
    }

    fn internal_flush(&mut self) {
        (self.operation)(&self.updated, &self.deleted);
        self.updated.clear();
        self.deleted.clear();
    }

    fn add_to_update(&mut self, table: Arc<Table>) {
        if self.updated.len() == self.batch_size {
            self.internal_flush();
        }
        self.updated.push(table);
    }

    fn add_to_delete(&mut self, id: i64) {
        if self.deleted.len() == self.batch_size {
            self.internal_flush();
        }
        self.deleted.push(id);
    }

    fn flush(&mut self) {
        if !self.updated.is_empty() || !self.deleted.is_empty() {
            self.internal_flush();
        }
    }
}

#[allow(clippy::len_without_is_empty)]
impl StatsCache {
    /// Go `newStatsCache`: a cache backed by an LFU cache sized by
    /// `tidb_stats_cache_mem_quota`.
    pub fn new() -> Result<Self, String> {
        Ok(Self::from_inner(Lfu::new(
            tidb_vardef::STATS_CACHE_MEM_QUOTA.load(Ordering::SeqCst),
        )?))
    }

    fn from_inner(inner: Lfu) -> Self {
        Self {
            inner,
            max_table_stats_version: AtomicU64::new(0),
        }
    }

    /// Go `Len`.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Go `Get`.
    #[must_use]
    #[inline]
    pub fn get(&self, id: i64) -> Option<Arc<Table>> {
        let result = self.inner.get(id);
        metrics::record_lookup(result.is_some());
        result
    }

    /// Go `Put`, including buffered-cache retry and monotonic version movement.
    pub fn put(&self, id: i64, table: Arc<Table>) {
        loop {
            metrics::update_counter().inc();
            #[cfg(test)]
            assert!(
                table.existence_map.is_some(),
                "ColAndIdxExistenceMap should not be nil"
            );
            if self.inner.put(id, Arc::clone(&table)) {
                self.max_table_stats_version
                    .fetch_max(table.version, Ordering::AcqRel);
                return;
            }
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
    }

    /// Go `Values`.
    pub fn values(&self) -> Vec<Arc<Table>> {
        self.inner.values()
    }

    /// Go `Cost`.
    pub fn cost(&self) -> i64 {
        self.inner.cost()
    }

    /// Go `SetCapacity`.
    pub fn set_capacity(&self, capacity: i64) {
        self.inner.set_capacity(capacity);
    }

    /// Go `Close`.
    pub fn close(&self) {
        self.inner.close();
    }

    /// Go `Version`.
    #[inline]
    pub fn version(&self) -> u64 {
        self.max_table_stats_version.load(Ordering::Acquire)
    }

    /// Go `Update`.
    pub fn update(&self, tables: &[Arc<Table>], deleted_ids: &[i64], skip_move_forward: bool) {
        for table in tables {
            metrics::update_counter().inc();
            self.inner
                .put(table.hist_coll.physical_id, Arc::clone(table));
        }
        for id in deleted_ids {
            metrics::del_counter().inc();
            self.inner.del(*id);
        }
        if !skip_move_forward {
            for table in tables {
                let old_version = self.max_table_stats_version.load(Ordering::Acquire);
                if table.version > old_version {
                    let _ = self.max_table_stats_version.compare_exchange(
                        old_version,
                        table.version,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
            }
        }
    }

    /// Go `TriggerEvict`.
    pub fn trigger_evict(&self) {
        self.inner.trigger_evict();
    }

    /// Go `WaitForAsyncUpdates`.
    pub fn wait_for_async_updates(&self) {
        self.inner.wait_for_async_updates();
    }
}

#[cfg(test)]
mod tests {
    use tidb_goruntime::sync::RwLock;

    use tidb_stats::ColAndIdxExistenceMap;
    use tidb_stats_handle_cache_internal_testutil::new_mock_statistics_table;

    use super::*;

    /// An LFU cache large enough that no test table is evicted.
    fn test_lfu() -> Lfu {
        Lfu::new(1 << 30).expect("the LFU cache builds")
    }

    fn table(id: i64, version: u64) -> Arc<Table> {
        let source = new_mock_statistics_table(1, 1, true, false, false);
        let mut table = (*source).clone();
        table.hist_coll.physical_id = id;
        table.version = version;
        table.existence_map = Some(Arc::new(RwLock::new(ColAndIdxExistenceMap::default())));
        Arc::new(table)
    }

    #[test]
    fn source_get_put_and_version() {
        let cache = StatsCache::from_inner(test_lfu());
        assert!(cache.get(1).is_none());
        cache.put(1, table(1, 2));
        cache.put(2, table(2, 1));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.version(), 2);
        assert_eq!(cache.get(1).expect("table").version, 2);
    }

    fn cache() -> Cache {
        Cache::with_cache(StatsCache::from_inner(test_lfu()))
    }

    fn replacement(tables: &[Arc<Table>]) -> Arc<StatsCache> {
        let cache = StatsCache::from_inner(test_lfu());
        for table in tables {
            cache.put(table.hist_coll.physical_id, Arc::clone(table));
        }
        cache.wait_for_async_updates();
        Arc::new(cache)
    }

    fn update(updated: Vec<Arc<Table>>) -> CacheUpdate {
        CacheUpdate { updated, ..CacheUpdate::default() }
    }

    /// What a statement reads of `id`: the object the cache holds.
    fn statement_reads(cache: &Cache, id: i64) -> Option<Arc<Table>> {
        let read = cache.with_loaded_table(id, Arc::clone);
        if let Some(read) = &read {
            assert!(Arc::ptr_eq(read, &cache.get(id).expect("the cache holds what statements read")));
        }
        read
    }

    #[test]
    fn source_stats_cache_get_nil_failpoint_forces_a_miss() {
        let cache = cache();
        cache.put_tables(vec![table(1, 7)]);
        assert!(cache.get(1).is_some());
        assert!(cache.contains_table(1));
        assert!(!cache.contains_table(2));

        tidb_failpoint::enable("github.com/pingcap/tidb/pkg/statistics/handle/cache/StatsCacheGetNil", "return").expect("enable StatsCacheGetNil");
        assert!(cache.get(1).is_none());
        assert!(!cache.contains_table(1));
        tidb_failpoint::disable("github.com/pingcap/tidb/pkg/statistics/handle/cache/StatsCacheGetNil");
        assert!(cache.get(1).is_some());
        assert!(cache.contains_table(1));
    }

    #[test]
    fn source_cache_replace_closes_the_replaced_cache() {
        let cache = cache();
        cache.put_tables(vec![table(1, 2), table(2, 2)]);
        assert_eq!(cache.max_table_stats_version(), 2);
        let (held_cache, held_tables) = (cache.inner.load_full(), cache.loaded_tables());
        cache.replace(replacement(&[table(1, 3)]));

        // Go `replace` closes the old cache: a reader still holding it keeps
        // its version, but the LFU released its tables. A statement that
        // began before keeps the tables it reads.
        assert_eq!(held_cache.version(), 2);
        assert!(held_cache.get(1).is_none());
        assert_eq!(held_tables[&1].version, 2);
        assert_eq!(cache.max_table_stats_version(), 3);
        assert_eq!(statement_reads(&cache, 1).unwrap().version, 3);
        assert!(statement_reads(&cache, 2).is_none());
    }

    #[test]
    fn statements_read_what_each_change_left_in_the_cache() {
        let cache = cache();
        cache.update_stats_cache(update(vec![table(1, 10), table(2, 20)]));
        assert_eq!(cache.max_table_stats_version(), 20);
        assert_eq!(statement_reads(&cache, 1).unwrap().version, 10);

        // ANALYZE's own update does not move the version of the cache.
        cache.update_stats_cache(CacheUpdate {
            updated: vec![table(3, 30)],
            deleted: vec![2],
            options: UpdateOptions { skip_move_forward: true },
        });
        assert_eq!(cache.max_table_stats_version(), 20);
        assert_eq!(cache.loaded_tables().keys().copied().collect::<Vec<_>>(), [1, 3]);

        assert!(cache.update_table(1, CopyIntent::MetaOnly, |table| {
            table.version = 11;
            Ok(())
        }));
        assert_eq!(statement_reads(&cache, 1).unwrap().version, 11);
        assert!(cache.update_table(1, CopyIntent::MetaOnly, |_| Err(true)));
        assert!(!cache.update_table(1, CopyIntent::MetaOnly, |_| Err(false)));
        assert_eq!(statement_reads(&cache, 1).unwrap().version, 11);
        assert!(!cache.update_table(9, CopyIntent::MetaOnly, |_| Ok(())));

        // Nothing changed: the index in force stays.
        let index = cache.loaded_tables();
        cache.trigger_evict();
        assert!(Arc::ptr_eq(&index, &cache.loaded_tables()));

        cache.clear();
        assert!(cache.loaded_tables().is_empty());
        assert_eq!(cache.max_table_stats_version(), 0);
    }

    /// Two writers of different tables: neither loses the other's.
    #[test]
    fn concurrent_changes_keep_each_others_tables() {
        let cache = cache();
        tidb_goruntime::thread::scope(|scope| {
            for writer in 0..4 {
                let cache = &cache;
                scope.spawn(move || {
                    for id in 0..25 {
                        cache.update_stats_cache(update(vec![table(writer * 100 + id, 1)]));
                    }
                });
            }
        });
        assert_eq!(cache.loaded_tables().len(), 100);
    }

    /// An eviction replaces a table with a copy without its column and index
    /// statistics, and that copy is what statements read next. Bringing the
    /// statements' index up to date is no use of a table: however often it
    /// happened, the table is evicted.
    #[test]
    fn an_eviction_reaches_the_statements() {
        let cache = cache();
        cache.put_tables((0..100).map(|id| table(id, 10)).collect());
        let whole = || {
            let loaded = cache.loaded_tables();
            loaded.values().filter(|table| table.memory_usage().total_tracking_mem_usage() > 0).count()
        };
        // More reads than the LFU buffers before it counts them.
        for _ in 0..10 {
            cache.trigger_evict();
        }
        assert_eq!(whole(), 100);

        // Room for three tables, each of 8 bytes and the LFU's own 56.
        cache.set_stats_cache_capacity(200);
        cache.wait_for_async_updates();
        // What the evictions themselves queued.
        cache.wait_for_async_updates();
        cache.trigger_evict();
        assert_eq!(cache.loaded_tables().len(), 100);
        assert!(whole() <= 3, "{} tables keep their statistics", whole());
        for id in 0..100 {
            statement_reads(&cache, id).expect("an evicted table stays");
        }
    }

    /// Go `Handle.getStatsByPhysicalID`: a miss caches `PseudoTable` under
    /// the physical ID -- never for a temporary or system table, nor for a
    /// partitioned table once the cache holds 64 -- and statements still
    /// read the table as pseudo.
    #[test]
    fn a_miss_caches_go_pseudo_table_outside_the_statement_index() {
        let info = TableInfo {
            id: 1,
            columns: vec![tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            }]
            .into(),
            ..TableInfo::default()
        };
        let pseudo = || tidb_stats::pseudo_table(&info, false, true);

        let shared = cache();
        assert!(shared.get_physical_table_stats(5, false, false, pseudo).is_none());
        assert!(shared.get(5).is_none());
        assert!(shared.get_physical_table_stats(5, false, true, pseudo).is_none());
        let cached = shared.cached_pseudo_table(5).expect("the miss caches PseudoTable");
        assert_eq!(cached.hist_coll.physical_id, 5);
        assert!(cached.hist_coll.get_column(1).is_some());
        assert!(shared.loaded_tables().is_empty());
        // A later miss finds the cached object and caches nothing new.
        assert!(shared.get_physical_table_stats(5, false, true, pseudo).is_none());
        assert!(Arc::ptr_eq(&shared.get(5).unwrap(), &cached));

        let full = cache();
        full.put_tables((100..164).map(|id| table(id, 1)).collect());
        assert!(full.get_physical_table_stats(7, true, true, pseudo).is_none());
        assert!(full.get(7).is_none());
        assert!(full.get_physical_table_stats(7, false, true, pseudo).is_none());
        assert!(full.get(7).is_some());
    }

    /// A statement caches a new table's `PseudoTable` and ANALYZE writes the
    /// real statistics right after it: the second write finds the first one
    /// still queued for admission, and the LFU then keeps the first (Go
    /// ristretto does the same). In test builds an update waits until it is
    /// admitted, so a test reads what the last ANALYZE wrote.
    #[test]
    fn an_analyze_right_after_a_miss_is_what_statements_read() {
        let info = TableInfo::default();
        let cache = cache();
        for id in 1..=200 {
            assert!(cache
                .get_physical_table_stats(id, false, true, || tidb_stats::pseudo_table(&info, false, true))
                .is_none());
            cache.update_stats_cache(update(vec![table(id, 1)]));
        }
        let stale: Vec<i64> = (1..=200).filter(|id| statement_reads(&cache, *id).is_none()).collect();
        assert!(stale.is_empty(), "tables that lost their ANALYZE: {stale:?}");
    }

    #[test]
    fn source_update_can_skip_version_movement() {
        let cache = StatsCache::from_inner(test_lfu());
        cache.update(&[table(1, 4)], &[], true);
        assert_eq!(cache.version(), 0);
        cache.update(&[table(2, 3)], &[1], false);
        assert_eq!(cache.version(), 3);
        // The LFU applies a set asynchronously (ristretto's set buffer): the
        // queued insert of 1 lands before its queued deletion, so the
        // deletion is only observable once both are applied.
        cache.wait_for_async_updates();
        assert!(cache.get(1).is_none());
    }

    #[test]
    fn source_batch_update_flushes_each_side_at_its_limit() {
        let mut flushed = Vec::new();
        {
            let mut batch = CacheOfBatchUpdate::new(3, |updated: &[Arc<Table>], deleted: &[i64]| {
                flushed.push((
                    updated
                        .iter()
                        .map(|table| table.hist_coll.physical_id)
                        .collect::<Vec<_>>(),
                    deleted.to_vec(),
                ));
            });
            batch.add_to_update(table(1, 0));
            batch.add_to_update(table(2, 0));
            batch.add_to_update(table(3, 0));
            batch.add_to_update(table(4, 0));
            batch.add_to_delete(5);
            batch.add_to_delete(6);
            batch.add_to_delete(7);
            batch.add_to_update(table(8, 0));
            batch.add_to_delete(9);
            batch.flush();
        }
        assert_eq!(
            flushed,
            vec![
                (vec![1, 2, 3], vec![]),
                (vec![4, 8], vec![5, 6, 7]),
                (vec![], vec![9]),
            ]
        );
    }

    #[test]
    fn source_healthy_metrics_use_exact_buckets() {
        for gauge in handle_metrics::stats_healthy_gauges() {
            gauge.set(0.0);
        }
        let cache = StatsCache::from_inner(test_lfu());
        for (id, pseudo, count, modify, analyzed) in [
            (0, false, 2_000, 1_000, 0),
            (1, false, 2_000, 1_100, 1),
            (2, false, 2_000, 920, 1),
            (3, false, 2_000, 200, 1),
            (4, false, 2_000, 0, 1),
            (5, true, 10_000, 0, 0),
            (6, false, 800, 500, 1),
            (7, false, 800, 500, 0),
        ] {
            let mut table = (*table(id, 0)).clone();
            table.hist_coll.pseudo = pseudo;
            table.hist_coll.realtime_count = count;
            table.hist_coll.modify_count = modify;
            table.last_analyze_version = analyzed;
            cache.inner.put(id, Arc::new(table));
        }
        let cache = Cache::with_cache(cache);
        cache.update_stats_healthy_metrics();
        assert_eq!(
            handle_metrics::stats_healthy_gauges().len(),
            handle_metrics::STATS_HEALTHY_BUCKET_COUNT
        );
        assert_eq!(
            handle_metrics::stats_healthy_gauges()
                .into_iter()
                .map(|gauge| gauge.get())
                .collect::<Vec<_>>(),
            vec![3.0, 1.0, 0.0, 0.0, 0.0, 1.0, 1.0, 8.0, 1.0, 1.0]
        );
    }

    #[test]
    fn stats_meta_query_hints_its_index_like_go() {
        assert_eq!(
            stats_meta_query_head(false),
            "SELECT /*+ use_index(mysql.stats_meta, idx_ver) */ version, table_id, modify_count, count, snapshot, last_stats_histograms_version from mysql.stats_meta where version > %? "
        );
        assert_eq!(
            stats_meta_query_head(true),
            "SELECT /*+ use_index(mysql.stats_meta, tbl) */ version, table_id, modify_count, count, snapshot, last_stats_histograms_version from mysql.stats_meta where version > %? "
        );
    }
}
