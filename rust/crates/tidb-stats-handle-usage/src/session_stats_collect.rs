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

//! Go `pkg/statistics/handle/usage/session_stats_collect.go`: the deltas and
//! the column usage the sessions collect, and their dump into
//! `mysql.stats_meta` and `mysql.column_stats_usage`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use tidb_goruntime::sync::Mutex;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::TableItemID;
use tidb_sqlescape::{must_escape_sql_text, SqlArg};
use tidb_sqlexec::SqlExecError;
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_stats_handle_storage::update::{self, DeltaUpdate};
use tidb_stats_handle_util::{exec_rows, StatsSessionContext, FLAG_WRAP_TXN};
use tidb_terror::MysqlError;
use tidb_variable::table_delta::{TableDelta, TableDeltaMap};

use crate::Tracker;

const DEFAULT_DUMP_STATS_DELTA_RATIO: f64 = 1.0 / 10_000.0;
const DEFAULT_DUMP_STATS_MAX_DURATION: Duration = Duration::from_secs(60 * 60);
static DUMP_STATS_DELTA_RATIO: AtomicU64 = AtomicU64::new(DEFAULT_DUMP_STATS_DELTA_RATIO.to_bits());
static DUMP_STATS_MAX_DURATION: Mutex<Duration> = Mutex::new(DEFAULT_DUMP_STATS_MAX_DURATION);
/// Go `colStatsUsageLastUsedThrottleInterval`.
const COL_STATS_USAGE_LAST_USED_THROTTLE_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(12 * 60 * 60);
/// Go `batchInsertSize`.
const BATCH_INSERT_SIZE: usize = 2_048;
/// Go `dumpDeltaBatchSize`.
const DUMP_DELTA_BATCH_SIZE: usize = 100_000;

/// Go `statsUsageImpl.dumpStatsDeltaToKV`'s lock and partition expansion.
fn prepare_delta_updates(
    mut updates: Vec<DeltaUpdate>,
    parent_table_id: impl Fn(i64) -> Option<i64>,
    locked_tables: &HashSet<i64>,
) -> Vec<DeltaUpdate> {
    let original_len = updates.len();
    for index in 0..original_len {
        if updates[index].delta.count == 0 {
            continue;
        }
        if let Some(parent_id) = parent_table_id(updates[index].table_id) {
            let table_locked = locked_tables.contains(&parent_id);
            let partition_locked = locked_tables.contains(&updates[index].table_id);
            updates[index].is_locked = table_locked || partition_locked;
            if !table_locked && !partition_locked {
                updates.push(DeltaUpdate {
                    table_id: parent_id,
                    delta: updates[index].delta,
                    is_locked: false,
                });
            }
        } else {
            updates[index].is_locked = locked_tables.contains(&updates[index].table_id);
        }
    }
    if updates.len() > original_len {
        updates.sort_unstable_by_key(|update| update.table_id);
    }
    updates
}


/// Go `StatsUsage`.
#[derive(Default)]
pub struct StatsUsage {
    usage: Mutex<HashMap<TableItemID, SystemTime>>,
}

impl StatsUsage {
    /// Go `NewStatsUsage`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `StatsUsage.Reset`.
    pub fn reset(&self) {
        self.usage
            .lock()
            .expect("column stats usage lock poisoned")
            .clear();
    }

    /// Go `StatsUsage.GetUsageAndReset`.
    pub fn get_usage_and_reset(&self) -> HashMap<TableItemID, SystemTime> {
        std::mem::take(&mut *self.usage.lock().expect("column stats usage lock poisoned"))
    }

    /// Go `StatsUsage.Merge`.
    pub fn merge(&self, incoming: HashMap<TableItemID, SystemTime>) {
        if incoming.is_empty() {
            return;
        }
        let mut values = self.usage.lock().expect("column stats usage lock poisoned");
        for (id, incoming) in incoming {
            let current = values.entry(id).or_insert(incoming);
            if *current < incoming {
                *current = incoming;
            }
        }
    }

    /// Go `StatsUsage.MergeRawData`.
    pub fn merge_raw_data(
        &self,
        items: impl IntoIterator<Item = TableItemID>,
        update_time: SystemTime,
    ) {
        let mut values = self.usage.lock().expect("column stats usage lock poisoned");
        for item in items {
            debug_assert!(
                !item.is_index,
                "predicate column should only be table column"
            );
            let current = values.entry(item).or_insert(update_time);
            if *current < update_time {
                *current = update_time;
            }
        }
    }
}

/// Go `SessionStatsItem`.
pub struct SessionStatsItem {
    state: Mutex<SessionStatsItemState>,
}

struct SessionStatsItemState {
    mapper: tidb_variable::table_delta::TableDeltas,
    stats_usage: StatsUsage,
    deleted: bool,
}

impl SessionStatsItem {
    fn new() -> Self {
        Self {
            state: Mutex::new(SessionStatsItemState {
                mapper: Default::default(),
                stats_usage: StatsUsage::new(),
                deleted: false,
            }),
        }
    }

    /// Go `SessionStatsItem.Delete`.
    pub fn delete(&self) {
        self.state
            .lock()
            .expect("session stats lock poisoned")
            .deleted = true;
    }

    /// Go `SessionStatsItem.Update`.
    pub fn update(&self, id: i64, delta: i64, count: i64) {
        debug_assert!(id > 0, "table ID should be greater than 0");
        let mut state = self.state.lock().expect("session stats lock poisoned");
        let item = state.mapper.entry(id).or_default();
        item.delta = item.delta.wrapping_add(delta);
        item.count = item.count.wrapping_add(count);
    }

    /// Go `SessionStatsItem.UpdateColStatsUsage`.
    pub fn update_col_stats_usage(
        &self,
        items: impl IntoIterator<Item = TableItemID>,
        update_time: SystemTime,
    ) {
        let state = self.state.lock().expect("session stats lock poisoned");
        state.stats_usage.merge_raw_data(items, update_time);
    }

    fn sweep_into(&self, delta: &TableDeltaMap, usage: &StatsUsage) -> bool {
        let (mapper, stats_usage, deleted) = {
            let mut state = self.state.lock().expect("session stats lock poisoned");
            (
                std::mem::take(&mut state.mapper),
                state.stats_usage.get_usage_and_reset(),
                state.deleted,
            )
        };
        delta.merge(mapper);
        usage.merge(stats_usage);
        deleted
    }
}

/// Go `SessionStatsList`.
pub struct SessionStatsList {
    table_delta: TableDeltaMap,
    stats_usage: StatsUsage,
    sessions: Mutex<Vec<Arc<SessionStatsItem>>>,
}

impl SessionStatsList {
    /// Go `NewSessionStatsList`.
    pub fn new() -> Self {
        Self {
            table_delta: TableDeltaMap::new(),
            stats_usage: StatsUsage::new(),
            sessions: Mutex::new(Vec::new()),
        }
    }

    /// Go `SessionStatsList.NewSessionStatsItem`.
    pub fn new_session_stats_item(&self) -> Arc<SessionStatsItem> {
        let item = Arc::new(SessionStatsItem::new());
        self.sessions
            .lock()
            .expect("session stats list lock poisoned")
            .push(Arc::clone(&item));
        item
    }

    /// Go `SessionStatsList.SweepSessionStatsList`.
    pub fn sweep_session_stats_list(&self) {
        self.sessions
            .lock()
            .expect("session stats list lock poisoned")
            .retain(|item| !item.sweep_into(&self.table_delta, &self.stats_usage));
    }

    /// Go `SessionStatsList.SessionTableDelta`.
    pub const fn session_table_delta(&self) -> &TableDeltaMap {
        &self.table_delta
    }

    /// Go `SessionStatsList.SessionStatsUsage`.
    pub const fn session_stats_usage(&self) -> &StatsUsage {
        &self.stats_usage
    }

    /// Go `SessionStatsList.ResetSessionStatsList`.
    pub fn reset_session_stats_list(&self) {
        self.sessions
            .lock()
            .expect("session stats list lock poisoned")
            .clear();
        self.table_delta.reset();
        self.stats_usage.reset();
    }

    /// Starts Go `DumpColStatsUsageToKV`'s sweep-and-reset phase.
    fn begin_column_stats_usage_dump(&self) -> ColumnStatsUsageDump<'_> {
        self.sweep_session_stats_list();
        ColumnStatsUsageDump {
            target: &self.stats_usage,
            usage: self.stats_usage.get_usage_and_reset(),
        }
    }

    /// Starts Go `DumpStatsDeltaToKV`'s sweep-and-reset phase.
    fn begin_table_delta_dump(&self) -> TableDeltaDump<'_> {
        self.sweep_session_stats_list();
        TableDeltaDump {
            target: &self.table_delta,
            delta: self.table_delta.get_delta_and_reset(),
        }
    }
}

impl Default for SessionStatsList {
    fn default() -> Self {
        Self::new()
    }
}

/// Go `DumpColStatsUsageToKV`'s reset map and deferred merge.
struct ColumnStatsUsageDump<'a> {
    target: &'a StatsUsage,
    usage: HashMap<TableItemID, SystemTime>,
}

impl Drop for ColumnStatsUsageDump<'_> {
    fn drop(&mut self) {
        self.target.merge(std::mem::take(&mut self.usage));
    }
}

/// Go `DumpStatsDeltaToKV`'s reset map and deferred merge.
struct TableDeltaDump<'a> {
    target: &'a TableDeltaMap,
    delta: tidb_variable::table_delta::TableDeltas,
}

impl TableDeltaDump<'_> {
    /// Go `collectPendingStatsDeltaTableIDs`.
    fn collect_pending_stats_delta_table_ids(&self, target_table_ids: &[i64]) -> Vec<i64> {
        let mut table_ids = if target_table_ids.is_empty() {
            self.delta.keys().copied().collect::<Vec<_>>()
        } else {
            let mut seen = std::collections::HashSet::with_capacity(target_table_ids.len());
            target_table_ids
                .iter()
                .copied()
                .filter(|id| seen.insert(*id) && self.delta.contains_key(id))
                .collect()
        };
        table_ids.sort_unstable();
        table_ids
    }

    /// One pending table's delta, its zero `InitTime` initialized to `now`.
    fn initialize_time(&mut self, table_id: i64, now: SystemTime) -> TableDelta {
        let item = self.delta.entry(table_id).or_default();
        item.init_time.get_or_insert(now);
        *item
    }
}

impl Drop for TableDeltaDump<'_> {
    fn drop(&mut self) {
        self.target.merge(std::mem::take(&mut self.delta));
    }
}

#[must_use]
fn dump_stats_delta_ratio() -> f64 {
    f64::from_bits(DUMP_STATS_DELTA_RATIO.load(Ordering::Relaxed))
}

/// Sets Go `DumpStatsDeltaRatio`, for tests.
pub fn set_dump_stats_delta_ratio_for_test(value: f64) {
    DUMP_STATS_DELTA_RATIO.store(value.to_bits(), Ordering::Relaxed);
}

/// Go `dumpStatsMaxDuration`.
#[must_use]
fn dump_stats_max_duration() -> Duration {
    *DUMP_STATS_MAX_DURATION
        .lock()
        .expect("dump stats duration lock poisoned")
}

/// Go `SetDumpStatsMaxDurationForTest`.
pub fn set_dump_stats_max_duration_for_test(value: Duration) {
    *DUMP_STATS_MAX_DURATION
        .lock()
        .expect("dump stats duration lock poisoned") = value;
}

/// Go `TimeCostRecorderForTest`: collects per-batch timings when a test
/// provides one.
pub trait TimeCostRecorderForTest {
    /// Go `Record`.
    fn record(&self, duration: Duration);
}

impl Tracker {
    /// Go `Tracker.NewSessionStatsItem`.
    pub fn new_session_stats_item(&self) -> Arc<SessionStatsItem> {
        self.session_stats.new_session_stats_item()
    }

    /// Go `Tracker.ResetSessionStatsList`.
    pub fn reset_session_stats_list(&self) {
        self.session_stats.reset_session_stats_list();
    }

    /// Go `Tracker.needDumpStatsDelta`:
    /// 1. no, for a table that does not exist, a memory or a system table;
    /// 2. yes, when `force_dump`;
    /// 3. yes, when the delta was not dumped in the past hour;
    /// 4. yes, when the table has no statistics or no rows, or its modified
    ///    share exceeds `DumpStatsDeltaRatio`.
    fn need_dump_stats_delta(
        &self,
        is: &SessionExtendedInfoSchema,
        force_dump: bool,
        id: i64,
        item: TableDelta,
        current_time: SystemTime,
    ) -> bool {
        let Some(db) = is
            .schema_name_by_table_id(id)
            .or_else(|| is.schema_name_by_table_id(is.parent_table_id(id)?))
        else {
            return false;
        };
        if tidb_metadef::is_mem_or_sys_db(&db.to_lowercase()) {
            return false;
        }
        if force_dump {
            return true;
        }
        let init_time = item.init_time.unwrap_or(current_time);
        if current_time.duration_since(init_time).is_ok_and(|elapsed| elapsed > dump_stats_max_duration()) {
            return true;
        }
        // Not `get_physical_table_stats`, which would make a pseudo table.
        self.table_stats.get_non_pseudo_physical_table_stats(id).is_none_or(|table| {
            let count = table.hist_coll.realtime_count;
            count == 0 || item.count as f64 / count as f64 > dump_stats_delta_ratio()
        })
    }

    /// Go `Tracker.DumpStatsDeltaToKV`: sweeps the whole list and updates the
    /// global map, then dumps the selected tables' deltas to KV: all that
    /// `table_ids` names, or every one when it is empty. Without `force_dump`
    /// only the deltas [`Self::need_dump_stats_delta`] picks.
    ///
    /// # Errors
    /// The statement that failed; the deltas not dumped stay pending.
    pub fn dump_stats_delta_to_kv(&self, force_dump: bool, table_ids: &[i64]) -> Result<(), MysqlError> {
        dump_with_recover("DumpStatsDeltaToKV", |seconds| tidb_stats_handle_metrics::STATS_DELTA_UPDATE_HISTOGRAM.observe(seconds), || {
            let start = Instant::now();
            let mut pending = self.session_stats.begin_table_delta_dump();
            warn_if_too_slow("Sweeping session list is too slow", pending.delta.len(), start.elapsed());
            let table_ids = pending.collect_pending_stats_delta_table_ids(table_ids);
            for batch in table_ids.chunks(DUMP_DELTA_BATCH_SIZE) {
                self.dump_stats_delta_batch(&mut pending, force_dump, batch)?;
            }
            Ok(())
        })
    }

    /// One batch of [`Self::dump_stats_delta_to_kv`], one transaction.
    fn dump_stats_delta_batch(
        &self,
        pending: &mut TableDeltaDump<'_>,
        force_dump: bool,
        batch_table_ids: &[i64],
    ) -> Result<(), MysqlError> {
        let mut batch_updates = Vec::new();
        let batch_time = SystemTime::now();
        let batch_start = Instant::now();
        self.pool.call_with_sctx(
            &mut |sctx| {
                let is = sctx.get_latest_info_schema();
                batch_updates.clear();
                for &id in batch_table_ids {
                    let item = pending.initialize_time(id, batch_time);
                    if self.need_dump_stats_delta(&is, force_dump, id, item, batch_time) {
                        batch_updates.push(DeltaUpdate { table_id: id, delta: item, is_locked: false });
                    }
                }
                warn_if_too_slow("Collecting batch updates is too slow", batch_updates.len(), batch_start.elapsed());
                if batch_updates.is_empty() {
                    return Ok(());
                }
                tidb_failpoint::inject_call(
                    "github.com/pingcap/tidb/pkg/statistics/handle/usage/beforeDumpStatsDeltaToKV",
                    &mut (),
                );
                batch_updates = self.dump_stats_delta_updates(&is, sctx, std::mem::take(&mut batch_updates))?;
                warn_if_too_slow("Dumping batch updates is too slow", batch_updates.len(), batch_start.elapsed());
                Ok(())
            },
            &[FLAG_WRAP_TXN],
        )?;
        // After the commit, so a batch that failed to commit stays pending.
        for update in &batch_updates {
            pending.delta.remove(&update.table_id);
        }
        let unlocked_table_ids: Vec<i64> =
            batch_updates.iter().filter(|update| !update.is_locked).map(|update| update.table_id).collect();
        // The batch wrote its start_ts as the version. If it committed too
        // late, the stats cache on other TiDB nodes may have moved past that
        // version, so write a newer one, as handleSlowStatsSaving does.
        let batch_dur = batch_start.elapsed();
        if unlocked_table_ids.is_empty()
            || !tidb_stats_handle_storage::stats_read_writer::is_stats_meta_write_too_slow(self.lease.lease(), batch_dur)
        {
            return Ok(());
        }
        let update_start = Instant::now();
        let new_version = self.update_stats_meta_ver_for_slow_dump(&unlocked_table_ids);
        let mut fields = vec![
            tidb_log::Field::int("tableCount", unlocked_table_ids.len()),
            tidb_log::Field::duration("dumpDuration", batch_dur),
            tidb_log::Field::duration("updateVersionDuration", update_start.elapsed()),
        ];
        match new_version {
            Err(error) => {
                fields.push(tidb_logutil::zap_error(error));
                tidb_stats_handle_logutil::stats_logger().warn(
                    "Failed to update stats meta version for slow stats delta dump, \
                     the stats cache on other TiDB nodes may miss the delta",
                    &fields,
                );
            }
            Ok(new_version) => {
                fields.push(tidb_log::Field::uint("statsVersion", new_version));
                tidb_stats_handle_logutil::stats_sample_logger()
                    .info("Updated stats meta version for slow stats delta dump", &fields);
            }
        }
        Ok(())
    }

    /// Go `Tracker.updateStatsMetaVerForSlowDump`: the dumped tables'
    /// version moves to a newer TS.
    fn update_stats_meta_ver_for_slow_dump(&self, table_ids: &[i64]) -> Result<u64, MysqlError> {
        let mut stats_version = 0;
        self.pool.call_with_sctx(
            &mut |sctx| {
                // It locks the same rows as a dump, so it takes the buckets first too.
                update::lock_stats_meta_buckets(sctx, table_ids.iter().copied())?;
                stats_version = update::update_stats_meta_ver(sctx, table_ids)?;
                Ok(())
            },
            &[FLAG_WRAP_TXN],
        )?;
        Ok(stats_version)
    }

    /// Go `Tracker.dumpStatsDeltaToKV`: writes the deltas in `sctx`'s
    /// transaction, a partition's to its table's global statistics too, and
    /// a locked table's to its lock. Answers what it wrote, sorted.
    fn dump_stats_delta_updates(
        &self,
        is: &SessionExtendedInfoSchema,
        sctx: &dyn StatsSessionContext,
        updates: Vec<DeltaUpdate>,
    ) -> Result<Vec<DeltaUpdate>, SqlExecError> {
        let stats_version = tidb_stats_handle_util::get_start_ts(sctx)?;
        // Go `s.locks.GetLockedTables`, on a session of its own.
        let mut locked = HashSet::new();
        self.pool.call_with_sctx(
            &mut |sctx| {
                locked = tidb_stats_handle_lockstats::session_stats_lock::query_locked_tables(sctx)?.into_iter().collect();
                Ok(())
            },
            &[],
        )?;
        let updates = prepare_delta_updates(updates, |id| is.parent_table_id(id), &locked);
        // Dumps of the same tables wait for each other here, with no row locked.
        update::lock_stats_meta_buckets(sctx, updates.iter().map(|update| update.table_id))?;
        update::update_stats_meta(sctx, stats_version, &updates)?;
        Ok(updates)
    }

    /// Go `Tracker.DumpColStatsUsageToKV`: sweeps the whole list, updates the
    /// column stats usage map and dumps it to KV.
    ///
    /// # Errors
    /// The statement that failed; every usage stays pending.
    pub fn dump_col_stats_usage_to_kv(&self) -> Result<(), MysqlError> {
        dump_with_recover("DumpColStatsUsageToKV", |seconds| tidb_stats_handle_metrics::STATS_USAGE_UPDATE_HISTOGRAM.observe(seconds), || {
            let mut pending = self.session_stats.begin_column_stats_usage_dump();
            let entries = pending.usage.iter().map(|(item, used_at)| (*item, *used_at)).collect();
            dump_col_stats_usage_entries(self.pool.as_ref(), entries, None)?;
            pending.usage.clear();
            Ok(())
        })
    }
}

/// Go `DumpColStatsUsageEntries`: the insert or update of
/// `mysql.column_stats_usage`, in batches.
///
/// # Errors
/// The batch that failed; the ones before it are written.
pub fn dump_col_stats_usage_entries(
    pool: &dyn StatsSessionPool,
    mut entries: Vec<(TableItemID, SystemTime)>,
    rec: Option<&dyn TimeCostRecorderForTest>,
) -> Result<(), MysqlError> {
    // One order, to reduce the chance of a deadlock.
    entries.sort_unstable_by_key(|(item, _)| (item.table_id, item.id));
    for batch in entries.chunks(BATCH_INSERT_SIZE) {
        pool.call_with_sctx(&mut |sctx| dump_col_stats_usage_batch(sctx, batch, rec), &[])?;
    }
    Ok(())
}

/// Runs a dump under Go's `defer util.Recover(metrics.LabelStats, name, nil,
/// false)`, after which a panicked dump answers no error, and observes how
/// long it took.
fn dump_with_recover(
    name: &str,
    observe: impl FnOnce(f64),
    dump: impl FnOnce() -> Result<(), MysqlError>,
) -> Result<(), MysqlError> {
    let start = Instant::now();
    let mut result = Ok(());
    tidb_util::misc::with_recover("stats", name, || result = dump());
    observe(start.elapsed().as_secs_f64());
    result
}

/// Go `tooSlowThreshold` of a statistics delta dump.
const TOO_SLOW_THRESHOLD: Duration = Duration::from_secs(20);

fn warn_if_too_slow(message: &str, table_count: usize, duration: Duration) {
    if duration > TOO_SLOW_THRESHOLD {
        tidb_stats_handle_logutil::stats_sample_logger()
            .warn(message, &[tidb_log::Field::int("tableCount", table_count), tidb_log::Field::duration("duration", duration)]);
    }
}

/// One batch of Go `DumpColStatsUsageEntries`: a single upsert that advances
/// a stored `last_used_at` only once the throttle interval has passed.
fn dump_col_stats_usage_batch(
    sctx: &dyn StatsSessionContext,
    batch: &[(TableItemID, SystemTime)],
    rec: Option<&dyn TimeCostRecorderForTest>,
) -> Result<(), SqlExecError> {
    let threshold_minutes =
        (COL_STATS_USAGE_LAST_USED_THROTTLE_INTERVAL.as_secs() / 60) as i64;
    let mut sql = String::from(
        "INSERT INTO mysql.column_stats_usage (table_id, column_id, last_used_at) VALUES ",
    );
    for (position, (item, used_at)) in batch.iter().enumerate() {
        // UTC, converted into the session's zone by the statement, so the
        // stored instant is right whatever session runs it.
        let last_used_at = chrono::DateTime::<chrono::Utc>::from(*used_at)
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        sql.push_str(&must_escape_sql_text(
            "(%?, %?, CONVERT_TZ(%?, '+00:00', @@TIME_ZONE))",
            &[
                SqlArg::Signed(item.table_id),
                SqlArg::Signed(item.id),
                SqlArg::from(last_used_at.as_str()),
            ],
        ));
        if position + 1 < batch.len() {
            sql.push(',');
        }
    }
    sql.push_str(&must_escape_sql_text(
        " ON DUPLICATE KEY UPDATE last_used_at = CASE WHEN last_used_at IS NULL OR TIMESTAMPDIFF(MINUTE, last_used_at, VALUES(last_used_at)) >= %? THEN VALUES(last_used_at) ELSE last_used_at END",
        &[SqlArg::Signed(threshold_minutes)],
    ));
    let start = Instant::now();
    exec_rows(sctx, &sql, &[])?;
    let duration = start.elapsed();
    if let Some(rec) = rec {
        rec.record(duration);
    }
    tidb_stats_handle_logutil::stats_sample_logger().debug(
        "column_stats_usage: upsert batch done",
        &[tidb_log::Field::int("batchSize", batch.len()), tidb_log::Field::duration("duration", duration)],
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::AtomicUsize;

    fn column(table_id: i64, column_id: i64) -> TableItemID {
        TableItemID {
            table_id,
            id: column_id,
            is_index: false,
            is_sync_load_failed: false,
        }
    }

    #[test]
    fn session_sweep_merges_deltas_and_latest_column_usage() {
        let sessions = SessionStatsList::new();
        let first = sessions.new_session_stats_item();
        let second = sessions.new_session_stats_item();
        first.update(7, 1, 2);
        second.update(7, -1, 3);

        let old = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let new = SystemTime::UNIX_EPOCH + Duration::from_secs(20);
        first.update_col_stats_usage([column(7, 1)], old);
        second.update_col_stats_usage([column(7, 1)], new);

        sessions.sweep_session_stats_list();
        assert_eq!(
            sessions.session_table_delta().get_delta_and_reset()[&7],
            TableDelta {
                delta: 0,
                count: 5,
                init_time: None,
            }
        );
        assert_eq!(
            sessions.session_stats_usage().get_usage_and_reset()[&column(7, 1)],
            new
        );
    }

    #[test]
    fn deleted_session_is_swept_once() {
        let sessions = SessionStatsList::new();
        let item = sessions.new_session_stats_item();
        item.update(9, 2, 2);
        item.delete();
        sessions.sweep_session_stats_list();
        assert_eq!(sessions.sessions.lock().unwrap().len(), 0);
        assert_eq!(
            sessions.session_table_delta().get_delta_and_reset()[&9].delta,
            2
        );
        sessions.sweep_session_stats_list();
        assert!(sessions
            .session_table_delta()
            .get_delta_and_reset()
            .is_empty());
    }

    #[test]
    fn failed_dump_merges_remaining_data_with_earliest_init_time() {
        let deltas = TableDeltaMap::new();
        let first = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let later = SystemTime::UNIX_EPOCH + Duration::from_secs(20);
        deltas.merge(tidb_variable::table_delta::TableDeltas::from_iter([(
            11,
            TableDelta {
                delta: 1,
                count: 1,
                init_time: Some(first),
            },
        )]));
        let mut pending = TableDeltaDump {
            target: &deltas,
            delta: deltas.get_delta_and_reset(),
        };
        deltas.merge(tidb_variable::table_delta::TableDeltas::from_iter([(
            11,
            TableDelta {
                delta: 1,
                count: 1,
                init_time: Some(later),
            },
        )]));
        assert_eq!(pending.initialize_time(11, later).init_time, Some(first));
        drop(pending);

        assert_eq!(
            deltas.get_delta_and_reset()[&11],
            TableDelta {
                delta: 2,
                count: 2,
                init_time: Some(first),
            }
        );
    }

    #[test]
    fn target_table_ids_are_deduplicated_filtered_and_sorted() {
        let deltas = TableDeltaMap::new();
        deltas.update(3, 1, 1);
        deltas.update(1, 1, 1);
        let pending = TableDeltaDump {
            target: &deltas,
            delta: deltas.get_delta_and_reset(),
        };
        assert_eq!(pending.collect_pending_stats_delta_table_ids(&[3, 2, 3, 1]), vec![1, 3]);
    }

    #[test]
    fn partition_updates_follow_go_lock_and_global_rules() {
        let delta = TableDelta {
            delta: 1,
            count: 1,
            init_time: None,
        };
        let unlocked = prepare_delta_updates(
            vec![DeltaUpdate {
                table_id: 11,
                delta,
                is_locked: false,
            }],
            |id| (id == 11).then_some(10),
            &HashSet::new(),
        );
        assert_eq!(
            unlocked,
            vec![
                DeltaUpdate {
                    table_id: 10,
                    delta,
                    is_locked: false,
                },
                DeltaUpdate {
                    table_id: 11,
                    delta,
                    is_locked: false,
                },
            ]
        );
        let partition_locked = prepare_delta_updates(
            vec![DeltaUpdate {
                table_id: 11,
                delta,
                is_locked: false,
            }],
            |id| (id == 11).then_some(10),
            &HashSet::from([11]),
        );
        assert_eq!(
            partition_locked,
            vec![DeltaUpdate {
                table_id: 11,
                delta,
                is_locked: true,
            }]
        );

        // A partition added after LOCK STATS has no lock row yet. Go treats
        // the parent's logical lock as authoritative, so its first delta
        // creates the physical partition lock row instead of updating global
        // stats_meta. This is how a newly added partition inherits the lock.
        let parent_locked = prepare_delta_updates(
            vec![DeltaUpdate {
                table_id: 12,
                delta,
                is_locked: false,
            }],
            |id| (id == 12).then_some(10),
            &HashSet::from([10]),
        );
        assert_eq!(
            parent_locked,
            vec![DeltaUpdate {
                table_id: 12,
                delta,
                is_locked: true,
            }]
        );
    }

    /// Runs the callers' closures never, and fails the call `fails_at`.
    struct CountingPool {
        calls: AtomicUsize,
        fails_at: usize,
    }

    impl StatsSessionPool for CountingPool {
        fn call_with_sctx(
            &self,
            _f: &mut dyn FnMut(&dyn StatsSessionContext) -> Result<(), SqlExecError>,
            _flags: &[i32],
        ) -> Result<(), MysqlError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == self.fails_at {
                return Err(MysqlError::unknown("second batch failed"));
            }
            Ok(())
        }
    }

    struct NoStats;

    impl tidb_stats_handle_types::stats_cache::NonPseudoPhysicalTableStatsGetter for NoStats {
        fn get_non_pseudo_physical_table_stats(&self, _physical_id: i64) -> Option<Arc<tidb_stats::Table>> {
            None
        }
    }

    /// Go clears the usage map once every batch is written.
    #[test]
    fn a_failed_later_batch_keeps_every_column_usage() {
        let pool = Arc::new(CountingPool { calls: AtomicUsize::new(0), fails_at: 1 });
        let lease = Arc::new(tidb_stats_handle_util::LeaseHolder::new(Duration::ZERO));
        let tracker = Tracker::new(Arc::clone(&pool) as _, lease, Arc::new(NoStats));
        let columns = i64::try_from(BATCH_INSERT_SIZE).unwrap() + 1;
        let used_at = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        tracker.new_session_stats_item().update_col_stats_usage((1..=columns).map(|id| column(1, id)), used_at);

        let calls = || pool.calls.swap(0, Ordering::SeqCst);
        assert_eq!(tracker.dump_col_stats_usage_to_kv().unwrap_err().message, "second batch failed");
        assert_eq!(calls(), 2);
        // The retry fails too, at its second batch: both are there again.
        assert!(tracker.dump_col_stats_usage_to_kv().is_err());
        pool.calls.store(2, Ordering::SeqCst);
        tracker.dump_col_stats_usage_to_kv().unwrap();
        assert_eq!(calls(), 4);
        tracker.dump_col_stats_usage_to_kv().unwrap();
        assert_eq!(calls(), 0, "nothing is pending");
    }
}
