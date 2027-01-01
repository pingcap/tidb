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

//! Go `pkg/statistics/handle/storage/stats_read_writer.go`: the statistics
//! handle's saves, each Go's `storage` statements on a session of its pool
//! inside one pessimistic transaction (`util.CallWithSCtx(SPool(), ...,
//! util.FlagWrapTxn)`).

use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use tidb_gocontext::Context;
use tidb_goruntime::sync::Mutex;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_datatype::{parse_time, Time, TimeType, MAX_FSP};
use tidb_log::Field;
use tidb_model::{TableInfo, TableItemID};
use tidb_stats::Table;
use tidb_sqlexec::SqlExecError;
use tidb_stats_handle_usage_predicatecolumn::cluster_predicate_column::ColStatsTimeInfo;
use tidb_stats_handle_usage_predicatecolumn::predicate_column::save_column_stats_usage_for_table;
use tidb_stats_handle_util::{LeaseHolder, StatsSessionContext, FLAG_WRAP_TXN};
use tidb_stats_util::{JsonPredicateColumn, JsonTable, TIDB_GLOBAL_STATS};
use tidb_terror::MysqlError;

use crate::cluster_stats_load::ClusterStatsItem;
use crate::gc;
use crate::json::table_stats_from_json;
use crate::save::{self, AnalyzeResults};
use tidb_stats_handle_types::{stats_cache::{AnalyzeVersionChecker, PhysicalTableStatsGetter}, MetaUpdate, PartitionStatisticLoadTask};
use crate::update;

/// Go `statsHandler.SPool()` with `util.CallWithSCtx`: `f` runs on one of
/// the pool's statistics sessions, and a statement's error keeps its MySQL
/// identity.
pub trait StatsSessionPool: Send + Sync {
    /// Go `util.CallWithSCtx(pool, f, flags...)`.
    fn call_with_sctx(
        &self,
        f: &mut dyn FnMut(&dyn StatsSessionContext) -> Result<(), SqlExecError>,
        flags: &[i32],
    ) -> Result<(), MysqlError>;
}

/// Go `AnalyzeStorage`: reads the stats of ANALYZE in the storage, for a
/// session that has no stats cache.
pub struct AnalyzeStorage {
    pool: Arc<dyn StatsSessionPool>,
    lease: Arc<LeaseHolder>,
}

/// Go `NewAnalyzeStorage`: an [`AnalyzeStorage`] that runs its SQL in the
/// sessions of `pool`.
#[must_use]
pub fn new_analyze_storage(pool: Arc<dyn StatsSessionPool>, lease: Arc<LeaseHolder>) -> AnalyzeStorage {
    AnalyzeStorage { pool, lease }
}

impl PhysicalTableStatsGetter for AnalyzeStorage {
    /// Pseudo stats (`None`) when the storage has none, as with a cache, and
    /// when the read fails, as the interface has no error.
    fn get_physical_table_stats(&self, physical_id: i64, table: &TableInfo, _db: &str) -> Option<Arc<Table>> {
        let mut stats = None;
        let read = self.pool.call_with_sctx(
            &mut |sctx| {
                stats = crate::read::table_stats_from_storage(sctx, 0, table, physical_id, false, self.lease.lease(), None)?;
                Ok(())
            },
            &[FLAG_WRAP_TXN],
        );
        if let Err(error) = read {
            tidb_stats_handle_logutil::stats_logger().warn(
                "failed to read table stats",
                &[
                    tidb_log::Field::int("physicalID", physical_id),
                    tidb_logutil::zap_error(&error.message),
                ],
            );
        }
        stats.map(Arc::new)
    }
}

impl AnalyzeVersionChecker for AnalyzeStorage {
    /// Go `AnalyzeVersionMatches`: reads all the versions in two queries. A
    /// failed read is an error, because a false match can keep stats of
    /// another version in the partitions or columns that ANALYZE skips.
    fn analyze_version_matches(&self, physical_ids: &[i64], requested_version: i64) -> Result<bool, MysqlError> {
        let mut versions = HashMap::new();
        self.pool.call_with_sctx(
            &mut |sctx| {
                versions = crate::read::analyzed_stats_versions(sctx, physical_ids)?;
                Ok(())
            },
            &[FLAG_WRAP_TXN],
        )?;
        Ok(physical_ids.iter().all(|id| versions.get(id).is_none_or(|version| *version == requested_version)))
    }
}

/// One `util.CallWithSCtx(..., util.FlagWrapTxn)` returning `f`'s version.
fn wrap_txn(
    pool: &dyn StatsSessionPool,
    mut f: impl FnMut(&dyn StatsSessionContext) -> Result<u64, SqlExecError>,
) -> Result<u64, MysqlError> {
    let mut stats_ver = 0;
    pool.call_with_sctx(
        &mut |sctx| {
            stats_ver = f(sctx)?;
            Ok(())
        },
        &[FLAG_WRAP_TXN],
    )?;
    Ok(stats_ver)
}

/// Go `statsReadWriter.SaveAnalyzeResultToStorage`: the save and, when it
/// versioned the table, its `handleSlowStatsSaving`. Answers the save's
/// `statsVer` (0: a newer analysis was saved first), which this port's
/// ANALYZE report carries.
pub fn save_analyze_result_to_storage(
    pool: &dyn StatsSessionPool,
    lease: Duration,
    results: &AnalyzeResults,
    analyze_snapshot: bool,
) -> Result<u64, MysqlError> {
    let start = Instant::now();
    let stats_ver = wrap_txn(pool, |sctx| {
        save::save_analyze_result_to_storage(sctx, results, analyze_snapshot)
    })?;
    if stats_ver != 0 {
        handle_slow_stats_saving(pool, lease, results.table_id.get_statistics_id(), start)?;
    }
    Ok(stats_ver)
}

/// Go `statsReadWriter.SaveColOrIdxStatsToStorage`; answers the save's
/// `statsVer`, as [`save_analyze_result_to_storage`] does.
#[allow(clippy::too_many_arguments)]
pub fn save_col_or_idx_stats_to_storage(
    pool: &dyn StatsSessionPool,
    lease: Duration,
    table_id: i64,
    count: i64,
    modify_count: i64,
    item: &ClusterStatsItem,
    stats_version: i64,
    update_analyze_time: bool,
) -> Result<u64, MysqlError> {
    let start = Instant::now();
    let stats_ver = wrap_txn(pool, |sctx| {
        save::save_col_or_idx_stats_to_storage(
            sctx,
            table_id,
            count,
            modify_count,
            item,
            stats_version,
            update_analyze_time,
        )
    })?;
    if stats_ver != 0 {
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/statistics/handle/storage/afterSaveColOrIdxStatsToStorage",
            &mut (table_id, i64::from(item.is_index)),
        );
        handle_slow_stats_saving(pool, lease, table_id, start)?;
    }
    Ok(stats_ver)
}

/// Go `handleSlowStatsSaving`'s version bump
/// (`UpdateStatsMetaVerAndLastHistUpdateVer` in its own transaction).
fn update_stats_meta_ver_and_last_hist_update_ver(
    pool: &dyn StatsSessionPool,
    physical_id: i64,
) -> Result<u64, MysqlError> {
    wrap_txn(pool, |sctx| {
        let mut result = update::update_stats_meta_ver_and_last_hist_update_ver(sctx, physical_id);
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/statistics/handle/storage/failToSaveStats", |value| {
            if value.bool() {
                result = Err("mock update stats meta version failed".into());
            }
        });
        result
    })
}

/// Go `IsStatsMetaWriteTooSlow`: whether a `stats_meta` write that took
/// `elapsed` can be missed by the stats cache Update of other TiDB nodes,
/// which looks back only `LeaseOffset * lease` from its newest version. A
/// disabled lease (unit tests set it below zero) never is.
#[must_use]
pub fn is_stats_meta_write_too_slow(lease: Duration, elapsed: Duration) -> bool {
    lease > Duration::ZERO && elapsed >= lease.saturating_mul(tidb_stats_handle_util::LEASE_OFFSET)
}

/// Go `statsReadWriter.handleSlowStatsSaving`: a slow save re-versions the
/// table's `stats_meta` so other nodes do not miss it.
pub fn handle_slow_stats_saving(
    pool: &dyn StatsSessionPool,
    lease: Duration,
    table_id: i64,
    start: Instant,
) -> Result<(), MysqlError> {
    let elapsed = start.elapsed();
    let mut is_load_interval_exceeded = is_stats_meta_write_too_slow(lease, elapsed);
    // Use failpoint to simulate slow saving.
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/statistics/handle/storage/slowStatsSaving", |value| {
        if value.bool() {
            is_load_interval_exceeded = true;
        }
    });
    if !is_load_interval_exceeded {
        return Ok(());
    }
    let logger = tidb_stats_handle_logutil::stats_logger();
    logger.warn(
        "Update stats cache is too slow",
        &[
            Field::duration("duration", elapsed),
            Field::int("physicalID", table_id),
        ],
    );
    match update_stats_meta_ver_and_last_hist_update_ver(pool, table_id) {
        Ok(stats_ver) => {
            logger.info(
                "Successfully updated stats meta version for slow saving",
                &[
                    Field::uint("statsVer", stats_ver),
                    Field::int("physicalID", table_id),
                ],
            );
            Ok(())
        }
        Err(error) => {
            logger.error(
                "Failed to update stats meta version for slow saving, the stats cache on other TiDB nodes may be inconsistent",
                &[
                    Field::int("physicalID", table_id),
                    tidb_logutil::zap_error(error.to_string()),
                ],
            );
            Err(error.annotate(
                "failed to update stats meta version while saving statistics; the system may be too busy; please retry the operation later",
            ))
        }
    }
}

/// Go `statsGCImpl.DeleteTableStatsFromKV`.
pub fn delete_table_stats_from_kv(
    pool: &dyn StatsSessionPool,
    stats_ids: &[i64],
    soft: bool,
) -> Result<(), MysqlError> {
    wrap_txn(pool, |sctx| {
        gc::delete_table_stats_from_kv(sctx, stats_ids, soft)?;
        Ok(0)
    })
    .map(|_| ())
}

/// Go `statsReadWriter.SaveMetaToStorage`.
pub fn save_meta_to_storage(
    pool: &dyn StatsSessionPool,
    refresh_last_hist_ver: bool,
    meta_updates: &[MetaUpdate],
) -> Result<(), MysqlError> {
    wrap_txn(pool, |sctx| {
        save::save_meta_to_storage(sctx, refresh_last_hist_ver, meta_updates)?;
        Ok(0)
    })
    .map(|_| ())
}

/// Go `TestLoadStatsErr`: the context key under which a test puts the
/// [`LoadStatsFunc`] that loads each table instead of the storage.
pub struct TestLoadStatsErr;

/// Go `loadStatsFromJSON`'s signature, as [`TestLoadStatsErr`] carries it.
pub type LoadStatsFunc =
    Box<dyn Fn(&TableInfo, i64, Option<&JsonTable>) -> Result<(), MysqlError> + Send + Sync>;

/// Go `ReadWriter.LoadStatsFromJSONConcurrently`: the workers take the tasks
/// in order and stop at the first error. A worker's panic is its error.
///
/// # Errors
/// The first error of a worker.
pub fn load_stats_from_json_concurrently(
    ctx: &Context,
    pool: &dyn StatsSessionPool,
    lease: Duration,
    table_info: &TableInfo,
    tasks: &[PartitionStatisticLoadTask<'_>],
    concurrency_for_partition: usize,
) -> Result<(), MysqlError> {
    let processors = std::thread::available_parallelism().map_or(1, usize::from);
    let concurrency = match concurrency_for_partition {
        0 => processors.div_ceil(2),
        // for safety
        concurrency => concurrency.min(processors),
    };
    let test_load = ctx.value::<TestLoadStatsErr, LoadStatsFunc>().filter(|_| tidb_intest::in_test());
    let load = |task: &PartitionStatisticLoadTask<'_>| match test_load {
        Some(load) => load(table_info, task.physical_id, task.json_table),
        None => load_stats_from_json(pool, lease, table_info, task.physical_id, task.json_table),
    };
    let tasks = Mutex::new(tasks.iter());
    let first_error = Mutex::new(None);
    let worker = || loop {
        let task = tasks.lock().unwrap_or_else(PoisonError::into_inner).next();
        let Some(task) = task else { return };
        let loaded = catch_unwind(AssertUnwindSafe(|| load(task)))
            .unwrap_or_else(|panic| Err(MysqlError::unknown(tidb_logutil::panic_text(&*panic))));
        let mut first_error = first_error.lock().unwrap_or_else(PoisonError::into_inner);
        if let Err(error) = loaded {
            first_error.get_or_insert(error);
        }
        if first_error.is_some() {
            return;
        }
    };
    tidb_goruntime::thread::scope(|scope| {
        for _ in 0..concurrency {
            scope
                .spawn_with(std::thread::Builder::new()
                        .name("load-stats-partition".to_owned())
                        .stack_size(tidb_worker_stack::WORKER_STACK_BYTES), &worker)
                .expect("the worker starts");
        }
    });
    first_error.into_inner().unwrap_or_else(PoisonError::into_inner).map_or(Ok(()), Err)
}

/// Go `ReadWriter.LoadStatsFromJSONNoUpdate`: saves the statistics of the
/// table the dump names, or of its partitions and its `global` entry, and
/// leaves the statistics cache alone.
///
/// # Errors
/// `is` has no such table, or a load failed.
pub fn load_stats_from_json_no_update(
    ctx: &Context,
    pool: &dyn StatsSessionPool,
    lease: Duration,
    is: &SessionExtendedInfoSchema,
    json_tbl: &JsonTable,
    concurrency_for_partition: usize,
) -> Result<(), MysqlError> {
    let table = is
        .table_by_name(&json_tbl.database_name, &json_tbl.table_name)
        .map_err(|error| MysqlError::from_terror(&error))?;
    let table_info = table.meta().read().clone();
    let (Some(pi), Some(partitions)) = (table_info.get_partition_info(), json_tbl.partitions.as_ref()) else {
        return load_stats_from_json(pool, lease, &table_info, table_info.id, Some(json_tbl));
    };
    let mut tasks = Vec::new();
    for def in pi.read().definitions.snapshot() {
        if let Some(Some(json_table)) = partitions.get(def.name.lowercase()) {
            tasks.push(PartitionStatisticLoadTask { physical_id: def.id, json_table: Some(json_table) });
        }
    }
    // load global-stats if existed
    if let Some(global_stats) = partitions.get(TIDB_GLOBAL_STATS) {
        tasks.push(PartitionStatisticLoadTask { physical_id: table_info.id, json_table: global_stats.as_ref() });
    }
    load_stats_from_json_concurrently(ctx, pool, lease, &table_info, &tasks, concurrency_for_partition)
}

/// Go `ReadWriter.loadStatsFromJSON`: each histogram, then the predicate
/// columns, then the counts, each in a transaction of its own.
fn load_stats_from_json(
    pool: &dyn StatsSessionPool,
    lease: Duration,
    table_info: &TableInfo,
    physical_id: i64,
    json_tbl: Option<&JsonTable>,
) -> Result<(), MysqlError> {
    let json_tbl = json_tbl
        .ok_or_else(|| MysqlError::unknown(tidb_goruntime::go_runtime::NIL_POINTER_DEREFERENCE))?;
    let tbl = table_stats_from_json(table_info, physical_id, json_tbl)
        .map_err(|error| MysqlError::unknown(error.to_string()))?
        .hist_coll;
    let (columns, indexes) = (tbl.stable_order_col_slice(), tbl.stable_order_idx_slice());
    let columns = columns.iter().map(|column| ClusterStatsItem::from(&**column));
    let indexes = indexes.iter().map(|index| ClusterStatsItem::from(&**index));
    for item in columns.chain(indexes) {
        // The table level count and modify_count would be overridden by the
        // `save_meta_to_storage` below, so we don't need to care about them
        // here.
        save_col_or_idx_stats_to_storage(
            pool,
            lease,
            physical_id,
            tbl.realtime_count,
            0,
            &item,
            item.stats_ver,
            false,
        )?;
    }
    save_column_stats_usage_to_storage(pool, physical_id, json_tbl.predicate_columns.as_deref().unwrap_or_default())?;
    save_meta_to_storage(
        pool,
        true,
        &[MetaUpdate { physical_id, count: tbl.realtime_count, modify_count: tbl.modify_count }],
    )
}

/// Go `statsReadWriter.SaveColumnStatsUsageToStorage`.
pub fn save_column_stats_usage_to_storage(
    pool: &dyn StatsSessionPool,
    physical_id: i64,
    predicate_columns: &[Option<JsonPredicateColumn>],
) -> Result<(), MysqlError> {
    wrap_txn(pool, |sctx| {
        let mut col_stats_usage = HashMap::with_capacity(predicate_columns.len());
        for column in predicate_columns.iter().flatten() {
            col_stats_usage.insert(
                TableItemID {
                    table_id: physical_id,
                    id: column.id,
                    is_index: false,
                    is_sync_load_failed: false,
                },
                ColStatsTimeInfo {
                    last_used_at: parse_time_or_nil(column.last_used_at.as_deref())?,
                    last_analyzed_at: parse_time_or_nil(column.last_analyzed_at.as_deref())?,
                },
            );
        }
        save_column_stats_usage_for_table(sctx, &col_stats_usage)?;
        Ok(0)
    })
    .map(|_| ())
}

/// Go `parseTimeOrNil`: a UTC timestamp at the maximum precision.
fn parse_time_or_nil(value: Option<&str>) -> Result<Option<Time>, SqlExecError> {
    let Some(value) = value else {
        return Ok(None);
    };
    parse_time(value, TimeType::Timestamp, MAX_FSP, false, false, false, &chrono::Utc)
        .map(|parsed| Some(parsed.time))
        .map_err(|error| Box::new(error) as SqlExecError)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use super::{handle_slow_stats_saving, is_stats_meta_write_too_slow, StatsSessionPool};
    use tidb_sqlexec::SqlExecError;
    use tidb_stats_handle_util::StatsSessionContext;
    use tidb_terror::MysqlError;

    /// A pool whose every call fails, counting the calls.
    struct FailingPool(AtomicUsize);

    impl StatsSessionPool for FailingPool {
        fn call_with_sctx(
            &self,
            _: &mut dyn FnMut(&dyn StatsSessionContext) -> Result<(), SqlExecError>,
            _: &[i32],
        ) -> Result<(), MysqlError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(MysqlError::unknown("injected refresh failure"))
        }
    }

    #[test]
    fn a_fast_save_keeps_its_version_and_a_failed_refresh_is_go_error() {
        let pool = FailingPool(AtomicUsize::new(0));
        let lease = Duration::from_secs(3600);
        handle_slow_stats_saving(&pool, lease, 7, Instant::now()).unwrap();
        assert_eq!(pool.0.load(Ordering::SeqCst), 0);
        let slow_start = Instant::now() - Duration::from_millis(10);
        let error = handle_slow_stats_saving(&pool, Duration::from_millis(1), 7, slow_start)
            .expect_err("a failed refresh fails the save");
        assert_eq!(pool.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            error.annotation.as_deref(),
            Some("failed to update stats meta version while saving statistics; the system may be too busy; please retry the operation later")
        );
    }

    #[test]
    fn a_save_is_slow_from_five_leases_and_never_with_the_lease_disabled() {
        let lease = Duration::from_secs(3);
        assert!(!is_stats_meta_write_too_slow(lease, Duration::from_secs(14)));
        assert!(is_stats_meta_write_too_slow(lease, Duration::from_secs(15)));
        assert!(!is_stats_meta_write_too_slow(Duration::ZERO, Duration::from_secs(3600)));
    }
}
