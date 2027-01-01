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

//! The approximate table-count cache of Go
//! `pkg/executor/internal/pdhelper/pd.go`.
//!
//! The Go `PDHelper` derives one key from the keyspace, the table and the
//! partition, returns cached values with `hasPD = true`, and otherwise invokes its PD or
//! restricted-SQL loader before inserting the value with a bounded TTL cache.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::Arc;
use std::time::Duration;

use tidb_gocontext::Context;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_kv::kv_storage::Storage;
use tidb_sqlescape::SqlArg;
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_ttlcache::Cache;

/// What Go's `PDHelper` takes from the statement's `sessionctx.Context`.
#[derive(Clone, Copy)]
pub struct CountingSession<'a> {
    /// Go `sctx.GetStore()`.
    pub store: &'a dyn Storage,
    /// Go `domain.GetAnalyzeStatsHandle(sctx).SPool()`.
    pub stats_pool: &'a dyn StatsSessionPool,
    /// Go `sctx.GetSessionVars().SnapshotInfoschema` of a cross keyspace
    /// session, which loads only system tables.
    pub snapshot_info_schema: Option<&'a SessionExtendedInfoSchema>,
}

/// Go `approximateTableCountKey`. Table IDs are unique only within a
/// keyspace, and a next-gen service node analyzes many keyspaces. Keyspace
/// names can contain "_", so the separator is NUL.
fn approximate_table_count_key(
    keyspace: &str,
    table_id: i64,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
) -> String {
    format!("{keyspace}\0{table_id}\0{db_name}\0{table_name}\0{partition_name}")
}

/// Go `GlobalPDHelper`.
pub static GLOBAL_PD_HELPER: std::sync::LazyLock<PDHelper> = std::sync::LazyLock::new(PDHelper::default);

/// Go `pdhelper.PDHelper`: approximate table counts, each cached until it goes
/// 30 seconds unread.
pub struct PDHelper {
    cache_for_approximate_table_count_from_storage: Arc<Cache<f64>>,
    /// Go `wg`: the cleanup [`Self::start`] runs.
    cleanup: tidb_goruntime::sync::Mutex<Option<tidb_goruntime::proc::JoinHandle<()>>>,
}

impl Default for PDHelper {
    /// Go `defaultPDHelper`.
    fn default() -> Self {
        Self::with_cache(Duration::from_secs(30), 1024 * 1024)
    }
}

impl PDHelper {
    fn with_cache(ttl: Duration, capacity: usize) -> Self {
        Self { cache_for_approximate_table_count_from_storage: Arc::new(Cache::new(ttl, capacity)), cleanup: Default::default() }
    }

    /// Go `PDHelper.Start`: the background task cleans up the cache.
    pub fn start(&self) {
        let mut cleanup = self.cleanup.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if cleanup.is_some() {
            return;
        }
        let cache = Arc::clone(&self.cache_for_approximate_table_count_from_storage);
        *cleanup = Some(
            tidb_goruntime::go::Builder::new()
                .name("pd-helper-cleanup".to_owned())
                .spawn(move || cache.start())
                .expect("PD helper cleanup worker must start"),
        );
    }

    /// Go `PDHelper.Stop`: stops the background task.
    pub fn stop(&self) {
        let cleanup = self.cleanup.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(cleanup) = cleanup {
            self.cache_for_approximate_table_count_from_storage.stop();
            let _ = cleanup.join();
        }
    }

    /// Go `PDHelper.GetApproximateTableCountFromStorage`: the approximate count
    /// of the table, and whether PD or the storage supplied it; a cached count
    /// answers `true`.
    pub fn get_approximate_table_count_from_storage(
        &self,
        ctx: &Context,
        sctx: CountingSession<'_>,
        tid: i64,
        db_name: &str,
        table_name: &str,
        partition_name: &str,
    ) -> (f64, bool) {
        // Force the TiDB thinking that there's PD and the count of region is
        // small.
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/internal/pdhelper/calcSampleRateByStorageCount").is_some() {
            return count_table_rows(ctx, sctx, db_name, table_name, partition_name);
        }
        let key = approximate_table_count_key(sctx.store.get_keyspace(), tid, db_name, table_name, partition_name);
        self.cached_or(&key, || get_approximate_table_count_from_storage(ctx, sctx, tid, db_name, table_name, partition_name))
    }

    /// The cached count, or what `load` (Go
    /// `getApproximateTableCountFromStorageFunc`) answers, which is cached
    /// whether or not PD supplied it. `load` runs outside the cache's lock, so
    /// concurrent misses may load one key twice.
    fn cached_or(&self, key: &str, load: impl FnOnce() -> (f64, bool)) -> (f64, bool) {
        if let Some(count) = self.cache_for_approximate_table_count_from_storage.get(key) {
            return (count, true);
        }
        let (count, has_pd) = load();
        self.cache_for_approximate_table_count_from_storage.set(key, count, Duration::ZERO);
        (count, has_pd)
    }
}

/// Go `getApproximateTableCountFromStorage`.
fn get_approximate_table_count_from_storage(
    ctx: &Context,
    sctx: CountingSession<'_>,
    tid: i64,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
) -> (f64, bool) {
    let Some((store, pd_cli)) =
        sctx.store.as_helper_storage().and_then(|store| Some((store, store.get_pd_http_client()?)))
    else {
        return (0.0, false);
    };
    let stats = load_record_region_stats(ctx, &pd_cli, store.get_codec(), tid);
    match tidb_kv::driver::tikv_store::block_on_store_runtime(stats).and_then(|stats| stats) {
        // If this table is not small, we directly use the count from PD,
        // since for a small table, it's possible that it's data is in the
        // same region with part of another large table. Thus, we use the
        // number of the regions of the table's table KV to decide whether
        // the table is small.
        Ok(stats) if stats.count > 2 => (stats.storage_keys as f64, true),
        // Otherwise, we use count(*) to calc it's size, since it's very
        // small, the table data can be filled in no more than 2 regions.
        Ok(_) => count_table_rows(ctx, sctx, db_name, table_name, partition_name),
        Err(_) => (0.0, false),
    }
}

/// Go `countTableRows`.
fn count_table_rows(
    ctx: &Context,
    sctx: CountingSession<'_>,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
) -> (f64, bool) {
    let mut sql = "select count(*) from %n.%n".to_owned();
    let mut arguments = vec![SqlArg::from(db_name), SqlArg::from(table_name)];
    if !partition_name.is_empty() {
        sql.push_str(" partition(%n)");
        arguments.push(SqlArg::from(partition_name));
    }
    let ctx = tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY);
    let mut rows = Vec::new();
    let counted = sctx.stats_pool.call_with_sctx(
        &mut |internal_sctx| {
            // A cross keyspace session loads only system tables, so use the
            // schema of the statement. Clear it at the end, because the pool
            // lends the session to queries on system tables.
            let _snapshot_info_schema =
                sctx.snapshot_info_schema.map(|is| tidb_stats_handle_util::with_snapshot_info_schema(internal_sctx, is));
            rows = tidb_stats_handle_util::exec_rows_with_ctx(&ctx, internal_sctx, &sql, &arguments)?.0;
            Ok(())
        },
        &[],
    );
    // If there are no rows, there's something wrong with the execution. The
    // COUNT(*) would always return one row.
    let Some(count) = counted.ok().and_then(|()| rows.first()?.first().map(tidb_datatype::Datum::get_int64)) else {
        return (0.0, false);
    };
    tidb_failpoint::inject_call(
        "github.com/pingcap/tidb/pkg/executor/internal/pdhelper/afterCountTableRows",
        &mut (partition_name.to_owned(), count),
    );
    (count as f64, true)
}

/// The two PD region statistics consumed by Go's approximate-count helper.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RegionCountStats {
    /// Regions intersecting the table record-key range.
    count: usize,
    /// PD's approximate number of keys in that range.
    storage_keys: i64,
}

/// `getApproximateTableCountFromStorage`'s read of
/// `Helper.GetPDRegionStats(ctx, tid, true)`, bounded by `ctx`.
async fn load_record_region_stats(
    ctx: &Context,
    pd_http_client: &tikv_client::pd_http::Client,
    keyspace: tikv_client::request::Keyspace,
    table_id: i64,
) -> Result<RegionCountStats, String> {
    let pd_cli = pd_http_client.with_caller_id("tidb-store-helper");
    let request = tidb_store_helper::get_pd_region_stats(&pd_cli, keyspace, table_id, true);
    let stats = ctx
        .under(request)
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
    let count = usize::try_from(stats.count).map_err(|error| error.to_string())?;
    Ok(RegionCountStats {
        count,
        storage_keys: stats.storage_keys,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestTTLCache`.
    #[test]
    fn test_ttl_cache() {
        let helper = PDHelper::with_cache(Duration::from_millis(100), 2);
        helper.start();
        let misses = std::cell::Cell::new(0);
        let get = |id, db: &str, table: &str| {
            let answer = helper.cached_or(&approximate_table_count_key("ks", id, db, table, "partition"), || {
                misses.set(misses.get() + 1);
                (1.0, true)
            });
            assert_eq!(answer, (1.0, true));
        };
        get(1, "db", "table"); // Miss
        assert_eq!(misses.get(), 1);
        get(1, "db", "table"); // Hit
        assert_eq!(misses.get(), 1);
        get(2, "db1", "table1"); // Miss
        get(3, "db2", "table2"); // Miss
        get(1, "db", "table"); // Miss: the capacity evicted it
        get(3, "db2", "table2"); // Hit
        assert_eq!(misses.get(), 4);
        tidb_goruntime::proc::sleep(Duration::from_millis(200));
        get(1, "db", "table");
        get(2, "db1", "table1");
        get(3, "db2", "table2");
        assert_eq!(misses.get(), 7);
        helper.stop();
    }

    /// Table IDs are unique only within a keyspace, and names can hold "_".
    #[test]
    fn a_count_is_cached_for_its_keyspace_and_names() {
        let helper = PDHelper::default();
        let get = |keyspace, db, table, count| {
            helper.cached_or(&approximate_table_count_key(keyspace, 1, db, table, ""), || (count, true)).0
        };
        assert_eq!(get("ks1", "a_b", "c", 1.0), 1.0);
        assert_eq!(get("ks2", "a_b", "c", 2.0), 2.0);
        assert_eq!(get("ks1", "a", "b_c", 3.0), 3.0);
        assert_eq!(get("ks1", "a_b", "c", 4.0), 1.0);
    }
}
