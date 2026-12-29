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
//! This leaf preserves that key, hit/miss, TTL, and LRU-capacity contract while
//! leaving the wall clock, PD/storage client and SQL executor to its callers:
//! the cluster node's PD-backed provider and the in-process catalog's
//! PD-less store.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::Arc;
use std::time::Duration;

use tidb_ttlcache::Cache;

/// Go `pdhelper.PDHelper`'s approximate-count query as consumed by ANALYZE.
pub trait ApproximateTableCountProvider: Send + Sync {
    /// Returns the count and whether PD/storage supplied it. Cached values
    /// return `true`, matching Go's cache-hit contract.
    fn approximate_table_count(
        &self,
        ctx: &tidb_gocontext::Context,
        physical_id: i64,
        database: &str,
        table: &str,
        partition: &str,
    ) -> (f64, bool);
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

    /// Go `PDHelper.GetApproximateTableCountFromStorage`: the cached count, or
    /// what `load` (`getApproximateTableCountFromStorageFunc`) answers, which
    /// is cached whether or not PD supplied it. `load` runs outside the
    /// cache's lock, so concurrent misses may load one key twice.
    pub fn get_approximate_table_count_from_storage(
        &self,
        keyspace: &str,
        table_id: i64,
        db_name: &str,
        table_name: &str,
        partition_name: &str,
        load: impl FnOnce() -> (f64, bool),
    ) -> (f64, bool) {
        let key = approximate_table_count_key(keyspace, table_id, db_name, table_name, partition_name);
        if let Some(count) = self.cache_for_approximate_table_count_from_storage.get(&key) {
            return (count, true);
        }
        let (count, has_pd) = load();
        self.cache_for_approximate_table_count_from_storage.set(&key, count, Duration::ZERO);
        (count, has_pd)
    }
}

/// The two PD region statistics consumed by Go's approximate-count helper.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionCountStats {
    /// Regions intersecting the table record-key range.
    pub count: usize,
    /// PD's approximate number of keys in that range.
    pub storage_keys: i64,
}

/// `getApproximateTableCountFromStorage`'s read of
/// `Helper.GetPDRegionStats(ctx, tid, true)`, bounded by `timeout`, the
/// caller's statement budget, and by `ctx`.
pub async fn load_record_region_stats(
    ctx: &tidb_gocontext::Context,
    pd_http_client: &tikv_client::pd_http::Client,
    keyspace: tikv_client::request::Keyspace,
    table_id: i64,
    timeout: Duration,
) -> Result<RegionCountStats, String> {
    let pd_cli = pd_http_client.with_caller_id("tidb-store-helper");
    let request = tidb_store_helper::get_pd_region_stats(&pd_cli, keyspace, table_id, true);
    let stats = ctx
        .under(tokio::time::timeout(timeout, request))
        .await
        .map_err(|error| error.to_string())?
        .map_err(|_| "PD region statistics request timed out".to_owned())?
    .map_err(|error| error.to_string())?;
    let count = usize::try_from(stats.count).map_err(|error| error.to_string())?;
    Ok(RegionCountStats {
        count,
        storage_keys: stats.storage_keys,
    })
}

/// [`PDHelper`] on a store with no PD HTTP client, whose loader answers
/// `(0, false)`.
#[derive(Default)]
pub struct NoPdApproximateTableCounts(PDHelper);

impl ApproximateTableCountProvider for NoPdApproximateTableCounts {
    fn approximate_table_count(
        &self,
        _ctx: &tidb_gocontext::Context,
        physical_id: i64,
        database: &str,
        table: &str,
        partition: &str,
    ) -> (f64, bool) {
        self.0.get_approximate_table_count_from_storage("", physical_id, database, table, partition, || (0.0, false))
    }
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
            let answer = helper.get_approximate_table_count_from_storage("ks", id, db, table, "partition", || {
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
            helper.get_approximate_table_count_from_storage(keyspace, 1, db, table, "", || (count, true)).0
        };
        assert_eq!(get("ks1", "a_b", "c", 1.0), 1.0);
        assert_eq!(get("ks2", "a_b", "c", 2.0), 2.0);
        assert_eq!(get("ks1", "a", "b_c", 3.0), 3.0);
        assert_eq!(get("ks1", "a_b", "c", 4.0), 1.0);
    }
}
