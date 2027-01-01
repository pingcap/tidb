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

//! Go `pkg/statistics/handle/handle.go`.

use std::sync::Arc;
use std::time::Duration;

use tidb_gocontext::Context;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_stats_handle_cache::Cache;
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_stats_handle_usage::Tracker;
use tidb_stats_handle_util::LeaseHolder;
use tidb_terror::MysqlError;

/// Go `Handle`: what a domain keeps of the statistics, each part with the
/// parts it needs. The parts share one lease.
pub struct Handle {
    pool: Arc<dyn StatsSessionPool>,
    lease: Arc<LeaseHolder>,
    stats_usage: Arc<Tracker>,
    cache: Arc<Cache>,
    analyze_handle: Arc<tidb_stats_handle_analyze::Handle>,
}

/// Go `StatsCacheImpl.Update` with the pool and the lease Go's cache holds.
struct CacheLoader {
    cache: Arc<Cache>,
    pool: Arc<dyn StatsSessionPool>,
    lease: Arc<LeaseHolder>,
}

impl tidb_stats_handle_types::stats_cache::StatsCacheLoader for CacheLoader {
    fn update(&self, is: &SessionExtendedInfoSchema, physical_ids: &[i64]) -> Result<(), MysqlError> {
        self.cache
            .update(&Context::background(), &*self.pool, self.lease.lease(), is, physical_ids.to_vec())
            .map_err(|error| MysqlError::of_cause(&*error))
    }
}

impl Handle {
    /// Go `NewHandle`: the components run their SQL in the sessions of `pool`.
    #[must_use]
    pub fn new(lease: Duration, pool: Arc<dyn StatsSessionPool>, cache: Arc<Cache>) -> Self {
        let lease = Arc::new(LeaseHolder::new(lease));
        let stats_usage = Arc::new(Tracker::new(Arc::clone(&pool), Arc::clone(&lease), Arc::clone(&cache) as _));
        let analyze_handle = Arc::new(tidb_stats_handle_analyze::Handle {
            session_pool: Arc::clone(&pool),
            lease: Arc::clone(&lease),
            physical_table_stats_getter: Arc::clone(&cache) as _,
            analyze_version_checker: Arc::new(tidb_stats_handle_analyze::new_table_stats_version_checker(
                Arc::clone(&cache) as _,
            )),
            stats_cache_loader: Arc::new(CacheLoader {
                cache: Arc::clone(&cache),
                pool: Arc::clone(&pool),
                lease: Arc::clone(&lease),
            }),
            analyze_job_recorder: Arc::new(tidb_stats_handle_autoanalyze::analyze_jobs::AnalyzeJobRecorder::new(
                Arc::clone(&pool),
            )),
        });
        Self { pool, lease, stats_usage, cache, analyze_handle }
    }

    /// Go `Handle.Pool().SPool()`.
    #[must_use]
    pub fn pool(&self) -> &Arc<dyn StatsSessionPool> {
        &self.pool
    }

    /// Go `Handle.Lease`.
    #[must_use]
    pub fn lease(&self) -> Duration {
        self.lease.lease()
    }

    /// Go `Handle.SetLeaseForTest`.
    pub fn set_lease_for_test(&self, lease: Duration) {
        self.lease.set_lease_for_test(lease);
    }

    /// Go `Handle.Cache`.
    #[must_use]
    pub fn cache(&self) -> &Arc<Cache> {
        &self.cache
    }

    /// Go `Handle.Usage`.
    #[must_use]
    pub fn usage(&self) -> &Arc<Tracker> {
        &self.stats_usage
    }

    /// Go `Handle.AnalyzeHandle`.
    #[must_use]
    pub fn analyze_handle(&self) -> &Arc<tidb_stats_handle_analyze::Handle> {
        &self.analyze_handle
    }

    /// Go `Handle.FlushStats`: flushes the cached stats updates into the store.
    pub fn flush_stats(&self) {
        if let Err(error) = self.stats_usage.dump_stats_delta_to_kv(true, &[]) {
            tidb_stats_handle_logutil::stats_logger().warn("dump stats delta fail", &[tidb_logutil::zap_error(error)]);
        }
    }

    /// Go `Handle.StartWorker`.
    pub fn start_worker(&self) {
        self.stats_usage.start_worker();
    }
}
