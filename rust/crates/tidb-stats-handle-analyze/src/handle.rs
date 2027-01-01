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

//! Go `pkg/statistics/handle/analyze/handle.go`.

use std::sync::Arc;

use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::TableInfo;
use tidb_stats_handle_storage::stats_read_writer::{new_analyze_storage, StatsSessionPool};
use tidb_stats_handle_types::analyze_jobs::AnalyzeJobRecorder;
use tidb_stats_handle_types::stats_cache::{
    AnalyzeVersionChecker, NonPseudoPhysicalTableStatsGetter, PhysicalTableStatsGetter, StatsCacheLoader,
};
use tidb_stats_handle_util::LeaseHolder;
use tidb_terror::MysqlError;

/// Go `Handle`: the part of the stats handle that an ANALYZE statement uses.
/// It is a set of stats components, so a session can use another set, for
/// example one without a stats cache. The components of Go that only run SQL
/// in the sessions of `session_pool` are functions over the pool.
#[derive(Clone)]
pub struct Handle {
    /// Go `util.SessionPool`.
    pub session_pool: Arc<dyn StatsSessionPool>,
    /// The lease Go's `types.StatsMetaReader` and `types.AnalyzeResultSaver`
    /// were made with.
    pub lease: Arc<LeaseHolder>,
    /// Go `types.PhysicalTableStatsGetter`.
    pub physical_table_stats_getter: Arc<dyn PhysicalTableStatsGetter>,
    /// Go `types.AnalyzeVersionChecker`.
    pub analyze_version_checker: Arc<dyn AnalyzeVersionChecker>,
    /// Go `types.StatsCacheLoader`.
    pub stats_cache_loader: Arc<dyn StatsCacheLoader>,
    /// Go `types.AnalyzeJobRecorder`.
    pub analyze_job_recorder: Arc<dyn AnalyzeJobRecorder>,
}

impl Handle {
    /// Go `types.PredicateColumnsGetter`.
    ///
    /// # Errors
    /// The statement that failed.
    pub fn get_predicate_columns(&self, table: &TableInfo) -> Result<Vec<i64>, MysqlError> {
        tidb_stats_handle_usage::get_predicate_columns(&*self.session_pool, table)
    }
}

/// Go `NewHandleWithoutCache`: the stats handle of ANALYZE for a session that
/// has no stats cache, such as a session without a domain. It does not load
/// the new stats into a cache, so a node that needs them at once must load
/// them.
#[must_use]
pub fn new_handle_without_cache(pool: Arc<dyn StatsSessionPool>, lease: Arc<LeaseHolder>) -> Handle {
    let stats = Arc::new(new_analyze_storage(Arc::clone(&pool), Arc::clone(&lease)));
    Handle {
        lease,
        physical_table_stats_getter: Arc::clone(&stats) as _,
        analyze_version_checker: stats,
        stats_cache_loader: Arc::new(NoStatsCache),
        analyze_job_recorder: Arc::new(tidb_stats_handle_autoanalyze::analyze_jobs::AnalyzeJobRecorder::new(
            Arc::clone(&pool),
        )),
        session_pool: pool,
    }
}

/// Go `NewTableStatsVersionChecker`: a version checker that reads the cached
/// stats from `getter`.
#[must_use]
pub fn new_table_stats_version_checker(
    getter: Arc<dyn NonPseudoPhysicalTableStatsGetter>,
) -> impl AnalyzeVersionChecker {
    TableStatsVersionChecker { getter }
}

/// Go `tableStatsVersionChecker`: checks cached stats. It does not create
/// pseudo stats on a miss, because missing stats match any version, as pseudo
/// stats do.
struct TableStatsVersionChecker {
    getter: Arc<dyn NonPseudoPhysicalTableStatsGetter>,
}

impl AnalyzeVersionChecker for TableStatsVersionChecker {
    fn analyze_version_matches(&self, physical_ids: &[i64], requested_version: i64) -> Result<bool, MysqlError> {
        Ok(physical_ids.iter().all(|&physical_id| {
            let stats = self.getter.get_non_pseudo_physical_table_stats(physical_id);
            tidb_stats::analyze_version_policy::analyze_version_matches(
                stats.as_ref().map(|stats| i64::from(stats.hist_coll.stats_version)),
                stats.as_ref().is_some_and(|stats| stats.hist_coll.pseudo),
                requested_version,
            )
        }))
    }
}

/// Go `noStatsCache`: the [`StatsCacheLoader`] of
/// [`new_handle_without_cache`]. It loads nothing.
struct NoStatsCache;

impl StatsCacheLoader for NoStatsCache {
    fn update(&self, _is: &SessionExtendedInfoSchema, _physical_ids: &[i64]) -> Result<(), MysqlError> {
        Ok(())
    }
}
