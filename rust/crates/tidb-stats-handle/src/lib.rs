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

//! Go `pkg/statistics/handle`: the domain's statistics handle as the planner
//! reads it -- the loaded-table cache, the storage loader and the
//! synchronous-load workers. It is NOT part of the schema image
//! (`tidb-infoschema`); a statement reads it through its context.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_stats_handle_syncload::sync_load::{StatisticsItemLoader, StatisticsLoadWorkers};
use std::collections::HashMap;
use std::sync::Arc;

/// The statistics version last computed per (table, variant), with the
/// statistics object it was read from.
type LatestVersions =
    HashMap<(i64, bool), (std::sync::Weak<tidb_stats::Table>, u64), foldhash::quality::RandomState>;

pub mod bootstrap;
pub mod catalog_statistics;
/// The statistics sources a handle reads.
pub mod source;
pub mod stmt_ctx;
pub mod table_size_stats;

pub use source::{StatisticsSource, StatisticsView};


/// Go `handle.Handle`: a session's view of the node's statistics and their
/// loading.
#[derive(Default)]
pub struct StatsHandle {
    /// Go `Handle`'s statistics view over the domain's canonical cache, when
    /// a cluster node installed one; it answers instead of `values`.
    /// Read by every statement that plans with statistics; set once. A
    /// reader locks its thread's shard, not a count every core shares.
    pub view: tidb_goruntime::sync::ShardedRwLock<Option<Arc<StatisticsView>>>,
    /// The tables' statistics when no view is installed.
    pub values: tidb_goruntime::sync::RwLock<HashMap<i64, Arc<tidb_stats::Table>>>,
    /// The storage loader of one item's statistics.
    pub loader: tidb_goruntime::sync::RwLock<Option<Arc<dyn StatisticsItemLoader>>>,
    /// Go `statsSyncLoad`.
    pub sync_load: tidb_goruntime::sync::RwLock<Option<Arc<tidb_stats_handle_syncload::sync_load::SyncLoadService>>>,
    /// Each table's latest histogram version (see [`Self::latest_version_of`])
    /// with the statistics object it was read from (weakly: an evicted or
    /// replaced table's contents are freed as before).
    /// Read by every statement that checks a cached plan's statistics, so
    /// a hit reads its thread's shard; only a changed table writes.
    latest_versions: tidb_goruntime::sync::ShardedRwLock<LatestVersions>,
}

impl std::fmt::Debug for StatsHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StatsHandle")
            .field(
                "tables",
                &self
                    .values
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .len(),
            )
            .field(
                "has_loader",
                &self
                    .loader
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_some(),
            )
            .finish()
    }
}




impl StatsHandle {
    /// Publishes one table's loaded statistics, which the access-path choice
    /// and `EXPLAIN`'s `estRows` then read instead of the pseudo constants.
    ///
    /// Two publishers reach here, and they must agree: the cluster session
    /// loads `mysql.stats_*` rows a Go `ANALYZE` wrote, and an in-process
    /// `ANALYZE TABLE` computes them. Both build the histograms through the
    /// same code, so a table's estimates do not depend on which storage it
    /// sits on.
    pub fn set_table_statistics(
        &self,
        table_id: i64,
        statistics: Arc<tidb_stats::Table>,
    ) {
        self.values
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(table_id, statistics);
    }

    /// Installs the domain statistics worker used by logical optimization.
    pub fn set_item_loader(
        self: &Arc<Self>,
        loader: Arc<dyn StatisticsItemLoader>,
        workers: Arc<StatisticsLoadWorkers>,
    ) {
        let service_loader = Arc::clone(&loader);
        *self
            .loader
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(loader);
        // Go's sync load reads through the handle's one loader: a newly
        // installed loader replaces the service's, over the same workers.
        *self
            .sync_load
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(
            tidb_stats_handle_syncload::sync_load::SyncLoadService::with_pool(
                service_loader,
                Arc::downgrade(self) as std::sync::Weak<dyn tidb_stats_handle_types::stats_cache::StatsCache>,
                workers,
            ),
        );
    }

    /// The synchronous-load worker service, once the domain started it.
    #[must_use]
    pub fn sync_load_service(&self) -> Option<Arc<tidb_stats_handle_syncload::sync_load::SyncLoadService>> {
        self.sync_load
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Uses the domain cache for cluster planning, independent of schema refresh.
    pub fn set_statistics_view(&self, view: Arc<StatisticsView>) {
        *self
            .view
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(view);
    }

    /// `version` of `statistics` (table `table_id`), computed once per
    /// statistics object: a published table is replaced, never changed, on
    /// update, and the allocation a `Weak` keeps cannot be reused by another
    /// table while it is kept.
    pub fn latest_version_of(
        &self,
        table_id: i64,
        variant: bool,
        statistics: &Arc<tidb_stats::Table>,
        version: impl FnOnce(&tidb_stats::Table) -> u64,
    ) -> u64 {
        {
            let kept = self.latest_versions.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((table, known)) = kept.get(&(table_id, variant)) {
                if std::ptr::eq(table.as_ptr(), Arc::as_ptr(statistics)) {
                    return *known;
                }
            }
        }
        let computed = version(statistics);
        self.latest_versions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((table_id, variant), (Arc::downgrade(statistics), computed));
        computed
    }

    /// [`Self::table_statistics`] read in place: `f` over the table, with no
    /// reference to the view or the table taken.
    pub fn with_table_statistics<R>(
        &self,
        table_id: i64,
        schema: impl FnOnce() -> Option<Arc<tidb_stats::PseudoStatsTable>>,
        f: impl FnOnce(&Arc<tidb_stats::Table>) -> R,
    ) -> Option<R> {
        let view = self.view.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(view) = view.as_ref() {
            let mut schema = Some(schema);
            let mut f = Some(f);
            let mut result = None;
            view.with_table(table_id, &mut || schema.take().and_then(|schema| schema()), &mut |table| {
                result = f.take().map(|f| f(table));
            });
            return result;
        }
        drop(view);
        self.values
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&table_id)
            .map(|table| f(table))
    }

    /// Go `Handle.GetPhysicalTableStats`: one table's cached statistics;
    /// `None` is Go's `PseudoTable`. `schema` supplies the `TableInfo` facts a
    /// domain view's cache miss reads, and is not called otherwise.
    #[must_use]
    pub fn table_statistics(
        &self,
        table_id: i64,
        schema: impl FnOnce() -> Option<Arc<tidb_stats::PseudoStatsTable>>,
    ) -> Option<Arc<tidb_stats::Table>> {
        let view = self
            .view
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(view) = view {
            let mut schema = Some(schema);
            return view.table(table_id, &mut || schema.take().and_then(|schema| schema()));
        }
        self.values
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&table_id)
            .cloned()
    }
}

impl StatsHandle {
    /// The `PseudoTable` Go's `GetPhysicalTableStats` cached for
    /// `table_id`: what a statement whose [`Self::table_statistics`] is
    /// `None` plans from, instead of building another.
    #[must_use]
    pub fn cached_pseudo_table(&self, table_id: i64) -> Option<Arc<tidb_stats::Table>> {
        self.view
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .and_then(|view| view.cached_pseudo_table(table_id))
    }
}

impl tidb_stats_handle_types::stats_cache::StatsCache for StatsHandle {
    fn update_stats_cache(&self, tables: Vec<(i64, Arc<tidb_stats::Table>)>) {
        let mut values = self
            .values
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (table_id, statistics) in tables {
            values.insert(table_id, statistics);
        }
    }
}

#[cfg(test)]
mod sync_load_tests {
    use std::sync::Arc;

    use tidb_stats_handle_syncload::sync_load::{StatisticsItemLoader, StatisticsLoadWorkers};

    use super::StatsHandle;

    struct NoLoader;

    impl StatisticsItemLoader for NoLoader {
        fn load_items(
            &self,
            _items: &[tidb_model::StatsLoadItem],
        ) -> Result<Vec<(i64, Arc<tidb_stats::Table>)>, String> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn domain_catalogs_share_statistics_load_workers() {
        // Go Domain.StartLoadStatsSubWorkers owns one pool for every session
        // using its StatsHandle; opening catalogs does not start more workers.
        let loader: Arc<dyn StatisticsItemLoader> = Arc::new(NoLoader);
        let workers = StatisticsLoadWorkers::new();
        let weak_workers = Arc::downgrade(&workers);
        let first = Arc::new(StatsHandle::default());
        let second = Arc::new(StatsHandle::default());
        first.set_item_loader(Arc::clone(&loader), Arc::clone(&workers));
        second.set_item_loader(loader, workers);
        assert!(Arc::ptr_eq(
            first.sync_load_service().unwrap().pool(),
            second.sync_load_service().unwrap().pool(),
        ));
        // Go TestSysSessionPoolGoroutineLeak / TestSessionPoolClose: a
        // closed session must not retain its workers after its last view.
        drop(first);
        drop(second);
        assert!(
            weak_workers.upgrade().is_none(),
            "closed handle retains workers"
        );
    }

}

#[cfg(test)]
mod latest_version_memo_tests {
    use super::StatsHandle;
    use std::sync::Arc;

    /// A version is computed once per statistics object, again for a new
    /// object, and the memo does not keep a replaced object's contents.
    #[test]
    fn a_tables_version_is_computed_once_per_statistics_object() {
        let handle = StatsHandle::default();
        let first = Arc::new(tidb_stats::Table::default());
        let mut computed = 0;
        for _ in 0..3 {
            assert_eq!(handle.latest_version_of(7, false, &first, |_| { computed += 1; 11 }), 11);
        }
        assert_eq!(computed, 1);
        assert_eq!(handle.latest_version_of(7, true, &first, |_| 12), 12, "the variant is its own entry");
        let second = Arc::new(tidb_stats::Table::default());
        assert_eq!(handle.latest_version_of(7, false, &second, |_| 13), 13);
        assert_eq!(Arc::strong_count(&first), 1, "the memo holds no strong reference");
    }
}
