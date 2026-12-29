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

//! The route an `ANALYZE TABLE` takes when the statistics live in the
//! cluster, not in this process.
//!
//! This is `ClusterDdl`'s shape rather than
//! `ClusterAccountWriter`'s, and the difference says something real. An
//! account statement runs *through the session driver* against a scratch
//! registry, because the driver is what knows that `GRANT SELECT ON *.*`
//! means. Nothing in the driver knows what `ANALYZE TABLE` means -- the
//! statement's whole meaning is reading rows and building histograms, which
//! is [`crate::cluster_analyze`]'s -- so the seam is one method that runs
//! it, exactly as the DDL seam is one method that applies a catalog change.
//!
//! # The order, and what a failure leaves behind
//!
//! 1. resolve the catalog and previous statistics at the sampling TSO;
//! 2. collect regional samples using Go's configured RC/SI analyze policy;
//! 3. build histograms and persist `mysql.stats_*` in a save transaction;
//! 4. reload this node's own [`SharedStats`] after the commit.
//!
//! Nothing the node serves from is touched until the 2PC commits. A statement
//! rejected before execution never reaches storage; a commit rejected by a
//! write conflict with a Go TiDB's own concurrent `ANALYZE` leaves the
//! cluster's statistics exactly as that other node wrote them, and the client
//! is told. There is no rollback path to get wrong.
//!
//! Step 4 is deliberately not a failure of the statement. The rows are
//! durable; a node that could not refresh its own copy is a node whose next
//! reload tick finds them, which is precisely how
//! `RealClusterDdl::refresh_catalog` treats the same situation.
//!
//! `RealClusterDdl::refresh_catalog`: crate::domain::cluster_session_node::RealClusterDdl
//! [`SharedStats`]: tidb_stats_handle_syncload::stats_watch::SharedStats

use std::sync::Arc;
use std::time::Duration;
use tidb_store_driver_txn::transaction::StoreClient;

use crate::cluster_analyze::AnalyzeStatement;
use tidb_infoschema::cluster_catalog::load_info_schema;
use crate::real_tikv_analyze::{
    analyze_exec_next, AnalyzeExecReport, AnalyzeJobLifecycle,
};
use tidb_pdhelper::ApproximateTableCountProvider;
use tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot;
use tidb_stats_handle_storage::real_tikv_load_stats::{
    commit_cluster_load_stats, ClusterLoadStatsCommitError, ClusterLoadStatsReport,
};
use tidb_stats_handle_syncload::real_tikv_stats::{update_stats_cache, StatsTarget};
use tidb_stats_handle_syncload::stats_watch::SharedStats;
use tidb_store_driver_txn::transaction::TikvStorage;
use tidb_sqlkiller::SqlKiller;

use crate::real_tikv_analyze::cluster_analyze_error;
use tidb_stats_handle_storage::stats_read_writer::{new_analyze_storage, StatsSessionPool};
use tidb_terror::MysqlError;

/// This node's one route to the cluster's stored statistics.
///
/// The seam exists so the routing decision -- what a session does with an
/// `ANALYZE TABLE`, and what happens when it fails -- is exercised without a
/// cluster. The production implementation is [`RealClusterAnalyze`].
pub trait ClusterAnalyze: Send + Sync {
    /// Go `buildAnalyze` and `AnalyzeExec.Next` over the planned `Analyze`
    /// (`vars`: the session's analyze variables): analyzes its tables and
    /// stores their statistics.
    fn execute(
        &self,
        plan: &tidb_planner::plan_builder::analyze::Analyze,
        vars: &AnalyzeStatement,
        resource_group: &str,
        approximate_counts: &dyn ApproximateTableCountProvider,
        killer: &SqlKiller,
        jobs: &dyn AnalyzeJobLifecycle,
        stats_pool: &dyn StatsSessionPool,
    ) -> Result<AnalyzeExecReport, MysqlError>;

    /// Go `statsHandle.UpdateStatsCache` after an ANALYZE: reloads the analyzed
    /// tables' statistics into the cache. The default does nothing.
    fn update_stats_cache(
        &self,
        _physical_ids: Vec<i64>,
        _local_temporary_tables: &[tidb_model::GoShared<tidb_model::TableInfo>],
        _stats_pool: &dyn StatsSessionPool,
    ) -> Result<(), MysqlError> {
        Ok(())
    }

    /// Loads one client-transferred JSON statistics dump into cluster storage.
    fn load_stats(
        &self,
        _json: &tidb_stats_util::JsonTable,
        _stats_pool: &dyn StatsSessionPool,
    ) -> Result<ClusterLoadStatsReport, MysqlError> {
        Err(MysqlError::unknown(
            "this statistics writer does not support LOAD STATS",
        ))
    }

    /// Go `executeDropStats`: soft-deletes every named physical id's
    /// statistics from storage, then refreshes this node's cache.
    fn drop_stats(
        &self,
        _physical_ids: &[i64],
        _stats_pool: &dyn StatsSessionPool,
    ) -> Result<(), MysqlError> {
        Err(MysqlError::unknown(
            "this statistics writer does not support DROP STATS",
        ))
    }
}

/// The production analyzer: one real transaction per table, the optimistic
/// 2PC, then this node's own statistics reload.
pub struct RealClusterAnalyze<S = tikv_client::PdRpcClient>
where
    S: StoreClient,
{
    opener: Arc<TikvStorage<S>>,
    /// This node's LIVE statistics -- the snapshot every session's estimator
    /// reads. Republished only after a commit.
    stats: Arc<SharedStats>,
    timeout: Duration,
    stats_lease: Duration,
}

impl<S> RealClusterAnalyze<S>
where
    S: StoreClient,
{
    /// Binds the analyzer to an already-connected authority and the live
    /// statistics a successful analysis republishes into.
    #[must_use]
    pub fn new(
        opener: Arc<TikvStorage<S>>,
        stats: Arc<SharedStats>,
        timeout: Duration,
        stats_lease: Duration,
    ) -> Self {
        Self {
            opener,
            stats,
            timeout,
            stats_lease,
        }
    }

    /// Runs Go's targeted cache update after ANALYZE or LOAD STATS, on the
    /// statistics handle's sessions.
    fn refresh_stats(
        &self,
        physical_ids: Vec<i64>,
        local_temporary_tables: &[tidb_model::GoShared<tidb_model::TableInfo>],
        stats_pool: &dyn StatsSessionPool,
    ) -> Result<(), String> {
        let mut targets = self.stats_targets()?;
        targets.extend(
            local_temporary_tables
                .iter()
                .flat_map(|table| StatsTarget::for_table(&table.read())),
        );
        match update_stats_cache(
            stats_pool,
            &targets,
            &self.stats,
            self.stats_lease,
            physical_ids,
        ) {
            Ok(_) => {
                let receipt = self.stats.receipt();
                // Not log content (Go logs no success here):
                // rust/scripts/run-realtikv-analyze.sh reads this JSON line.
                eprintln!(
                    "{{\"event\":\"stats_reloaded_after_analyze\",\"loaded\":{},\"pseudo\":{}}}",
                    receipt.loaded, receipt.pseudo
                );
                Ok(())
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Every non-system table in the cluster, with the column types its
    /// stored bounds decode against.
    fn stats_targets(&self) -> Result<Vec<StatsTarget>, String> {
        let mut transaction = self
            .opener
            .begin_read_only()
            .map_err(|error| error.to_string())?;
        let result = {
            let mut snapshot = TransactionMetaSnapshot::new(&mut *transaction, self.timeout);
            let catalog = load_info_schema(&mut snapshot).map_err(|error| error.to_string())?;
            catalog
                .stored_schemas()
                .iter()
                .flat_map(|database| database.read().deprecated_tables.iter_deref())
                .flat_map(|table| StatsTarget::for_table(&table.read()))
                .collect()
        };
        transaction
            .rollback()
            .map_err(|error| error.to_string())?;
        Ok(result)
    }
}

impl<S> ClusterAnalyze for RealClusterAnalyze<S>
where
    S: StoreClient,
{
    fn execute(
        &self,
        plan: &tidb_planner::plan_builder::analyze::Analyze,
        vars: &AnalyzeStatement,
        resource_group: &str,
        approximate_counts: &dyn ApproximateTableCountProvider,
        killer: &SqlKiller,
        jobs: &dyn AnalyzeJobLifecycle,
        stats_pool: &dyn StatsSessionPool,
    ) -> Result<AnalyzeExecReport, MysqlError> {
        analyze_exec_next(
            &self.opener,
            plan,
            vars,
            &*self.stats,
            approximate_counts,
            resource_group,
            self.timeout,
            self.stats_lease,
            killer,
            jobs,
            stats_pool,
        )
        .map_err(cluster_analyze_error)
    }

    fn update_stats_cache(
        &self,
        physical_ids: Vec<i64>,
        local_temporary_tables: &[tidb_model::GoShared<tidb_model::TableInfo>],
        stats_pool: &dyn StatsSessionPool,
    ) -> Result<(), MysqlError> {
        self.refresh_stats(physical_ids, local_temporary_tables, stats_pool)
            .map_err(MysqlError::unknown)
    }

    fn load_stats(
        &self,
        json: &tidb_stats_util::JsonTable,
        stats_pool: &dyn StatsSessionPool,
    ) -> Result<ClusterLoadStatsReport, MysqlError> {
        let report = commit_cluster_load_stats(
            &self.opener,
            stats_pool,
            json,
            self.timeout,
            self.stats_lease,
            0,
        )
        .map_err(cluster_load_stats_error)?;
        // As after ANALYZE, pinned Go returns `StatsHandle.Update` failure
        // from `LoadStatsFromJSON`; durable writes do not turn this into a
        // warning.
        self.refresh_stats(report.physical_ids().to_vec(), &[], stats_pool)
            .map_err(MysqlError::unknown)?;
        Ok(report)
    }

    fn drop_stats(
        &self,
        physical_ids: &[i64],
        stats_pool: &dyn StatsSessionPool,
    ) -> Result<(), MysqlError> {
        tidb_stats_handle_storage::stats_read_writer::delete_table_stats_from_kv(
            stats_pool,
            physical_ids,
            true,
        )?;
        // Go `executeDropStats` ends in `StatsHandle.Update`, and returns its
        // failure: the rows are durable either way.
        self.refresh_stats(physical_ids.to_vec(), &[], stats_pool)
            .map_err(MysqlError::unknown)
    }
}

/// The analyzer of Go's `analyze.NewHandleWithoutCache`: a session without a
/// domain, such as one of another keyspace, reads the statistics in the
/// storage and loads the new ones into no cache, so a node that needs them at
/// once must load them.
pub struct ClusterAnalyzeWithoutCache<S: StoreClient> {
    opener: Arc<TikvStorage<S>>,
    timeout: Duration,
    stats_lease: Duration,
}

impl<S: StoreClient> ClusterAnalyzeWithoutCache<S> {
    /// The analyzer of the tables in the store of `opener`.
    #[must_use]
    pub fn new(opener: Arc<TikvStorage<S>>, timeout: Duration, stats_lease: Duration) -> Self {
        Self { opener, timeout, stats_lease }
    }
}

impl<S: StoreClient> ClusterAnalyze for ClusterAnalyzeWithoutCache<S> {
    fn execute(
        &self,
        plan: &tidb_planner::plan_builder::analyze::Analyze,
        vars: &AnalyzeStatement,
        resource_group: &str,
        approximate_counts: &dyn ApproximateTableCountProvider,
        killer: &SqlKiller,
        jobs: &dyn AnalyzeJobLifecycle,
        stats_pool: &dyn StatsSessionPool,
    ) -> Result<AnalyzeExecReport, MysqlError> {
        analyze_exec_next(
            &self.opener,
            plan,
            vars,
            &new_analyze_storage(stats_pool, self.stats_lease),
            approximate_counts,
            resource_group,
            self.timeout,
            self.stats_lease,
            killer,
            jobs,
            stats_pool,
        )
        .map_err(cluster_analyze_error)
    }
}

fn cluster_load_stats_error(error: ClusterLoadStatsCommitError) -> MysqlError {
    match error {
        ClusterLoadStatsCommitError::Other(detail) => MysqlError::unknown(detail),
        ClusterLoadStatsCommitError::Sql(error) => error,
    }
}
