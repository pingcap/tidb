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

//! Go `pkg/statistics/handle/usage/predicate_column.go`.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_model::{TableInfo, TableItemID};
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_stats_handle_types::stats_cache::NonPseudoPhysicalTableStatsGetter;
use tidb_stats_handle_usage_indexusage::Collector as IndexUsageCollector;
use tidb_stats_handle_usage_predicatecolumn::{cluster_predicate_column::ColStatsTimeInfo, predicate_column};
use tidb_stats_handle_util::{LeaseHolder, FLAG_WRAP_TXN};
use tidb_terror::MysqlError;

use crate::SessionStatsList;

/// Go `Tracker`: tracks the table deltas and the usage of column and index
/// stats, and dumps them to KV.
pub struct Tracker {
    pub(crate) pool: Arc<dyn StatsSessionPool>,
    pub(crate) lease: Arc<LeaseHolder>,
    pub(crate) table_stats: Arc<dyn NonPseudoPhysicalTableStatsGetter>,
    /// All the index usage collectors the sessions use.
    pub(crate) idx_usage_collector: Arc<IndexUsageCollector>,
    /// All the stats collectors the sessions use.
    pub(crate) session_stats: SessionStatsList,
}

impl Tracker {
    /// Go `NewTracker`: dumps the stats usage in the sessions of `pool`, and
    /// reads the table stats from `table_stats`.
    pub fn new(
        pool: Arc<dyn StatsSessionPool>,
        lease: Arc<LeaseHolder>,
        table_stats: Arc<dyn NonPseudoPhysicalTableStatsGetter>,
    ) -> Self {
        Self {
            pool,
            lease,
            table_stats,
            idx_usage_collector: Arc::new(IndexUsageCollector::new()),
            session_stats: SessionStatsList::new(),
        }
    }

    /// Go `Tracker.LoadColumnStatsUsage`: all columns' usage information, in
    /// the time zone `loc`.
    ///
    /// # Errors
    /// The statement that failed.
    pub fn load_column_stats_usage(
        &self,
        loc: &tidb_datatype::SessionTimeZone,
    ) -> Result<HashMap<TableItemID, ColStatsTimeInfo>, MysqlError> {
        let mut col_stats_map = HashMap::new();
        self.pool.call_with_sctx(
            &mut |sctx| {
                col_stats_map = predicate_column::load_column_stats_usage(sctx, loc)?;
                Ok(())
            },
            &[],
        )?;
        Ok(col_stats_map)
    }

    /// Go `predicateColumnsGetter.GetPredicateColumns`: the columns whose
    /// stats generating query plans used.
    ///
    /// # Errors
    /// The statement that failed.
    pub fn get_predicate_columns(&self, tbl_info: &TableInfo) -> Result<Vec<i64>, MysqlError> {
        get_predicate_columns(self.pool.as_ref(), tbl_info)
    }
}

/// Go `predicateColumnsGetter.GetPredicateColumns` in the sessions of `pool`.
///
/// # Errors
/// The statement that failed.
pub fn get_predicate_columns(pool: &dyn StatsSessionPool, tbl_info: &TableInfo) -> Result<Vec<i64>, MysqlError> {
    let mut column_ids = Vec::new();
    pool.call_with_sctx(
        &mut |sctx| {
            column_ids = predicate_column::get_predicate_columns(sctx, tbl_info)?;
            Ok(())
        },
        &[FLAG_WRAP_TXN],
    )?;
    Ok(column_ids)
}
