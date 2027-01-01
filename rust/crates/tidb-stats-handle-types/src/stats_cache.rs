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

//! Go `types.StatsCache`'s write side as `syncload` reaches it.

use std::sync::Arc;

use tidb_stats::Table;
use tidb_terror::MysqlError;

/// Go `StatsCache.UpdateStatsCache`: publishes freshly loaded tables.
pub trait StatsCache: Send + Sync {
    /// Publishes `tables`, keyed by physical table ID, replacing older ones.
    fn update_stats_cache(&self, tables: Vec<(i64, Arc<Table>)>);
}

/// Go `types.PhysicalTableStatsGetter`.
pub trait PhysicalTableStatsGetter: Send + Sync {
    /// Go `GetPhysicalTableStats`: the statistics of one physical table of
    /// `table`, a table of database `db`; `None` for a table that has only
    /// Go's `PseudoTable`.
    fn get_physical_table_stats(&self, physical_id: i64, table: &tidb_model::TableInfo, db: &str) -> Option<Arc<Table>>;
}

/// Go `types.NonPseudoPhysicalTableStatsGetter`.
pub trait NonPseudoPhysicalTableStatsGetter: Send + Sync {
    /// Go `GetNonPseudoPhysicalTableStats`: the statistics the cache holds of
    /// one physical table; `None` when it has none or only pseudo ones.
    fn get_non_pseudo_physical_table_stats(&self, physical_id: i64) -> Option<Arc<Table>>;
}

/// Go `types.StatsCacheLoader`: loads stored statistics into the cache.
pub trait StatsCacheLoader: Send + Sync {
    /// Go `StatsCacheLoader.Update`: reloads the statistics of the physical
    /// tables from the storage; no ids stand for the tables that changed.
    ///
    /// # Errors
    /// The statistics could not be read.
    fn update(&self, is: &tidb_infoschema::SessionExtendedInfoSchema, physical_ids: &[i64]) -> Result<(), MysqlError>;
}

/// Go `types.AnalyzeVersionChecker`.
pub trait AnalyzeVersionChecker: Send + Sync {
    /// Go `AnalyzeVersionMatches`: whether the stored statistics of the
    /// physical tables have the version ANALYZE was asked for; missing ones
    /// match any.
    ///
    /// # Errors
    /// The versions could not be read.
    fn analyze_version_matches(&self, physical_ids: &[i64], requested_version: i64) -> Result<bool, MysqlError>;
}
