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

//! The statistics statements Go's executors run (`SimpleExec`'s
//! `FLUSH STATS_DELTA` and `DROP STATS`, `LockStatsExec`, `LoadStatsExec`):
//! the name resolution, privileges, warnings and the dump's parse are the
//! executor's, and the domain's statistics handle writes `mysql.stats_*`.

use std::sync::Arc;

use crate::analyze::exec::AnalyzeExec;
use tidb_stats_handle_storage::json::parse_stats_json;
use tidb_stats_handle_storage::stats_read_writer;
use tidb_stats_util::JsonTable;
use crate::{DriverError, SessionExtendedInfoSchema, TableCommon};

/// What [`AnalyzeExec::stats_object_tables`] logs of an object that is not there
/// or empty.
pub struct StatsObjectLogs {
    pub(crate) no_table: &'static str,
    pub(crate) missing_database: &'static str,
    pub(crate) missing_table: &'static str,
}

pub(crate) const FLUSHING_STATS_DELTA: StatsObjectLogs = StatsObjectLogs {
    no_table: "No table in the database when flushing stats delta",
    missing_database: "Failed to find database when flushing stats delta",
    missing_table: "Failed to find table when flushing stats delta",
};

const REFRESHING_STATS: StatsObjectLogs = StatsObjectLogs {
    no_table: "No table in the database when refreshing stats",
    missing_database: "Failed to find database when refreshing stats",
    missing_table: "Failed to find table when refreshing stats",
};

/// Go's statistics-statement executors over the session.
pub trait StatsExec: AnalyzeExec {
    /// Go `executeRefreshStatsOnCurrentInstance`: `Handle.InitStats(Lite)`
    /// reloads the named tables; `*.*` reloads every table. When every named
    /// object is missing nothing is reloaded.
    fn execute_refresh_stats_on_current_instance(
        &mut self,
        stmt: &tidb_ast::RefreshStatsStmt,
        stats_handle: &tidb_stats_handle::Handle,
    ) -> Result<(), DriverError> {
        let mut table_ids = Vec::new();
        if let Some(tables) = self.stats_object_tables(&stmt.objects, &REFRESHING_STATS)? {
            table_ids.extend(tables.iter().map(|table| table.read().id));
            if table_ids.is_empty() {
                tidb_stats_handle_logutil::stats_logger().info("No valid database or table to refresh stats", &[]);
                return Ok(());
            }
        }
        use tidb_stats_handle::bootstrap::InitialStatsLoad;
        let mode = match stmt.mode {
            Some(tidb_ast::RefreshStatsMode::Lite) => InitialStatsLoad::Lite,
            Some(tidb_ast::RefreshStatsMode::Full) => InitialStatsLoad::IndexFull,
            None if tidb_config::config_tree::config::get_global_config()
                .performance
                .lite_init_stats =>
            {
                InitialStatsLoad::Lite
            }
            None => InitialStatsLoad::IndexFull,
        };
        let is = Arc::new(self.get_txn_info_schema()?);
        tidb_stats_handle::bootstrap::init_stats(Arc::clone(stats_handle.pool()), &is, stats_handle.cache(), &table_ids, mode)
            .map_err(DriverError::unsupported)
    }

    /// Go `SimpleExec.executeDropStats`' id resolution. `None` is a statement
    /// that is not DROP STATS.
    fn drop_stats_ids(&mut self, stmt: &tidb_ast::Stmt) -> Result<Option<Vec<i64>>, DriverError> {
        let tidb_ast::Stmt::Admin(admin) = stmt else {
            return Ok(None);
        };
        let tidb_ast::AdminStmt::DropStats(drop) = admin.as_ref() else {
            return Ok(None);
        };
        self.resolve_drop_stats(drop).map(|(_, ids)| Some(ids))
    }

    /// The tables a DROP STATS names and the statistics ids it drops.
    ///
    /// Without a partition clause every named table drops its partitions and
    /// itself; `GLOBAL` drops the first table's own id; a partition list
    /// drops the first table's named partitions (`GetPhysicalIDsAndPartitionNames`).
    /// Each id is planned once: the soft delete is idempotent per id.
    fn resolve_drop_stats(
        &mut self,
        stmt: &tidb_ast::DropStatsStmt,
    ) -> Result<(Vec<Arc<TableCommon>>, Vec<i64>), DriverError> {
        let mut tables = Vec::with_capacity(stmt.tables.len());
        for path in &stmt.tables {
            let (database, name) = tidb_infoschema::split_table_path(path, &self.session_vars().current_db)?;
            let (database, name) = (database.to_owned(), name.to_owned());
            let table =
                self.with_catalog_mut(|catalog| Ok(Arc::clone(catalog.base_table_by_name(&database, &name)?)))?;
            tables.push(table);
        }
        let physical_ids = |table: &TableCommon, partitions: &[String]| {
            tidb_planner::plan_builder::analyze::get_physical_ids_and_partition_names(&table.read_meta(), partitions)
                .map(|(ids, _)| ids)
                .map_err(crate::driver::planner_error_to_driver)
        };
        let mut ids = Vec::new();
        if stmt.global {
            ids.push(tables[0].table_id());
        } else if stmt.partitions.is_empty() {
            for table in &tables {
                ids.extend(physical_ids(table, &[])?);
                ids.push(table.table_id());
            }
        } else {
            ids = physical_ids(&tables[0], &stmt.partitions)?;
        }
        let mut seen = std::collections::BTreeSet::new();
        ids.retain(|id| seen.insert(*id));
        Ok((tables, ids))
    }

    /// Go `SimpleExec.executeDropStats`: `DeleteTableStatsFromKV(ids, true)`,
    /// then `Update(ctx, is)`. The statistics handle commits its own
    /// transaction, so the user's is not moved.
    fn run_drop_stats(
        &mut self,
        physical_ids: &[i64],
        stats_handle: &tidb_stats_handle::Handle,
    ) -> Result<(), DriverError> {
        stats_read_writer::delete_table_stats_from_kv(&**stats_handle.pool(), physical_ids, true)?;
        Ok(stats_handle.analyze_handle().stats_cache_loader.update(&self.get_txn_info_schema()?, &[])?)
    }

    /// Go `LockExec.Next` and `UnlockExec.Next`: the tables resolve against
    /// the domain's latest schema (`do.InfoSchema()`) before the handle's
    /// transaction.
    ///
    /// Unlike DDL and ANALYZE, Go does not move the user's transaction: the
    /// stats handle borrows a separate restricted session and commits only
    /// its `mysql.stats_*` changes. `Compile` checked every target's
    /// privileges before any lock row changes.
    fn run_stats_lock(
        &mut self,
        statement: &tidb_executor_lockstats::ClusterStatsLockStatement,
        latest_info_schema: &SessionExtendedInfoSchema,
        stats_handle: &tidb_stats_handle::Handle,
    ) -> Result<(), DriverError> {
        let request = statement
            .resolve(latest_info_schema)
            .map_err(tidb_stats_handle_lockstats::cluster_stats_lock::cluster_stats_lock_error)?;
        let mut warning = String::new();
        stats_handle.pool().call_with_sctx(
            &mut |sctx| {
                warning = tidb_stats_handle_lockstats::session_stats_lock::execute_stats_lock(sctx, &request)?;
                Ok(())
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )?;
        if !warning.is_empty() {
            self.append_routed_warning(1105, warning);
        }
        Ok(())
    }

    /// Go `LoadStatsInfo.Update` over the bytes the client transferred.
    /// Go's JSON decoder replaces invalid UTF-8 rather than refusing it, and
    /// a dump of `null` is a successful no-op.
    fn run_load_stats(
        &mut self,
        data: &[u8],
        stats_handle: &tidb_stats_handle::Handle,
    ) -> Result<(), DriverError> {
        let Some(json) = parse_load_stats_dump(data)? else {
            return Ok(());
        };
        self.load_stats_from_json(&json, stats_handle)
    }

    /// Go `ReadWriter.LoadStatsFromJSON(ctx, is, json, 0)`.
    fn load_stats_from_json(
        &self,
        json: &JsonTable,
        stats_handle: &tidb_stats_handle::Handle,
    ) -> Result<(), DriverError> {
        let is = self.get_txn_info_schema()?;
        stats_read_writer::load_stats_from_json_no_update(
            &tidb_gocontext::Context::background(),
            &**stats_handle.pool(),
            stats_handle.lease(),
            &is,
            json,
            0,
        )?;
        Ok(stats_handle.analyze_handle().stats_cache_loader.update(&is, &[])?)
    }
}

impl<T: AnalyzeExec> StatsExec for T {}

/// The dump `LOAD STATS` transferred, `None` when there is nothing to load
/// (an empty transfer or JSON `null`).
pub fn parse_load_stats_dump(data: &[u8]) -> Result<Option<JsonTable>, DriverError> {
    if data.is_empty() {
        return Ok(None);
    }
    let json = parse_stats_json(&String::from_utf8_lossy(data))
        .map_err(|error| DriverError::unsupported(error.to_string()))?;
    if json.table_name.is_empty() && json.version == 0 {
        return Ok(None);
    }
    Ok(Some(json))
}
