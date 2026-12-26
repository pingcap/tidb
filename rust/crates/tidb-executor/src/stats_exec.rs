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
//! executor's, and a [`StatsStatementService`] writes `mysql.stats_*`, as
//! Go's `domain.StatsHandle()` does.

use std::sync::Arc;

use crate::analyze::exec::AnalyzeExec;
use tidb_stats_handle_storage::json::parse_stats_json;
use tidb_stats_util::JsonTable;
use crate::{DriverError, TableCommon, TableEntry};

/// What [`StatsExec::stats_object_tables`] logs of an object that is not there
/// or empty.
pub struct StatsObjectLogs {
    no_table: &'static str,
    missing_database: &'static str,
    missing_table: &'static str,
}

const FLUSHING_STATS_DELTA: StatsObjectLogs = StatsObjectLogs {
    no_table: "No table in the database when flushing stats delta",
    missing_database: "Failed to find database when flushing stats delta",
    missing_table: "Failed to find table when flushing stats delta",
};

const REFRESHING_STATS: StatsObjectLogs = StatsObjectLogs {
    no_table: "No table in the database when refreshing stats",
    missing_database: "Failed to find database when refreshing stats",
    missing_table: "Failed to find table when refreshing stats",
};

/// Writes the statistics storage the statistics statements change.
pub trait StatsStatementService {
    /// Go `DumpStatsDeltaToKV` for `target_ids`; empty means every table.
    fn flush_stats_delta(&self, target_ids: &[i64]) -> Result<(), DriverError>;
    /// Go `Handle.InitStats` (`IndexFull`) or `Handle.InitStatsLite` for
    /// `table_ids` over the latest schema. Empty ids load every table and
    /// the result replaces the cache (`Replace`); otherwise each loaded
    /// table is put into it (`Put`).
    fn init_stats(
        &self,
        table_ids: &[i64],
        mode: tidb_stats_handle::bootstrap::InitialStatsLoad,
    ) -> Result<(), DriverError>;
    /// Go `DeleteTableStatsFromKV(ids, soft = true)` and the cache refresh
    /// after it.
    fn drop_stats(&self, physical_ids: &[i64]) -> Result<(), DriverError>;
    /// One `LOCK`/`UNLOCK STATS` internal transaction; returns the warning
    /// Go appends (empty for none).
    fn lock_stats(
        &self,
        statement: &tidb_executor_lockstats::ClusterStatsLockStatement,
    ) -> Result<String, DriverError>;
    /// Go `LoadStatsFromJSON` for one parsed, non-null dump.
    fn load_stats(&self, json: &JsonTable) -> Result<(), DriverError>;

    /// Go `getStatsForTable` for the plan replayer: the named table's
    /// statistics as JSON (`DumpStatsToJSON(..., true)`).
    fn plan_replayer_stats_json(&self, _db: &str, _table: &str) -> Result<Option<JsonTable>, DriverError> {
        Err(DriverError::unsupported("this node has no statistics to dump"))
    }

    /// Go `dumpStatsMemStatus`'s lines for the named table -- each index's
    /// and column's `<name>=<StatusToString>` -- or `None` without cached
    /// statistics.
    fn plan_replayer_stats_mem(
        &self,
        _db: &str,
        _table: &str,
    ) -> Result<Option<(Vec<String>, Vec<String>)>, DriverError> {
        Ok(None)
    }
}

/// Go's statistics-statement executors over the session.
pub trait StatsExec: AnalyzeExec {
    /// The tables the planned (qualified, deduplicated) `objects` of a
    /// `FLUSH STATS_DELTA` or `REFRESH STATS` name: a missing database warns
    /// 1049 and a missing table 1146, each skipped. `None` is `*.*`.
    fn stats_object_tables(
        &mut self,
        objects: &[tidb_ast::StatsObject],
        logs: &StatsObjectLogs,
    ) -> Result<Option<Vec<tidb_model::GoShared<tidb_model::TableInfo>>>, DriverError> {
        use tidb_infoschema::infoschema_errors::{ERR_DATABASE_NOT_EXISTS, ERR_TABLE_NOT_EXISTS};
        use tidb_log::Field;
        if matches!(objects, [tidb_ast::StatsObject::Global]) {
            return Ok(None);
        }
        let logger = tidb_stats_handle_logutil::stats_logger();
        let current_database = self.session_vars().current_db.clone();
        let mut found = Vec::new();
        for object in objects {
            let missing = match object {
                tidb_ast::StatsObject::Database(database) => {
                    let tables = {
                        let is = self.catalog_ignoring_poison();
                        is.schema_exists(database).then(|| is.schema_table_infos(database))
                    };
                    let db = [Field::string("db", database)];
                    match tables {
                        Some(tables) => {
                            let tables = tables.map_err(|error| DriverError::unsupported(error.to_string()))?;
                            if tables.is_empty() {
                                logger.info(logs.no_table, &db);
                            }
                            found.extend(tables);
                            continue;
                        }
                        None => {
                            logger.warn(logs.missing_database, &db);
                            ERR_DATABASE_NOT_EXISTS.gen_with_stack_by_args(&[database.as_str().into()])
                        }
                    }
                }
                tidb_ast::StatsObject::Table { database, table } => {
                    let database = database.as_deref().unwrap_or(&current_database);
                    let info = self.catalog_ignoring_poison().table_info_by_name(database, table);
                    if let Some((_, info)) = info {
                        found.push(info);
                        continue;
                    }
                    logger.warn(
                        logs.missing_table,
                        &[Field::string("db", database), Field::string("table", table)],
                    );
                    ERR_TABLE_NOT_EXISTS.gen_with_stack_by_args(&[database.into(), table.into()])
                }
                // Go: "No other scopes should be here".
                tidb_ast::StatsObject::Global => continue,
            };
            let missing = tidb_terror::MysqlError::from_terror(&missing);
            self.append_routed_warning(missing.code, missing.message);
        }
        Ok(Some(found))
    }

    /// Go `flushStatsDeltaOnCurrentInstance`, after publishing this session's
    /// own pending deltas: each table and its partitions.
    fn run_flush_stats_delta(
        &mut self,
        objects: &[tidb_ast::StatsObject],
        service: &dyn StatsStatementService,
    ) -> Result<(), DriverError> {
        let mut target_ids = Vec::new();
        if let Some(tables) = self.stats_object_tables(objects, &FLUSHING_STATS_DELTA)? {
            for table in tables {
                let table = table.read();
                target_ids.push(table.id);
                if let Some(pi) = table.get_partition_info() {
                    target_ids.extend(pi.read().definitions.map_visible(|definition| definition.id));
                }
            }
            if target_ids.is_empty() {
                tidb_stats_handle_logutil::stats_logger().info("No valid database or table to flush stats delta", &[]);
                return Ok(());
            }
        }
        self.publish_table_delta();
        service.flush_stats_delta(&target_ids)
    }

    /// Go `executeRefreshStatsOnCurrentInstance`: `Handle.InitStats(Lite)`
    /// reloads the named tables; `*.*` reloads every table. When every named
    /// object is missing nothing is reloaded.
    fn run_refresh_stats(
        &mut self,
        stmt: &tidb_ast::RefreshStatsStmt,
        service: &dyn StatsStatementService,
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
        service.init_stats(&table_ids, mode)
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
            let (database, name) = match path.as_slice() {
                [name] => (self.session_vars().current_db.to_string(), name.to_string()),
                [database, name] => (database.to_string(), name.to_string()),
                _ => {
                    return Err(DriverError::unsupported(
                        "DROP STATS of a malformed table name",
                    ))
                }
            };
            if database.is_empty() {
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
                ));
            }
            let table =
                self.with_catalog_mut(|catalog| match catalog.table_in(&database, &name) {
                    Some(TableEntry::Kv(table)) => Ok(Arc::clone(table)),
                    _ => Err(DriverError::from(
                        tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                            .gen_with_stack_by_args(&[(&database).into(), (&name).into()]),
                    )),
                })?;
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

    /// Runs `DROP STATS` through `service`. Go's statistics handle commits
    /// its own transaction, so the user's is not moved.
    fn run_drop_stats(
        &mut self,
        physical_ids: &[i64],
        service: &dyn StatsStatementService,
    ) -> Result<(), DriverError> {
        service.drop_stats(physical_ids)
    }

    /// Runs one `LOCK`/`UNLOCK STATS` through `service`.
    ///
    /// Unlike DDL and ANALYZE, Go does not move the user's transaction: the
    /// stats handle borrows a separate restricted session and commits only
    /// its `mysql.stats_*` changes. `Compile` checked every target's
    /// privileges before any lock row changes.
    fn run_stats_lock(
        &mut self,
        statement: &tidb_executor_lockstats::ClusterStatsLockStatement,
        service: &dyn StatsStatementService,
    ) -> Result<(), DriverError> {
        self.begin_routed_statement_warnings();
        let warning = service.lock_stats(statement)?;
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
        service: &dyn StatsStatementService,
    ) -> Result<(), DriverError> {
        let Some(json) = parse_load_stats_dump(data)? else {
            return Ok(());
        };
        service.load_stats(&json)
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
