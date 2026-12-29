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

//! `ANALYZE TABLE`: the `AdminStmt::AnalyzeTable` arm of
//! `crate::admin::AdminExec::admin_next`.
//!
//! Every named table is analyzed by the cluster analyzer (Go's
//! `AnalyzeExec` over TiKV, [`crate::real_tikv_analyze`]); this session adds
//! what Go's plan carries from the session: its options, and the LOCAL
//! temporary table the name resolves to, which the TiKV catalog never holds.
//! A temporary table's requests go to TiKV like any other's, so they read
//! none of its rows, as Go's do.

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::analyze::AnalyzeStatement;
use crate::real_tikv_analyze::AnalyzeExecReport;
use crate::DriverError;

/// Go `AnalyzeExec` for the tables this session's catalog holds.
pub trait AnalyzeExec: crate::show::exec::ShowExec {
    /// Go `broadcast` over the session's `kv.TiDB` client.
    fn broadcast(&mut self, sql: &str) -> Result<(), DriverError>;
    /// Go `GetPlanCtx().IsCrossKS()`: the session runs on another keyspace
    /// than its node's.
    fn is_cross_ks(&self) -> bool;
    /// Go `pdhelper.GlobalPDHelper`.
    fn approximate_table_counts(
        &self,
    ) -> std::sync::Arc<dyn tidb_pdhelper::ApproximateTableCountProvider>;
    /// Moves the statement context's warnings onto the session.
    fn drain_context_warnings(&mut self, ctx: &crate::StmtContext);

    /// Go `AnalyzeExec.Next`'s `FLUSH STATS_DELTA` of this session's own
    /// pending deltas before sampling.
    fn publish_table_delta(&self);
    /// Starts the statement's own warnings.
    fn begin_routed_statement_warnings(&mut self);
    /// Appends one warning of a routed statement.
    fn append_routed_warning(&mut self, code: u16, message: String);
    /// Appends one note of a routed statement.
    fn append_routed_note(&mut self, code: u16, message: String);
    /// The session's catalog, read even after a panic poisoned its lock.
    fn catalog_ignoring_poison(&self) -> tidb_goruntime::sync::MutexGuard<'_, crate::SessionExtendedInfoSchema>;

    /// Go `AnalyzeExec` for the planned `Analyze`: runs it through `service`
    /// after `Compile` checked its privileges. The user's transaction is left
    /// alone, as Go's executor leaves it.
    fn run_analyze_statements(
        &mut self,
        plan: &tidb_planner::plan_builder::analyze::Analyze,
        build_ctx: Option<&crate::StmtContext>,
        service: &dyn AnalyzeService,
    ) -> Result<(), DriverError> {
        // Go `executorBuilder.buildAnalyze` flushes `FLUSH STATS_DELTA` for
        // the column tasks' tables before they read `mysql.stats_meta`; this
        // session's pending deltas are published first.
        self.publish_table_delta();
        // Go `ResetContextOfStmt`'s ANALYZE branch: the session's MemTracker
        // takes no limit of its own and joins `GlobalAnalyzeMemoryTracker`,
        // whose limit is `tidb_mem_quota_analyze`; it stays there until the
        // session closes.
        let session_tracker = Arc::clone(self.analyze_statement_context().statement_memory().session_tracker());
        session_tracker.set_bytes_limit(-1);
        session_tracker.attach_to(&tidb_memory::GLOBAL_ANALYZE_MEMORY_TRACKER);
        let column_task_tables = crate::real_tikv_analyze::analyze_col_task_tables(plan);
        self.flush_stats_delta_for_analyze(&column_task_tables, service)?;
        self.begin_routed_statement_warnings();
        // The planner's warnings, appended while `Compile` built the plan.
        if let Some(build_ctx) = build_ctx {
            self.drain_context_warnings(build_ctx);
        }
        let mut vars = self.analyze_statement_with_session_options(&AnalyzeStatement::session_vars());
        // Go `buildAnalyze`'s executors pass `e.ctx.GetDistSQLCtx()` and the
        // plan's ID to `distsql.Analyze`; the statement's RU reads the scan
        // bytes they record under it.
        let statement_context = self.analyze_statement_context();
        vars.runtime_stats = crate::analyze::AnalyzeRuntimeStats {
            dctx: statement_context.dist_sql_stats(),
            plan_id: i64::from(plan.id),
        };
        crate::explain::publish_analyze_process_info(&statement_context, plan, &self.catalog_ignoring_poison())?;
        statement_context.record_statement_ru_plan(
            crate::StoredPlan::new(Arc::new(plan.clone())),
            statement_context
                .executor_runtime_stats_source()
                .cloned()
                .map(|source| crate::StoredPlan::of_any(source as _)),
        );
        // Go's session `InfoSchema` holds the LOCAL temporary tables beside
        // the stored ones, so the cache update reloads them too.
        let mut local_temporary_tables = Vec::new();
        for tbl_info in plan
            .col_tasks
            .iter()
            .map(|task| &task.tbl_info)
            .chain(plan.idx_tasks.iter().map(|task| &task.tbl_info))
        {
            let local = tbl_info.read().temp_table_type == tidb_model::TempTableType::LOCAL;
            if local && !local_temporary_tables.iter().any(|known: &tidb_model::GoShared<tidb_model::TableInfo>| known.read().id == tbl_info.read().id) {
                local_temporary_tables.push(tbl_info.clone());
            }
        }
        let started = tidb_goruntime::time::Instant::now();
        let analyzed = service.execute(plan, &vars);
        if let Some(basic) = statement_context
            .executor_runtime_stats_source()
            .and_then(|stats| stats.basic_runtime_stats(i64::from(plan.id)))
        {
            basic.record_next(started.elapsed(), 0);
        }
        let report = match analyzed {
            Ok(report) => report,
            Err(error) => {
                self.drain_context_warnings(&vars.eval_context);
                return Err(error);
            }
        };
        // Go's builder appends its notes before the executor runs.
        for (note, code, message) in report.build_diagnostics {
            if note {
                self.append_routed_note(code, message);
            } else {
                self.append_routed_warning(code, message);
            }
        }
        self.drain_context_warnings(&vars.eval_context);
        for (code, message) in report.exec_warnings {
            self.append_routed_warning(code, message);
        }
        // Go ends `AnalyzeExec.Next` with `return statsHandle.Update(...)`, so
        // a failed cache update fails the statement although every table's
        // statistics are already stored.
        if let Some(physical_ids) = report.table_and_partition_ids {
            service.update_stats_cache(&physical_ids, &local_temporary_tables)?;
        }
        Ok(())
    }

    /// Go `flushStatsDeltaForAnalyze`: flushes pending stats deltas for the
    /// tables whose column-analyze tasks will capture base count /
    /// modify_count from `mysql.stats_meta`. Without this, a stale
    /// pre-analyze delta can be applied later and double count rows or
    /// modifications.
    fn flush_stats_delta_for_analyze(
        &mut self,
        column_task_tables: &[(String, String)],
        service: &dyn AnalyzeService,
    ) -> Result<(), DriverError> {
        if self.is_cross_ks() {
            // On next-gen, a DXF service node runs ANALYZE for tables of other keyspaces. It cannot
            // broadcast to the TiDB servers that hold their deltas, so the flush must happen before
            // ANALYZE starts.
            return Ok(());
        }
        let flush_objects = collect_stats_delta_flush_objects_for_analyze(
            column_task_tables
                .iter()
                .map(|(db_name, table_name)| (db_name.as_str(), table_name.as_str())),
        );
        self.flush_stats_delta(flush_objects, service)
    }

    /// Go `FlushTableStatsDeltaForAnalyze`: makes the TiDB nodes flush their
    /// pending stats deltas of the table.
    fn flush_table_stats_delta_for_analyze(
        &mut self,
        db_name: &str,
        table_name: &str,
        service: &dyn AnalyzeService,
    ) -> Result<(), DriverError> {
        let object = tidb_ast::StatsObject::Table {
            database: Some(db_name.to_owned()),
            table: table_name.to_owned(),
        };
        self.flush_stats_delta(vec![object], service)
    }

    /// Go `flushStatsDelta`.
    fn flush_stats_delta(
        &mut self,
        flush_objects: Vec<tidb_ast::StatsObject>,
        service: &dyn AnalyzeService,
    ) -> Result<(), DriverError> {
        if flush_objects.is_empty() {
            return Ok(());
        }
        // HACK: test binaries have no real RPC peer to broadcast to; dump
        // locally instead.
        if tidb_intest::in_test() && !self.can_broadcast_analyze_stats_delta_for_test() {
            return self.flush_stats_delta_on_current_instance(&flush_objects, &|ids| service.flush_stats_delta(ids));
        }
        let stmt = tidb_ast::Stmt::Admin(tidb_ast::NodeBox::new(tidb_ast::AdminStmt::Flush(
            Box::new(tidb_ast::FlushStmt {
                no_write_to_binlog: false,
                target: tidb_ast::FlushStmtType::StatsDelta {
                    objects: flush_objects,
                    cluster: true,
                },
            }),
        )));
        self.try_broadcast(&stmt.restore())
    }

    /// Go `tryBroadcast`: runs `FLUSH STATS_DELTA ... CLUSTER` to flush
    /// every TiDB's pending deltas before analyze. A peer on an older release
    /// that cannot decode the BroadcastQuery executor rejects it with "this
    /// exec type <n> doesn't support yet"; the pre-flush is best-effort, so
    /// that is a warning and the analyze proceeds. Other errors propagate.
    fn try_broadcast(&mut self, sql: &str) -> Result<(), DriverError> {
        let Err(error) = self.broadcast(sql) else {
            return Ok(());
        };
        if !is_unsupported_broadcast_query_err(&error) {
            return Err(error);
        }
        tidb_stats_handle_logutil::stats_logger().warn(
            "FLUSH STATS_DELTA CLUSTER broadcast rejected by a peer TiDB during analyze; \
             proceeding without the cluster-wide pre-analyze flush",
            &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
        );
        Ok(())
    }

    /// Go `canBroadcastAnalyzeStatsDeltaForTest`: every listed TiDB but a
    /// placeholder must answer a TCP dial at its status address.
    fn can_broadcast_analyze_stats_delta_for_test(&self) -> bool {
        let Some(syncer) = self.viewer_state().server_info_syncer else {
            return false;
        };
        let Ok(servers) = syncer.get_all_server_info() else {
            return false;
        };
        let rpc_addrs: Vec<String> = servers
            .values()
            // Go 3c54db9b782: skip processes that register server info but
            // cannot receive TiDB RPC, such as standalone BR.
            .filter(|server| !server.static_info.is_disable_rpc())
            .map(|server| {
                // In-process test domains can register server info without
                // starting a TiDB RPC listener.
                if server.static_info.ip.is_empty() {
                    String::new()
                } else {
                    tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
                        &server.static_info.ip,
                        server.static_info.status_port,
                    )
                }
            })
            .collect();
        can_broadcast_to_tidb_rpc_for_test(&rpc_addrs)
    }

    /// The tables the planned (qualified, deduplicated) `objects` of a
    /// `FLUSH STATS_DELTA` or `REFRESH STATS` name: a missing database warns
    /// 1049 and a missing table 1146, each skipped. `None` is `*.*`.
    fn stats_object_tables(
        &mut self,
        objects: &[tidb_ast::StatsObject],
        logs: &crate::stats_exec::StatsObjectLogs,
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
    /// `dump_stats_delta_to_kv` is the statistics handle's
    /// `DumpStatsDeltaToKV`, whose empty list means every table.
    fn flush_stats_delta_on_current_instance(
        &mut self,
        objects: &[tidb_ast::StatsObject],
        dump_stats_delta_to_kv: &dyn Fn(&[i64]) -> Result<(), DriverError>,
    ) -> Result<(), DriverError> {
        let mut target_ids = Vec::new();
        if let Some(tables) = self.stats_object_tables(objects, &crate::stats_exec::FLUSHING_STATS_DELTA)? {
            for table in tables {
                target_ids.extend(table.read().physical_table_ids());
            }
            if target_ids.is_empty() {
                tidb_stats_handle_logutil::stats_logger().info("No valid database or table to flush stats delta", &[]);
                return Ok(());
            }
        }
        self.publish_table_delta();
        dump_stats_delta_to_kv(&target_ids)
    }

    /// The statement with the options Go reads from session variables when
    /// it builds the analyze plan.
    fn analyze_statement_with_session_options(
        &self,
        statement: &AnalyzeStatement,
    ) -> AnalyzeStatement {
        let mut statement = statement.clone();
        let on = |name: &str| {
            self.session_vars()
                .system_value(name)
                .is_ok_and(|value| tidb_vardef::option_values::tidb_opt_on(&value))
        };
        // Go `buildAnalyze`: "auto " when the session is `InRestrictedSQL`.
        statement.auto_analyze = self.session_vars().restricted_sql;
        // Go `vardef.PersistAnalyzeOptions`.
        statement.persist_options = tidb_vardef::PERSIST_ANALYZE_OPTIONS.load(std::sync::atomic::Ordering::SeqCst);
        statement.dynamic_partition_prune = self.session_vars().is_dynamic_partition_prune_enabled();
        statement.skip_missing_partition_stats =
            on(tidb_vardef::tidb_vars::TIDB_SKIP_MISSING_PARTITION_STATS);
        statement.enable_ddl_analyze_exec_opt = self.session_vars().enable_ddl_analyze_exec_opt;
        statement.analyze_snapshot = on(tidb_vardef::tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT);
        statement.scan_concurrency =
            analyze_scan_concurrency(self.session_vars(), statement.auto_analyze, statement.enable_ddl_analyze_exec_opt);
        statement.store_batch_size = self.session_vars().analyze_store_batch_size();
        statement.build_stats_concurrency = build_stats_concurrency(self.session_vars(), statement.auto_analyze);
        statement.analyze_partition_concurrency = self
            .session_vars()
            .system_value(tidb_vardef::tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(tidb_vardef::defaults::DEF_TIDB_ANALYZE_PARTITION_CONCURRENCY as usize);
        // Go `getBuildSamplingStatsConcurrency`, resolved once before the
        // workers fan out.
        statement.sampling_stats_concurrency = self
            .session_vars()
            .system_value(tidb_vardef::tidb_vars::TIDB_BUILD_SAMPLING_STATS_CONCURRENCY)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(tidb_vardef::defaults::DEF_BUILD_SAMPLING_STATS_CONCURRENCY as usize);
        statement.eval_context = self.analyze_statement_context().into();
        statement
    }
}

/// Samples and persists the statistics an `ANALYZE` builds.
pub trait AnalyzeService {
    /// Go `AnalyzeExec.Next`'s `FLUSH STATS_DELTA` before sampling, over the
    /// physical ids the session resolved (never empty: empty would mean
    /// every table).
    fn flush_stats_delta(&self, target_ids: &[i64]) -> Result<(), DriverError>;
    /// Go `buildAnalyze` and `AnalyzeExec.Next` over the planned `Analyze`:
    /// runs and persists its analysis.
    fn execute(
        &self,
        plan: &tidb_planner::plan_builder::analyze::Analyze,
        vars: &AnalyzeStatement,
    ) -> Result<AnalyzeExecReport, DriverError>;
    /// Go `AnalyzeExec.Next`'s closing `statsHandle.Update(ctx, infoSchema,
    /// tableAndPartitionIDs...)` over every analyzed table's physical ids;
    /// its failure is the statement's error. `local_temporary_tables` are
    /// the analyzed tables the session's `InfoSchema` holds beside the
    /// stored ones.
    fn update_stats_cache(
        &self,
        physical_ids: &[i64],
        local_temporary_tables: &[tidb_model::GoShared<tidb_model::TableInfo>],
    ) -> Result<(), DriverError>;
}

/// Go `collectStatsDeltaFlushObjectsForAnalyze`: the database-qualified
/// tables whose stats deltas must be flushed before building column analyze
/// tasks, each once. A column task is its `(DBName, TableName)`.
fn collect_stats_delta_flush_objects_for_analyze<'a>(
    col_tasks: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<tidb_ast::StatsObject> {
    let mut seen_objects = BTreeSet::new();
    let mut flush_objects = Vec::new();
    for (db_name, table_name) in col_tasks {
        // Go: "analyze column task must have database-qualified table name".
        if db_name.is_empty() || table_name.is_empty() {
            continue;
        }
        if !seen_objects.insert((db_name, table_name)) {
            continue;
        }
        flush_objects.push(tidb_ast::StatsObject::Table {
            database: Some(db_name.to_owned()),
            table: table_name.to_owned(),
        });
    }
    flush_objects
}

/// Go `isUnsupportedBroadcastQueryErr`: a peer rejecting the BroadcastQuery
/// coprocessor executor with "this exec type <n> doesn't support yet".
fn is_unsupported_broadcast_query_err(error: &DriverError) -> bool {
    let msg = error.to_string();
    msg.contains("exec type") && msg.contains("doesn't support yet")
}

/// Go `canBroadcastToTiDBRPCForTest`.
fn can_broadcast_to_tidb_rpc_for_test(rpc_addrs: &[String]) -> bool {
    !rpc_addrs.is_empty() && rpc_addrs.iter().all(|addr| is_tidb_rpc_reachable_for_test(addr))
}

/// Go `isTiDBRPCReachableForTest`: a 50 ms TCP dial.
fn is_tidb_rpc_reachable_for_test(addr: &str) -> bool {
    use std::net::ToSocketAddrs;
    if addr.is_empty() {
        return false;
    }
    let Ok(addrs) = addr.to_socket_addrs() else {
        return false;
    };
    addrs.into_iter().any(|addr| {
        std::net::TcpStream::connect_timeout(&addr, std::time::Duration::from_millis(50)).is_ok()
    })
}

/// Go `getBuildStatsConcurrency`, after `ExecStmt.Exec` gave a restricted
/// ANALYZE `tidb_auto_build_stats_concurrency` as its build concurrency.
#[must_use]
pub fn build_stats_concurrency(vars: &tidb_variable::SessionVars, in_restricted_sql: bool) -> usize {
    let name = if in_restricted_sql {
        tidb_vardef::tidb_vars::TIDB_AUTO_BUILD_STATS_CONCURRENCY
    } else {
        tidb_vardef::tidb_vars::TIDB_BUILD_STATS_CONCURRENCY
    };
    vars.system_value(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(tidb_vardef::defaults::DEF_BUILD_STATS_CONCURRENCY as usize)
}

/// Go `ExecStmt.Exec`: a system session's ANALYZE scans with
/// `tidb_sysproc_scan_concurrency`, but the one a DDL waits for with the
/// concurrency the DDL set on the session.
#[must_use]
pub fn analyze_scan_concurrency(vars: &tidb_variable::SessionVars, in_restricted_sql: bool, ddl_analyze: bool) -> i64 {
    let name = if in_restricted_sql && !ddl_analyze {
        tidb_vardef::tidb_vars::TIDB_SYS_PROC_SCAN_CONCURRENCY
    } else {
        tidb_vardef::tidb_vars::TIDB_ANALYZE_DIST_SQL_SCAN_CONCURRENCY
    };
    vars.system_value(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(tidb_vardef::defaults::DEF_ANALYZE_DIST_SQL_SCAN_CONCURRENCY)
}

/// Go `pkg/executor/analyze_utils_test.go`.
#[cfg(test)]
mod analyze_utils_test {
    use super::*;

    /// Go `TestIsUnsupportedBroadcastQueryErr`.
    #[test]
    fn test_is_unsupported_broadcast_query_err() {
        let err = |message: &str| DriverError::Mysql(crate::MysqlError::unknown(message));
        // An old peer rejects the BroadcastQuery executor during a rolling
        // upgrade; the message is produced by PBPlanBuilder.pbToPhysicalPlan.
        assert!(is_unsupported_broadcast_query_err(&err(
            "other error: this exec type 17 doesn't support yet"
        )));
        assert!(is_unsupported_broadcast_query_err(&err(
            "this exec type 17 doesn't support yet"
        )));

        // Unrelated errors must still propagate and fail analyze.
        assert!(!is_unsupported_broadcast_query_err(&err("context canceled")));
        assert!(!is_unsupported_broadcast_query_err(&err("region unavailable")));
    }

    /// Go `TestCollectStatsDeltaFlushObjectsForAnalyzeDottedNames`.
    #[test]
    fn test_collect_stats_delta_flush_objects_for_analyze_dotted_names() {
        let flush_objects = collect_stats_delta_flush_objects_for_analyze([
            // Quoted identifiers may contain dots. These first two targets
            // both stringify to "a.b.c" if db and table names are joined
            // with ".".
            ("a.b", "c"),
            ("a", "b.c"),
            // Keep the duplicate target deduped.
            ("a", "b.c"),
        ]);
        let targets: Vec<(String, String)> = flush_objects
            .into_iter()
            .map(|object| match object {
                tidb_ast::StatsObject::Table { database, table } => (database.unwrap(), table),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(
            targets,
            [("a.b".to_owned(), "c".to_owned()), ("a".to_owned(), "b.c".to_owned())]
        );
    }

    /// Go `TestCanBroadcastToTiDBRPCForTestRejectsInvalidEndpoints`.
    #[test]
    fn test_can_broadcast_to_tidb_rpc_for_test_rejects_invalid_endpoints() {
        // In-process domains can register multiple server infos with an
        // empty IP but no TiDB RPC listener. Such targets must not take the
        // broadcast path.
        assert!(!can_broadcast_to_tidb_rpc_for_test(&[String::new(), String::new()]));
    }
}
