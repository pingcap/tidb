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

//! The session side of Go's SHOW and ADMIN statements: `Compile` + `runStmt`
//! for a planned SHOW (`run_planned_show`), and the session primitives
//! `tidb_executor::show::exec::ShowExec`, `tidb_executor::admin::AdminExec`
//! and `tidb_executor::simple::exec::SimpleExec` read -- Go's `sctx`, its
//! domain and its session manager. The executors' bodies live in
//! `tidb_executor`.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_privilege::PrivilegeTypeExt;
use crate::*;
use tidb_executor::show::exec::ShowExec;

impl Session {



}

impl Session {

}

impl tidb_executor::show::exec::ShowExec for Session {
    fn fetch_show_import_jobs(&mut self, job_id: Option<i64>) -> Result<Vec<Vec<Datum>>, DriverError> {
        tidb_executor::import_into::ImportIntoExec::show_import_jobs_rows(self, job_id)
    }

    fn fetch_show_import_groups(&mut self, group_key: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        tidb_executor::import_into::ImportIntoExec::show_import_groups_rows(self, group_key)
    }

    fn fetch_show_materialized_view(
        &mut self,
        contents: &tidb_planner_core_operator_logicalop::ShowContents,
        extractor: tidb_executor::show::Extractor<'_>,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        self.show_materialized_view_rows(contents, extractor)
    }

    fn execution_context(&self) -> tidb_gocontext::Context {
        self.session_memory.context()
    }

    fn exec_restricted_sql_with_options(
        &mut self,
        ctx: &tidb_gocontext::Context,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
        args: &[tidb_sqlescape::SqlArg],
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        self.execute_restricted_sql(ctx, options, sql, args)
            .map(|(rows, _)| rows)
            .map_err(tidb_driver_error::sql_exec_driver_error)
    }

    fn with_catalog_scope<T>(
        &mut self,
        include_local: bool,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_catalog_scope(self, include_local, body)
    }

    fn load_global_bindings(&mut self) -> Result<binding::SessionBindings, DriverError> {
        Session::load_global_bindings(self)
    }

    fn session_bindings_mut(&mut self) -> &mut binding::SessionBindings {
        &mut self.session_bindings
    }

    fn activated_txn_start_ts(&mut self) -> i64 {
        self.activate_statement_txn();
        self.current_tso().value()
    }

    fn privilege_context(&self) -> Option<(&tidb_privilege::PrivilegeRegistry, &str, &str)> {
        Session::privilege_context(self)
    }

    fn has_any_scoped_privilege(&self, database: &str, table: &str, mask: u64) -> bool {
        Session::has_any_scoped_privilege(self, database, table, mask)
    }

    fn database_is_visible(&self, database: &str) -> bool {
        Session::database_is_visible(self, database)
    }

    fn schema_visibility(&self) -> tidb_executor::infoschema_reader::SchemaVisibility {
        Session::schema_visibility(self)
    }

    /// The `ErrDBaccessDenied` (1044) gate Go's `executeUse`,
    /// `fetchShowTables`, `fetchShowTableStatus` and
    /// `fetchShowCreateDatabase` all apply BEFORE they look the schema up --
    /// which is why naming a schema that does not exist reports 1044 and not
    /// `ErrBadDB` for an account that could not have seen it either way
    /// (measured: `SHOW TABLES IN nosuchdb` as an unprivileged user is
    /// 1044).
    fn require_visible_database(&self, database: &str) -> Result<(), DriverError> {
        if self.database_is_visible(database) {
            return Ok(());
        }
        let (user, host) = self.current_identity().unwrap_or_default();
        Err(DriverError::from(
            tidb_plannererrors::ERR_DBACCESS_DENIED.gen_with_stack_by_args(&[
                user.to_owned().into(),
                host.to_owned().into(),
                database.to_owned().into(),
            ]),
        ))
    }

    /// The current database, or Go's `ErrNoDB` when none is selected.
    fn require_current_database(&self) -> Result<&str, DriverError> {
        if self.vars.current_db.is_empty() {
            return Err(DriverError::from(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[])));
        }
        Ok(&self.vars.current_db)
    }

    /// Go `buildShow` for SHOW CREATE TABLE/SEQUENCE/VIEW: a view needs SHOW
    /// VIEW, anything else any privilege but CREATE TEMPORARY TABLES (a
    /// local temporary table any at all), each refused as its own command
    /// denied on the lower-cased name. A missing table is checked as a table.
    fn require_show_create_privilege(
        &self,
        database: &str,
        table_name: &str,
    ) -> Result<(), DriverError> {
        let Some((_, user, host)) = self.privilege_context() else {
            return Ok(());
        };
        let is_view = self.lock_catalog()?.is_view_in(database, table_name);
        let (granted, command) = if is_view {
            (
                self.has_scoped_privilege(
                    database,
                    table_name,
                    tidb_mysql::ShowViewPriv,
                ),
                "SHOW VIEW",
            )
        } else {
            let mut mask = tidb_privilege::all_priv_mask();
            if !self.is_local_temporary_table(database, table_name) {
                mask &= !tidb_mysql::CreateTMPTablePriv.bit();
            }
            (
                self.has_any_scoped_privilege(database, table_name, mask),
                "SHOW",
            )
        };
        if granted {
            return Ok(());
        }
        Err(DriverError::from(
            tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                command.into(),
                user.to_owned().into(),
                host.to_owned().into(),
                (tidb_hack::go_to_lower(table_name)).into(),
            ]),
        ))
    }

    /// Go `buildShow` (`planbuilder.go:3632`) for SHOW STATS_META,
    /// STATS_HISTOGRAMS, STATS_BUCKETS and STATS_LOCKED: SELECT on the
    /// `mysql` table the parser names, refused as the `SHOW` command.
    fn require_show_stats_privilege(&self, table: &str) -> Result<(), DriverError> {
        if self.has_scoped_privilege("mysql", table, tidb_mysql::SelectPriv) {
            return Ok(());
        }
        let Some((_, user, host)) = self.privilege_context() else {
            return Ok(());
        };
        Err(DriverError::from(
            tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                "SHOW".into(),
                user.to_owned().into(),
                host.to_owned().into(),
                table.to_owned().into(),
            ]),
        ))
    }

    /// The catalog `SHOW TABLE STATUS` reads its size columns from (Go runs
    /// it over every column of `information_schema.tables`): the statement's
    /// own schema image, with each table's sizes estimated from Go
    /// `storage.GetTableSizeStats` through the node's provider; the
    /// in-process store answers from its own table statistics.
    ///
    /// Go's reader reads exactly the physical IDs the statement's InfoSchema
    /// holds, so a table the statement's snapshot holds is sized even when a
    /// later DDL dropped it.
    fn table_storage_statistics_catalog(
        &mut self,
    ) -> Result<tidb_infoschema::SessionExtendedInfoSchema, DriverError> {
        let scratch = self.with_catalog_mut(|catalog| Ok(catalog.clone()))?;
        tidb_executor::memtable_retrievers::table_storage_statistics_catalog_of(
            scratch,
            &self.stats_handle,
            self.table_storage_stats.as_deref(),
            true,
        )
    }

    fn column_stats_usage_provider(&self) -> Option<std::sync::Arc<dyn ColumnStatsUsageProvider>> {
        self.column_stats_usage.clone()
    }

    fn analyze_status_provider(&self) -> Option<std::sync::Arc<dyn AnalyzeStatusProvider>> {
        self.analyze_status.clone()
    }

    fn sem_hides_status_var(&self, name: &str) -> bool {
        Session::sem_hides_status_var(self, name)
    }

    fn statement_warnings(&self) -> &[tidb_context::SqlWarn] {
        &self.warnings
    }

    fn viewer_state(&self) -> tidb_executor::memtable_reader::ViewerState {
        Session::viewer_state(self)
    }

    fn process_registry(&self) -> Option<tidb_sessmgr::ProcessRegistry> {
        self.process.as_ref().map(|guard| guard.registry().clone())
    }

    fn show_session_states_rows(&self) -> Result<Vec<Vec<Datum>>, DriverError> {
        Session::fetch_show_session_states(self)
    }

    /// Go fetchClusterConfig checks CONFIG before discovery and reports per-node
    /// failures as warnings while retaining successful nodes.
    fn cluster_config_table_rows(
        &mut self,
        filters: &[tidb_planner::memtable_predicate_extractor::ClusterTableFilter],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        let ctx = self.statement_context(false);
        let rows = self.viewer_state().cluster_config_rows(&ctx, filters);
        self.drain_eval_warnings(&ctx);
        rows
    }
}

impl tidb_executor::bind_exec::SqlBindExec for Session {
    /// Go `bindingOperator`'s `callWithSCtx(sPool, true, ...)`: the
    /// operation runs on a session of the node's binding pool.
    fn with_global_binding_storage(
        &mut self,
        operation: &mut dyn FnMut(
            &dyn tidb_bindinfo::binding_operator::BindingOperatorSession,
        ) -> Result<u64, DriverError>,
    ) -> Result<u64, DriverError> {
        let writer = self.global_binding_writer.clone().ok_or_else(|| {
            DriverError::unsupported("the session's node has no binding handle")
        })?;
        writer.execute(operation)
    }

    fn validate_binding_statement(&mut self, hinted: &tidb_ast::Stmt) -> Result<(), DriverError> {
        Session::validate_binding_statement(self, hinted)
    }

    /// Go stores `types.NewTime(FromGoTime(now.In(tz)), TypeTimestamp, 3)`,
    /// which prints with three fractional digits.
    fn binding_timestamp(&self) -> String {
        let zone = self.session_time_zone();
        let (seconds, nanos, offset) = self.statement_clock(&zone);
        let at = chrono::DateTime::from_timestamp(seconds, nanos)
            .unwrap_or_else(chrono::Utc::now)
            .naive_utc()
            + chrono::Duration::seconds(i64::from(offset));
        at.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
    }

    fn set_value_rows(
        &mut self,
        sql: &str,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        Session::set_value_rows(self, sql, ctx)
    }

    /// Go `checkHintedSQL` and the same check in `prepareHints`: a text whose
    /// hints all vanish while the hint parser warned fails with that warning
    /// (`hintsStr == "" && len(warns) > 0`). `WRITE_SLOW_LOG(@`q` )`, which a
    /// stored hint restores as, is one: it parses as no hint.
    fn check_hinted_sql(&self, bind_sql: &str) -> Result<(), DriverError> {
        let reparsed = tidb_parser::parse_with_connection_and_warnings(
            bind_sql,
            &self.binding_charset(),
            &self.binding_collation(),
        )
        .map_err(|error| {
            DriverError::from(tidb_util::misc::syntax_error(
                error.compatibility_message(bind_sql),
            ))
        })?;
        let Some(warning) = reparsed.warnings.into_iter().next() else {
            return Ok(());
        };
        if !binding::collect_hints(&reparsed.statement)
            .restore()
            .is_empty()
        {
            return Ok(());
        }
        let message = warning.body().to_owned();
        Err(DriverError::from(
            (warning
                .terror
                .unwrap_or(&tidb_parser::parser_errors::ERR_WARN_OPTIMIZER_HINT_UNSUPPORTED_HINT))
            .gen_with_stack(message),
        ))
    }

    fn binding_charset(&self) -> String {
        Session::binding_charset(self)
    }

    fn binding_collation(&self) -> String {
        Session::binding_collation(self)
    }
}

impl tidb_executor::index_advisor::RecommendIndexExec for Session {

    fn set_hypo_indexes(&mut self, indexes: std::sync::Arc<tidb_variable::hypo_index::HypoIndexes>) {
        self.hypo_indexes = indexes;
    }

    fn warnings_snapshot(&self) -> Vec<tidb_context::SqlWarn> {
        self.warnings.clone()
    }

    fn restore_warnings(&mut self, warnings: Vec<tidb_context::SqlWarn>) {
        self.warnings = warnings;
    }

    fn execute_internal(&mut self, sql: &str) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        let context = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY,
        );
        self.execute_internal_sql(&context, sql)
            .map(|(rows, _)| rows)
            .map_err(tidb_driver_error::sql_exec_driver_error)
    }

    fn costed_plan_context(
        &self,
        ctx: tidb_sessionctx::StmtContext,
        stmt: &tidb_ast::Stmt,
    ) -> Result<tidb_sessionctx::StmtContext, DriverError> {
        Session::with_plan_privilege_check(self, ctx, stmt)
    }
}

impl tidb_executor::admin::AdminExec for Session {
    fn brie_sql_killer(&self) -> std::sync::Arc<tidb_sqlkiller::SqlKiller> {
        self.sql_killer()
    }

    fn reload_bindings(&mut self) -> Result<(), DriverError> {
        self.reload_global_bindings()
    }

    fn command_ddl_jobs(
        &mut self,
        kind: tidb_ast::AdminDdlJobControlKind,
        job_ids: &[i64],
    ) -> Result<Vec<Option<String>>, DriverError> {
        match self.domain_services() {
            Some(services) => services.ddl.command_ddl_jobs(kind, job_ids),
            None => Ok(tidb_executor::admin::ddl_jobs_not_found(job_ids)),
        }
    }

    fn all_ddl_jobs(
        &mut self,
    ) -> Result<(Vec<tidb_model::Job>, Vec<tidb_model::Job>), DriverError> {
        Session::all_ddl_jobs(self)
    }

    fn with_catalog_retrieving<T>(
        &mut self,
        ctx: &tidb_sessionctx::StmtContext,
        attempt: impl FnMut(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_catalog_retrieving(self, ctx, attempt)
    }

    fn explain_stmt(
        &mut self,
        explain: &tidb_ast::ExplainStmt,
    ) -> Result<Option<StmtOutput>, DriverError> {
        tidb_executor::compiler::ExplainCompile::explain_stmt(self, explain)
    }

    fn execute_statement_owned(
        &mut self,
        stmt: tidb_ast::Stmt,
        sql: &str,
    ) -> Result<StmtOutput, DriverError> {
        Session::execute_statement_owned(self, stmt, sql)
    }

    /// Go `meta.Mutator`'s `BDRRole` key on the session's store.
    fn bdr_role_store(&self) -> Result<std::sync::Arc<dyn BdrRoleStore>, DriverError> {
        self.bdr_role_store.clone().ok_or_else(|| {
            DriverError::unsupported("ADMIN SET/UNSET/SHOW BDR ROLE needs this node's TiKV meta store")
        })
    }

    fn flush_session_plan_cache(
        &mut self,
        scope: tidb_ast::AdminPlanCacheScope,
    ) -> Result<(), DriverError> {
        Session::flush_session_plan_cache(self, scope)
    }

    fn take_snapshot(&self) -> Option<tidb_executor::admin::TakeSnapshot> {
        self.take_snapshot.clone()
    }

    /// Go `BaseExecutor.GetSysSession` for `ADMIN CHECK`'s
    /// `FastCheckTableExec`, whose SQL runs under `kv.InternalTxnAdmin`.
    fn get_sys_session(
        &self,
    ) -> Result<Box<dyn tidb_sqlexec::SqlExecutor>, DriverError> {
        use crate::domain::cluster_session_node::DomainSessions as _;
        let domain = self
            .domain_services()
            .and_then(|services| services.domain.upgrade())
            .ok_or_else(|| DriverError::unsupported("the session has no domain to take a system session from"))?;
        let session = domain
            .open_system_session()
            .map_err(crate::domain::cluster_session_node::sql_query_error_to_driver)?;
        Ok(Box::new(crate::domain::cluster_session_node::SystemSqlExecutor::new(session)))
    }

    fn admin_check_count(&mut self, sql: &str, snapshot: u64) -> Result<i64, DriverError> {
        use tidb_vardef::tidb_vars::TIDB_OPT_USE_INVISIBLE_INDEXES;
        let origin = self.vars.get_system(TIDB_OPT_USE_INVISIBLE_INDEXES).unwrap_or_default();
        self.set_session_sys_var(TIDB_OPT_USE_INVISIBLE_INDEXES, "1".to_owned())?;
        let options = [tidb_sqlexec::exec_option_with_snapshot(snapshot)];
        let rows = tidb_executor::memtable_reader::exec_restricted_sql_with_options(
            &self.session_memory.context(),
            self.restricted_sql_executor().as_deref(),
            tidb_kv::INTERNAL_TXN_ADMIN,
            &options,
            sql,
        );
        self.append_restricted_sql_warnings();
        self.set_session_sys_var(TIDB_OPT_USE_INVISIBLE_INDEXES, origin)?;
        let rows = rows?;
        // Go `rows[0].GetInt64(0)`.
        Ok(match rows.first().and_then(|row| row.first()) {
            Some(tidb_datatype::Datum::Int(count)) => *count,
            Some(tidb_datatype::Datum::UInt(count)) => *count as i64,
            _ => 0,
        })
    }

    /// Go `executeFlush`'s `NotifyUpdateAllUsersPrivilege`: the domain
    /// reloads this node and announces the change so every peer reloads
    /// too; a session without a domain reloads its own registry.
    fn flush_privileges(&mut self) -> Result<(), DriverError> {
        match &self.privilege_change_notifier {
            Some(notify) => notify(),
            None => self.reload_privileges_from_tables(),
        }
    }

    fn ddl_owner_manager(&self) -> Option<&std::sync::Arc<dyn tidb_owner::Manager>> {
        self.statement_handles.ddl_owner_manager()
    }

    fn ddl_job_history_store(&self) -> Option<&std::sync::Arc<dyn tidb_ddl::ddl_history::DdlJobHistoryStore>> {
        self.ddl_job_history_store.as_ref()
    }

    fn cluster_schema_version(&self) -> i64 {
        self.cluster_schema_version.as_ref().map_or(0, |source| source())
    }

    /// Go `Compile` + `runStmt` for a SHOW the planner builds: the statement
    /// the preprocess walk resolved (`resolveShowStmt`), planned (`buildShow` and the
    /// optimizer), its `PhysicalShow`'s rows fetched ([`Self::fetch_show`],
    /// Go `ShowExec.fetchAll`), and the plan's selections, limit, projection
    /// and sort run over them. Planning and running read the statement's
    /// catalog (its snapshot and temporary tables); fetching holds none, so
    /// a fetcher reads it as it needs.
    fn run_planned_show(
        &mut self,
        show: &tidb_ast::ShowStmt,
    ) -> Result<StmtOutput, DriverError> {
        // Go's `Preprocess` looks up the table the SHOW names, before a plan.
        if let Some(table) = &show.table {
            tidb_planner::preprocess::PreprocessContext::table_by_name(self, table, "SHOW")
                .map_err(tidb_executor::driver::planner_error_to_driver)?;
        }
        let ctx = self.statement_context(false);
        let output = self.run_show_plan(show, &ctx);
        // The warnings of folding and evaluating its LIKE / WHERE.
        self.drain_eval_warnings(&ctx);
        output
    }

    fn plan_replayer_stmt(
        &mut self,
        stmt: &tidb_ast::PlanReplayerStmt,
    ) -> Result<Option<StmtOutput>, DriverError> {
        // Only a dump answers rows.
        self.in_no_delay_executor = !matches!(stmt, tidb_ast::PlanReplayerStmt::Dump { .. });
        // Go's preprocessor resolves the tables of the explained statement.
        if let tidb_ast::PlanReplayerStmt::Dump { target, .. } = stmt {
            if let tidb_ast::PlanReplayerTarget::Statement(statement) = target.as_ref() {
                for path in tidb_planner::preprocess::resolve_ctx_table_names(statement) {
                    self.require_table_exists(&path)?;
                }
            }
        }
        tidb_executor::plan_replayer::PlanReplayerExec::plan_replayer_stmt(self, stmt)
    }

    fn query_watch_stmt(&mut self, stmt: &tidb_ast::AdminStmt) -> Result<StmtOutput, DriverError> {
        match stmt {
            tidb_ast::AdminStmt::AddQueryWatch(add) => self.add_query_watch(add),
            tidb_ast::AdminStmt::DropQueryWatch(drop) => self.drop_query_watch(drop).map(|()| StmtOutput::Done(true)),
            _ => unreachable!("only QUERY WATCH reaches query_watch_stmt"),
        }
    }

    fn alter_range_stmt(&mut self, stmt: &tidb_ast::AlterRangeStmt) -> Result<StmtOutput, DriverError> {
        self.with_planning_catalog(|is| tidb_executor::admin::execute_alter_range(stmt, is))?;
        Ok(StmtOutput::Affected(0))
    }

    fn calibrate_resource_stmt(
        &mut self,
        stmt: &tidb_ast::CalibrateResourceStmt,
    ) -> Result<StmtOutput, DriverError> {
        self.calibrate_resource(stmt)
    }

    fn cluster_server_info(&mut self) -> Result<Vec<tidb_domain::cluster_topology::ClusterServer>, DriverError> {
        self.calibrate_cluster_info()
    }

    fn server_id(&self) -> u64 {
        (self.server_id_getter)()
    }

    fn cluster_peer(
        &self,
    ) -> Option<&std::sync::Arc<tidb_executor::cluster_peer::ClusterPeerClient>> {
        self.cluster_peer.as_ref()
    }

    fn server_info_syncer(
        &self,
    ) -> Option<&std::sync::Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>> {
        self.server_info_syncer.as_ref()
    }
}

impl tidb_executor::simple::exec::SimpleExec for Session {
    fn decode_session_states(&mut self, text: &str) -> Result<(), DriverError> {
        Session::decode_session_states(self, text)
    }

    fn reload_tls(&mut self, no_rollback_on_error: bool) -> Result<(), DriverError> {
        let process = self
            .process
            .as_ref()
            .ok_or_else(|| DriverError::unsupported("TLS reload requires a running server"))?;
        process
            .registry()
            .reload_tls(no_rollback_on_error)
            .map_err(DriverError::unsupported)
    }
}

impl Session {
    /// The planned half of [`Self::run_planned_show`], over `ctx`.
    fn run_show_plan(
        &mut self,
        show: &tidb_ast::ShowStmt,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<StmtOutput, DriverError> {
        let mut physical = match self.plan_show(show, ctx)? {
            tidb_planner::common_plans::Plan::Physical(physical) => physical,
            tidb_planner::common_plans::Plan::ShowNextRowID(plan) => {
                ctx.set_reading_rows();
                return tidb_executor::builder::show_next_row_id_exec(self, &plan);
            }
            _ => return Err(DriverError::unsupported("a SHOW planned as no SHOW plan")),
        };
        ctx.set_reading_rows();
        // SHOW WARNINGS lists the warnings of its own plan.
        self.drain_eval_warnings(ctx);
        // A selection the optimizer folded to false leaves no `PhysicalShow`
        // to fetch for, as Go builds no `ShowExec` under a `TableDual`.
        if let Some(leaf) = tidb_executor::driver::physical_show_of(&physical).cloned() {
            let rows = self.fetch_show(&leaf)?;
            ctx.show_retrieval().supply(leaf.base.base.id(), rows);
        }
        let (columns, rows) = self.with_catalog_retrieving(ctx, |catalog| {
            tidb_executor::driver::open_show_plan(&mut physical, catalog, ctx)?.collect()
        })?;
        Ok(StmtOutput::Rows { columns, rows })
    }
}
