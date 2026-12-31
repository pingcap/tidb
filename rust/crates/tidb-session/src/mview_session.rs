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

//! Go master's materialized-view executors' `sctx`
//! (`tidb_executor::mview::MvSession`): this session, its domain's system
//! sessions, snapshots and DDL.

use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_driver_error::DriverError;
use tidb_executor::mview::mv_refresh_observability::MvRefreshObserveCollector;
use tidb_infoschema::SessionExtendedInfoSchema;

use crate::Session;

impl Session {
    pub(crate) fn domain_handle(&self) -> Option<Arc<tidb_domain_core::domain::Domain>> {
        self.domain_services().and_then(|services| services.domain.upgrade())
    }

    /// The domain whose pool Go's `BaseExecutor.GetSysSession` takes from.
    pub(crate) fn system_session_domain(&self) -> Result<Arc<tidb_domain_core::domain::Domain>, DriverError> {
        self.domain_handle()
            .ok_or_else(|| DriverError::unsupported("the session has no domain to take a system session from"))
    }
}

impl tidb_executor::mview::MvSession for Session {
    fn open_refresh_system_session(&self) -> Result<Self, DriverError> {
        use crate::domain::cluster_session_node::DomainSessions as _;
        let mut session = self.system_session_domain()?.open_system_session().map_err(tidb_driver_error::DriverError::from)?;
        session.set_internal_request_source(tidb_kv::INTERNAL_TXN_MVIEW_MAINTENANCE);
        Ok(session)
    }

    fn can_write_read_only_schema(&self, database: &str) -> bool {
        Session::can_write_read_only_schema(self, database)
    }

    fn end_txn_after_stmt(&mut self) {
        self.statement_handles.ends_by_rollback = true;
    }

    fn vars(&self) -> &tidb_variable::SessionVars {
        &self.vars
    }

    fn vars_mut(&mut self) -> &mut tidb_variable::SessionVars {
        &mut self.vars
    }

    fn statement_message(&self) -> &str {
        Session::statement_message(self)
    }

    fn set_statement_message(&mut self, message: String) {
        self.statement_message = message;
    }

    fn exec_ctx(&self) -> tidb_gocontext::Context {
        self.exec_ctx.clone()
    }

    fn mv_refresh_observer(&self) -> Option<Arc<Mutex<MvRefreshObserveCollector>>> {
        self.mv_refresh_observer.clone()
    }

    fn set_mv_refresh_observer(&mut self, observer: Option<Arc<Mutex<MvRefreshObserveCollector>>>) {
        self.mv_refresh_observer = observer;
    }

    fn process_plan_info(&self) -> Arc<Mutex<tidb_stmtctx::ProcessPlanInfo>> {
        Arc::clone(&self.process_plan_info)
    }

    fn take_refresh_plan_input(&mut self) -> Option<(u64, Vec<tidb_model::MViewRefreshSource>)> {
        self.refresh_plan_input.take()
    }

    fn set_refresh_plan_input(&mut self, input: Option<(u64, Vec<tidb_model::MViewRefreshSource>)>) {
        self.refresh_plan_input = input;
    }

    fn set_active_resource_group(&mut self, group: String) {
        self.active_resource_group = group;
    }

    fn affected_rows(&self) -> u64 {
        Session::affected_rows(self)
    }

    fn append_warning(&mut self, level: tidb_context::WarningLevel, code: u16, message: String) {
        Session::append_warning(self, level, code, message);
    }

    fn statement_warnings(&self) -> &[tidb_context::SqlWarn] {
        &self.warnings
    }

    fn begin_query_cancellation(&self) -> tidb_sqlkiller::StatementCancellation {
        Session::begin_query_cancellation(self)
    }

    fn build_statement_plan(
        &self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<
        Option<(
            tidb_planner::common_plans::Plan,
            Vec<tidb_planner::plan_builder::visit_info::VisitInfo>,
            tidb_sessionctx::StmtContext,
        )>,
        DriverError,
    > {
        // Go `Compile`: the preprocessor, then `PlanBuilder.Build`.
        self.ddl_preprocess(stmt)?;
        Session::build_statement_plan(self, stmt, false)
    }

    fn optimize_refresh_implement(
        &self,
        plan: &mut tidb_planner::common_plans::Plan,
        ctx: &tidb_sessionctx::StmtContext,
        retained_upper_tso: &dyn Fn() -> Result<u64, DriverError>,
    ) -> Result<(), DriverError> {
        Session::optimize_refresh_implement(self, plan, ctx, retained_upper_tso)
    }

    fn calculate_as_of_ts_expr(&mut self, expr: &tidb_ast::Expr) -> Result<u64, DriverError> {
        Session::calculate_as_of_ts_expr(self, expr)
    }

    fn validate_snapshot_read_ts(&self, read_ts: u64, is_stale_read: bool) -> Result<(), DriverError> {
        Session::validate_snapshot_read_ts(self, read_ts, is_stale_read)
    }

    fn current_database(&self) -> &str {
        Session::current_database(self)
    }

    fn current_for_update_ts(&self) -> tidb_exprctx::CurrentTso {
        Session::current_for_update_ts(self).clone()
    }

    fn current_identity(&self) -> Option<(&str, &str)> {
        Session::current_identity(self)
    }

    fn has_table_privilege(&self, database: &str, table: &str, global_priv: tidb_mysql::PrivilegeType) -> bool {
        Session::has_table_privilege(self, database, table, global_priv)
    }

    fn take_var_warnings(&mut self) {
        Session::take_var_warnings(self);
    }

    fn with_catalog_scope<T>(
        &mut self,
        include_local: bool,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_catalog_scope(self, include_local, body)
    }

    fn with_planning_catalog<T>(
        &self,
        plan: impl FnOnce(&SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_planning_catalog(self, plan)
    }

    fn with_staged_catalog<T>(
        &mut self,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_staged_catalog(self, body)
    }

    fn execute_internal_under(
        &mut self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
    ) -> Result<(Vec<Vec<tidb_datatype::Datum>>, Vec<tidb_resolve::ResultFieldRef>), tidb_sqlexec::SqlExecError> {
        crate::domain::cluster_session_node::execute_internal_under(self, context, sql)
    }

    fn current_version(&mut self) -> Result<u64, String> {
        self.node_conn().store_current_version()
    }

    fn explicit_start_ts(&mut self) -> Option<u64> {
        self.node_conn().explicit_start_ts()
    }

    fn run_ordinary_write(
        &mut self,
        sql: &str,
        stmt: &tidb_ast::Stmt,
    ) -> Result<(u64, u64), tidb_terror::MysqlError> {
        self.node_conn().prepare_txn_ctx(stmt);
        self.count_txn_statement(false);
        self.node_conn().run_ordinary_write(sql, stmt, None)
    }

    fn refresh_latest_info_schema(&self) -> Arc<SessionExtendedInfoSchema> {
        if let Some(domain) = self.domain_handle() {
            return domain.catalog.get_latest();
        }
        match &self.node {
            Some(node) => node.latest_info_schema(),
            None => Arc::new(self.shared_catalog().lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()),
        }
    }

    fn snapshot_info_schema(&self, ts: u64) -> Result<SessionExtendedInfoSchema, DriverError> {
        let domain = self
            .domain_handle()
            .ok_or_else(|| DriverError::unsupported("the session has no domain to read a snapshot schema from"))?;
        crate::domain::cluster_session_node::get_snapshot_info_schema(&domain, ts)
    }

    fn validate_snapshot_gc(&self, ts: u64) -> Result<(), DriverError> {
        validate_snapshot_gc(self, ts)
    }

    fn fresh_timestamp(&self) -> Result<u64, String> {
        running_domain(self)?.transactions.store().get_oracle().get_timestamp()
    }

    fn get_snapshot_meta(&self, ts: u64) -> Result<tidb_infoschema_issyncer::real_tikv_catalog::SnapshotMetaSnapshot, String> {
        Ok(running_domain(self)?.get_snapshot_meta(ts))
    }

    fn ddl_executor(&self) -> Option<Arc<dyn tidb_ddl::ClusterDdl>> {
        self.domain_services().map(|services| Arc::clone(&services.ddl))
    }

    fn mview_snapshot_reader_context(
        &self,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Box<dyn Fn(u64) -> Result<tidb_sessionctx::StmtContext, DriverError>> {
        let domain = self.domain_handle();
        let ctx = ctx.clone();
        Box::new(move |to_ts| {
            let domain =
                domain.as_ref().ok_or_else(|| DriverError::unsupported("the session has no domain to read a snapshot from"))?;
            let snapshot = domain.transactions.store().get_snapshot(to_ts);
            let store = ctx
                .txn_store()
                .and_then(|store| store.snapshot_reader_at(snapshot))
                .ok_or_else(|| DriverError::unsupported("the statement's store cannot read at a snapshot"))?;
            Ok(ctx.clone().with_txn_store(store))
        })
    }
}

/// Go `gcutil.ValidateSnapshot`.
pub(crate) fn validate_snapshot_gc(session: &crate::Session, ts: u64) -> Result<(), DriverError> {
    let restricted = session
        .restricted_sql_executor()
        .ok_or_else(|| DriverError::unsupported("the session has no restricted SQL executor to read the GC safe point"))?;
    crate::gcutil::validate_snapshot(restricted.as_ref(), ts)
}

pub(crate) fn running_domain(session: &crate::Session) -> Result<std::sync::Arc<tidb_domain_core::domain::Domain>, String> {
    session.domain_handle().ok_or_else(|| "the session has no domain".to_owned())
}
