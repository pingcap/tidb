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

//! The session side of `tidb_executor::compiler`: the primitives Go's
//! compiler reads through `sctx`.

use crate::*;

impl tidb_executor::compiler::CompilerSession for Session {
    fn prepare_stale_read(
        &mut self,
        statement: &tidb_ast::Stmt,
        preprocessed: &tidb_planner::preprocess::PreprocessorReturn,
    ) -> Result<
        (
            Option<tidb_planner::plan_cache_utils::SnapshotTsEvaluator>,
            Option<SessionExtendedInfoSchema>,
        ),
        DriverError,
    > {
        // The markers have no value yet: Go's `ParamMarkerExpr` holds NULL.
        let markers = vec![Datum::Null; tidb_executor::parsed_parameter_count(statement)];
        let previous = self.prepared_params.replace(markers.into());
        let evaluated = Session::prepare_stale_read(self, statement, preprocessed);
        self.prepared_params = previous;
        evaluated
    }


    fn plan_import_into(
        &self,
        stmt: &tidb_ast::Stmt,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<Box<tidb_planner::common_plans::ImportInto>, DriverError> {
        let (plan, visits) = self.with_planning_catalog(|catalog| {
            tidb_executor::driver::plan_statement(stmt, catalog, &self.vars.current_db, ctx, self)
        })?;
        self.check_visit_infos(&visits)?;
        match plan {
            tidb_planner::common_plans::Plan::ImportInto(import) => Ok(import),
            _ => unreachable!("an IMPORT INTO statement builds an ImportInto plan"),
        }
    }

    fn reset_statement_related_table_ids(&self) {
        self.statement_handles
            .stmt_related_table_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    fn statement_related_table_ids(&self) -> Vec<i64> {
        self.statement_handles
            .stmt_related_table_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .copied()
            .collect()
    }

    fn defer_explain_analyze_render(&mut self, write: tidb_executor::AnalyzedWrite) {
        self.pending_explain_analyze = Some(write);
    }






    fn staged_dirty_table_ids(&self) -> tidb_kv::staged_writes::DirtyTableIds {
        self.staged_writes.dirty_table_ids()
    }

    fn prepared_plan_cache_environment_cache(
        &self,
    ) -> &std::cell::RefCell<Option<tidb_executor::compiler::prepared_ast::PreparedPlanCacheEnvironmentCache>> {
        &self.prepared_plan_cache_environment_cache
    }


    fn historical_read_ts(&self) -> Option<u64> {
        Session::historical_read_ts(self)
    }

    fn external_timestamp_read_enabled(&self) -> bool {
        Session::external_timestamp_read_enabled(self)
    }


    fn prepared_statements_mut(&mut self) -> &mut tidb_executor::compiler::prepared::PreparedStore {
        &mut self.prepared_statements
    }

    fn pending_plan_cache_refusal_mut(&mut self) -> &mut Option<&'static str> {
        &mut self.pending_plan_cache_refusal
    }


    fn retrieving_memory_tables<T>(&mut self, ctx: &tidb_sessionctx::StmtContext, run: impl FnMut(&mut Self) -> Result<T, DriverError>, ) -> Result<T, DriverError> {
        Session::retrieving_memory_tables(self, ctx, run)
    }

    fn release_prepared_plan(&self, plan: Option<&tidb_executor::PlanCacheStmt>) {
        Session::release_prepared_plan(self, plan)
    }

    fn bind_variables(&mut self, stmt: &mut Stmt) -> Result<(), DriverError> {
        Session::bind_variables(self, stmt)
    }

    fn allocate_prepared_statement_id(&mut self) -> u32 {
        Session::allocate_prepared_statement_id(self)
    }
    fn prepared_statements_ref(&self) -> &tidb_executor::compiler::prepared::PreparedStore {
        &self.prepared_statements
    }


    fn drain_eval_warnings(&mut self, ctx: &tidb_sessionctx::StmtContext) {
        Session::drain_eval_warnings(self, ctx)
    }

    fn with_staged_catalog<T>(&mut self, body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>, ) -> Result<T, DriverError> {
        Session::with_staged_catalog(self, body)
    }

    fn with_batch_dml_catalog<T>(
        &mut self,
        body: impl FnOnce(
            &mut SessionExtendedInfoSchema,
            Option<&mut tidb_executor::driver::batch_dml::BatchDml<'_>>,
        ) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_batch_dml_catalog(self, body)
    }

    fn require_explain_statement_privileges(
        &self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<(), DriverError> {
        Session::require_explain_statement_privileges(self, stmt)
    }

    fn with_plan_privilege_check(
        &self,
        ctx: tidb_sessionctx::StmtContext,
        stmt: &Stmt,
    ) -> Result<tidb_sessionctx::StmtContext, DriverError> {
        Session::with_plan_privilege_check(self, ctx, stmt)
    }

    fn with_sub_query_privilege_check(&self, ctx: tidb_sessionctx::StmtContext) -> tidb_sessionctx::StmtContext {
        Session::with_sub_query_privilege_check(self, ctx)
    }

    fn bind_explained_statement(&mut self, stmt: &Stmt) -> Option<tidb_planner::optimize::SqlBinding> {
        tidb_planner::optimize::bind_sql_binding(self, stmt, |_| false)
    }

    fn build_prepared_statement(
        &mut self,
        stmt: &Stmt,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<Option<tidb_planner::show_schema::PlanSchema>, DriverError> {
        Session::build_prepared_statement(self, stmt, ctx)
    }

    fn collect_prepared_privileges(
        &mut self,
        stmt: &Stmt,
        in_prepare_stmt: bool,
    ) -> Result<Vec<tidb_executor::table_privilege::TablePrivilegeRequest>, DriverError> {
        Session::collect_prepared_privileges(self, stmt, in_prepare_stmt)
    }

    fn try_add_extra_limit(&self, stmt: &mut Stmt) {
        Session::try_add_extra_limit(self, stmt);
    }

    /// Go `BindingHandle().ExplorePlansForSQL(sctx, sqlOrDigest, analyze)`
    /// with the session's current database and connection charset.
    fn explore_plans_for_sql(
        &mut self,
        sql_or_digest: &str,
        analyze: bool,
    ) -> Result<Vec<tidb_bindinfo::binding_auto::BindingPlanInfo>, DriverError> {
        let writer = self.global_binding_writer.clone().ok_or_else(|| {
            DriverError::unsupported("the session's node has no binding handle")
        })?;
        let current_db = self.vars.current_db.clone();
        let (charset, collation) = (self.binding_charset(), self.binding_collation());
        let redact_log = self.vars.enable_redact_log().to_owned();
        writer.explore_plans_for_sql(&current_db, &charset, &collation, sql_or_digest, analyze, &redact_log, &mut |stmt, db| {
            self.check_explore_privileges(stmt, db)
        })
    }

    fn apply_set_var_hints(&mut self, stmt: &Stmt) -> Result<(), DriverError> {
        Session::apply_set_var_hints(self, stmt)
    }

    fn activate_statement_resource_group(&mut self, stmt: &Stmt) {
        Session::activate_statement_resource_group(self, stmt)
    }
    fn set_statement_result(&mut self, message: String, affected_rows: u64) {
        self.statement_message = message;
        self.statement_affected_rows = affected_rows;
    }

}

impl tidb_planner::plan_cache_utils::PlanCacheSessionContext for Session {
    fn get_session_vars(&self) -> &tidb_variable::SessionVars {
        tidb_executor::sessionctx::SessionContext::session_vars(self)
    }
    fn has_stmt_snapshot(&self) -> bool {
        tidb_executor::stmt_ctx_build::StmtCtxSession::has_statement_snapshot(self)
    }
    fn txn_active(&self) -> bool {
        tidb_executor::stmt_ctx_build::StmtCtxSession::in_transaction(self)
    }
    fn txn_dirty_table_ids(&self) -> tidb_kv::staged_writes::DirtyTableIds {
        tidb_executor::compiler::CompilerSession::staged_dirty_table_ids(self)
    }
    fn effective_read_ts(&self) -> Option<u64> {
        tidb_executor::compiler::CompilerSession::historical_read_ts(self)
    }
    fn enable_external_ts_read(&self) -> bool {
        tidb_executor::compiler::CompilerSession::external_timestamp_read_enabled(self)
    }
    fn pushdown_blacklist_generation(&self) -> u64 {
        tidb_executor::stmt_ctx_build::StmtCtxSession::pushdown_blacklists(self).generation()
    }
    fn is_autocommit_txn(&self) -> bool {
        tidb_executor::stmt_ctx_build::StmtCtxSession::is_autocommit(self)
    }
    fn txn_is_pessimistic(&self) -> bool {
        tidb_executor::stmt_ctx_build::StmtCtxSession::statement_is_pessimistic(self)
    }
    fn domain_stats_handle(&self) -> std::sync::Arc<tidb_stats_handle::StatsHandle> {
        tidb_executor::stmt_ctx_build::StmtCtxSession::stats_handle(self)
    }
    fn fk_checks_enabled(&self) -> bool {
        tidb_executor::stmt_ctx_build::ResetContextOfStmt::foreign_key_checks(self)
    }
    fn plan_cache_environment_memo(
        &self,
    ) -> &std::cell::RefCell<Option<tidb_planner::plan_cache_utils::PreparedPlanCacheEnvironmentCache>> {
        tidb_executor::compiler::CompilerSession::prepared_plan_cache_environment_cache(self)
    }
}

impl tidb_planner::optimize::PlanCacheContext for Session {
    fn check_schema_read_only(&self, statement: &tidb_ast::Stmt) -> Result<(), tidb_planner_core_base::PlanError> {
        tidb_planner::preprocess::schema_read_only_checker(statement, self)
    }

    fn non_prepared_plan_cache_mut(&mut self) -> &mut tidb_planner::optimize::NonPreparedPlanCache {
        &mut self.non_prepared_plan_cache
    }

    fn point_plan_key_value(&self) -> Option<std::sync::Arc<dyn std::any::Any + Send + Sync>> {
        self.point_plan_val.clone()
    }

    fn plan_cache_rebuild(&self) -> &tidb_planner::plan_cache::SessionPlanCache {
        &self.plan_cache_rebuild
    }

    fn parse_statement_hints_without_catalog(
        &self,
        stmt: &tidb_ast::Stmt,
        current_database: &str,
    ) -> tidb_hint::StmtHints {
        crate::variables::parse_statement_hints_without_catalog(stmt, current_database)
    }

    fn configure_session_plan_cache(&self) {
        Session::configure_session_plan_cache(self)
    }

    fn session_plan_cache_capacity(&self) -> usize {
        Session::session_plan_cache_capacity(self)
    }

    fn deny_missing_tables_without_privileges(&self, stmt: &tidb_ast::Stmt) -> Result<(), DriverError> {
        Session::deny_missing_tables_without_privileges(self, stmt, None)
    }

    fn collect_table_privileges(&self, stmt: &tidb_ast::Stmt, preparing: bool) -> Result<Vec<tidb_executor::table_privilege::TablePrivilegeRequest>, DriverError> {
        Session::collect_table_privileges(self, stmt, preparing)
    }

    fn check_table_privilege_requests(&self, requests: &[tidb_executor::table_privilege::TablePrivilegeRequest]) -> Result<(), DriverError> {
        Session::check_table_privilege_requests(self, requests)
    }

    fn plan_cache_catalog(&self) -> Result<tidb_planner::optimize::PlanCacheCatalog<'_>, DriverError> {
        use tidb_planner::optimize::PlanCacheCatalog;
        let catalog = Session::lock_catalog(self)?;
        Ok(match self.with_local_temporary_tables(&catalog) {
            Some(extended) => PlanCacheCatalog::Extended(Box::new(extended)),
            None => PlanCacheCatalog::Session(catalog),
        })
    }

    fn apply_hints_of_new_plan(&mut self, statement: &tidb_ast::Stmt) -> Result<Vec<tidb_context::SqlWarn>, DriverError> {
        let kept = self.warnings.len();
        self.stmt_hints = tidb_hint::StmtHints::default();
        Session::apply_set_var_hints(self, statement)?;
        Ok(self.warnings.split_off(kept))
    }

    fn with_extra_limit<'a>(&self, statement: &'a tidb_ast::Stmt) -> std::borrow::Cow<'a, tidb_ast::Stmt> {
        Session::with_extra_limit(self, statement)
    }

    fn non_prepared_statement_context(&self) -> tidb_sessionctx::StmtContext {
        tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_context(self, false)
    }

    fn prepared_miss_statement_context(&self, statement: &tidb_ast::Stmt) -> tidb_sessionctx::StmtContext {
        use tidb_executor::stmt_ctx_build::ResetContextOfStmt as _;
        let ctx = match statement {
            tidb_ast::Stmt::Query(_) => self.statement_context_for_stmt(statement, false),
            tidb_ast::Stmt::Dml(dml)
                if matches!(dml.as_ref(), tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)) =>
            {
                self.statement_context_for_update_read(false)
            }
            _ => self.statement_context(true),
        };
        // Go `generateNewPlan` -> `Optimize`'s `CheckPrivilege` over the
        // miss's own build, and its `CheckTableMode` over the prepared
        // statement's tables (which also keeps `TryFastPlan` off a table not
        // in Normal mode). A catalog that cannot be read fails the build.
        ctx.with_plan_privilege_check_any(Some(self.plan_privilege_check_any()))
        .with_protected_table_mode(self.protected_table_mode(statement).unwrap_or_default())
    }

    fn planning_hooks<'a>(
        &self,
        catalog: &'a tidb_infoschema::SessionExtendedInfoSchema,
    ) -> Box<dyn tidb_planner::optimize::PlanningHooks + 'a> {
        Box::new(tidb_executor::driver_hooks(catalog))
    }
}
