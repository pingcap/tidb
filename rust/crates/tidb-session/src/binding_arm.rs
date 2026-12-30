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

//! The `CREATE BINDING` / `DROP BINDING` / `SHOW BINDINGS` arms of
//! `tidb_executor::admin::AdminExec::admin_next`, plus the plan-time match every
//! `SELECT` runs through. The mechanics they build on live in
//! [`tidb_bindinfo::binding`]; read that module's doc first.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_planner::optimize::SqlBinding;
use tidb_ast::Stmt;
use tidb_driver_error::DriverError;

use tidb_bindinfo::binding;
use crate::Session;

use tidb_bindinfo::binding::BIND_INFO_COLUMNS;

/// Go `GetBindingHandle(sctx)`: the global binding handle a statement
/// matches against.
#[derive(Clone, Default)]
pub enum GlobalBindingSource {
    /// A session outside any domain (the in-process tier) reads
    /// `mysql.bind_info` itself.
    #[default]
    Storage,
    /// A fixed committed cache.
    Cache(tidb_bindinfo::binding_cache::SharedBindingCache),
    /// The domain's handle, read at match time as Go's `GetBindingHandle`
    /// reads `domain.BindingHandle()`: none until the domain initializes it,
    /// and then no global binding matches (Go's nil handle).
    Domain(tidb_domain_core::domain::BindingHandleSlot),
}

impl GlobalBindingSource {
    /// `None` reads storage; `Some(None)` is Go's nil handle.
    fn cache(&self) -> Option<Option<tidb_bindinfo::binding_cache::SharedBindingCache>> {
        match self {
            Self::Storage => None,
            Self::Cache(cache) => Some(Some(cache.clone())),
            Self::Domain(slot) => Some(slot.get().map(|handle| handle.cache())),
        }
    }

    /// [`Self::cache`] holds no binding (or is Go's nil handle), read in
    /// place; `None` for a session that reads storage itself.
    fn is_empty(&self) -> Option<bool> {
        match self {
            Self::Storage => None,
            Self::Cache(cache) => Some(cache.is_empty()),
            Self::Domain(slot) => Some(slot.get().is_none_or(|handle| handle.cache_is_empty())),
        }
    }
}

impl Session {
    /// Install the node's committed global-binding cache.
    pub fn set_global_binding_cache(&mut self, cache: tidb_bindinfo::binding_cache::SharedBindingCache) {
        self.global_binding_source = GlobalBindingSource::Cache(cache);
    }

    /// Match against the domain's binding handle, read at match time.
    pub fn set_global_binding_slot(&mut self, slot: tidb_domain_core::domain::BindingHandleSlot) {
        self.global_binding_source = GlobalBindingSource::Domain(slot);
    }

    /// Install the cluster's independent global-binding transaction owner.
    pub fn set_global_binding_writer(&mut self, writer: std::sync::Arc<dyn GlobalBindingWriter>) {
        self.global_binding_writer = Some(writer);
    }

    pub(crate) fn binding_writer(&self) -> Result<std::sync::Arc<dyn GlobalBindingWriter>, DriverError> {
        self.global_binding_writer
            .clone()
            .ok_or_else(|| DriverError::unsupported("the session's node has no binding handle"))
    }

    /// Go `SQLBindExec.reloadBindings`; a session with no global binding
    /// storage has no cache to refresh.
    pub(crate) fn reload_global_bindings(&mut self) -> Result<(), DriverError> {
        match self.global_binding_writer.clone() {
            Some(writer) => writer.reload(),
            None => Ok(()),
        }
    }


    /// Go `planner.optimize`'s binding step: replaces the statement's hints
    /// with the matched binding's and records the match for
    /// `@@last_plan_from_binding`.
    ///
    /// Returns the statement to plan. The caller keeps the original when
    /// nothing matched, so a session with no bindings pays one map-emptiness
    /// test and nothing else.
    pub(crate) fn bind_statement_hints_with_sql(&mut self, stmt: &Stmt) -> Option<SqlBinding> {
        tidb_planner::optimize::bind_sql_binding(self, stmt, |session| session.takes_point_plan(stmt))
    }

    /// Whether Go `TryFastPlan` plans `stmt`.
    fn takes_point_plan(&mut self, stmt: &Stmt) -> bool {
        let current_db = self.statement_db();
        let ctx = self.statement_context(matches!(stmt, Stmt::Dml(_)));
        ctx.isolation_read_contains_tikv()
            && self
                .with_catalog_mut(|catalog| {
                    Ok::<_, DriverError>(tidb_executor::driver::try_point_plan(stmt, catalog, &current_db, &ctx))
                })
                .is_ok_and(|point| point.plan.is_some())
    }

    /// The statement this EXECUTE plans, and the binding selected for it,
    /// whose exact `BindSQL` Go includes in the prepared-plan cache key. A
    /// statement no binding rewrites is the retained tree, borrowed: Go
    /// executes the `PlanCacheStmt`'s own `PreparedAst` in place, so the
    /// common no-binding EXECUTE must not deep-copy the statement. `params`
    /// are the EXECUTE's values, read only when a binding matches.
    #[must_use]
    pub fn prepared_statement_with_binding<'a>(
        &mut self,
        stmt: &'a Stmt,
        params: impl FnOnce(&mut Self) -> Vec<tidb_datatype::Datum>,
    ) -> (std::borrow::Cow<'a, Stmt>, Option<SqlBinding>) {
        let binding = tidb_planner::optimize::bind_sql_binding(self, stmt, |session| {
            let params = params(session);
            tidb_executor::bind_statement(stmt.clone(), &params).is_ok_and(|bound| session.takes_point_plan(&bound))
        });
        let rewritten = binding.as_ref().and_then(|binding| binding.statement.clone());
        (rewritten.map_or(std::borrow::Cow::Borrowed(stmt), std::borrow::Cow::Owned), binding)
    }

    /// Records what an EXECUTE did with the binding it matched, once it is
    /// planned: a cached plan is found under the binding (Go
    /// `adjustCachedPlan`), and a new one uses the binding unless it is a
    /// point plan (`optimizeNoCache`).
    pub(crate) fn note_prepared_binding(&mut self, binding: &SqlBinding) {
        let cached = self.vars.found_in_plan_cache;
        self.vars.found_in_binding |= cached || binding.pending();
        if cached || !binding.pending() {
            return;
        }
        let note = binding.used_note();
        self.statement_handles.extra_warnings.push(crate::SqlWarn::with_code(crate::WarningLevel::Note, 1105, note));
        if let Some(warning) = binding.replaced_hints_warning() {
            self.append_warning(crate::WarningLevel::Warning, 1105, warning);
        }
    }

    /// Leaves the binding of an EXECUTE that no cached plan serves to the
    /// compile of its bound statement, with `statement` as PREPARE retained
    /// it, which is planned when the binding's hints give no plan.
    pub(crate) fn hand_over_prepared_binding(
        &mut self,
        binding: Option<&SqlBinding>,
        statement: &Stmt,
        params: &[tidb_datatype::Datum],
    ) -> Result<(), DriverError> {
        self.statement_handles.prepared_binding = match binding.and_then(SqlBinding::hand_over) {
            Some(binding) => Some(Box::new((binding, tidb_executor::bind_statement(statement.clone(), params)?))),
            None => None,
        };
        Ok(())
    }

    /// The compile planned the statement with the binding it matched.
    pub(crate) fn planned_with_binding(&mut self, binding: Option<&SqlBinding>, ctx: &tidb_sessionctx::StmtContext) {
        if let Some(binding) = binding.filter(|binding| binding.pending()) {
            self.vars.found_in_binding = true;
            binding.planned(ctx);
        }
    }

    /// Go `checkBindingValidation`: `EXPLAIN FORMAT='hint'` of the bind SQL,
    /// planned without bindings. Go runs it as an internal
    /// statement of its own, so its variables are bound and its warnings are
    /// dropped.
    pub(crate) fn check_binding_validation(&mut self, bind_sql: &str) -> Result<(), DriverError> {
        let mut hinted = tidb_parser::parse(bind_sql)
            .map_err(|error| DriverError::Mysql(tidb_terror::MysqlError::unknown(error.compatibility_message(bind_sql))))?;
        let warnings = self.warnings.len();
        let _fold_warnings = tidb_context::fold_warnings::OwnFoldWarnings::new();
        let use_plan_baselines = self.vars.use_plan_baselines();
        self.vars.set_use_plan_baselines(false);
        let published = self.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        // The EXPLAIN is a statement of its own in Go: that it does not
        // compile fails the run of the CREATE BINDING.
        let compile_failed = self.statement_handles.compile_failed;
        let explained = self.bind_variables(&mut hinted).and_then(|()| {
            let explain = tidb_ast::ExplainStmt {
                analyze: false,
                format: "hint".to_owned(),
                target: tidb_ast::ExplainTarget::Statement(Box::new(hinted)),
            };
            tidb_executor::compiler::ExplainCompile::explain_stmt(self, &explain)
        });
        self.statement_handles.compile_failed = compile_failed;
        self.vars.set_use_plan_baselines(use_plan_baselines);
        self.truncate_warnings(warnings);
        *self.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = published;
        explained.map(|_| ())
    }

    /// Plans `query` the way the planner hooks of `EXPLAIN EXPLORE` do
    /// (Go `Preprocess` + `Optimize` over the session's variables and its
    /// latest catalog).
    pub(crate) fn plan_explore_query<T>(
        &mut self,
        mut plan: impl FnMut(
            &tidb_ast::QueryStmt,
            &tidb_infoschema::SessionExtendedInfoSchema,
            &str,
            &tidb_sessionctx::StmtContext,
        ) -> Result<T, DriverError>,
        query: &tidb_ast::QueryStmt,
    ) -> Result<T, DriverError> {
        let current_db = self.vars.current_db.clone();
        let ctx = self.statement_context(false);
        self.with_catalog_retrieving(&ctx, |catalog| plan(query, catalog, &current_db, &ctx))
    }

    /// Go `GetLatestInfoSchema().TableInfoByName(schema, table)`.
    pub(crate) fn latest_table_info_by_name(
        &mut self,
        schema: &str,
        table: &str,
    ) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
        self.with_catalog_mut(|catalog| Ok(catalog.table_info_by_name(schema, table).map(|(_, info)| info)))
            .ok()
            .flatten()
    }

    /// Go `StatementContext.GetExecDetails().ScanDetail.ProcessedKeys` of the last
    /// statement.
    pub(crate) fn statement_processed_keys(&self) -> u64 {
        self.statement_keys_read.load(std::sync::atomic::Ordering::Relaxed)
    }



    /// Go `SessionVars.GetCharsetInfo`'s first half.
    pub(crate) fn binding_charset(&self) -> String {
        self.vars
            .get_system("character_set_connection")
            .unwrap_or_else(|_| "utf8mb4".to_owned())
    }


    /// Go `SessionVars.GetCharsetInfo`'s second half.
    pub(crate) fn binding_collation(&self) -> String {
        self.vars
            .get_system("collation_connection")
            .unwrap_or_else(|_| "utf8mb4_bin".to_owned())
    }

    /// Materialize the published bindings for SHOW. Standalone in-memory
    /// sessions without a node cache decode their local catalog instead.
    pub(crate) fn load_global_bindings(&mut self) -> Result<binding::SessionBindings, DriverError> {
        if let Some(Some(shared)) = self.global_binding_source.cache() {
            let mut loaded = binding::SessionBindings::default();
            for binding in shared.load().get_all_bindings() {
                loaded.create(binding.as_ref().clone());
            }
            return Ok(loaded);
        }
        let ctx = self.statement_context(false);
        let (_, rows) = self.with_catalog_mut(|catalog| {
            tidb_executor::run_select_meta_in(
                &format!("SELECT {BIND_INFO_COLUMNS}, plan_digest FROM mysql.bind_info"),
                catalog,
                "mysql",
                &ctx,
            )
        })?;
        let mut loaded = binding::SessionBindings::default();
        for row in rows {
            if let Some(mut binding) = tidb_bindinfo::binding_utils::new_binding_from_storage(&row) {
                let prepared = tidb_bindinfo::binding_plan_generation::prepare_hints(&mut binding, &mut |_| Ok(()));
                if prepared.is_ok() && binding.status != binding::STATUS_DELETED {
                    loaded.create(binding);
                }
            }
        }
        Ok(loaded)
    }
}

/// Executes one global-binding storage operation in an independent transaction.
/// Validation and user variables remain on the caller; the supplied session owns
/// only the internal storage transaction, as Go's binding session pool does.
pub trait GlobalBindingWriter: Send + Sync {
    /// Commit the complete operation or discard all its writes on error.
    fn execute(
        &self,
        operation: &mut dyn FnMut(
            &dyn tidb_bindinfo::binding_operator::BindingOperatorSession,
        ) -> Result<u64, tidb_driver_error::DriverError>,
    ) -> Result<u64, tidb_driver_error::DriverError>;

    /// Go `BindingHandle().LoadFromStorageToCache(true, ...)`: the node's
    /// binding cache refreshed in full from `mysql.bind_info`.
    fn reload(&self) -> Result<(), tidb_driver_error::DriverError>;

    /// Go `BindingHandle().ExplorePlansForSQL`: `EXPLAIN EXPLORE`'s plan
    /// candidates, on the handle's own sessions.
    fn explore_plans_for_sql(
        &self,
        current_db: &str,
        charset: &str,
        collation: &str,
        sql_or_digest: &str,
        analyze: bool,
        redact_log: &str,
        check: tidb_bindinfo::binding_auto::ExplorePrivilegeChecker<'_>,
    ) -> Result<Vec<tidb_bindinfo::binding_auto::BindingPlanInfo>, tidb_driver_error::DriverError>;
}

impl Session {
    /// The statement clock in the session's zone, at six fractional digits
    /// (`bind_info.update_time` is a `TIMESTAMP(6)` column): the binding
    /// operator's Go `time.Now()`.
    pub(crate) fn binding_now_timestamp(&self, offset_micros: i64) -> String {
        self.binding_clock(offset_micros).format("%Y-%m-%d %H:%M:%S%.6f").to_string()
    }

    /// The statement clock in the session's zone.
    pub(crate) fn binding_clock(&self, offset_micros: i64) -> chrono::NaiveDateTime {
        let zone = self.session_time_zone();
        let (clock_seconds, nanos, offset) = self.statement_clock(&zone);
        chrono::DateTime::from_timestamp(clock_seconds, nanos)
            .unwrap_or_else(chrono::Utc::now)
            .naive_utc()
            + chrono::Duration::seconds(i64::from(offset))
            + chrono::Duration::microseconds(offset_micros)
    }
}

impl binding::BindingMatchContext for Session {
    fn session_bindings(&self) -> &binding::SessionBindings {
        &self.session_bindings
    }

    fn global_binding_cache(&self) -> Option<Option<tidb_bindinfo::binding_cache::SharedBindingCache>> {
        self.global_binding_source.cache()
    }

    fn global_bindings_empty(&self) -> Option<bool> {
        self.global_binding_source.is_empty()
    }

    fn load_global_bindings(&mut self) -> Result<binding::SessionBindings, DriverError> {
        Session::load_global_bindings(self)
    }

    fn current_db(&self) -> &str {
        &self.vars.current_db
    }

    fn fuzzy_binding_enabled(&self) -> bool {
        self.session_bool("tidb_opt_enable_fuzzy_binding", false)
    }

    fn binding_usage_enabled(&self) -> bool {
        self.vars
            .global_sysvars()
            .get("tidb_enable_binding_usage")
            .ok()
            .is_some_and(|value| value == "1" || value.eq_ignore_ascii_case("ON"))
    }
}

impl tidb_planner::optimize::PlannerBindingContext for Session {
    fn use_plan_baselines(&self) -> bool {
        self.vars.use_plan_baselines()
    }

    fn set_binding_match_duration(&mut self, elapsed: std::time::Duration) {
        self.phase_durations.set_binding_match(elapsed);
    }

}
