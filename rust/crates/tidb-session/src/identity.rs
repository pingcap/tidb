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

//! Who the session is, and what a front end attaches to make that answerable:
//! the authenticated identity, the active roles, the process-list registration,
//! the privilege registry, the shared GLOBAL sysvar table, and sandbox mode.
//!
//! Go sets all of this on `SessionVars` (plus the `Domain`-owned managers) once
//! a connection authenticates. Everything here is either a front end's setter
//! or a read the privilege checks and the identity builtins make -- a session
//! with no front end has none of it, which is why every check falls back to
//! "unrestricted" rather than "denied".

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_privilege::PrivilegeTypeExt;
use std::sync::Arc;

use tidb_ast::{SessionStmt, Stmt};

use crate::{process, DriverError, Session};
use tidb_hack::go_to_lower;

/// Distinct prepared texts whose privilege requests one session keeps.

impl Session {
    /// Go `authenticateWithPlugin`: retain authorization callbacks only after a successful login.
    pub fn set_auth_plugin(&mut self, name: &str) {
        if let Some(user) = &mut self.vars.user {
            Arc::make_mut(user).auth_plugin = name.to_owned();
        }
        let auth_plugin = tidb_extension::get_extensions()
            .expect("extensions setup before authentication")
            .and_then(|es| es.get_auth_plugins().remove(name))
            .map(|plugin| tidb_privilege::AuthPluginVerification {
                plugin,
                conn_state: self.vars.tls_connection_state.clone(),
            });
        self.privilege_extras.set_auth_plugin(auth_plugin);
    }


    /// The account table plus this session's authenticated identity -- what
    /// every privilege gate needs, and `None` for a session that is
    /// UNRESTRICTED because it has no front end (no registry attached, or no
    /// authenticated identity). Go's executors treat a missing privilege
    /// manager as "miss privilege checker" and refuse; this tier's in-process
    /// sessions legitimately have none, so they pass instead -- the rule
    /// every check here already followed, now stated once.
    pub(crate) fn privilege_context(&self) -> Option<(&tidb_privilege::PrivilegeRegistry, &str, &str)> {
        if self.privilege_bypassed {
            return None;
        }
        let registry = self.privileges.as_ref()?;
        let (user, host) = self.current_identity()?;
        Some((registry, user, host))
    }

    /// Go `pm.RequestVerification(activeRoles, db, table, column, priv)`
    /// for one column: a column-level grant is enough.
    pub(crate) fn has_column_privilege(
        &self,
        database: &str,
        table: &str,
        column: &str,
        privilege: tidb_mysql::PrivilegeType,
    ) -> bool {
        let Some((registry, user, host)) = self.privilege_context() else {
            return true;
        };
        tidb_privilege::UserPrivileges {
            user,
            host,
            handle: registry,
            extension_access_check_funcs: &self.privilege_extras.access_checks,
            auth_plugin: self.privilege_extras.auth_plugin.as_ref(),
        }
        .request_verification(self.active_roles(), database, table, column, privilege)
    }

    /// Go `RequestVerification(activeRoles, database, table, "", priv)`:
    /// whether this session holds `global_priv` at that scope, through its
    /// own grants or a role. An EMPTY `database` and `table` is Go's GLOBAL
    /// (`*.*`) scope; an empty `table` alone is schema scope.
    ///
    /// The *error* a denied caller reports is the caller's, not this
    /// method's: Go words it per statement (`ANALYZE` reports
    /// `ErrTableaccessDenied` naming INSERT or SELECT), and only the caller
    /// knows which privilege it was asking about.
    #[must_use]
    pub fn has_scoped_privilege(
        &self,
        database: &str,
        table: &str,
        global_priv: tidb_mysql::PrivilegeType,
    ) -> bool {
        let Some((registry, user, host)) = self.privilege_context() else {
            return true;
        };
        scoped_privilege(
            registry,
            user,
            host,
            &self.privilege_extras.access_checks,
            self.privilege_extras.auth_plugin.as_ref(),
            self.active_roles(),
            database,
            table,
            global_priv,
        )
    }

    /// Go `privilege.HasExplicitReplicaWriterAdmin` (bf712cf67f6): an
    /// authenticated session explicitly granted
    /// `RESTRICTED_REPLICA_WRITER_ADMIN` may write a read-only database;
    /// SUPER and internal sessions do not imply it.
    #[must_use]
    pub fn has_explicit_replica_writer_admin(&self) -> bool {
        let Some((user, host)) = self.current_identity() else {
            return false;
        };
        let Some(registry) = self.privileges.as_ref() else {
            return false;
        };
        // Go `UserPrivileges` under `SkipWithGrant`.
        if self.privilege_bypassed {
            return true;
        }
        tidb_privilege::UserPrivileges {
            user,
            host,
            handle: registry,
            extension_access_check_funcs: &[],
            auth_plugin: None,
        }
        .has_explicitly_granted_dynamic_privilege(self.active_roles(), REPLICA_WRITER_ADMIN_PRIV, false)
    }

    /// Go `privilege.CanWriteReadOnlySchema` (bf712cf67f6): the explicit
    /// grant, or a trusted internal operation's bypass scoped to `database`
    /// (Go `WithInternalSchemaReadOnlyBypass`); internal SQL alone is not
    /// enough.
    #[must_use]
    pub fn can_write_read_only_schema(&self, database: &str) -> bool {
        self.has_explicit_replica_writer_admin()
            || self.vars.schema_read_only_bypass.iter().any(|target| target == database)
    }

    /// What this statement's privilege checks read of the session, built
    /// once and shared by every check (each used to clone the registry, the
    /// account and the roles for itself). `None` without an identity or a
    /// registry.
    fn statement_account(&self) -> Option<Arc<StatementAccount>> {
        let (user, host) = self.current_identity()?;
        let registry = self.privileges.as_ref()?;
        Some(Arc::new(StatementAccount {
            registry: registry.clone(),
            user: user.to_owned(),
            host: host.to_owned(),
            roles: self.active_roles().to_vec(),
            access_checks: self.privilege_extras.access_checks.clone(),
            auth_plugin: self.privilege_extras.auth_plugin.clone(),
        }))
    }

    /// The statement context's privilege checks, over one
    /// [`StatementAccount`]. A bypassed session enforces none of them but the
    /// read-only-schema check, which reports it as an admin.
    ///
    /// Go's `StmtCtx` reaches the session's privilege manager; here the
    /// checks are closures over a snapshot of its inputs, so the session
    /// keeps the last statement's and hands them out again while every input
    /// they captured is unchanged: the identity, the registry handle (whose
    /// tables they read live), the active roles and the bypass flag, plus the
    /// [`PrivilegeExtras`] fields, whose setters drop them.
    pub(crate) fn statement_privilege_checks(&self) -> tidb_executor::stmt_ctx_build::StatementPrivilegeChecks {
        let identity = self.vars.user.as_ref();
        let roles = self.active_roles();
        let mut cached = self.privilege_extras.checks.write();
        if let Some(cached) = cached.as_ref().filter(|cached| {
            cached.identity.as_ref() == identity
                && cached.bypassed == self.privilege_bypassed
                && cached.schema_read_only_bypass == self.vars.schema_read_only_bypass
                && cached.roles == roles
                && match (&cached.registry, &self.privileges) {
                    (Some(kept), Some(current)) => kept.same_tables(current),
                    (None, None) => true,
                    _ => false,
                }
        }) {
            return cached.checks.clone();
        }
        let account = self.statement_account();
        let enforced = account.as_ref().filter(|_| !self.privilege_bypassed);
        let checks = tidb_executor::stmt_ctx_build::StatementPrivilegeChecks {
            schema_read_only_write: self.schema_read_only_write_check_over(account.clone()),
            dynamic: enforced.map(dynamic_privilege_check_over),
            view_definer: enforced.map(view_definer_privilege_check_over),
            session: enforced.map(session_privilege_check_over),
        };
        *cached = Some(CachedPrivilegeChecks {
            identity: identity.cloned(),
            registry: self.privileges.clone(),
            roles: roles.to_vec(),
            bypassed: self.privilege_bypassed,
            schema_read_only_bypass: self.vars.schema_read_only_bypass.clone(),
            checks: checks.clone(),
        });
        checks
    }

    /// An owned [`Self::has_explicit_replica_writer_admin`] (asked with
    /// `None`) and [`Self::can_write_read_only_schema`] (`Some(database)`)
    /// for the statement context.
    fn schema_read_only_write_check_over(
        &self,
        account: Option<Arc<StatementAccount>>,
    ) -> Option<tidb_sessionctx::SchemaReadOnlyWriteCheck> {
        let bypass = self.vars.schema_read_only_bypass.clone();
        if account.is_none() && bypass.is_empty() {
            return None;
        }
        let bypassed = self.privilege_bypassed;
        Some(Arc::new(move |database: Option<&str>| {
            let admin = account.as_ref().is_some_and(|account| {
                bypassed
                    || tidb_privilege::UserPrivileges {
                        user: &account.user,
                        host: &account.host,
                        handle: &account.registry,
                        extension_access_check_funcs: &[],
                        auth_plugin: None,
                    }
                    .has_explicitly_granted_dynamic_privilege(&account.roles, REPLICA_WRITER_ADMIN_PRIV, false)
            });
            admin || database.is_some_and(|database| bypass.iter().any(|target| target == database))
        }))
    }

    /// [`Self::has_scoped_privilege`] at table scope, the name the executor
    /// arms that predate the general form call it by.
    #[must_use]
    pub fn has_table_privilege(
        &self,
        database: &str,
        table: &str,
        global_priv: tidb_mysql::PrivilegeType,
    ) -> bool {
        self.has_scoped_privilege(database, table, global_priv)
    }

    /// Go `RequestVerification(activeRoles, database, table, "", mask)` for a
    /// multi-bit `mask`, which Go reads as "ANY of these privileges".
    ///
    /// The virtual schemas answer before any grant is read, exactly as they
    /// do for the single-privilege form
    /// ([`tidb_privilege::verification::mem_db_verdict_mask`]).
    #[must_use]
    pub fn has_any_scoped_privilege(&self, database: &str, table: &str, mask: u64) -> bool {
        let Some((registry, user, host)) = self.privilege_context() else {
            return true;
        };
        scoped_privilege(
            registry,
            user,
            host,
            &self.privilege_extras.access_checks,
            self.privilege_extras.auth_plugin.as_ref(),
            self.active_roles(),
            database,
            table,
            tidb_mysql::PrivilegeType(mask),
        )
    }

    /// The owned snapshot of this session's identity that the
    /// `information_schema` retrievers filter their rows with, since they run
    /// with the catalog borrowed and cannot ask the session anything.
    #[must_use]
    pub(crate) fn schema_visibility(&self) -> tidb_executor::infoschema_reader::SchemaVisibility {
        match self.privilege_context() {
            Some((registry, user, host)) => {
                tidb_executor::infoschema_reader::SchemaVisibility::for_session(
                    registry.clone(),
                    user,
                    host,
                    self.active_roles(),
                )
            }
            None => tidb_executor::infoschema_reader::SchemaVisibility::unrestricted(),
        }
    }

    /// What the account tables read of this session (see
    /// [`tidb_executor::account_state::AccountState`]).
    pub(crate) fn account_state(&self) -> tidb_executor::account_state::AccountState {
        tidb_executor::account_state::AccountState {
            privileges: self.privileges.clone(),
            privilege_bypassed: self.privilege_bypassed,
            user: self.vars.user.clone(),
            active_roles: self.vars.active_roles.to_vec(),
            restricted_sql: self.restricted_sql_executor(),
        }
    }

    /// What the variable tables read of this session (see
    /// [`tidb_executor::account_state::VariablesState`]): its variables, and whether
    /// SEM hides the invisible ones (`sem_hides_sysvar` without the name).
    pub(crate) fn variables_state(&self) -> tidb_executor::account_state::VariablesState {
        tidb_executor::account_state::VariablesState {
            vars: self.vars.clone(),
            hide_invisible: tidb_sem_compat::is_enabled()
                && self.privilege_context().is_some()
                && !self.has_dynamic_privilege("RESTRICTED_VARIABLES_ADMIN", false),
        }
    }

    /// Go `UserPrivileges.DBIsVisible` (`privileges.go` around line 935): may
    /// this session SEE the schema at all.
    ///
    /// A session with no front end is unrestricted, exactly as every other
    /// check here is, and Go's own callers guard on
    /// `checker != nil && SessionVars.User != nil` for the same reason.
    #[must_use]
    pub fn database_is_visible(&self, database: &str) -> bool {
        let Some((registry, user, host)) = self.privilege_context() else {
            return true;
        };
        registry.db_is_visible_with_roles(user, host, self.active_roles(), database)
    }


    /// Go `RequestDynamicVerification(activeRoles, name, grantable)`. The
    /// registry's own SUPER fallback is part of this, which is why Go's
    /// denial messages name `SUPER or <PRIVILEGE>`.
    #[must_use]
    pub fn has_dynamic_privilege(&self, name: &str, with_grant: bool) -> bool {
        let Some((registry, user, host)) = self.privilege_context() else {
            return true;
        };
        dynamic_privilege(
            registry,
            user,
            host,
            self.active_roles(),
            self.privilege_extras.auth_plugin.as_ref(),
            name,
            with_grant,
        )
    }

    pub(crate) fn sem_hides_sysvar(&self, name: &str) -> bool {
        tidb_executor::sessionctx::sys_var_hidden_for_sem(self, name)
    }

    pub(crate) fn require_sem_visible_sysvar(&self, name: &str) -> Result<(), DriverError> {
        if self.sem_hides_sysvar(name) {
            Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["RESTRICTED_VARIABLES_ADMIN".into()]),
            ))
        } else {
            Ok(())
        }
    }

    /// Go cluster metadata redacts even with a nil privilege checker. Active
    /// roles are evaluated at retrieval, so SET ROLE affects existing sessions.
    pub(crate) fn sem_hides_cluster_metadata(&self) -> bool {
        tidb_sem_compat::is_enabled()
            && (self.privileges.is_none()
                || !self.has_dynamic_privilege("RESTRICTED_TABLES_ADMIN", false))
    }

    pub(crate) fn sem_hides_status_var(&self, name: &str) -> bool {
        !self.privilege_checks_bypassed()
            && tidb_sem_compat::is_enabled()
            && tidb_sem_compat::is_invisible_status_var(name)
            && self
                .privilege_context()
                .is_none_or(|_| !self.has_dynamic_privilege("RESTRICTED_STATUS_ADMIN", false))
    }

    /// Go `RequestDynamicVerificationWithUser` (`privileges.go` around line
    /// 118): whether the NAMED account holds a dynamic privilege, evaluated
    /// over that account's own DEFAULT roles rather than the caller's active
    /// ones. `DROP USER` and `ALTER USER` ask this about their target, which
    /// is how a `SYSTEM_USER` account is protected from a merely
    /// `CREATE USER`-privileged caller.
    #[must_use]
    pub(crate) fn target_has_dynamic_privilege(&self, user: &str, host: &str, name: &str) -> bool {
        if self.privilege_bypassed {
            return true;
        }
        let Some(registry) = self.privileges.as_ref() else {
            return false;
        };
        registry.request_dynamic_verification_with_user(user, host, name)
    }

    /// Go's `CheckPrivilege` (`planner/core/optimizer.go` around line 187)
    /// over the `visitInfo` one statement collects
    /// ([`tidb_executor::table_privilege::required_table_privileges`]).
    ///
    /// Entries are checked in the order the builder appended them, and the
    /// FIRST failure is reported -- with the statement's own
    /// `ErrTableaccessDenied` (1142) where Go attached one, and with the
    /// generic `ErrPrivilegeCheckFail` (8121) where it did not. `table_names`
    /// is what the statement's preprocessing found, when it ran.
    pub fn require_statement_table_privileges(
        &self,
        stmt: &tidb_ast::Stmt,
        table_names: Option<&[(tidb_ast::Name, tidb_ast::Name)]>,
    ) -> Result<(), DriverError> {
        self.require_table_privileges(stmt, table_names, false)
    }

    /// [`Self::require_statement_table_privileges`] for the statement inside
    /// an EXPLAIN, which Go plans under `StmtCtx.InExplainStmt`: every view
    /// `BuildDataSourceFromView` expands then needs SHOW VIEW, and a view
    /// expanded after the first SELECT, both refused with `ErrViewNoExplain`.
    pub(crate) fn require_explain_statement_privileges(
        &self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<(), DriverError> {
        self.require_table_privileges(stmt, None, true)
    }

    fn require_table_privileges(
        &self,
        stmt: &tidb_ast::Stmt,
        table_names: Option<&[(tidb_ast::Name, tidb_ast::Name)]>,
        in_explain: bool,
    ) -> Result<(), DriverError> {
        // Go `CheckPrivilege` reads the visit infos of the statement
        // `Compile` already preprocessed: no second walk.
        if Self::checks_privileges_while_planned(stmt) {
            // Go's preprocessor only: `CheckPrivilege` reads the visit infos
            // of the `PlanBuilder` that builds the statement, which the
            // executor's build checks
            // (`tidb_executor::table_privilege::check_plan_privilege`).
            return self.deny_missing_tables_without_privileges(stmt, table_names);
        }
        if self.privilege_context().is_none()
            && self.statement_observation.is_none()
            && !self.table_lock_check_pending()?
        {
            return Ok(());
        }
        let ctx = self
            .statement_context_for_stmt(stmt, false)
            .with_in_explain_stmt(in_explain);
        let requests = self.collect_table_privileges_in(stmt, &ctx)?;
        self.check_table_privilege_requests(&requests)
    }

    /// Whether the executor plans `stmt` through one `PlanBuilder` whose visit
    /// infos it checks as Go's `planner.optimize` does: a query, INSERT,
    /// UPDATE or DELETE.
    fn checks_privileges_while_planned(stmt: &tidb_ast::Stmt) -> bool {
        match stmt {
            tidb_ast::Stmt::Query(_) => true,
            tidb_ast::Stmt::Dml(dml) => matches!(
                dml.as_ref(),
                tidb_ast::DmlStmt::Insert(_)
                    | tidb_ast::DmlStmt::Update(_)
                    | tidb_ast::DmlStmt::Delete(_)
            ),
            _ => false,
        }
    }

    /// Go `GeneratePlanCacheStmtWithAST`'s `VisitInfos`: the visit infos of
    /// a logical-only `PlanBuilder.Build` of `stmt`, which a PREPARE (or a
    /// non-prepared plan-cache entry) keeps for each execution's
    /// `checkPreparedPriv`.
    pub(crate) fn collect_table_privileges(
        &self,
        stmt: &tidb_ast::Stmt,
        preparing: bool,
    ) -> Result<Vec<tidb_executor::table_privilege::TablePrivilegeRequest>, DriverError> {
        let ctx = self.statement_context_for_stmt(stmt, false);
        if preparing {
            self.collect_table_privileges_in(stmt, &Self::with_unbound_params(ctx, stmt))
        } else {
            self.collect_table_privileges_in(stmt, &ctx)
        }
    }

    /// Go initializes each PREPARE marker to NULL before building its plan.
    /// EXECUTE uses the actual bound statement values.
    fn with_unbound_params(
        ctx: tidb_sessionctx::StmtContext,
        stmt: &tidb_ast::Stmt,
    ) -> tidb_sessionctx::StmtContext {
        ctx.with_prepared_params(
            vec![tidb_datatype::Datum::Null; tidb_executor::parsed_parameter_count(stmt)].into(),
        )
    }

    /// [`Self::collect_table_privileges`] of a statement being prepared. For
    /// an INSERT, UPDATE or DELETE this is Go `GeneratePlanCacheStmtWithAST`'s
    /// only build, whose warnings PREPARE reports. A text `PREPARE` builds
    /// under its own statement context (`ResetContextOfStmt`'s default arm),
    /// which ignores truncation.
    pub(crate) fn collect_prepared_privileges(
        &mut self,
        stmt: &tidb_ast::Stmt,
        in_prepare_stmt: bool,
    ) -> Result<Vec<tidb_executor::table_privilege::TablePrivilegeRequest>, DriverError> {
        let mut ctx = Self::with_unbound_params(self.statement_context_for_stmt(stmt, false), stmt)
            .without_optimize_engine_removal();
        if in_prepare_stmt {
            ctx = ctx.with_truncate_level(tidb_exprctx::ErrorLevel::Ignore);
        }
        let ctx = self.with_sub_query_privilege_check(ctx);
        let requests = self.collect_table_privileges_in(stmt, &ctx)?;
        if matches!(stmt, tidb_ast::Stmt::Dml(_)) {
            self.drain_eval_warnings(&ctx);
        }
        Ok(requests)
    }

    fn collect_table_privileges_in(
        &self,
        stmt: &tidb_ast::Stmt,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<Vec<tidb_executor::table_privilege::TablePrivilegeRequest>, DriverError> {
        self.deny_missing_tables_without_privileges(stmt, None)?;
        // Both resolvers plan against the same catalog image the executor will
        // use, under the statement's own context.
        tidb_executor::table_privilege::required_table_privileges(
            stmt,
            &self.vars.current_db,
            |dml| {
                self.with_planning_catalog(|catalog| {
                    tidb_executor::driver::dml_visit_info(
                        dml,
                        catalog,
                        &self.vars.current_db,
                        ctx,
                        false,
                    )
                })
            },
            |query| {
                self.with_planning_catalog(|catalog| {
                    tidb_executor::driver::query_visit_info(query, catalog, &self.vars.current_db, ctx, false)
                })
            },
            |stmt| self.statement_visit_infos(stmt, ctx),
        )
    }

    /// Go `Explain.checkExplorePrivileges`: builds only the logical plan of
    /// an explored statement in the caller's session and checks what it
    /// reads. `db` is the database of its unqualified names.
    pub(crate) fn check_explore_privileges(&mut self, stmt: &tidb_ast::Stmt, db: &str) -> Result<(), DriverError> {
        // The pool cannot see the caller's local temporary tables, nor a
        // historical schema. Resolve the same persistent objects that the
        // pool will use, even for shadowed names.
        let current_db = std::mem::replace(&mut self.vars.current_db, db.to_owned());
        let local = std::mem::take(&mut self.local_temporary_tables);
        let stale = self.txn_ctx.as_mut().and_then(|ctx| ctx.stale.take());
        let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.check_explore_target(stmt)));
        self.vars.current_db = current_db;
        self.local_temporary_tables = local;
        if let Some(ctx) = self.txn_ctx.as_mut() {
            ctx.stale = stale;
        }
        checked.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    fn check_explore_target(&mut self, stmt: &tidb_ast::Stmt) -> Result<(), DriverError> {
        // A stored binding may contain parameter markers.
        let in_prepare = std::mem::replace(&mut self.in_prepare, true);
        let mut stmt = stmt.clone();
        let preprocessed = tidb_planner::preprocess::preprocess(&mut stmt, self);
        self.in_prepare = in_prepare;
        preprocessed.map_err(tidb_executor::driver::planner_error_to_driver)?;
        self.deny_missing_tables_without_privileges(&stmt, None)?;
        // Do not evaluate uncorrelated subqueries while collecting privileges.
        let ctx = Self::with_unbound_params(self.statement_context_for_stmt(&stmt, false), &stmt)
            .without_optimize_engine_removal()
            .with_in_explain_stmt(true);
        let requests = self.with_planning_catalog(|catalog| {
            let current_db = &self.vars.current_db;
            Ok(match &stmt {
                tidb_ast::Stmt::Query(query) => {
                    let visits = tidb_executor::driver::query_visit_info(query, catalog, current_db, &ctx, true)?;
                    tidb_executor::table_privilege::query_requests(query, &visits)
                }
                tidb_ast::Stmt::Dml(dml) => tidb_executor::driver::dml_visit_info(dml, catalog, current_db, &ctx, true)?
                    .iter()
                    .map(tidb_executor::table_privilege::request_of_visit)
                    .collect(),
                _ => return Err(DriverError::unsupported("EXPLAIN EXPLORE of this statement")),
            })
        })?;
        let Some((_, user, host)) = self.privilege_context() else {
            return Ok(());
        };
        check_privilege_requests(
            &requests,
            user,
            host,
            |name, with_grant| self.has_dynamic_privilege(name, with_grant),
            |database, table, privilege| self.has_scoped_privilege(database, table, privilege),
            |_, _| false,
        )
    }

    /// Whether Go's `Compile` builds `stmt` through `PlanBuilder.Build`'s
    /// statement builders here: every statement that is not a query or DML,
    /// except SET and SHOW (which compile themselves) and PREPARE / EXECUTE
    /// / DEALLOCATE (the session's own).
    pub(crate) fn compiles_as_statement_plan(stmt: &tidb_ast::Stmt) -> bool {
        match stmt {
            tidb_ast::Stmt::Ddl(_) => true,
            tidb_ast::Stmt::Admin(admin) => !matches!(admin.as_ref(), tidb_ast::AdminStmt::Show(_)),
            tidb_ast::Stmt::Session(session) => !matches!(
                session.as_ref(),
                tidb_ast::SessionStmt::Set(_)
                    | tidb_ast::SessionStmt::Prepare { .. }
                    | tidb_ast::SessionStmt::Execute { .. }
                    | tidb_ast::SessionStmt::Deallocate(_)
            ),
            tidb_ast::Stmt::Dml(dml) => matches!(
                dml.as_ref(),
                tidb_ast::DmlStmt::ImportInto(_) | tidb_ast::DmlStmt::DistributeTable(_)
            ),
            tidb_ast::Stmt::Query(_) => false,
        }
    }

    /// Go `PlanBuilder.Build` for a statement [`Self::compiles_as_statement_plan`]
    /// admits: the common plan and its visit infos after
    /// `VisitInfo4PrivCheck`. `None` for any other statement.
    pub(crate) fn build_statement_plan(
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
        if !Self::compiles_as_statement_plan(stmt) {
            return Ok(None);
        }
        // `PlanBuilder.Build` alone: the statement was preprocessed by the
        // `Compile` that called it ([`Self::preprocess_and_build`], or the
        // statement funnel's compile phase).
        // Go's builder reaches the session's privilege manager itself
        // (`checkSubQueryPrivilege`, before a subquery runs while planning).
        let ctx = self.with_sub_query_privilege_check(self.statement_context_for_stmt(stmt, false));
        let (plan, visits) = Self::retrieving_memory_tables_of(self, &ctx, |session| {
            session.with_planning_catalog(|catalog| {
                tidb_executor::driver::plan_statement(stmt, catalog, &session.vars.current_db, &ctx, *session)
            })
        })?;
        let visits = tidb_planner::plan_builder::stmt_build::visit_info_4_priv_check(
            stmt,
            visits,
            |database, table| self.is_local_temporary_table(database, table),
        );
        Ok(Some((plan, visits, ctx)))
    }

    /// Go `Compile`'s `buildRefreshMaterializedViewImplement` optimization
    /// of an internal refresh statement's derived SELECTs, with the
    /// statement's transaction bound (Go reads its for-update TS).
    pub(crate) fn optimize_refresh_implement(
        &self,
        plan: &mut tidb_planner::common_plans::Plan,
        ctx: &tidb_sessionctx::StmtContext,
        retained_upper_tso: &dyn Fn() -> Result<u64, DriverError>,
    ) -> Result<(), DriverError> {
        let current_db = self.vars.current_db.clone();
        self.with_planning_catalog(|catalog| {
            tidb_executor::driver::optimize_refresh_implement(plan, catalog, &current_db, ctx, self, retained_upper_tso)
        })
    }

    /// Go `GetTxnManager(sctx).GetStmtForUpdateTS()` under the statement's
    /// provider, through the statement's bound store.
    fn stmt_for_update_ts_of(ctx: &tidb_sessionctx::StmtContext) -> Result<u64, DriverError> {
        let store = ctx
            .txn_store()
            .ok_or_else(|| DriverError::from(tidb_terror::MysqlError::unknown("RefreshMaterializedViewImplementStmt: invalid transaction")))?;
        store.stmt_for_update_ts().map_err(|error| DriverError::from(tidb_terror::MysqlError::unknown(error.to_string())))
    }

    /// Go `Compile` for a statement that is not a query or DML: the plan,
    /// after `CheckPrivilege` over its visit infos -- or over the requests a
    /// PREPARE derived (Go `checkPreparedPriv`). A statement the node already
    /// compiled ([`Self::compile_statement`]) is not built or checked again.
    pub(crate) fn compile_stmt(
        &mut self,
        stmt: &tidb_ast::Stmt,
        prepared: Option<&[tidb_executor::table_privilege::TablePrivilegeRequest]>,
    ) -> Result<Option<tidb_planner::common_plans::Plan>, DriverError> {
        if prepared.is_none()
            && self
                .precompiled
                .as_ref()
                .is_some_and(|precompiled| precompiled.stmt == *stmt)
        {
            let precompiled = self.precompiled.take().expect("matched above");
            self.observe_privilege_tables(&precompiled.requests);
            // The plan is rebuilt (it does not cross threads with the
            // session), and what this build notes is the statement's: the
            // node's compile filed none of it.
            let Some((mut plan, _, ctx)) = self.build_statement_plan(stmt)? else {
                return Ok(None);
            };
            self.optimize_refresh_implement(&mut plan, &ctx, &|| Self::stmt_for_update_ts_of(&ctx))?;
            self.drain_eval_warnings(&ctx);
            return Ok(Some(plan));
        }
        let Some((mut plan, visits, ctx)) = self.build_statement_plan(stmt)? else {
            return Ok(None);
        };
        self.optimize_refresh_implement(&mut plan, &ctx, &|| Self::stmt_for_update_ts_of(&ctx))?;
        // What the build noted (`DROP PROCEDURE IF EXISTS`) is the
        // statement's.
        self.drain_eval_warnings(&ctx);
        match prepared {
            Some(requests) => self.check_table_privilege_requests(requests)?,
            None => self.check_visit_infos(&visits)?,
        }
        self.check_table_mode(stmt)?;
        Ok(Some(plan))
    }

    /// Go `Compile` for a statement whose executor this session's node runs
    /// (a DDL, an account statement): the preprocessor -- its grammar checks
    /// and, for a DDL, its table-name resolution -- then
    /// `PlanBuilder.Build`'s plan and `CheckPrivilege` over its visit infos,
    /// all before the executor commits the user's transaction. The
    /// executor's own compile ([`Self::compile_stmt`]) then takes the plan
    /// without checking it again, and the statement's observation, which
    /// begins after it, the tables it checked
    /// ([`Self::observe_precompiled_privilege_tables`]).
    /// Go derives the next statement's `PrevAffectedRows` from the bits
    /// `ResetContextOfStmt` set before `Compile`, so a statement `Compile`
    /// refuses still counts: -1 after a SELECT, 0 after anything else (a
    /// failed write affected nothing). [`Self::compile_statement`] has
    /// classified it.
    pub(crate) fn record_compile_failure_row_count(&mut self) {
        if self.vars.in_set_session_states_stmt {
            return;
        }
        self.vars.prev_row_count = if self.statement_kind == crate::classify::StatementKind::Select { -1 } else { 0 };
    }

    /// Go `Compile`: preprocesses and plans `stmt` with the privilege check
    /// EXECUTE makes, returning its executor.
    pub fn compile_statement(
        &mut self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<CompiledExecutor, DriverError> {
        self.precompiled = None;
        if !Self::compiles_as_statement_plan(stmt) {
            return Ok(CompiledExecutor::Other);
        }
        // Go `ResetContextOfStmt` classifies the statement before `Compile`:
        // one this build refuses (a missing table's 1146) still sets what
        // the next `ROW_COUNT()` reads.
        self.classify_statement(stmt);
        // Go `Compile`'s one preprocessor walk, whose statement and answers
        // the funnel's compile phase takes over (`take_precompiled_preprocess`).
        let mut walked = stmt.clone();
        let scan = tidb_planner::preprocess::preprocess(&mut walked, &*self)
            .map_err(tidb_executor::driver::planner_error_to_driver)?;
        self.check_param_marker(&scan)?;
        self.deny_missing_tables_without_privileges(stmt, None)?;
        // What the build notes is filed by the executor's own compile, which
        // builds the plan again; a DDL job's lowering notes its own.
        let Some((plan, visits, build_ctx)) = self.build_statement_plan(stmt)? else {
            return Ok(CompiledExecutor::Other);
        };
        let executor = match CompiledExecutor::of(&plan) {
            // A routed ANALYZE is not built again, so its planner warnings
            // stay with the plan.
            CompiledExecutor::Analyze(plan, _) => CompiledExecutor::Analyze(plan, Some(BuildContext(build_ctx))),
            executor => executor,
        };
        let requests: Vec<_> = visits
            .iter()
            .map(tidb_executor::table_privilege::request_of_visit)
            .collect();
        self.check_table_privilege_requests(&requests)?;
        self.check_table_mode(stmt)?;
        self.precompiled = Some(PrecompiledStatement {
            stmt: walked.clone(),
            requests,
            preprocessed: Some(PrecompiledPreprocess { original: stmt.clone(), walked, scan }),
        });
        Ok(executor)
    }

    /// Go `PREPARE` of a statement [`Self::compile_statement`] compiles
    /// (`GeneratePlanCacheStmtWithAST`): the preprocessor and
    /// `PlanBuilder.Build`, whose errors PREPARE reports, without the
    /// privilege check EXECUTE makes.
    pub fn compile_statement_for_prepare(
        &mut self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<CompiledExecutor, DriverError> {
        if !Self::compiles_as_statement_plan(stmt) {
            return Ok(CompiledExecutor::Other);
        }
        let previous = std::mem::replace(&mut self.in_prepare, true);
        let result = self.preprocess_and_build(stmt);
        self.in_prepare = previous;
        Ok(result?.map_or(CompiledExecutor::Other, |(plan, _, _)| {
            CompiledExecutor::of(&plan)
        }))
    }

    /// Go `Compile`'s preprocessor and `PlanBuilder.Build`.
    pub(crate) fn preprocess_and_build(
        &mut self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<
        Option<(
            tidb_planner::common_plans::Plan,
            Vec<tidb_planner::plan_builder::visit_info::VisitInfo>,
            tidb_sessionctx::StmtContext,
        )>,
        DriverError,
    > {
        self.validate_ddl_preprocess(stmt)?;
        self.deny_missing_tables_without_privileges(stmt, None)?;
        self.build_statement_plan(stmt)
    }

    /// The preprocessed statement and walk answers of the statement
    /// [`Self::compile_statement`] compiled, when `stmt` is that statement.
    pub(crate) fn take_precompiled_preprocess(
        &mut self,
        stmt: &tidb_ast::Stmt,
    ) -> Option<(tidb_ast::Stmt, tidb_planner::preprocess::PreprocessorReturn)> {
        let precompiled = self.precompiled.as_mut()?;
        if precompiled.preprocessed.as_ref()?.original != *stmt {
            return None;
        }
        precompiled
            .preprocessed
            .take()
            .map(|preprocessed| (preprocessed.walked, preprocessed.scan))
    }

    /// Forgets a statement [`Self::compile_statement`] compiled; the node
    /// calls it at every statement's start, so no plan outlives its
    /// statement.
    pub fn clear_precompiled_statement(&mut self) {
        self.precompiled = None;
    }

    /// Files the tables [`Self::compile_statement`] checked privileges on
    /// with the statement's observation, which the node begins after the
    /// compile (Go's statement context records them during `Compile`).
    pub fn observe_precompiled_privilege_tables(&self) {
        if let Some(precompiled) = &self.precompiled {
            self.observe_privilege_tables(&precompiled.requests);
        }
    }

    /// The visit infos [`Self::build_statement_plan`] answers, for the
    /// privilege collectors.
    pub(crate) fn statement_visit_infos(
        &self,
        stmt: &tidb_ast::Stmt,
        _ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<Vec<tidb_planner::plan_builder::visit_info::VisitInfo>, DriverError> {
        Ok(self
            .build_statement_plan(stmt)?
            .map(|(_, visits, _)| visits)
            .unwrap_or_default())
    }

    /// Go `preprocessor.tableByName`: a table that does not exist is never
    /// reported as missing to an account that would have no privilege on it
    /// even if it did -- that account is denied (`ErrTableaccessDenied`, 1142),
    /// so existence cannot be probed. Run for every statement the preprocessor
    /// resolves tables of, before planning. `table_names` is every name that
    /// walk found (`PreprocessorReturn::table_names`): while each resolves, as
    /// nearly always, no table is missing and the statement is not walked
    /// again.
    pub(crate) fn deny_missing_tables_without_privileges(
        &self,
        stmt: &tidb_ast::Stmt,
        table_names: Option<&[(tidb_ast::Name, tidb_ast::Name)]>,
    ) -> Result<(), DriverError> {
        if self.privilege_context().is_none() {
            return Ok(());
        }
        if let Some(names) = table_names {
            let catalog = self.lock_catalog()?;
            let mut ids = self.statement_handles.mdl_name_ids.borrow_mut();
            if names.iter().all(|(schema, table)| {
                let schema = if schema.is_empty() { self.vars.current_db.as_str() } else { schema.as_str() };
                ids.resolve(&catalog, schema, table).is_some()
            }) {
                return Ok(());
            }
        }
        for (path, verb) in tidb_planner::preprocess::table_names_by_verb(stmt) {
            // Only the refusal: the statement's own executor reports a table
            // that is merely missing.
            if let Err(error) = tidb_planner::preprocess::PreprocessContext::table_by_name(self, &path, verb) {
                let error = tidb_executor::driver::planner_error_to_driver(error).to_mysql_error();
                if error.code == tidb_errno::errcode::ErrTableaccessDenied {
                    return Err(error.into());
                }
            }
        }
        Ok(())
    }

    /// Runs `plan` against the catalog the executor will use: a stale
    /// transaction's historical schema, else the session's catalog, with the session's
    /// local temporary tables overlaid (a temporary table shadows a base table
    /// of the same name for name resolution too).
    pub(crate) fn with_planning_catalog<T>(
        &self,
        plan: impl FnOnce(&tidb_infoschema::SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        let overlay = |catalog: &tidb_infoschema::SessionExtendedInfoSchema| {
            match self.with_local_temporary_tables(catalog) {
                Some(extended) => plan(&extended),
                None => plan(catalog),
            }
        };
        self.with_txn_catalog(overlay)?
    }

    /// Go `Preprocess`'s walk alone, for a caller that records nothing on
    /// the statement (an internal refresh's own session).
    pub(crate) fn ddl_preprocess(
        &self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<tidb_planner::preprocess::PreprocessorReturn, DriverError> {
        tidb_planner::preprocess::preprocess(&mut stmt.clone(), self)
            .map_err(tidb_executor::driver::planner_error_to_driver)
    }

    /// Refuses a parameter marker outside PREPARE and EXECUTE, where it has
    /// no value.
    pub(crate) fn check_param_marker(
        &self,
        scan: &tidb_planner::preprocess::PreprocessorReturn,
    ) -> Result<(), DriverError> {
        if tidb_planner::preprocess::PreprocessContext::in_prepare(self) {
            return Ok(());
        }
        scan.check_param_marker()
            .map_err(tidb_executor::driver::planner_error_to_driver)
    }

    /// Go `Preprocess`, whose errors precede both grant checking and
    /// implicit commits.
    pub fn validate_ddl_preprocess(&mut self, stmt: &tidb_ast::Stmt) -> Result<(), DriverError> {
        let mut scan = self.ddl_preprocess(stmt)?;
        self.check_param_marker(&scan)?;
        self.record_preprocess_effects(&mut scan);
        Ok(())
    }

    /// Go `handleUnsupportedCalcFoundRows` and `checkSelectNoopFuncs`, which
    /// write `StmtCtx` as the walk reaches each clause: the fallback flag and
    /// the noop warnings, taken out of `scan` so no later step records them
    /// again.
    pub(crate) fn record_preprocess_effects(
        &mut self,
        scan: &mut tidb_planner::preprocess::PreprocessorReturn,
    ) {
        // Go `handleUnsupportedCalcFoundRows`: the SQL_CALC_FOUND_ROWS noop
        // warning is recorded at most once per statement, checked against
        // the statement's warnings (planning can walk the statement again).
        if scan.ignore_calc_found_rows {
            self.stmt_ctx_shared.set_ignore_calc_found_rows(true);
        }
        if scan.for_share_lock_enabled_by_noop {
            self.stmt_ctx_shared.set_for_share_lock_enabled_by_noop();
        }
        for warning in std::mem::take(&mut scan.noop_warnings) {
            if warning.message().contains("SQL_CALC_FOUND_ROWS")
                && self.warnings.iter().any(|existing| existing.message() == warning.message())
            {
                continue;
            }
            self.append_driver_error(
                crate::WarningLevel::Warning,
                &tidb_executor::driver::planner_error_to_driver(warning),
            );
        }
    }

    /// Go `CheckPrivilege` (and `CheckTableLock`) over a plan's visit
    /// infos, through the same request check every statement takes.
    pub(crate) fn check_visit_infos(
        &self,
        visits: &[tidb_planner::plan_builder::visit_info::VisitInfo],
    ) -> Result<(), DriverError> {
        let requests: Vec<_> = visits
            .iter()
            .map(tidb_executor::table_privilege::request_of_visit)
            .collect();
        self.check_table_privilege_requests(&requests)
    }

    /// Checks one statement's `visitInfo`s as Go's optimizer does:
    /// `CheckPrivilege` against the live grants, then `CheckTableLock`.
    pub(crate) fn check_table_privilege_requests(
        &self,
        requests: &[tidb_executor::table_privilege::TablePrivilegeRequest],
    ) -> Result<(), DriverError> {
        self.check_privilege(requests)?;
        self.check_table_lock(requests)
    }

    /// Go `CheckPrivilege` over one list of table-privilege requests.
    fn check_privilege(
        &self,
        requests: &[tidb_executor::table_privilege::TablePrivilegeRequest],
    ) -> Result<(), DriverError> {
        self.observe_privilege_tables(requests);
        let Some((_, user, host)) = self.privilege_context() else {
            return Ok(());
        };
        check_privilege_requests(
            requests,
            user,
            host,
            |name, with_grant| self.has_dynamic_privilege(name, with_grant),
            |database, table, privilege| self.has_scoped_privilege(database, table, privilege),
            |database, table| self.is_local_temporary_table(database, table),
        )
    }

    /// Go `privilege.GetPrivilegeManager(sctx)` as the planner's
    /// `CheckPrivilege` reaches it from the statement's context: an owned
    /// snapshot of this session's identity, active roles and local temporary
    /// tables, answering [`Self::check_privilege`]'s questions for the
    /// statement's `PlanBuilder` visit infos
    /// ([`tidb_executor::table_privilege::check_plan_privilege`]), and filing
    /// the tables it checked with the statement's observation.
    #[inline(never)] // seldom run: kept out of its hot caller
    pub(crate) fn plan_privilege_check(&self) -> tidb_executor::table_privilege::PlanPrivilegeCheck {
        let account = self.privilege_context().map(|(registry, user, host)| {
            (
                registry.clone(),
                user.to_owned(),
                host.to_owned(),
                self.active_roles().to_vec(),
            )
        });
        let access_checks = self.privilege_extras.access_checks.clone();
        let auth_plugin = self.privilege_extras.auth_plugin.clone();
        // The running statement's observation, read when the check runs: the
        // check itself is kept across statements ([`Self::plan_privilege_check_any`]).
        let statement_phases = Arc::clone(&self.privilege_extras.statement_phases);
        let local_temporary_tables: Vec<(String, String)> = self
            .local_temporary_tables
            .iter()
            .map(|(database, table, _)| (database.clone(), table.clone()))
            .collect();
        Arc::new(
            move |requests: &[tidb_executor::table_privilege::TablePrivilegeRequest]| {
                let phases = statement_phases
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                if let Some(phases) = &phases {
                    crate::observation::observe_statement_tables_in(
                        phases,
                        requests
                            .iter()
                            .map(|request| (request.database.as_str(), request.table.as_str())),
                    );
                }
                let Some((registry, user, host, roles)) = &account else {
                    return Ok(());
                };
                check_privilege_requests(
                    requests,
                    user,
                    host,
                    |name, with_grant| {
                        dynamic_privilege(
                            registry,
                            user,
                            host,
                            roles,
                            auth_plugin.as_ref(),
                            name,
                            with_grant,
                        )
                    },
                    |database, table, privilege| {
                        scoped_privilege(
                            registry,
                            user,
                            host,
                            &access_checks,
                            auth_plugin.as_ref(),
                            roles,
                            database,
                            table,
                            privilege,
                        )
                    },
                    |database, table| {
                        let (database, table) = (go_to_lower(database), go_to_lower(table));
                        local_temporary_tables
                            .iter()
                            .any(|(db, name)| *db == database && *name == table)
                    },
                )
            },
        )
    }

    /// `ctx` for a user statement `stmt` whose plan the executor builds: it
    /// carries [`Self::plan_privilege_check`], which the build's
    /// `CheckPrivilege` and `CheckTableLock` run on, and what the build's
    /// `CheckTableMode` finds ([`Self::protected_table_mode`]).
    pub(crate) fn with_plan_privilege_check(
        &self,
        ctx: tidb_sessionctx::StmtContext,
        stmt: &Stmt,
    ) -> Result<tidb_sessionctx::StmtContext, DriverError> {
        Ok(self
            .with_sub_query_privilege_check(ctx)
            .with_protected_table_mode(self.protected_table_mode(stmt)?))
    }

    /// `ctx` for a build that is not itself checked (Go's PREPARE, a SET or a
    /// DDL statement): the session's privilege manager, which Go
    /// `checkSubQueryPrivilege` asks before a subquery runs.
    pub(crate) fn with_sub_query_privilege_check(
        &self,
        ctx: tidb_sessionctx::StmtContext,
    ) -> tidb_sessionctx::StmtContext {
        ctx.with_plan_privilege_check_any(Some(self.plan_privilege_check_any()))
    }

    /// [`Self::plan_privilege_check`] as the statement context stores it,
    /// kept across statements while every input it captured is unchanged
    /// (the identity, the registry handle, the active roles, the bypass flag,
    /// the local temporary tables, and the [`PrivilegeExtras`] fields, whose
    /// setters drop it), as [`Self::statement_privilege_checks`] is: Go's
    /// planner reaches the session's one privilege manager. Each statement
    /// publishes its own observation for the check to file its tables with.
    pub(crate) fn plan_privilege_check_any(&self) -> Arc<dyn std::any::Any + Send + Sync> {
        *self
            .privilege_extras
            .statement_phases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = self
            .statement_observation
            .as_ref()
            .map(|observation| Arc::clone(&observation.phases));
        let identity = self.vars.user.as_ref();
        let roles = self.active_roles();
        let mut cached = self
            .privilege_extras
            .plan_check
            .write();
        if let Some(cached) = cached.as_ref().filter(|cached| {
            cached.identity.as_ref() == identity
                && cached.bypassed == self.privilege_bypassed
                && cached.roles == roles
                && match (&cached.registry, &self.privileges) {
                    (Some(kept), Some(current)) => kept.same_tables(current),
                    (None, None) => true,
                    _ => false,
                }
                && cached.local_temporary_tables.len() == self.local_temporary_tables.len()
                && cached
                    .local_temporary_tables
                    .iter()
                    .zip(self.local_temporary_tables.iter())
                    .all(|((kept_database, kept_table), (database, table, _))| {
                        kept_database == database && kept_table == table
                    })
        }) {
            return Arc::clone(&cached.check);
        }
        let check = tidb_executor::table_privilege::plan_privilege_check_any(self.plan_privilege_check());
        *cached = Some(CachedPlanPrivilegeCheck {
            identity: identity.cloned(),
            registry: self.privileges.clone(),
            roles: roles.to_vec(),
            bypassed: self.privilege_bypassed,
            local_temporary_tables: self
                .local_temporary_tables
                .iter()
                .map(|(database, table, _)| (database.clone(), table.clone()))
                .collect(),
            check: Arc::clone(&check),
        });
        check
    }

    /// Go `core.CheckTableMode(node)` (`pkg/planner/core/optimizer.go:304`)
    /// as far as its answer: the first table `stmt`'s resolve context names
    /// that is not in `TableModeNormal`, with that mode.
    pub(crate) fn protected_table_mode(
        &self,
        stmt: &Stmt,
    ) -> Result<Option<(String, tidb_model::TableMode)>, DriverError> {
        if self.ddl_names_skipped_in_prepare(stmt) {
            return Ok(None);
        }
        self.with_txn_catalog(|catalog| {
            if !catalog.has_table_modes() {
                return None;
            }
            catalog.protected_table_mode(
                &tidb_planner::optimizer::check_table_mode_names(stmt),
                &self.vars.current_db,
            )
        })
    }

    /// Go `core.CheckTableMode(node)` for a statement the session plans
    /// itself, after its `CheckPrivilege` and `CheckTableLock`. An EXPLAIN is
    /// not checked here: the build of the statement it explains is.
    ///
    /// # Errors
    ///
    /// `ErrProtectedTableMode` for a table not in `TableModeNormal`.
    pub(crate) fn check_table_mode(&self, stmt: &Stmt) -> Result<(), DriverError> {
        if matches!(stmt, Stmt::Admin(admin) if matches!(&**admin, tidb_ast::AdminStmt::Explain(_)))
        {
            return Ok(());
        }
        if let Some((table, mode)) = self.protected_table_mode(stmt)? {
            tidb_infoschema::check_table_mode_is_normal(&table, mode)?;
        }
        Ok(())
    }
}

/// Go `CheckPrivilege(activeRoles, pm, visitInfo)`: the first of `requests`
/// the account `user@host` is not granted, reported with the error the
/// planner attached to it. The grants are asked through `has_dynamic`
/// (`RequestDynamicVerification`) and `has_scoped`
/// (`RequestVerification`); `is_local_temporary` answers Go's
/// `VisitInfo4PrivCheck` exemption.
fn check_privilege_requests(
    requests: &[tidb_executor::table_privilege::TablePrivilegeRequest],
    user: &str,
    host: &str,
    has_dynamic: impl Fn(&str, bool) -> bool,
    has_scoped: impl Fn(&str, &str, tidb_mysql::PrivilegeType) -> bool,
    is_local_temporary: impl Fn(&str, &str) -> bool,
) -> Result<(), DriverError> {
    {
        for request in requests {
            // Go answers a virtual schema from fixed rules before it reads a
            // single grant, so `SELECT ... FROM information_schema.*` needs
            // nothing and a write there is refused whatever is granted.
            use tidb_executor::table_privilege::TemporaryPrivilege;
            let granted = if !request.dynamic_privileges.is_empty() {
                request
                    .dynamic_privileges
                    .iter()
                    .any(|name| has_dynamic(name, request.dynamic_with_grant))
            } else {
                match request.temporary_privilege {
                    TemporaryPrivilege::Skip => true,
                    TemporaryPrivilege::SkipLocal
                        if is_local_temporary(&request.database, &request.table) =>
                    {
                        true
                    }
                    TemporaryPrivilege::CreateLocal => has_scoped(
                        &request.database,
                        "",
                        tidb_mysql::CreateTMPTablePriv,
                    ),
                    _ => {
                        has_scoped(&request.database, &request.table, request.privilege)
                            || request.also_granted_by.iter().any(|privilege| {
                                has_scoped(&request.database, &request.table, *privilege)
                            })
                    }
                }
            };
            if granted {
                continue;
            }
            if let Some(denial) = request.specific_denial {
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                        .gen_with_stack_by_args(&[denial.to_owned().into()]),
                ));
            }
            if !request.dynamic_privileges.is_empty() {
                // Go `ErrPrivilegeCheckFail.GenWithStackByArgs(v.dynamicPrivs)`
                // prints the slice.
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_PRIVILEGE_CHECK_FAIL
                        .gen_with_stack_by_args(&[(format!(
                            "[{}]",
                            request.dynamic_privileges.join(" ")
                        ))
                        .into()]),
                ));
            }
            if request.view_no_explain {
                return Err(view_no_explain());
            }
            return Err(if request.database_named_in_error {
                DriverError::from(
                    tidb_plannererrors::ERR_DBACCESS_DENIED.gen_with_stack_by_args(&[
                        user.into(),
                        host.into(),
                        request.database_in_error.as_ref().unwrap_or(&request.database).as_str().into(),
                    ]),
                )
            } else if request.table_named_in_error {
                // Go returns the visit's `authErr` as the planner built it:
                // the uppercase command and the table as that call site
                // spells it (`Name.L` mostly, `Name.O` for
                // `requireInsertAndSelectPriv`).
                match &request.table_error_override {
                    Some((command, table)) => DriverError::from(
                        tidb_plannererrors::ERR_TABLEACCESS_DENIED
                            .gen_with_stack_by_args(&[
                                command.into(),
                                user.into(),
                                host.into(),
                                table.as_str().into(),
                            ]),
                    ),
                    None => DriverError::from(
                        tidb_plannererrors::ERR_TABLEACCESS_DENIED
                            .gen_with_stack_by_args(&[
                                request.privilege.print_name().into(),
                                user.into(),
                                host.into(),
                                (go_to_lower(&request.table)).into(),
                            ]),
                    ),
                }
            } else {
                DriverError::from(
                    tidb_plannererrors::ERR_PRIVILEGE_CHECK_FAIL
                        .gen_with_stack_by_args(&[(request
                            .privilege
                            .check_fail_name()
                            .to_owned())
                        .into()]),
                )
            });
        }
    }
    Ok(())
}

impl Session {
    /// The account this session authenticated as, as Go's
    /// `AuthUsername`/`AuthHostname` pair. `None` for a session with no front
    /// end.
    #[must_use]
    pub fn authenticated_identity(&self) -> Option<(&str, &str)> {
        self.current_identity()
    }

    /// Records the authenticated identity, which the builtins report.
    ///
    /// Go sets `SessionVars.User` once the connection authenticates; a
    /// front end that has no user leaves it unset and the builtins answer
    /// NULL, which is what Go does for a session without one.
    pub fn set_user(&mut self, user: tidb_parser::auth::UserIdentity) {
        self.vars.user = Some(Arc::new(user));
    }

    /// Grants or revokes this session's `PROCESS` privilege.
    ///
    /// This is a direct test/front-end override. SQL `GRANT PROCESS ON *.*`
    /// is stored in the shared privilege registry instead.
    pub fn set_process_privilege(&mut self, granted: bool) {
        self.has_process_priv = granted;
    }

    /// Go `session.GetCursorTracker`.
    #[must_use]
    pub fn get_cursor_tracker(&self) -> &tidb_session_cursor::CursorTracker {
        &self.cursor_tracker
    }

    /// Go `SessionVars.SQLCPUUsages`.
    #[must_use]
    pub fn sql_cpu_usages(&self) -> &std::sync::Arc<tidb_ppcpuusage::SqlCpuUsages> {
        &self.sql_cpu_usages
    }

    /// Joins this session to the server's process list under `connection_id`.
    ///
    /// Go's server registers each connection with the `sessmgr.Manager` right
    /// after authentication; `guard` is that registration, and dropping the
    /// session removes the row.
    pub fn attach_process(&mut self, connection_id: u64, guard: process::ProcessGuard) {
        self.vars.connection_id = Some(connection_id);
        guard.set_trackers(
            std::sync::Arc::clone(self.session_memory.session_tracker()),
            std::sync::Arc::clone(self.session_memory.session_disk_tracker()),
        );
        guard.set_process_plan_info(std::sync::Arc::clone(&self.process_plan_info));
        guard.set_sql_cpu_usage(std::sync::Arc::clone(&self.sql_cpu_usages));
        guard.set_cursor_tracker(self.cursor_tracker.clone());
        self.process = Some(guard);
    }

    /// Retains the running statement in the process list until the server has
    /// drained its result set. Go resets `ProcessInfo` to `ComSleep` in the
    /// command-loop defer, after `writeResultSet` returns.
    #[must_use]
    pub fn retain_process_statement(&self, sql: &str) -> Option<process::ProcessStatementGuard> {
        let text = self.statement_text(sql);
        self.process.as_ref().map(|guard| {
            guard.statement_started(&text, &self.vars.current_db, self.server_status_2_str_static())
        })
    }

    /// Marks the statements that follow as a binary-protocol EXECUTE (or
    /// ends that span). Go's `executeStmtImpl` clears `currentPlan` for
    /// `execStmt.Name == ""`, so the process list carries no plan detail
    /// for the binary path; the text `EXECUTE name` keeps it.
    pub fn set_binary_prepared_execution(&mut self, active: bool) {
        self.binary_prepared_execution = active;
    }

    /// [`Self::retain_process_statement`] for a prepared statement: Go's
    /// EXECUTE installs the digest computed at PREPARE (`InitSQLDigest`,
    /// `pkg/executor/select.go:1058`) rather than normalizing the text again.
    pub fn retain_process_statement_with_digest(
        &self,
        sql: &str,
        digest: &Arc<str>,
    ) -> Option<process::ProcessStatementGuard> {
        let text = self.statement_text(sql);
        self.process.as_ref().map(|guard| {
            guard.statement_started_with_digest(
                &text,
                Some(digest),
                &self.vars.current_db,
                self.server_status_2_str_static(),
            )
        })
    }

    /// Joins this session to the server's account/global-privilege registry.
    ///
    /// Go's session reads `privilege.Manager` off the `Domain` every
    /// connection shares; this is the equivalent handle, installed by the
    /// front end the same way [`Session::attach_process`] installs the
    /// process-list registry.
    /// Installs the instance-wide push-down blacklists
    /// ([`tidb_executor::blacklist::PushdownBlacklists`]) this session plans against.
    ///
    /// Go's are package-level, so `ADMIN RELOAD` on one connection changes
    /// what every other connection plans. A front end that opens more than
    /// one session hands them all the same handle to reproduce that; a
    /// session that never gets one keeps its own empty pair, which is what a
    /// single-session embedding wants.
    pub fn attach_pushdown_blacklists(&mut self, blacklists: tidb_executor::blacklist::PushdownBlacklists) {
        self.pushdown_blacklists = blacklists;
    }

    /// Go `privilege.GetPrivilegeManager(sctx)`: the privilege cache this
    /// session checks against -- its domain's, for a session on a store.
    #[must_use]
    pub fn privilege_manager(&self) -> Option<tidb_privilege::PrivilegeRegistry> {
        self.privileges.clone()
    }

    /// Makes the session check privileges against `registry`.
    pub fn attach_privileges(&mut self, registry: tidb_privilege::PrivilegeRegistry) {
        // Go `CreateSession`: `privileges.NewUserPrivileges(handle,
        // extension.GetExtensions())` keeps the extensions' access checks.
        self.privilege_extras.set_access_checks(
            tidb_extension::get_extensions()
                .expect("the extensions are set up before a session binds its privilege manager")
                .map(|extensions| extensions.get_access_check_funcs())
                .unwrap_or_default(),
        );
        // A session on the store reads its domain's privilege cache, as a Go
        // session does; a private registry would hide every account
        // statement the node persists from this session.
        let registry = match &self.privileges {
            Some(domain) => {
                drop(registry);
                domain.clone()
            }
            None => registry,
        };
        // Go's `Auth` activates the account's DEFAULT roles the moment the
        // connection is authenticated (captured: a fresh session reports its
        // default roles from `CURRENT_ROLE()` with no `SET ROLE` at all).
        // The registry is what makes that answerable, so attaching it is the
        // one place that can do it -- the front end installs the identity
        // first and the registry second.
        if !self.privilege_bypassed {
            if let Some((user, host)) = self
                .current_identity()
                .map(|(user, host)| (user.to_owned(), host.to_owned()))
            {
                let (user, host) = (user.as_str(), host.as_str());
                // Go `GetDefaultRoles`' `ensureActiveUser`.
                registry.log_ensure_active_user(user);
                self.vars.active_roles =
                    Arc::new(registry.default_roles(&(user.to_owned(), host.to_owned())));
                // Go `Auth`: with resource control on, the account's
                // `User_attributes->$.resource_group` (the privilege
                // cache's `ResourceGroup`) becomes the session's group.
                if tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::SeqCst) {
                    let group = registry
                        .user_attributes(user, host)
                        .and_then(|json| serde_json::from_str::<serde_json::Value>(&json).ok())
                        .and_then(|attributes| {
                            attributes
                                .get("resource_group")
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_owned)
                        })
                        .filter(|group| !group.is_empty());
                    if let Some(group) = group {
                        self.vars.resource_group = group;
                    }
                }
            }
        }
        self.privileges = Some(registry);
    }

    /// Carries the login's process-wide skip-grant-table admission into this
    /// session. Account and role storage remains attached; only privilege
    /// verification and role activation are bypassed.
    pub fn enable_privilege_bypass(&mut self) {
        self.privilege_bypassed = true;
        Arc::make_mut(&mut self.vars.active_roles).clear();
    }

    /// Go `session.SetTLSState`: the connection's negotiated TLS state,
    /// left as it is for a connection without TLS.
    pub fn set_tls_state(&mut self, tls_state: Option<tidb_variable::vars::TlsConnectionState>) {
        if tls_state.is_some() {
            self.vars.tls_connection_state = tls_state;
        }
    }

    /// Go `session.SetCompressionAlgorithm`.
    pub fn set_compression_algorithm(&mut self, algorithm: u8) {
        self.vars.compression_algorithm = algorithm;
    }

    /// Go `session.SetCompressionLevel`.
    pub fn set_compression_level(&mut self, level: i32) {
        self.vars.compression_level = level;
    }

    /// Whether this connection was admitted under skip-grant-table.
    #[must_use]
    pub(crate) const fn privilege_checks_bypassed(&self) -> bool {
        self.privilege_bypassed
    }

    /// Joins this session to the server's shared GLOBAL-scope sysvar table
    /// and snapshots its current overrides into this session's own copy --
    /// see [`vars::SessionVars::seed_from_globals`] for why that snapshot
    /// happens exactly once, here, rather than on every read.
    /// Go `createSession`'s `GlobalVarsAccessor`: the session's variables
    /// are copied from `globals` at its first statement
    /// ([`Self::parse_at_statement_boundary`]).
    pub(crate) fn set_global_vars_accessor(
        &mut self,
        globals: std::sync::Arc<dyn tidb_variable::GlobalVarAccessor>,
    ) {
        self.vars.set_global_vars_accessor(globals);
    }

    /// Go `session.loadCommonGlobalVariablesIfNeeded`: the session's copy of
    /// the global tier, taken once, as its first statement starts.
    pub fn load_common_global_variables_if_needed(&mut self) -> Result<(), crate::DriverError> {
        self.vars
            .load_common_global_variables_if_needed()
            .map_err(crate::variables::var_error)
    }

    /// Points this session at a different shared GLOBAL-scope sysvar table
    /// for one statement, answering the one it was using.
    ///
    /// Unlike [`Self::attach_globals`] this does not reseed the session's own
    /// `@@x` copies: a front end running a `SET GLOBAL` against a scratch
    /// table read from the cluster (validate-then-persist, exactly like
    /// [`Self::swap_privileges`]) must be able to put the live table back
    /// unconditionally if the statement fails, without disturbing anything
    /// else this session has already seeded from it.
    pub fn swap_globals(
        &mut self,
        globals: Option<std::sync::Arc<dyn tidb_variable::GlobalVarAccessor>>,
    ) -> Option<std::sync::Arc<dyn tidb_variable::GlobalVarAccessor>> {
        self.vars.swap_globals(globals)
    }

    /// Go `SessionVars.ActiveRoles`, for the privilege checks and the
    /// `CURRENT_ROLE()` builtin.
    pub(crate) fn active_roles(&self) -> &[tidb_privilege::Account] {
        self.vars.active_roles.as_slice()
    }

    /// The account this session authenticated as, for privilege-registry
    /// lookups. `None` for a session with no front end.
    pub fn current_identity(&self) -> Option<(&str, &str)> {
        self.vars.user.as_deref().map(tidb_parser::auth::UserIdentity::auth_account)
    }

    /// Records the connection identifier `CONNECTION_ID()` reports, which Go
    /// sets on `SessionVars.ConnectionID` when the front end opens the
    /// connection. `attach_process` sets it too; this exists for a front end
    /// that has an id but no process registry.
    pub fn set_connection_id(&mut self, connection_id: u64) {
        self.vars.connection_id = Some(connection_id);
        self.session_memory.set_connection_id(connection_id);
        self.advisory_locks.set_owner(connection_id);
    }

    /// Go never calls `SetConnectionID` on a session TiDB opened for itself:
    /// its `ConnectionID` is zero. The domain still knows the session by the
    /// id it was opened under (its schema pins, process entry and advisory
    /// locks).
    pub(crate) fn clear_connection_id(&mut self) {
        self.vars.connection_id = Some(0);
        self.session_memory.set_connection_id(0);
    }

    /// Charges bytes retained by `COM_STMT_SEND_LONG_DATA` against the same
    /// persistent session tracker Go stores in `SessionVars.MemTracker`.
    ///
    /// The tracker is reconfigured from the live `tidb_mem_quota_query` value
    /// before every chunk, matching Go's statement-boundary refresh while
    /// keeping long data (which arrives between statements) on the session
    /// root. Equality is refused as in `AppendParam`: a chunk that would make
    /// consumption reach the limit is rejected before it is copied.
    #[must_use]
    pub fn try_consume_long_data(&self, bytes: i64) -> bool {
        if bytes <= 0 {
            return true;
        }
        let quota = self
            .vars
            .system_value(tidb_vardef::tidb_vars::TIDB_MEM_QUOTA_QUERY)
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(tidb_memory::DEF_MEM_QUOTA_QUERY);
        let (oom_action, tmp_storage_on_oom) = self.vars.statement_memory_policy();
        self.session_memory
            .configure(quota, oom_action, tmp_storage_on_oom);
        let tracker = self.session_memory.session_tracker();
        if quota > 0 && tracker.bytes_consumed().saturating_add(bytes) >= quota {
            return false;
        }
        let _ = tracker.consume(bytes);
        true
    }

    /// Releases bytes previously retained by `COM_STMT_SEND_LONG_DATA`.
    pub fn release_long_data(&self, bytes: i64) {
        if bytes > 0 {
            let _ = self.session_memory.session_tracker().consume(-bytes);
        }
    }

    /// Current bytes retained by this connection's session memory root.
    #[must_use]
    pub fn session_memory_bytes_consumed(&self) -> i64 {
        self.session_memory.bytes_consumed()
    }

    /// Go `session.SetClientCapability`.
    pub fn set_client_capability(&mut self, capability: u32) {
        self.vars.client_capability = capability;
    }

    /// Installs the server/domain advisory-lock authority before this session
    /// evaluates lock functions.
    pub fn set_advisory_lock_service(
        &mut self,
        service: std::sync::Arc<dyn tidb_sessionctx::advisory_lock_state::AdvisoryLockService>,
    ) {
        self.advisory_locks.release_all();
        self.advisory_locks = tidb_sessionctx::advisory_lock_state::AdvisoryLockSession::new(service);
        if let Some(connection_id) = self.vars.connection_id {
            self.advisory_locks.set_owner(connection_id);
        }
    }

    /// Go `SessionVars.ConnectionID`, which `CONNECTION_ID()` reports; zero
    /// for a session no front end opened.
    #[must_use]
    pub fn connection_id(&self) -> u64 {
        self.vars.connection_id.unwrap_or(0)
    }

    /// Whether this session logged in with an expired password and is
    /// therefore restricted to fixing it -- Go's `session.InSandBoxMode`.
    #[must_use]
    pub const fn in_sandbox_mode(&self) -> bool {
        self.vars.sandbox_mode
    }

    /// Puts this session in sandbox mode. The front end calls this when the
    /// login reported an expired password the server chose to admit.
    pub const fn enable_sandbox_mode(&mut self) {
        self.vars.sandbox_mode = true;
    }

    /// Go's `TiDBContext.checkSandBoxMode` (`pkg/server/driver_tidb.go`): a
    /// sandboxed session may run `SET PASSWORD` and `ALTER USER` and nothing
    /// else; everything else reports 1820. Go gates on the PARSED statement
    /// (its front end hands `ExecuteStmt` an `ast.StmtNode`), so a syntax
    /// error still surfaces as a syntax error -- which is why this parses
    /// first and lets a parse failure fall through to the normal path that
    /// reports it. The extra parse is paid only while sandboxed, a state one
    /// statement ends.
    pub(crate) fn check_sandbox_mode(&self, sql: &str) -> Result<(), DriverError> {
        if !self.vars.sandbox_mode {
            return Ok(());
        }
        let Ok(stmt) = self.parse(sql) else {
            return Ok(());
        };
        match stmt {
            Stmt::Session(session) if matches!(*session, SessionStmt::SetPassword(_)) => Ok(()),
            Stmt::Admin(admin) if matches!(*admin, tidb_ast::AdminStmt::AlterUser(_)) => Ok(()),
            _ => Err(DriverError::from(
                tidb_exeerrors::ERR_MUST_CHANGE_PASSWORD
                    .gen_with_stack_by_args(&[]),
            )),
        }
    }

}

/// Go `plannererrors.ErrViewNoExplain` (1345).
fn view_no_explain() -> DriverError {
    DriverError::Mysql(tidb_terror::MysqlError::from_terror(
        &tidb_plannererrors::ERR_VIEW_NO_EXPLAIN.gen_with_stack_by_args(&[]),
    ))
}

/// Go `UserPrivileges.RequestVerification(activeRoles, database, table, "",
/// priv)` for an identity and the extensions' access checks it was bound
/// with.
#[allow(clippy::too_many_arguments)]
fn scoped_privilege(
    registry: &tidb_privilege::PrivilegeRegistry,
    user: &str,
    host: &str,
    extension_access_check_funcs: &[tidb_extension::AccessCheckFunc],
    auth_plugin: Option<&tidb_privilege::AuthPluginVerification>,
    roles: &[tidb_privilege::Account],
    database: &str,
    table: &str,
    global_priv: tidb_mysql::PrivilegeType,
) -> bool {
    tidb_privilege::UserPrivileges {
        user,
        host,
        handle: registry,
        extension_access_check_funcs,
        auth_plugin,
    }
    .request_verification(roles, database, table, "", global_priv)
}

/// A statement [`Session::compile_statement`] compiled, and the privilege
/// requests its visit infos made, which it passed.
pub(crate) struct PrecompiledStatement {
    stmt: tidb_ast::Stmt,
    requests: Vec<tidb_executor::table_privilege::TablePrivilegeRequest>,
    /// The statement as the preprocessor left it and what the walk
    /// answered, which the statement funnel's compile phase takes instead of
    /// walking again.
    preprocessed: Option<PrecompiledPreprocess>,
}

/// [`PrecompiledStatement::preprocessed`]: the statement as compiled, as the
/// walk left it, and the walk's answers.
pub(crate) struct PrecompiledPreprocess {
    original: tidb_ast::Stmt,
    walked: tidb_ast::Stmt,
    scan: tidb_planner::preprocess::PreprocessorReturn,
}

/// The statement context a plan's build appended its warnings to.
#[derive(Clone)]
pub struct BuildContext(pub tidb_sessionctx::StmtContext);

impl std::fmt::Debug for BuildContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuildContext").finish_non_exhaustive()
    }
}

/// The executor Go's `executorBuilder.build` picks for a compiled plan, as
/// far as this session's node runs it differently from the session's own
/// statement path.
#[derive(Clone, Debug)]
pub enum CompiledExecutor {
    /// Go `DDLExec` (`core.DDL`).
    Ddl,
    /// Go `AnalyzeExec` (`core.Analyze`), with the plan it executes and the
    /// statement context its build appended the planner's warnings to.
    Analyze(Box<tidb_planner::plan_builder::analyze::Analyze>, Option<BuildContext>),
    /// Go `LoadStatsExec` (`core.LoadStats`).
    LoadStats,
    /// Go `LockStatsExec` / `UnlockStatsExec`.
    StatsLock,
    /// Go `SimpleExec` (`core.Simple`), which switches on the planned
    /// statement node (`Simple.Statement`: a `REFRESH STATS` or `FLUSH
    /// STATS_DELTA` with its objects qualified and deduplicated).
    Simple(Box<tidb_ast::Stmt>),
    /// Go `SQLBindExec.reloadClusterBindings` (`OpReloadClusterBindings`).
    ReloadClusterBindings,
    /// Any other plan, or a query / DML the session compiles itself.
    Other,
}

impl CompiledExecutor {
    fn of(plan: &tidb_planner::common_plans::Plan) -> Self {
        use tidb_planner::common_plans::Plan;
        match plan {
            Plan::Ddl(_) => Self::Ddl,
            Plan::Analyze(plan) => Self::Analyze(plan.clone(), None),
            Plan::LoadStats(_) => Self::LoadStats,
            Plan::LockStats(_) | Plan::UnlockStats(_) => Self::StatsLock,
            Plan::Simple(simple) => Self::Simple(Box::new(simple.statement.clone())),
            Plan::SqlBind(bind)
                if matches!(
                    bind.op,
                    tidb_planner::common_plans::SqlBindOp::ReloadClusterBindings
                ) =>
            {
                Self::ReloadClusterBindings
            }
            _ => Self::Other,
        }
    }
}

#[cfg(test)]
impl Session {
    pub(crate) fn debug_blacklists(&self) -> (Vec<(String, u32)>, Vec<String>) {
        let (expressions, rules) = self.pushdown_blacklists.snapshot();
        let mut map: Vec<(String, u32)> =
            expressions.iter().map(|(k, v)| (k.clone(), *v)).collect();
        map.sort();
        let mut rules: Vec<String> = rules.iter().cloned().collect();
        rules.sort();
        (map, rules)
    }
}

/// Go `UserPrivileges.RequestDynamicVerification` for the session's bound plugin.
fn dynamic_privilege(
    registry: &tidb_privilege::PrivilegeRegistry,
    user: &str,
    host: &str,
    roles: &[tidb_privilege::Account],
    auth_plugin: Option<&tidb_privilege::AuthPluginVerification>,
    name: &str,
    grantable: bool,
) -> bool {
    tidb_privilege::UserPrivileges {
        user,
        host,
        handle: registry,
        extension_access_check_funcs: &[],
        auth_plugin,
    }
    .request_dynamic_verification(roles, name, grantable)
}

impl Session {
}

/// Go `privilege.ReplicaWriterAdminPriv` (bf712cf67f6): the dynamic
/// privilege that allows a session to write to read-only databases.
pub const REPLICA_WRITER_ADMIN_PRIV: &str = "RESTRICTED_REPLICA_WRITER_ADMIN";

/// The session facts Go's preprocessor reads through `sctx`.
impl tidb_planner::preprocess::PreprocessContext for Session {
    fn current_db(&self) -> &str {
        &self.vars.current_db
    }

    fn strict_sql_mode(&self) -> bool {
        self.vars.sql_mode().has_strict_mode()
    }

    fn oracle_sql_mode(&self) -> bool {
        self.vars.sql_mode().0 & tidb_mysql::ModeOracle.0 != 0
    }

    fn is_local_temporary_table(&self, path: &[tidb_ast::Name]) -> bool {
        self.is_local_temporary_table_path(path)
    }

    fn is_not_global_temporary_table(
        &self,
        path: &[tidb_ast::Name],
    ) -> Result<bool, tidb_planner_core_base::PlanError> {
        let (db, name) = match path {
            [name] => (self.vars.current_db.as_str(), name.as_str()),
            [db, name] => (db.as_str(), name.as_str()),
            _ => return Ok(false),
        };
        if self.is_local_temporary_table(db, name) {
            return Ok(true);
        }
        let shared = self
            .lock_catalog()
            .map_err(|error| tidb_planner_core_base::PlanError::internal(error.to_string()))?;
        let catalog = self.txn_ctx_stale_catalog().unwrap_or(&*shared);
        Ok(catalog.table_in(db, name).is_some_and(|table| {
            !matches!(table, tidb_infoschema::TableEntry::Kv(table)
                if table.temp_table_type() == tidb_model::TempTableType::GLOBAL)
        }))
    }

    fn noop_funcs_mode(&self) -> tidb_variable::set_hooks::NoopFuncsMode {
        self.vars.noop_funcs_mode(false)
    }

    fn shared_lock_promotion(&self) -> bool {
        self.vars.shared_lock_promotion()
    }

    fn auth_user(&self) -> Option<(String, String)> {
        self.current_identity().map(|(user, host)| (user.to_owned(), host.to_owned()))
    }

    fn in_prepare(&self) -> bool {
        self.in_prepare || self.binary_prepared_execution
    }

    fn preprocessed_at_prepare(&self) -> bool {
        self.executing_preprocessed
    }

    fn table_by_name(&self, path: &[tidb_ast::Name], verb: &'static str) -> Result<(), tidb_planner_core_base::PlanError> {
        use tidb_planner_core_base::PlanError;
        let (database, name) = tidb_infoschema::split_table_path_pub(path, &self.vars.current_db)
            .map_err(|_| PlanError::from(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[])))?;
        let (database, name) = (tidb_hack::go_to_lower(database), name.to_owned());
        // The session's infoschema Go resolves through carries its LOCAL
        // temporary tables (`AttachLocalTemporaryTableInfoSchema`).
        if self.is_local_temporary_table(&database, &name) {
            return Ok(());
        }
        let shared = self.lock_catalog().map_err(|error| PlanError::internal(error.to_string()))?;
        let catalog = self.txn_ctx_stale_catalog().unwrap_or(&*shared);
        if catalog.table_in(&database, &name).is_some() {
            return Ok(());
        }
        drop(shared);
        if let Some((_, user, host)) = self.privilege_context() {
            if !self.has_any_scoped_privilege(&database, &name, tidb_privilege::all_priv_mask()) {
                return Err(PlanError::from(tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                    verb.into(),
                    user.to_owned().into(),
                    host.to_owned().into(),
                    name.into(),
                ])));
            }
        }
        Err(PlanError::from(
            tidb_infoschema::err_table_not_exists(&database, &name),
        ))
    }

    fn sequence_by_name(&self, path: &[tidb_ast::Name], verb: &'static str) -> Result<(), tidb_planner_core_base::PlanError> {
        use tidb_planner_core_base::PlanError;
        use tidb_util::misc::SequenceSchema;
        self.table_by_name(path, verb)?;
        let (database, name) = tidb_infoschema::split_table_path_pub(path, &self.vars.current_db)
            .map_err(|_| PlanError::from(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[])))?;
        let shared = self.lock_catalog().map_err(|error| PlanError::internal(error.to_string()))?;
        let catalog = self.txn_ctx_stale_catalog().unwrap_or(&*shared);
        tidb_infoschema::SequenceSnapshot::new(catalog, None)
            .get_sequence_by_name(database, name)
            .map(drop)
            .map_err(PlanError::from)
    }

    fn like_source_info(
        &self,
        path: &[tidb_ast::Name],
    ) -> Result<Option<tidb_model::GoShared<tidb_model::TableInfo>>, tidb_planner_core_base::PlanError> {
        use tidb_planner_core_base::PlanError;
        let (database, name) = tidb_infoschema::split_table_path_pub(path, &self.vars.current_db)
            .map_err(|_| PlanError::from(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[])))?;
        let shared = self.lock_catalog().map_err(|error| PlanError::internal(error.to_string()))?;
        let catalog = self.txn_ctx_stale_catalog().unwrap_or(&*shared);
        match catalog.table_by_name(database, name)? {
            tidb_infoschema::TableEntry::Kv(table) => Ok(Some(table.meta())),
            _ => Ok(None),
        }
    }

    fn read_only_schema(&self, db: &str) -> Option<String> {
        let shared = self.lock_catalog().ok()?;
        let catalog = self.txn_ctx_stale_catalog().unwrap_or(&*shared);
        let database = catalog.schema_by_name(db)?;
        let database = database.read();
        database.read_only.then(|| database.name.original().to_owned())
    }

    fn latest_read_only_schema(&self, db: &str) -> Option<String> {
        let database = match &self.latest_info_schema {
            Some(latest) => latest.latest().schema_by_name(db)?,
            None => self.lock_catalog().ok()?.schema_by_name(db)?,
        };
        let database = database.read();
        database.read_only.then(|| database.name.original().to_owned())
    }

    fn can_write_read_only_schema(&self, db_lower: &str) -> bool {
        Session::can_write_read_only_schema(self, db_lower)
    }

    fn resolved_table(&self, path: &[tidb_ast::Name]) -> Option<(String, tidb_model::GoShared<tidb_model::TableInfo>)> {
        let (database, name) = tidb_infoschema::split_table_path_pub(path, &self.vars.current_db).ok()?;
        let shared = self.lock_catalog().ok()?;
        let catalog = self.txn_ctx_stale_catalog().unwrap_or(&*shared);
        let stored = catalog.schema_by_name(database)?.read().name.original().to_owned();
        if let Some(table) = self.local_temporary_table(&tidb_hack::go_to_lower(database), name) {
            return Some((stored, table.meta()));
        }
        match catalog.table_in(database, name) {
            Some(tidb_infoschema::TableEntry::Kv(table)) => Some((stored, table.meta())),
            _ => None,
        }
    }
}

/// What a statement's privilege checks read of its session
/// ([`Session::statement_privilege_checks`]).
/// Go `UserPrivileges`' inputs beyond the registry and the identity, and
/// the statement privilege checks last built over them
/// ([`Session::statement_privilege_checks`]).
#[derive(Default)]
pub(crate) struct PrivilegeExtras {
    /// Go `UserPrivileges.extensionAccessCheckFuncs`, bound with the
    /// privilege manager ([`Session::attach_privileges`]).
    pub(crate) access_checks: Vec<tidb_extension::AccessCheckFunc>,
    /// Go `authPluginRequestVerification`'s plugin, kept after a successful
    /// plugin login.
    pub(crate) auth_plugin: Option<tidb_privilege::AuthPluginVerification>,
    checks: tidb_hack::go_plain::GoPlain<Option<CachedPrivilegeChecks>>,
    /// The plan privilege check last built ([`Session::plan_privilege_check_any`]).
    plan_check: tidb_hack::go_plain::GoPlain<Option<CachedPlanPrivilegeCheck>>,
    /// The running statement's observation, which the kept plan privilege
    /// check files the tables it checked with.
    pub(crate) statement_phases: Arc<
        tidb_goruntime::sync::Mutex<
            Option<Arc<tidb_goruntime::sync::Mutex<tidb_executor::exec_stmt_observation::StatementPhases>>>,
        >,
    >,
}

impl PrivilegeExtras {
    pub(crate) fn set_access_checks(&mut self, checks: Vec<tidb_extension::AccessCheckFunc>) {
        self.access_checks = checks;
        *self.checks.get_mut() = None;
        *self.plan_check.get_mut() = None;
    }

    pub(crate) fn set_auth_plugin(&mut self, plugin: Option<tidb_privilege::AuthPluginVerification>) {
        self.auth_plugin = plugin;
        *self.checks.get_mut() = None;
        *self.plan_check.get_mut() = None;
    }
}

/// The plan privilege check and the session inputs it captured.
struct CachedPlanPrivilegeCheck {
    identity: Option<Arc<tidb_parser::auth::UserIdentity>>,
    registry: Option<tidb_privilege::PrivilegeRegistry>,
    roles: Vec<tidb_privilege::Account>,
    bypassed: bool,
    local_temporary_tables: Vec<(String, String)>,
    check: Arc<dyn std::any::Any + Send + Sync>,
}

/// The statement privilege checks and the session inputs they captured.
struct CachedPrivilegeChecks {
    identity: Option<Arc<tidb_parser::auth::UserIdentity>>,
    registry: Option<tidb_privilege::PrivilegeRegistry>,
    roles: Vec<tidb_privilege::Account>,
    bypassed: bool,
    schema_read_only_bypass: Vec<String>,
    checks: tidb_executor::stmt_ctx_build::StatementPrivilegeChecks,
}

pub(crate) struct StatementAccount {
    registry: tidb_privilege::PrivilegeRegistry,
    user: String,
    host: String,
    roles: Vec<tidb_privilege::Account>,
    access_checks: Vec<tidb_extension::AccessCheckFunc>,
    auth_plugin: Option<tidb_privilege::AuthPluginVerification>,
}

fn dynamic_privilege_check_over(account: &Arc<StatementAccount>) -> tidb_sessionctx::DynamicPrivilegeCheck {
    let account = Arc::clone(account);
    Arc::new(move |name: &str, grantable: bool| {
        dynamic_privilege(
            &account.registry,
            &account.user,
            &account.host,
            &account.roles,
            account.auth_plugin.as_ref(),
            name,
            grantable,
        )
    })
}

fn session_privilege_check_over(account: &Arc<StatementAccount>) -> tidb_sessionctx::SessionPrivilegeCheck {
    let account = Arc::clone(account);
    Arc::new(
        move |database: &str, table: &str, _column: &str, privilege: tidb_mysql::PrivilegeType| {
            tidb_executor::table_privilege::global_privileges_of(privilege)
                .into_iter()
                .any(|global| {
                    scoped_privilege(
                        &account.registry,
                        &account.user,
                        &account.host,
                        &account.access_checks,
                        account.auth_plugin.as_ref(),
                        &account.roles,
                        database,
                        table,
                        global,
                    )
                })
        },
    )
}

/// Go `RequestVerificationWithUser`: the view definer's grants, read from
/// the registry alone.
fn view_definer_privilege_check_over(account: &Arc<StatementAccount>) -> tidb_sessionctx::ViewDefinerPrivilegeCheck {
    let account = Arc::clone(account);
    Arc::new(
        move |user: &str,
              host: &str,
              database: &str,
              table: &str,
              _column: &str,
              privilege: tidb_mysql::PrivilegeType| {
            let registry = &account.registry;
            registry.log_ensure_active_user(user);
            let definer = registry
                .matching_account(user, host)
                .unwrap_or_else(|| (user.to_owned(), host.to_owned()));
            let roles = registry.default_roles(&definer);
            tidb_executor::table_privilege::global_privileges_of(privilege)
                .into_iter()
                .any(|global| {
                    // Go `RequestVerificationWithUser` asks the handle
                    // alone: no extension's access check.
                    scoped_privilege(registry, &definer.0, &definer.1, &[], None, &roles, database, table, global)
                })
        },
    )
}
