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

//! `mysql.user` as a REAL table: the internal DML every account statement
//! runs against it, transcreating the SQL Go's `executor/simple.go`
//! (`executeCreateUser` / `executeAlterUser` / `executeSetPwd` /
//! `executeDropUser` / `executeRenameUser`) and `executor/grant.go` /
//! `executor/revoke.go` issue through their system session.
//!
//! # Where the statement's rows go
//!
//! On a node, as in Go, `mysql.user` IS the storage: an account statement
//! validates against the stored accounts, writes these rows on a system
//! session ([`AccountSql`]) inside its own
//! transaction, and after the commit the node's live privilege cache reloads
//! from the tables (Go `NotifyUpdatePrivilege`). A session without one writes
//! the rows into its own catalog through [`Session::run_internal_write`].
//!
//! Consequences kept deliberately Go-shaped:
//!  * a session whose catalog was never bootstrapped (no `mysql.user` table)
//!    skips the rows -- reads there keep answering `UnknownTable`;
//!  * direct DML against `mysql.user` executes (it is a real table) but does
//!    not reach the privilege cache until `FLUSH PRIVILEGES`, Go's own
//!    behavior.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::*;

/// The values of a statement's ctx that its KV requests are charged to.
#[derive(Clone, Default)]
pub struct StatementCtxDetails {
    /// Go `ctx.Value(util.ExecDetailsKey)`.
    pub exec_details: std::sync::Arc<tikv_client::util::ExecDetails>,
    /// Go `ctx.Value(util.RUDetailsCtxKey)`.
    pub ru_details: std::sync::Arc<tikv_client::RuDetails>,
    /// The RU v2 metrics of Go `ctx.Value(StmtExecDetailKey)`, where the
    /// next attempt at a statement counts into the last one's.
    pub ruv2_metrics: Option<std::sync::Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>>,
    /// Go `ctx.Value(writeRetryKey{})`: the work of the attempt at the
    /// statement that failed before this one.
    pub(crate) write_retry_usage: Option<tidb_sessionctx::WriteRetryUsage>,
}

/// The system session of the account statement that is running.
pub(crate) struct AccountSql {
    pub(crate) system: Box<Session>,
    /// The statement's ctx while the executor passes it on; Go's others run
    /// their SQL under `context.Background()`.
    pub(crate) ctx: Option<StatementCtxDetails>,
}

impl AccountSql {
    pub(crate) fn execute(&mut self, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        self.execute_under(sql, self.ctx.clone())
    }

    /// Runs one statement and answers its rows (none for a write). `ctx`
    /// holds the details of the ctx Go's executor passes; `None` for its
    /// `context.Background()`.
    fn execute_under(&mut self, sql: &str, ctx: Option<StatementCtxDetails>) -> Result<Vec<Vec<Datum>>, DriverError> {
        if let Some(ctx) = ctx {
            self.system.enter_statement_ctx(ctx);
        }
        Ok(self.system.node_conn().execute_internal(sql)?)
    }
}

pub(crate) use tidb_executor::simple::account_tables::sql_str;

impl Session {
    /// Whether the shared catalog holds `mysql.user`, which a bootstrapped
    /// store's does.
    pub(crate) fn user_table_present(&mut self) -> bool {
        if self.account_sql.is_some() {
            return true;
        }
        self.with_catalog_mut(|catalog| Ok(catalog.contains_in("mysql", "user")))
            .unwrap_or(false)
    }


    /// One statement of the internal SQL Go's handlers run against the
    /// `mysql` tables (`util.Exec`), through the session's own DML context:
    /// it carries the statement clock (`current_timestamp()` and column
    /// defaults evaluate NOW), the session time zone, and the JSON
    /// machinery's sql-mode inputs, and its system variables bind as a user
    /// statement's do (Go's internal session plans the same way, so
    /// `@@TIME_ZONE` in an assignment reads the session value). Answers an
    /// INSERT's first allocated id (`LAST_INSERT_ID()`).
    ///
    /// The memory budget is not the user statement's: Go runs this SQL on a
    /// pooled system session (`ExecRestrictedSQL`), whose
    /// `tidb_mem_quota_query` is the default, so a connection that lowered
    /// its own quota still persists a `SET GLOBAL` or account change.
    pub(crate) fn run_internal_write(&mut self, sql: &str) -> Result<Option<u64>, DriverError> {
        let (oom_action, _tmp_storage_on_oom) = self.vars.statement_memory_policy();
        let ctx = self
            .statement_context(true)
            .with_mem_quota(tidb_vardef::defaults::DEF_TIDB_MEM_QUOTA_QUERY, oom_action);
        let mut stmt = self.parse_internal(sql)?;
        self.bind_variables(&mut stmt)?;
        let tidb_ast::Stmt::Dml(dml) = &stmt else {
            return Err(DriverError::unsupported(
                "internal mysql write must be INSERT/REPLACE/UPDATE/DELETE",
            ));
        };
        self.with_staged_catalog(|catalog| match &**dml {
            tidb_ast::DmlStmt::Insert(insert) => {
                tidb_executor::driver::run_insert_stmt(insert, catalog, "mysql", &ctx)
                    .map(|(_, id)| id)
            }
            tidb_ast::DmlStmt::Update(update) => {
                tidb_executor::run_update_stmt(update, catalog, "mysql", &ctx).map(|_| None)
            }
            tidb_ast::DmlStmt::Delete(delete) => {
                tidb_executor::run_delete_stmt(delete, catalog, "mysql", &ctx).map(|_| None)
            }
            _ => Err(DriverError::unsupported(
                "internal mysql write must be INSERT/REPLACE/UPDATE/DELETE",
            )),
        })
    }

    /// Rows of one internal read of the `mysql` schema: inside an account
    /// statement, on its system session (seeing the statement's own writes,
    /// as Go's privilege executors read through it); otherwise Go's
    /// restricted SQL on an internal session.
    pub(crate) fn user_table_rows(&mut self, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        if let Some(system) = self.account_sql.as_mut() {
            return system.execute(sql);
        }
        // Go's privilege SQL: `kv.InternalTxnPrivilege`.
        self.exec_restricted_sql(tidb_kv::INTERNAL_TXN_PRIVILEGE, sql)
    }
}

/// The primitives Go's account executors reach through `sessionctx` and the
/// system session's SQL executor.
impl tidb_executor::simple::account_tables::AccountSession for Session {
    fn user_table_present(&mut self) -> bool {
        Session::user_table_present(self)
    }

    /// Runs one internal `INSERT`/`UPDATE`/`DELETE` against the `mysql`
    /// schema, the way Go's account executors run theirs through the system
    /// session's `sqlExecutor`. A failure fails the statement, as Go's does;
    /// callers only reach this once [`Self::user_table_present`] said the
    /// table exists, so an error here is a real defect rather than a missing
    /// bootstrap.
    fn run_user_table_write(&mut self, sql: &str) -> Result<(), DriverError> {
        if let Some(system) = self.account_sql.as_mut() {
            return system.execute(sql).map(|_| ());
        }
        self.run_internal_write(sql).map(|_| ())
    }

    /// Go `NotifyUpdatePrivilege(users)` from an account executor: once the
    /// statement's system session commits ([`Session::with_account_service`]),
    /// or at once for an executor that writes no system session.
    fn notify_update_privilege(&mut self, users: Vec<String>) -> Result<(), DriverError> {
        if self.account_sql.is_some() {
            self.pending_privilege_users.get_or_insert_with(Vec::new).extend(users);
            return Ok(());
        }
        match self.domain_handle() {
            Some(domain) => Ok(domain.notify_update_privilege(users)?),
            None => Ok(()),
        }
    }

    fn user_table_rows(&mut self, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        Session::user_table_rows(self, sql)
    }

    fn run_user_table_write_on_statement_ctx(&mut self, sql: &str) -> Result<(), DriverError> {
        let ctx = self.statement_ctx_details();
        match self.account_sql.as_mut() {
            Some(account) => account.execute_under(sql, ctx).map(|_| ()),
            None => self.run_user_table_write(sql),
        }
    }

    fn current_identity(&self) -> Option<(&str, &str)> {
        Session::current_identity(self)
    }

    fn privilege_registry(&self) -> Option<&tidb_privilege::PrivilegeRegistry> {
        self.privileges.as_ref()
    }

    fn username_policy(&self) -> tidb_keyspace::UsernamePolicy {
        self.keyspace_context().username_policy()
    }


    fn in_account_statement(&self) -> bool {
        self.account_sql.is_some()
    }

    fn has_scoped_privilege(
        &self,
        database: &str,
        table: &str,
        global_priv: tidb_mysql::PrivilegeType,
    ) -> bool {
        Session::has_scoped_privilege(self, database, table, global_priv)
    }

    fn has_dynamic_privilege(&self, name: &str, with_grant: bool) -> bool {
        Session::has_dynamic_privilege(self, name, with_grant)
    }

    fn target_has_dynamic_privilege(&self, user: &str, host: &str, name: &str) -> bool {
        Session::target_has_dynamic_privilege(self, user, host, name)
    }

    fn exec_restricted_sql(&mut self, source: &str, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        Session::exec_restricted_sql(self, source, sql)
    }

    fn lock_catalog(&self) -> Result<tidb_goruntime::sync::MutexGuard<'_, tidb_infoschema::SessionExtendedInfoSchema>, DriverError> {
        Session::lock_catalog(self)
    }

    fn user_resource_group_attribute(&self, name: &str, is_role: bool) -> Result<String, DriverError> {
        Session::user_resource_group_attribute(self, name, is_role)
    }
}

impl Session {
    /// Whether the account statement's executor passes its own ctx to the
    /// system session (`executeAlterUser`, `executeSetPwd`,
    /// `setDefaultRoleForCurrentUser`); the others start from
    /// `context.Background()`.
    fn runs_account_sql_on_statement_ctx(&self, stmt: &tidb_ast::Stmt) -> bool {
        match stmt {
            tidb_ast::Stmt::Admin(admin) => matches!(admin.as_ref(), tidb_ast::AdminStmt::AlterUser(_)),
            tidb_ast::Stmt::Session(session) => match session.as_ref() {
                tidb_ast::SessionStmt::SetPassword(_) => true,
                tidb_ast::SessionStmt::SetDefaultRole(set) => match (set.users.as_slice(), self.vars.user.as_deref()) {
                    ([target], Some(user)) => target.user == user.username && target.host == user.auth_hostname,
                    _ => false,
                },
                _ => false,
            },
            _ => false,
        }
    }

    /// How the account statement's executor opens its transaction. One that
    /// changes a row by what it read of it either locks the row at the read
    /// (`executeAlterUser`, `executeSetPwd` and `executeRenameUser`, the
    /// first two reading committed data) or fails at COMMIT when another
    /// statement changed the row meanwhile (the optimistic `begin`).
    fn account_transaction_opening(stmt: &tidb_ast::Stmt) -> &'static [&'static str] {
        const LOCK_LATEST: &[&str] = &["set tx_isolation = 'READ-COMMITTED'", "BEGIN PESSIMISTIC"];
        match stmt {
            tidb_ast::Stmt::Admin(admin) => match admin.as_ref() {
                tidb_ast::AdminStmt::AlterUser(_) => LOCK_LATEST,
                tidb_ast::AdminStmt::RenameUser { .. } => &["BEGIN PESSIMISTIC"],
                _ => &["begin"],
            },
            tidb_ast::Stmt::Session(session) if matches!(session.as_ref(), tidb_ast::SessionStmt::SetPassword(_)) => {
                LOCK_LATEST
            }
            _ => &["begin"],
        }
    }

    /// Go's account executors (`SimpleExec`'s user, role and password arms,
    /// `GrantExec`, `RevokeExec`) over the domain's privilege tables: the
    /// executor takes a system session, runs its SQL in one
    /// transaction against the stored accounts, commits, then
    /// `NotifyUpdatePrivilege`. The executor's checks and reads go to the live privilege cache,
    /// as Go's `privilege.GetPrivilegeManager` does. Without domain services (an
    /// in-process session) the executor runs on the session's own registry.
    pub(crate) fn with_account_service<T>(
        &mut self,
        stmt: &tidb_ast::Stmt,
        run: impl FnOnce(&mut Session) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        if self.domain_services.is_none() {
            return run(self);
        }
        use crate::domain::cluster_session_node::DomainSessions as _;
        let domain = self.system_session_domain()?;
        let mut system = domain.open_system_session()?;
        // Go's privilege SQL runs under `kv.InternalTxnPrivilege`.
        system.set_internal_request_source(tidb_kv::INTERNAL_TXN_PRIVILEGE);
        let mut system = AccountSql {
            system: Box::new(system),
            ctx: self.statement_ctx_details().filter(|_| self.runs_account_sql_on_statement_ctx(stmt)),
        };
        for sql in Self::account_transaction_opening(stmt) {
            system.execute(sql)?;
        }
        self.account_sql = Some(system);
        self.pending_privilege_users = None;
        let applied = run(self);
        let notified = self.pending_privilege_users.take();
        let mut system = self
            .account_sql
            .take()
            .expect("the system session stays installed for the statement");
        let output = match applied {
            Ok(output) => output,
            Err(error) => {
                // Any error rolls the internal transaction back. When that
                // fails too, GRANT and REVOKE log it, the others answer it.
                let Err(rollback) = system.execute("ROLLBACK") else {
                    return Err(error);
                };
                if !matches!(
                    stmt,
                    tidb_ast::Stmt::Admin(admin)
                        if matches!(admin.as_ref(), tidb_ast::AdminStmt::Grant(_) | tidb_ast::AdminStmt::Revoke(_))
                ) {
                    return Err(rollback.into());
                }
                tidb_logutil::bg_logger().error(
                    "rollback error occur at grant privilege",
                    &[tidb_logutil::zap_error(DriverError::from(rollback).error_string())],
                );
                return Err(error);
            }
        };
        system.execute("COMMIT")?;
        if let Some(users) = notified {
            domain.notify_update_privilege(users)?;
        }
        Ok(output)
    }
}
