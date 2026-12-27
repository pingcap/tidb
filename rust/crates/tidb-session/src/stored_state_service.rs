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

//! The account and global-variable halves of Milestone 3's seam: like
//! [`crate::ddl_service`], the session owns what Go's executors decide.
//!
//! An account statement validates against the stored accounts and writes its
//! own rows as SQL on a system session, as Go's `simple.go` / `grant.go`
//! executors do; the live privilege cache reloads after the commit. Each
//! GLOBAL assignment of a `SET` runs against a scratch copy of the global
//! sysvar table read inside its own change
//! (`Session::set_node_wide_sys_var`), so an assignment that fails
//! validation never reaches storage or the live copy.

use crate::*;

/// What an account statement's executor reaches outside the session, as Go's
/// `executeCreateUser` and the other account executors do: the accounts it
/// validates against, the system session its `mysql.*` SQL runs on, and the
/// privilege reload after it commits.
pub trait AccountService {
    /// The stored accounts as of now, which the statement validates against
    /// and applies its meaning to before its rows are written.
    fn load_accounts(&self) -> Result<tidb_privilege::PrivilegeRegistry, DriverError>;
    /// Go `GetSysSession` from the domain's pool: the session the statement's
    /// transaction and row writes run on.
    fn system_session(&self) -> Result<Box<dyn crate::user_table::AccountSqlSession>, DriverError>;
    /// Go `Domain.NotifyUpdatePrivilege(users)` after the statement
    /// committed: the live privilege cache reloads those users' rows and
    /// peers are told.
    fn notify_update_privilege(&self, users: &[String]) -> Result<(), DriverError>;
}

/// Persists `SET GLOBAL` (Go's `SetGlobalSysVar` writing
/// `mysql.global_variables` through an internal session).
pub trait SysvarService {
    /// Opens one change: a copy of the node's sysvar cache.
    fn begin(&self) -> Result<Box<dyn PendingSysvarChange>, DriverError>;
}

/// One GLOBAL assignment in flight. Dropping it abandons the change.
pub trait PendingSysvarChange {
    /// The copy of the cache the assignment runs against.
    fn table(&self) -> crate::GlobalSysvars;
    /// Go `replaceGlobalVariablesTableValue` for `name` (stored as
    /// `stored`) and the aliases its hooks moved, then
    /// `NotifyUpdateSysVarCache`.
    fn commit(self: Box<Self>, name: &str, stored: &str) -> Result<(), DriverError>;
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
        let Some(service) = self
            .domain_services
            .as_ref()
            .map(|services| std::sync::Arc::clone(&services.accounts))
        else {
            return run(self);
        };
        let mut system = crate::user_table::AccountSql {
            system: service.system_session()?,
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
            service.notify_update_privilege(&users)?;
        }
        Ok(output)
    }
}
