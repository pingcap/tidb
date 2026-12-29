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

//! Go `SimpleExec` (`executor/simple.go`): `Next`'s dispatch over the
//! statements the planner builds as `Simple` plans.

use crate::{DriverError, StmtOutput};

/// Go `SimpleExec`.
pub trait SimpleExec: crate::admin::AdminExec {
    /// Go `sessionctx.Context.DecodeStates`.
    fn execute_set_session_states(&mut self, text: &str) -> Result<(), DriverError>;
    /// Go `executeAlterInstance`: `util.LoadTLSCertificates` and the
    /// server's TLS config swap.
    fn reload_tls(&mut self, no_rollback_on_error: bool) -> Result<(), DriverError>;

    /// Go `executeAlterInstance`.
    fn execute_alter_instance(&mut self, alter: &tidb_ast::AlterInstanceStmt) -> Result<(), DriverError> {
        tidb_logutil::bg_logger().info(
            "execute reload tls",
            &[tidb_log::Field::new("NoRollbackOnError", tidb_log::Value::Bool(alter.no_rollback_on_error))],
        );
        self.reload_tls(alter.no_rollback_on_error)
    }

    /// Go `executeFlush`.
    fn execute_flush(&mut self, flush: &tidb_ast::FlushStmt) -> Result<(), DriverError> {
        match &flush.target {
            tidb_ast::FlushStmtType::Tables { tables, read_lock } => {
                // Go `Preprocess` resolves the statement's table names.
                for path in tables {
                    let (database, name) = self.split_table_path(path)?;
                    self.with_catalog_mut(|catalog| {
                        catalog.table_by_name(&tidb_hack::go_to_lower(&database), &name)?;
                        Ok(())
                    })?;
                }
                if *read_lock {
                    // Go returns this as a plain error, double space and all.
                    return Err(DriverError::unsupported(
                        "FLUSH TABLES WITH READ LOCK is not supported.  Please use @@tidb_snapshot",
                    ));
                }
            }
            tidb_ast::FlushStmtType::Privileges => self.flush_privileges()?,
            // Go `plugin.NotifyFlush` fails for a name no loaded plugin
            // answers to, and no plugin framework runs here.
            tidb_ast::FlushStmtType::TiDbPlugins(plugins) => {
                if let Some(name) = plugins.first() {
                    return Err(DriverError::unsupported(format!("plugin '{name}' not found")));
                }
            }
            tidb_ast::FlushStmtType::Status => self.session_vars_mut().keys_examined = 0,
            tidb_ast::FlushStmtType::ClientErrorsSummary => {
                let scope = if tidb_keyspace::is_multi_keyspace_mode() { self.slow_query_keyspace() } else { String::new() };
                tidb_errno::infoschema::flush_stats_in(&scope);
            }
            // Go `executeFlushStatsDelta` dumps the domain's buffered deltas:
            // the session's node routes the statement to its statistics
            // service.
            tidb_ast::FlushStmtType::StatsDelta { .. } => {
                return Err(DriverError::unsupported("statistics statements run on the session's node"));
            }
            tidb_ast::FlushStmtType::Hosts | tidb_ast::FlushStmtType::Logs(_) => {}
        }
        Ok(())
    }

    /// Go `executeAdmin`.
    fn execute_admin(&mut self, admin: &tidb_ast::AdminStmt) -> Result<Option<StmtOutput>, DriverError> {
        match admin {
            tidb_ast::AdminStmt::Reload(tidb_ast::AdminReloadKind::Statistics) => {
                return Err(DriverError::Mysql(crate::MysqlError::unknown(
                    "Extended statistics feature has been removed",
                )));
            }
            tidb_ast::AdminStmt::FlushPlanCache(scope) => self.execute_admin_flush_plan_cache(*scope)?,
            tidb_ast::AdminStmt::SetBdrRole(role) => self.execute_admin_set_bdr_role(*role)?,
            tidb_ast::AdminStmt::UnsetBdrRole => self.execute_admin_unset_bdr_role()?,
            _ => return Ok(None),
        }
        Ok(Some(StmtOutput::Done(true)))
    }

    /// Go `SimpleExec.Next`: one arm per statement type.
    fn simple_next(&mut self, stmt: &tidb_ast::Stmt) -> Result<Option<StmtOutput>, DriverError> {
        match stmt {
            tidb_ast::Stmt::Session(session_stmt) => match &**session_stmt {
                tidb_ast::SessionStmt::Use(name) => {
                    let domain = self.domain_info_schema();
                    let catalog = domain.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    super::execute_use(self, &catalog, name)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::SessionStmt::SetRole(set_role) => {
                    super::execute_set_role(self, set_role)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::SessionStmt::SetDefaultRole(set_default) => {
                    self.execute_set_default_role(set_default)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                // `SET PASSWORD` writes `mysql.user`, not a variable.
                tidb_ast::SessionStmt::SetPassword(set_password) => {
                    self.execute_set_pwd(set_password)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::SessionStmt::SetSessionStates(set) => {
                    self.session_vars_mut().in_set_session_states_stmt = true;
                    self.execute_set_session_states(&set.session_states)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::SessionStmt::SetResourceGroup(resource_group) => {
                    let domain = self.domain_info_schema();
                    let catalog = domain.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    super::execute_set_resource_group_name(self, &catalog, resource_group)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                _ => Ok(None),
            },
            tidb_ast::Stmt::Admin(admin) => match &**admin {
                tidb_ast::AdminStmt::CreateUser {
                    if_not_exists,
                    users,
                    tls_options,
                    resource_options,
                    password_options,
                    comment_or_attribute,
                    resource_group,
                } => {
                    self.create_user_stmt(
                        *if_not_exists,
                        users,
                        tls_options,
                        resource_options,
                        password_options,
                        comment_or_attribute,
                        resource_group,
                    )?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::DropUser {
                    is_role,
                    if_exists,
                    users,
                } => {
                    self.execute_drop_user(*is_role, *if_exists, users)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::AlterInstance(alter) => {
                    self.execute_alter_instance(alter)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::AlterUser(alter) => {
                    self.execute_alter_user(alter)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::RenameUser { pairs } => {
                    self.execute_rename_user(pairs)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::CreateRole {
                    if_not_exists,
                    roles,
                } => {
                    self.create_role_stmt(*if_not_exists, roles)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                // Go `SimpleExec.Next` has no arm for `DropProcedureStmt`
                // (and `autoNewTxn` does not list it): `buildSimple` already
                // refused it, or noted `IF EXISTS`; the executor does nothing
                // and the open transaction stays.
                tidb_ast::AdminStmt::DropProcedure(_) => Ok(Some(StmtOutput::Affected(0))),
                tidb_ast::AdminStmt::GrantRole(grant) => {
                    self.execute_grant_role(grant)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::RevokeRole(revoke) => {
                    self.execute_revoke_role(revoke)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::Flush(flush) => {
                    self.execute_flush(flush)?;
                    Ok(Some(StmtOutput::Done(true)))
                }
                tidb_ast::AdminStmt::Kill(kill) => self.execute_kill_stmt(kill),
                // We just ignore it.
                tidb_ast::AdminStmt::Binlog(_) => Ok(Some(StmtOutput::Affected(0))),
                tidb_ast::AdminStmt::ServerControl(_) => {
                    crate::admin::execute_shutdown(self.session_vars().connection_id.unwrap_or(0));
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::AlterRange(range) => {
                    self.execute_alter_range(range)?;
                    Ok(Some(StmtOutput::Affected(0)))
                }
                tidb_ast::AdminStmt::DropQueryWatch(drop) => {
                    self.execute_drop_query_watch(drop)?;
                    Ok(Some(StmtOutput::Done(true)))
                }
                _ => self.execute_admin(admin),
            },
            _ => Ok(None),
        }
    }
}
