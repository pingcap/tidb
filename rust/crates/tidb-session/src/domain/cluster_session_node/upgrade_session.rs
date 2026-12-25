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

//! Go `runInBootstrapSession`'s session: one internal session of the domain,
//! as `pkg/session/upgrade_def.go` reaches it through `sessionapi.Session`.

use tidb_datatype::DatumRow as _;
use std::sync::Arc;

use tidb_datatype::Datum;
use tidb_domain_core::sys_session::{stats_session_error, DomainSysSession};
use tidb_store_driver_error::sql_query_error::SqlQueryError;

use super::sessions::{cluster_stats_session, DomainSessions};
use super::Domain;
use crate::bootstrap::{UpgradeSession, UpgradeStore};

/// Go `createSession(store)` in `runInBootstrapSession`.
struct BootstrapSession<'a> {
    context: Arc<dyn DomainSysSession>,
    store: &'a dyn UpgradeStore,
    state_syncer: &'a dyn tidb_ddl_serverstate::Syncer,
}

impl UpgradeSession for BootstrapSession<'_> {
    fn execute_internal(&mut self, sql: &str) -> Result<Vec<Vec<Datum>>, SqlQueryError> {
        let mut result = None;
        cluster_stats_session(&*self.context)
            .with_session(|session| {
                // Go `runInBootstrapSession` / `upgradeStarterBootstrapWithFile`:
                // the bootstrap session carries `sessionctx.Initing`.
                tidb_context::ValueStoreContext::set_value(&mut *session.session, tidb_sessionctx::INITING, Box::new(true));
                result = Some(session.execute_internal(sql));
                tidb_context::ValueStoreContext::clear_value(&mut *session.session, tidb_sessionctx::INITING);
                Ok(())
            })
            .map_err(|error| SqlQueryError::unknown(error.to_string()))?;
        result.expect("the session ran the statement")
    }

    fn set_global_sys_var(&mut self, name: &str, value: &str) -> Result<(), String> {
        cluster_stats_session(&*self.context)
            .with_session(|session| {
                tidb_executor::sessionctx::SessionContext::set_global_sys_var(
                    &mut *session.session,
                    name,
                    value.to_owned(),
                )
                .map_err(|error| stats_session_error(format!("{error:?}")))
            })
            .map_err(|error| error.to_string())
    }

    fn get_store(&self) -> &dyn UpgradeStore {
        self.store
    }

    fn state_syncer(&self) -> &dyn tidb_ddl_serverstate::Syncer {
        self.state_syncer
    }

    fn parse(&mut self, sql: &str) -> Result<Vec<tidb_ast::Stmt>, SqlQueryError> {
        let mut result = None;
        cluster_stats_session(&*self.context)
            .with_session(|session| {
                result = Some(session.session.parse_statements(sql).map_err(crate::store_session::sql_query_error));
                Ok(())
            })
            .map_err(|error| SqlQueryError::unknown(error.to_string()))?;
        result.expect("the session parsed the statement")
    }

    fn affected_rows(&mut self) -> Result<u64, SqlQueryError> {
        cluster_stats_session(&*self.context)
            .with_session(|session| Ok(session.node.ok_packet.affected_rows))
            .map_err(|error| SqlQueryError::unknown(error.to_string()))
    }

    fn set_in_restricted_sql(&mut self, restricted: bool) -> Result<bool, SqlQueryError> {
        cluster_stats_session(&*self.context)
            .with_session(|session| Ok(std::mem::replace(&mut session.session.vars.restricted_sql, restricted)))
            .map_err(|error| SqlQueryError::unknown(error.to_string()))
    }
}

/// Go `runInBootstrapSession`'s `upgradeWithMDLMigration(s, migration)` over
/// a new internal session of the domain.
pub fn run_upgrade(
    domain: &Arc<Domain>,
    store: &dyn UpgradeStore,
    state_syncer: &dyn tidb_ddl_serverstate::Syncer,
    migration: crate::upgrade_run::LegacyMdlMigration,
) -> Result<(), String> {
    crate::upgrade_run::upgrade_with_mdl_migration(&mut bootstrap_session(domain, store, state_syncer)?, migration)
}

/// Go `upgradeStarterBootstrapWithFile`'s `createSession(store)` on the
/// started domain: `f` runs on a new internal session of the domain.
///
/// # Errors
///
/// `f`'s, or the session could not be opened.
pub fn with_starter_session(
    domain: &Arc<Domain>,
    store: &dyn UpgradeStore,
    state_syncer: &dyn tidb_ddl_serverstate::Syncer,
    f: &mut dyn FnMut(&mut dyn UpgradeSession) -> Result<(), String>,
) -> Result<(), String> {
    f(&mut bootstrap_session(domain, store, state_syncer)?)
}

/// Go `bootstrap(s)`'s `checkBootstrapped(s)` over a new internal session of
/// the domain.
///
/// # Errors
///
/// [`crate::bootstrap::check_bootstrapped`]'s, or the session could not be
/// opened.
pub fn check_bootstrapped(
    domain: &Arc<Domain>,
    store: &dyn UpgradeStore,
    state_syncer: &dyn tidb_ddl_serverstate::Syncer,
) -> Result<bool, String> {
    crate::bootstrap::check_bootstrapped(&mut bootstrap_session(domain, store, state_syncer)?)
}

/// Go `initGlobalVarFromSystemDB`'s reads, on a new internal session of
/// `domain`: `mysql.tidb`'s `system_tz` and, through `loadCollationParameter`,
/// whether the store's new collations are enabled.
///
/// # Errors
///
/// A statement's error, or Go's `errResultIsEmpty` for a missing row.
pub fn load_global_vars_from_system_db(domain: &Arc<Domain>) -> Result<(String, bool), String> {
    let context = super::open_pool_session(domain, 0)?;
    // Go `getTableValue`: `kv.InternalTxnSysVar` unless the caller set one.
    cluster_stats_session(&*context).state.adopt_request_source_type(tidb_kv::INTERNAL_TXN_SYS_VAR);
    let get_table_value = |var_name: &str| -> Result<String, String> {
        let sql = tidb_sqlexec::sql_with_params(
            "SELECT VARIABLE_VALUE FROM %n.%n WHERE VARIABLE_NAME=%?",
            &[
                tidb_sqlescape::SqlArg::String(b"mysql"),
                tidb_sqlescape::SqlArg::String(b"tidb"),
                tidb_sqlescape::SqlArg::String(var_name.as_bytes()),
            ],
        )
        .map_err(|error| error.to_string())?
        .into_owned();
        let mut result = None;
        cluster_stats_session(&*context)
            .with_session(|session| {
                result = Some(session.execute_internal(&sql));
                Ok(())
            })
            .map_err(|error| error.to_string())?;
        let rows = result.expect("the session ran the statement").map_err(|error| error.error_string())?;
        let Some(row) = rows.first() else {
            return Err(crate::session_errors::ERR_RESULT_IS_EMPTY.to_string());
        };
        Ok(row.get_string(0))
    };
    // get system tz from mysql.tidb
    let tz = get_table_value(crate::mysql_bootstrap::SYSTEM_TZ_VAR)?;
    // Go `loadCollationParameter`.
    let para = get_table_value(crate::mysql_bootstrap::NEW_COLLATION_ENABLED_VAR)?;
    let new_collation_enabled = match para.as_str() {
        crate::mysql_bootstrap::VAR_TRUE => true,
        crate::mysql_bootstrap::VAR_FALSE => false,
        _ => {
            tidb_logutil::bg_logger().warn(
                "Unexpected value of 'new_collation_enabled' in 'mysql.tidb', use 'False' instead",
                &[tidb_log::Field::new("value", tidb_log::Value::Str(para.clone()))],
            );
            false
        }
    };
    Ok((tz, new_collation_enabled))
}

/// Go `bootstrap(s)`'s DML on a new internal session of the bootstrap
/// domain, after `doDDLWorks`' jobs: `insertBuiltinBindInfoRow` (which Go
/// runs between the table and view jobs; it touches neither) and
/// `doDMLWorks`.
///
/// # Errors
///
/// A statement's error, or the session could not be opened.
pub fn do_dml_works(
    domain: &Arc<Domain>,
    store: &dyn UpgradeStore,
    state_syncer: &dyn tidb_ddl_serverstate::Syncer,
) -> Result<(), String> {
    let mut session = bootstrap_session(domain, store, state_syncer)?;
    crate::upgrade_def::insert_builtin_bind_info_row(&mut session)?;
    crate::bootstrap::do_dml_works(&mut session)
}

/// Go `BootstrapSession`'s `if runBootstrapSQLFile { doBootstrapSQLFile(..) }`:
/// a file that cannot be read or parsed ends the process.
pub fn bootstrap_sql_file(domain: &Arc<Domain>) {
    if !crate::bootstrap_publish::run_bootstrap_sql_file() {
        return;
    }
    if let Err((message, error)) = do_bootstrap_sql_file(domain) {
        tidb_logutil::bg_logger().fatal(message, &[tidb_log::Field::new("error", tidb_log::Value::Str(error))]);
    }
}

/// Go `doBootstrapSQLFile`: runs the statements of `initialize-sql-file`, the
/// last stage of the bootstrap. A statement that fails is logged and the
/// next one runs.
///
/// # Errors
///
/// The fatal message and its cause: the file cannot be read or parsed.
pub fn do_bootstrap_sql_file(domain: &Arc<Domain>) -> Result<(), (&'static str, String)> {
    const UNABLE_TO_READ: &str = "unable to read InitializeSQLFile";
    const UNABLE_TO_PARSE: &str = "unable to parse InitializeSQLFile";
    let sql_file = tidb_config::config_tree::config::get_global_config().initialize_sql_file.clone();
    if sql_file.is_empty() {
        return Ok(());
    }
    tidb_logutil::bg_logger().info(
        "executing -initialize-sql-file",
        &[tidb_log::Field::new("file", tidb_log::Value::Str(sql_file.clone()))],
    );
    let text = std::fs::read_to_string(&sql_file).map_err(|error| (UNABLE_TO_READ, error.to_string()))?;
    // Go `createSession(store)`: unlike a pooled session it loads the global
    // variables, so the statements run under the global `sql_mode`.
    let session = domain
        .open_session(super::SessionContext {
            connection_id: 0,
            peer_addr: crate::domain::peer_address::PeerAddress::Tcp(([127, 0, 0, 1], 0).into()),
            identity: crate::domain::configured_user_store::AuthenticatedIdentity::internal(),
            client_capability: 0,
            tls_state: None,
            compression_algorithm: tidb_mysql::consts::CompressionNone,
            compression_level: 0,
            cancellation: crate::domain::session_api::ConnectionCancellation::default(),
            close: crate::domain::session_api::ConnectionClose::default(),
        })
        .map_err(|error| ("open session", error.message))?;
    let session = super::ClusterStatsSessionContext::new(session, domain.global_vars.clone());
    session.state.adopt_request_source_type(tidb_kv::INTERNAL_TXN_BOOTSTRAP);
    session
        .with_session(|session| {
            let stmts = session
                .session
                .parse_statements(&text)
                .map_err(|error| stats_session_error(crate::store_session::sql_query_error(error).error_string()))?;
            for stmt in &stmts {
                if let Err(error) = session.execute_internal(&String::from_utf8_lossy(stmt.original_text())) {
                    tidb_logutil::bg_logger().warn(
                        "InitializeSQLFile error",
                        &[tidb_log::Field::new("error", tidb_log::Value::Str(error.error_string()))],
                    );
                }
            }
            Ok(())
        })
        .map_err(|error| (UNABLE_TO_PARSE, error.to_string()))
}

/// Go `runInBootstrapSession`'s `createSession(store)` and the settings it
/// gives the session.
fn bootstrap_session<'a>(
    domain: &Arc<Domain>,
    store: &'a dyn UpgradeStore,
    state_syncer: &'a dyn tidb_ddl_serverstate::Syncer,
) -> Result<BootstrapSession<'a>, String> {
    let context = super::open_pool_session(domain, 0)?;
    // Go's bootstrap and upgrade run under `kv.InternalTxnBootstrap`.
    cluster_stats_session(&*context).state.adopt_request_source_type(tidb_kv::INTERNAL_TXN_BOOTSTRAP);
    // For the bootstrap SQLs, the following variables should be compatible with old TiDB versions.
    cluster_stats_session(&*context).set_var(
        tidb_vardef::tidb_vars::TIDB_ENABLE_CLUSTERED_INDEX,
        "INT_ONLY",
    );
    Ok(BootstrapSession {
        context,
        store,
        state_syncer,
    })
}

/// A single-quoted SQL string literal of `value`.
fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// A test fixture's accounts (`accounts`) made the store's own through Go's
/// account statements on an internal session, as Go's tests run `CREATE
/// USER` / `ALTER USER`: they become the whole account set, so an account
/// they do not list is dropped (`DROP USER`), a listed one that exists takes
/// their credential when it holds another (`ALTER USER ... IDENTIFIED WITH
/// ... AS`), and a new one is created, with Go's bootstrap `root@%` grant
/// when it is a superuser. Each statement's commit reloads the privilege
/// cache from the tables. A node's accounts are only ever its store's
/// `mysql.user` (Go's one account source).
pub fn provision_accounts(
    domain: &Arc<Domain>,
    accounts: &tidb_privilege::loaded::ClusterPrivileges,
) -> Result<(), String> {
    // A statement runs on a SQL worker's stack, never the caller's.
    tidb_goruntime::thread::scope(|scope| {
        scope
            .spawn_with(std::thread::Builder::new().name("tidb-account-fixture".into()).stack_size(tidb_worker_stack::SQL_WORKER_STACK_BYTES), || {
                provision_accounts_on_worker(domain, accounts)
            })
            .map_err(|error| error.to_string())?
            .join()
            .map_err(|_| "the account seeding thread panicked".to_owned())?
    })
}

fn provision_accounts_on_worker(
    domain: &Arc<Domain>,
    accounts: &tidb_privilege::loaded::ClusterPrivileges,
) -> Result<(), String> {
    let desired = &accounts.users;
    let context = super::open_pool_session(domain, 0)?;
    let run = |sql: &str| -> Result<Vec<Vec<Datum>>, String> {
        let mut result = None;
        cluster_stats_session(&*context)
            .with_session(|session| {
                result = Some(session.execute_internal(sql));
                Ok(())
            })
            .map_err(|error| error.to_string())?;
        result
            .expect("the session ran the statement")
            .map_err(|error| error.message)
    };
    let text = |datum: &Datum| match datum {
        Datum::String(value) => String::from_utf8_lossy(value.bytes()).into_owned(),
        Datum::Bytes(value) => String::from_utf8_lossy(value).into_owned(),
        other => format!("{other:?}"),
    };
    let existing: Vec<(String, String, String, String)> =
        run("SELECT user, host, authentication_string, plugin FROM mysql.user")?
            .iter()
            .map(|row| (text(&row[0]), text(&row[1]), text(&row[2]), text(&row[3])))
            .collect();
    let account = |user: &str, host: &str| format!("{}@{}", quoted(user), quoted(host));
    for (user, host, _, _) in &existing {
        if !desired.iter().any(|wanted| &wanted.user == user && &wanted.host == host) {
            run(&format!("DROP USER {}", account(user, host)))?;
        }
    }
    for wanted in desired {
        let identified = format!(
            "IDENTIFIED WITH {} AS {}",
            quoted(&wanted.plugin),
            quoted(&wanted.authentication_string)
        );
        let target = account(&wanted.user, &wanted.host);
        let stored = existing.iter().find(|(user, host, _, _)| user == &wanted.user && host == &wanted.host);
        if let Some((_, _, auth_string, plugin)) = stored {
            // An account that already holds the file's credential is left as
            // it is, so a node whose file agrees with the bootstrap changes
            // nothing.
            if auth_string != &wanted.authentication_string || plugin != &wanted.plugin {
                run(&format!("ALTER USER {target} {identified}"))?;
            }
        } else {
            run(&format!("CREATE USER {target} {identified}"))?;
            if !wanted.privileges.is_empty() {
                run(&format!("GRANT ALL PRIVILEGES ON *.* TO {target} WITH GRANT OPTION"))?;
            }
        }
    }
    Ok(())
}

/// Go `LoadPrivilegeLoop`'s first act on its own session (`ses[3]` of
/// `bootstrapSessionImpl`, not one of the system pool's):
/// `ExecuteInternal(ctx, "set @@autocommit = 1")`. Being that session's
/// first statement, it also loads the session's copy of the global tier,
/// which builds the sysvar cache before `LoadSysVarCacheLoop` starts.
pub fn init_privilege_loop_session(domain: &Arc<Domain>) -> Result<(), String> {
    tidb_goruntime::thread::scope(|scope| {
        scope
            .spawn_with(std::thread::Builder::new().name("tidb-privilege-loop".into()).stack_size(tidb_worker_stack::SQL_WORKER_STACK_BYTES), || {
                let context = super::open_pool_session(domain, 0)?;
                let mut result = None;
                cluster_stats_session(&*context)
                    .with_session(|session| {
                        result = Some(session.execute_internal("set @@autocommit = 1"));
                        Ok(())
                    })
                    .map_err(|error| error.to_string())?;
                result
                    .expect("the session ran the statement")
                    .map(drop)
                    .map_err(|error| error.message)
            })
            .map_err(|error| error.to_string())?
            .join()
            .map_err(|_| "the privilege loop session panicked".to_owned())?
    })
}
