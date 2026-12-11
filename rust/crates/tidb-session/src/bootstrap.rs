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

//! Go's store bootstrap (`pkg/session/bootstrap.go`) runs on the node
//! (`crate::mysql_bootstrap`): a store is bootstrapped once, before any
//! session opens on it, and every session consumes the bootstrapped
//! infoschema as Go's `createSessionWithOpt` does. This module holds the
//! helpers of `bootstrap.go` the upgrade (`crate::upgrade_def`) runs on.

use std::sync::Arc;
use std::time::Duration;

use tidb_datatype::Datum;
use tidb_sqlescape::SqlArg;
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use tidb_store_driver_txn::meta_txn::{MetaTxnError, MetaTxnStorage};
use tidb_store_driver_txn::transaction::{RealOptimisticTransactionOpener, StoreClient};

use crate::mysql_bootstrap::TIDB_SERVER_VERSION_VAR;
use crate::upgrade_def::{get_string, is_null, CURRENT_BOOTSTRAP_VERSION};

/// Go's `logutil.BgLogger().Fatal` message, answered instead of ending the
/// process: the startup that ran the step fails with it.
pub type UpgradeResult = Result<(), String>;

/// Go `sessionapi.Session` as the bootstrap and upgrade functions reach it.
pub trait UpgradeSession {
    /// Go `ExecuteInternal` of one statement with no arguments: the rows of a
    /// result set, none otherwise.
    fn execute_internal(&mut self, sql: &str) -> Result<Vec<Vec<Datum>>, SqlQueryError>;
    /// Go `GetSessionVars().GlobalVarsAccessor.SetGlobalSysVar`.
    fn set_global_sys_var(&mut self, name: &str, value: &str) -> Result<(), String>;
    /// Go `GetStore()`.
    fn get_store(&self) -> &dyn UpgradeStore;
    /// Go `domain.GetDomain(s).DDL().StateSyncer()`.
    fn state_syncer(&self) -> &dyn tidb_ddl_serverstate::Syncer;
    /// Go `Parse`: the statements of `sql` under the session's sql_mode.
    fn parse(&mut self, sql: &str) -> Result<Vec<tidb_ast::Stmt>, SqlQueryError>;
    /// Go `AffectedRows`: the last statement's count.
    fn affected_rows(&mut self) -> Result<u64, SqlQueryError>;
    /// Go `GetSessionVars().InRestrictedSQL = restricted`: answers the
    /// previous value.
    fn set_in_restricted_sql(&mut self, restricted: bool) -> Result<bool, SqlQueryError>;
}

/// Go `kv.Storage` as the bootstrap and upgrade reach it: each method is one
/// `kv.RunInNewTxn` over a meta mutator.
pub trait UpgradeStore {
    /// Go `Mutator.GetMetadataLock`; `None` is Go's `isNull`.
    fn get_metadata_lock(&self) -> Result<Option<bool>, String>;
    /// Go `Mutator.SetMetadataLock`.
    fn set_metadata_lock(&self, enable: bool) -> Result<(), String>;
    /// Go `initMDLVariable`'s transaction (35599163cae): applies `policy` to
    /// the metadata-lock key and answers `(enable, isNull)`.
    fn init_metadata_lock(
        &self,
        policy: crate::upgrade_run::MdlInitPolicy,
    ) -> Result<(bool, bool), String> {
        let stored = if policy == crate::upgrade_run::MdlInitPolicy::ForceEnable {
            None
        } else {
            self.get_metadata_lock()?
        };
        let (enable, is_null, write) = crate::upgrade_run::apply_mdl_init_policy(stored, policy);
        if let Some(value) = write {
            self.set_metadata_lock(value)?;
        }
        Ok((enable, is_null))
    }
    /// Go `Mutator.GetDDLTableVersion`.
    fn get_ddl_table_version(&self) -> Result<i64, String>;
    /// Go `Reader.GetBootstrapVersion`.
    fn get_bootstrap_version(&self) -> Result<i64, String>;
    /// Go `Mutator.FinishBootstrap`.
    fn finish_bootstrap(&self, version: i64) -> Result<(), String>;
    /// Go `Reader.GetStarterBootstrapVersion` in `RunInNewTxn(..., false, ...)`.
    fn get_starter_bootstrap_version(&self) -> Result<i64, String>;
    /// Go `Mutator.FinishStarterBootstrap` in `RunInNewTxn(..., true, ...)`.
    fn finish_starter_bootstrap(&self, version: i64) -> Result<(), String>;
    /// Go `Storage.GetClusterID`.
    fn get_cluster_id(&self) -> u64;
    /// Go `meta.NewReader(store.GetSnapshot(ver)).IsLegacyNextGen()`.
    fn is_legacy_next_gen(&self) -> Result<bool, String>;
}

/// Go `kv.Storage` over this node's transaction opener.
pub struct TxnUpgradeStore<'opener, S: StoreClient> {
    opener: &'opener RealOptimisticTransactionOpener<S>,
    timeout: Duration,
}

impl<'opener, S: StoreClient> TxnUpgradeStore<'opener, S> {
    /// The store every meta transaction of the upgrade runs on.
    pub fn new(opener: &'opener RealOptimisticTransactionOpener<S>, timeout: Duration) -> Self {
        Self { opener, timeout }
    }

    fn run_in_new_txn(
        &self,
        source_type: &str,
        retryable: bool,
        mut body: impl FnMut(
            &tidb_meta::transaction::Mutator<&mut tidb_store_driver_txn::meta_txn::MetaTxn<S>>,
        ) -> Result<(), MetaTxnError>,
    ) -> Result<(), String> {
        let mut storage = MetaTxnStorage::new(self.opener, self.timeout);
        let context = tidb_kv::RunInNewTxnContext {
            request_source: Some(tidb_kv::RequestSource {
                internal: true,
                source_type: source_type.to_owned(),
                explicit_source_type: String::new(),
            }),
        };
        tidb_kv::run_in_new_txn(&context, &mut storage, retryable, |transaction| {
            let mutator = tidb_meta::transaction::Mutator::new(&mut *transaction);
            body(&mutator)
        })
        .map_err(|error| error.to_string())
    }
}

impl<S: StoreClient> UpgradeStore for TxnUpgradeStore<'_, S> {
    fn get_metadata_lock(&self) -> Result<Option<bool>, String> {
        let mut enable = None;
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_DDL, true, |mutator| {
            enable = mutator.get_metadata_lock().map_err(MetaTxnError::from)?;
            Ok(())
        })?;
        Ok(enable)
    }

    fn set_metadata_lock(&self, enable: bool) -> Result<(), String> {
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_DDL, true, |mutator| {
            mutator
                .set_metadata_lock(enable)
                .map_err(MetaTxnError::from)
        })
    }

    fn init_metadata_lock(
        &self,
        policy: crate::upgrade_run::MdlInitPolicy,
    ) -> Result<(bool, bool), String> {
        // Go applies the policy in one transaction.
        let (mut enable, mut is_null) = (false, false);
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_DDL, true, |mutator| {
            let stored = if policy == crate::upgrade_run::MdlInitPolicy::ForceEnable {
                None
            } else {
                mutator.get_metadata_lock().map_err(MetaTxnError::from)?
            };
            let write;
            (enable, is_null, write) = crate::upgrade_run::apply_mdl_init_policy(stored, policy);
            match write {
                Some(value) => mutator.set_metadata_lock(value).map_err(MetaTxnError::from),
                None => Ok(()),
            }
        })?;
        Ok((enable, is_null))
    }

    fn get_ddl_table_version(&self) -> Result<i64, String> {
        let mut transaction = self.opener.begin().map_err(|error| error.to_string())?;
        let version = {
            let mut snapshot =
                tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot::new(
                    &mut transaction,
                    self.timeout,
                );
            crate::mysql_bootstrap::get_ddl_table_version(&mut snapshot)
                .map_err(|error| error.to_string())?
        };
        transaction.rollback().map_err(|error| error.to_string())?;
        Ok(version)
    }

    fn get_bootstrap_version(&self) -> Result<i64, String> {
        let mut version = 0;
        // Go `mustGetStoreBootstrapVersion`: `RunInNewTxn(..., true, ...)`.
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |mutator| {
            version = mutator
                .get_bootstrap_version()
                .map_err(MetaTxnError::from)?;
            Ok(())
        })?;
        Ok(version)
    }

    fn finish_bootstrap(&self, version: i64) -> Result<(), String> {
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |mutator| {
            mutator
                .finish_bootstrap(version)
                .map_err(MetaTxnError::from)
        })
    }

    fn get_starter_bootstrap_version(&self) -> Result<i64, String> {
        let mut version = 0;
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_BOOTSTRAP, false, |mutator| {
            version = mutator
                .get_starter_bootstrap_version()
                .map_err(MetaTxnError::from)?;
            Ok(())
        })?;
        Ok(version)
    }

    fn finish_starter_bootstrap(&self, version: i64) -> Result<(), String> {
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |mutator| {
            mutator
                .finish_starter_bootstrap(version)
                .map_err(MetaTxnError::from)
        })
    }

    fn get_cluster_id(&self) -> u64 {
        self.opener.cluster_id()
    }

    fn is_legacy_next_gen(&self) -> Result<bool, String> {
        let mut legacy = false;
        self.run_in_new_txn(tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |mutator| {
            legacy = mutator.is_legacy_next_gen().map_err(MetaTxnError::from)?;
            Ok(())
        })?;
        Ok(legacy)
    }
}

/// Go `initLegacyECDSASessionToken`: loads the one-way compatibility gate.
/// Only the owner of a fresh bootstrap may persist it without checking
/// cluster versions.
///
/// # Errors
///
/// The meta transaction failed.
pub fn init_legacy_ecdsa_session_token<S: StoreClient>(
    store: &TxnUpgradeStore<'_, S>,
    bootstrap: bool,
) -> Result<(), String> {
    if tidb_config_kerneltype::is_next_gen() {
        return Ok(());
    }
    let mut disabled = false;
    store.run_in_new_txn(tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |mutator| {
        if bootstrap {
            disabled = true;
            return mutator
                .set_legacy_ecdsa_session_token_disabled()
                .map_err(MetaTxnError::from);
        }
        disabled = mutator
            .get_legacy_ecdsa_session_token_disabled()
            .map_err(MetaTxnError::from)?;
        Ok(())
    })?;
    if disabled {
        // Publish only after persistence succeeds, and never undo an
        // observed gate.
        tidb_vardef::set_legacy_ecdsa_session_token_disabled(true);
    }
    Ok(())
}

/// Go `tidbDefMemoryQuotaQuery`: the variable name in mysql.tidb table and it
/// records the default value of mem-quota-query when upgrade from v3.0.x to
/// v4.0.9+.
pub(crate) const TIDB_DEF_MEMORY_QUOTA_QUERY: &str = "default_memory_quota_query";
/// Go `tidbDefOOMAction`: the variable name in mysql.tidb table and it records
/// the default value of oom-action when upgrade from v3.0.x to v4.0.11+.
const TIDB_DEF_OOM_ACTION: &str = "default_oom_action";

/// Go `bootstrapOwnerKey` is the key used by ddl owner mutex during boostrap.
pub const BOOTSTRAP_OWNER_KEY: &str = "/tidb/distributeDDLOwnerLock/";

/// Go `internalSQLTimeout`: DDL owner key's expired time is
/// ManagerSessionTTL seconds, we should wait the time and give more time to
/// have a chance to finish it.
pub(crate) fn internal_sql_timeout() -> Duration {
    let ttl = tidb_owner::MANAGER_SESSION_TTL.load(std::sync::atomic::Ordering::Acquire);
    Duration::from_secs((ttl + 15).max(0) as u64)
}

/// Go `ExecuteInternal(ctx, sql, args...)`: with arguments the statement is
/// `sqlescape.EscapeSQL`'d first (`ParseWithParams`).
pub(crate) fn execute_internal(
    s: &mut dyn UpgradeSession,
    sql: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, SqlQueryError> {
    let sql = tidb_sqlexec::sql_with_params(sql, args)
        .map_err(|error| SqlQueryError::unknown(error.to_string()))?;
    s.execute_internal(&sql)
}

/// Go `checkBootstrapped`: whether `mysql.tidb` says the store is
/// bootstrapped, asked with the bootstrap session's own statements.
///
/// # Errors
///
/// A statement failing for a reason other than the system database or the
/// table not existing yet (Go ends the process on the first and returns the
/// second).
pub fn check_bootstrapped(s: &mut dyn UpgradeSession) -> Result<bool, String> {
    //  Check if system db exists.
    if let Err(error) = execute_internal(s, "USE %n", &[SqlArg::String(b"mysql")]) {
        if error.code != tidb_mysql::errors::errcode::ErrBadDB {
            return Err(format!("check bootstrap error: {}", error.error_string()));
        }
    }
    // Check bootstrapped variable value in TiDB table.
    let s_val = match get_tidb_var(s, crate::mysql_bootstrap::BOOTSTRAPPED_VAR) {
        Ok(s_val) => s_val,
        Err(error) if error.code == tidb_mysql::errors::errcode::ErrNoSuchTable => {
            return Ok(false)
        }
        Err(error) => return Err(error.error_string()),
    };
    let is_bootstrapped = s_val.as_deref() == Some(crate::mysql_bootstrap::VAR_TRUE);
    if is_bootstrapped {
        // Make sure that doesn't affect the following operations.
        execute_internal(s, "COMMIT", &[]).map_err(|error| error.error_string())?;
    }
    Ok(is_bootstrapped)
}

/// Go `doDMLWorks`: the bootstrap's rows, written by statements in one
/// transaction -- the root account, every GLOBAL variable at its initial
/// value, the bootstrap flag and version, then `writeSystemTZ`,
/// `writeNewCollationParameter`, `writeStmtSummaryVars`,
/// `writeDDLTableVersion` and `writeClusterID`. A failed COMMIT is
/// forgiven, after a second, when another node finished the bootstrap.
///
/// # Errors
///
/// A statement's error; the COMMIT's when the store is still not
/// bootstrapped (where Go ends the process).
pub fn do_dml_works(s: &mut dyn UpgradeSession) -> UpgradeResult {
    use crate::mysql_bootstrap::{BOOTSTRAPPED_VAR, VAR_TRUE};
    use crate::upgrade_def::{
        write_cluster_id, write_ddl_table_version, write_new_collation_parameter,
        write_stmt_summary_vars, write_system_tz,
    };
    must_execute(s, "BEGIN", &[])?;
    let config = tidb_config::config_tree::config::get_global_config();
    if config.security.secure_bootstrap {
        // If secure bootstrap is enabled, we create a root@localhost account which can login with auth_socket.
        // i.e. mysql -S /tmp/tidb.sock -uroot
        // The auth_socket plugin will validate that the user matches $USER.
        let user = nix::unistd::User::from_uid(nix::unistd::Uid::current())
            .ok()
            .flatten()
            .ok_or_else(|| "failed to read current user. unable to secure bootstrap.".to_owned())?;
        must_execute(
            s,
            r#"INSERT HIGH_PRIORITY INTO mysql.user (Host,User,authentication_string,plugin,Select_priv,Insert_priv,Update_priv,Delete_priv,Create_priv,Drop_priv,Process_priv,Grant_priv,References_priv,Alter_priv,Show_db_priv,
			Super_priv,Create_tmp_table_priv,Lock_tables_priv,Execute_priv,Create_view_priv,Show_view_priv,Operate_view_priv,Create_routine_priv,Alter_routine_priv,Index_priv,Create_user_priv,Event_priv,Repl_slave_priv,Repl_client_priv,Trigger_priv,Create_role_priv,Drop_role_priv,Account_locked,
		    Shutdown_priv,Reload_priv,FILE_priv,Config_priv,Create_Tablespace_Priv,User_attributes,Token_issuer) VALUES
		("localhost", "root", %?, "auth_socket", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "N", "Y", "Y", "Y", "Y", "Y", null, "")"#,
            &[SqlArg::String(user.name.as_bytes())],
        )?;
    } else {
        must_execute(
            s,
            r#"INSERT HIGH_PRIORITY INTO mysql.user (Host,User,authentication_string,plugin,Select_priv,Insert_priv,Update_priv,Delete_priv,Create_priv,Drop_priv,Process_priv,Grant_priv,References_priv,Alter_priv,Show_db_priv,
			Super_priv,Create_tmp_table_priv,Lock_tables_priv,Execute_priv,Create_view_priv,Show_view_priv,Operate_view_priv,Create_routine_priv,Alter_routine_priv,Index_priv,Create_user_priv,Event_priv,Repl_slave_priv,Repl_client_priv,Trigger_priv,Create_role_priv,Drop_role_priv,Account_locked,
		    Shutdown_priv,Reload_priv,FILE_priv,Config_priv,Create_Tablespace_Priv,User_attributes,Token_issuer) VALUES
		("%", "root", "", "mysql_native_password", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "N", "Y", "Y", "Y", "Y", "Y", null, "")"#,
            &[],
        )?;
    }

    // For GLOBAL scoped system variables, insert the initial value
    // into the mysql.global_variables table. This is only run on initial
    // bootstrap, and in some cases we will use a different default value
    // for new installs versus existing installs.
    let values = crate::mysql_bootstrap::global_variables()
        .into_iter()
        .map(|(k, v_val)| {
            // sanitize k and vVal
            format!(
                r#"("{}", "{}")"#,
                String::from_utf8_lossy(&tidb_sqlescape::escape_string(&k)),
                String::from_utf8_lossy(&tidb_sqlescape::escape_string(&v_val)),
            )
        })
        .collect::<Vec<_>>();
    let sql = format!(
        "INSERT HIGH_PRIORITY INTO mysql.global_variables VALUES {};",
        values.join(", ")
    );
    must_execute(s, &sql, &[])?;

    must_execute(
        s,
        r#"INSERT HIGH_PRIORITY INTO %n.%n VALUES(%?, %?, "Bootstrap flag. Do not delete.") ON DUPLICATE KEY UPDATE VARIABLE_VALUE=%?"#,
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"tidb"),
            SqlArg::String(BOOTSTRAPPED_VAR.as_bytes()),
            SqlArg::String(VAR_TRUE.as_bytes()),
            SqlArg::String(VAR_TRUE.as_bytes()),
        ],
    )?;
    must_execute(
        s,
        r#"INSERT HIGH_PRIORITY INTO %n.%n VALUES(%?, %?, "Bootstrap version. Do not delete.")"#,
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"tidb"),
            SqlArg::String(TIDB_SERVER_VERSION_VAR.as_bytes()),
            SqlArg::Signed(CURRENT_BOOTSTRAP_VERSION),
        ],
    )?;
    write_system_tz(s)?;
    write_new_collation_parameter(s, config.new_collations_enabled_on_first_bootstrap)?;
    write_stmt_summary_vars(s)?;
    write_ddl_table_version(s)?;
    write_cluster_id(s)?;

    if let Err(error) = execute_internal(s, "COMMIT", &[]) {
        let sleep_time = Duration::from_secs(1);
        tidb_logutil::bg_logger().info(
            "doDMLWorks failed",
            &[
                tidb_log::Field::new("error", tidb_log::Value::Str(error.error_string())),
                tidb_log::Field::new(
                    "sleeping time",
                    tidb_log::Value::Duration(
                        i64::try_from(sleep_time.as_nanos()).unwrap_or(i64::MAX),
                    ),
                ),
            ],
        );
        std::thread::sleep(sleep_time);
        // Check if TiDB is already bootstrapped.
        if check_bootstrapped(s).map_err(|error1| format!("doDMLWorks failed: {error1}"))? {
            return Ok(());
        }
        return Err(format!("doDMLWorks failed: {}", error.error_string()));
    }
    Ok(())
}

/// Go `getTiDBVar` gets variable value from mysql.tidb table; `None` is Go's
/// `isNull`.
pub(crate) fn get_tidb_var(
    s: &mut dyn UpgradeSession,
    name: &str,
) -> Result<Option<String>, SqlQueryError> {
    let rows = execute_internal(
        s,
        "SELECT HIGH_PRIORITY VARIABLE_VALUE FROM %n.%n WHERE VARIABLE_NAME= %?",
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"tidb"),
            SqlArg::String(name.as_bytes()),
        ],
    )?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    if is_null(row, 0) {
        return Ok(None);
    }
    Ok(Some(get_string(row, 0)))
}

/// Go `acquireLock`: the etcd mutex the upgrading node holds; without etcd
/// (uni-store) there is nothing to hold.
pub fn acquire_lock(
    etcd_cli: Option<Arc<dyn tidb_owner::OwnerStore>>,
) -> Result<Box<dyn FnOnce() + Send>, String> {
    let Some(etcd_cli) = etcd_cli else {
        // Special handling for test.
        tidb_logutil::bg_logger().warn("skip acquire ddl owner lock for uni-store", &[]);
        return Ok(Box::new(|| {
            // do nothing
        }));
    };
    tidb_owner::acquire_distributed_lock(
        &tidb_owner::Context::background(),
        etcd_cli,
        BOOTSTRAP_OWNER_KEY,
        10,
    )
}

/// Go `initGlobalVariableIfNotExists` initialize a global variable with
/// specific val if it does not exist.
pub(crate) fn init_global_variable_if_not_exists(
    s: &mut dyn UpgradeSession,
    name: &str,
    val: SqlArg<'_>,
) -> UpgradeResult {
    let rows = execute_internal(
        s,
        "SELECT VARIABLE_VALUE FROM %n.%n WHERE VARIABLE_NAME=%?;",
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"global_variables"),
            SqlArg::String(name.as_bytes()),
        ],
    )
    .map_err(|error| error.error_string())?;
    if !rows.is_empty() {
        return Ok(());
    }

    must_execute(
        s,
        "INSERT HIGH_PRIORITY IGNORE INTO %n.%n VALUES (%?, %?);",
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"global_variables"),
            SqlArg::String(name.as_bytes()),
            val,
        ],
    )
}

/// Go `writeOOMAction`.
pub(crate) fn write_oom_action(s: &mut dyn UpgradeSession) -> UpgradeResult {
    let comment = "oom-action is `log` by default in v3.0.x, `cancel` by default in v4.0.11+";
    let log = tidb_vardef::global_sysvar_initial::OOM_ACTION_LOG;
    must_execute(
        s,
        "INSERT HIGH_PRIORITY INTO %n.%n VALUES (%?, %?, %?) ON DUPLICATE KEY UPDATE VARIABLE_VALUE= %?",
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"tidb"),
            SqlArg::String(TIDB_DEF_OOM_ACTION.as_bytes()),
            SqlArg::String(log.as_bytes()),
            SqlArg::String(comment.as_bytes()),
            SqlArg::String(log.as_bytes()),
        ],
    )
}

/// Go `updateBootstrapVer` updates bootstrap version variable in mysql.TiDB
/// table.
pub(crate) fn update_bootstrap_ver(s: &mut dyn UpgradeSession) -> UpgradeResult {
    // Update bootstrap version.
    must_execute(
        s,
        r#"INSERT HIGH_PRIORITY INTO %n.%n VALUES (%?, %?, "TiDB bootstrap version.") ON DUPLICATE KEY UPDATE VARIABLE_VALUE=%?"#,
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"tidb"),
            SqlArg::String(TIDB_SERVER_VERSION_VAR.as_bytes()),
            SqlArg::Signed(CURRENT_BOOTSTRAP_VERSION),
            SqlArg::Signed(CURRENT_BOOTSTRAP_VERSION),
        ],
    )
}

/// Go `getBootstrapVersion` gets bootstrap version from mysql.tidb table.
pub(crate) fn get_bootstrap_version(s: &mut dyn UpgradeSession) -> Result<i64, String> {
    let Some(s_val) =
        get_tidb_var(s, TIDB_SERVER_VERSION_VAR).map_err(|error| error.error_string())?
    else {
        return Ok(0);
    };
    s_val
        .parse::<i64>()
        .map_err(|error| format!("strconv.ParseInt: parsing {s_val:?}: {error}"))
}

/// Go `mustExecute`.
pub(crate) fn must_execute(
    s: &mut dyn UpgradeSession,
    sql: &str,
    args: &[SqlArg<'_>],
) -> UpgradeResult {
    execute_internal(s, sql, args)
        .map(|_| ())
        .map_err(|error| format!("mustExecute error: {}", error.error_string()))
}

/// Go `oldPasswordUpgrade` upgrade password to MySQL compatible format.
pub(crate) fn old_password_upgrade(pass: &str) -> Result<String, String> {
    if pass.len() % 2 != 0 {
        return Err("encoding/hex: odd length hex string".to_owned());
    }
    let hash1 = (0..pass.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&pass[i..i + 2], 16)
                .map_err(|_| format!("encoding/hex: invalid byte: {:?}", &pass[i..i + 2]))
        })
        .collect::<Result<Vec<u8>, String>>()?;

    let hash2 = tidb_parser::auth::sha1_hash(&hash1);
    let newpass = format!(
        "*{}",
        hash2
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect::<String>()
    );
    Ok(newpass)
}

#[cfg(test)]
mod tests {
    use crate::Session;

    #[test]
    fn old_password_upgrade_follows_go() {
        let pwd = "abc";
        let oldpwd = tidb_parser::auth::sha1_hash(pwd.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect::<String>();
        let newpwd = super::old_password_upgrade(&oldpwd).unwrap();
        assert_eq!(newpwd, "*0D3CED9BEC10A777AEC23CCC353A8C08A633045E");
    }

    /// A classic-kernel store has Go's 58 bootstrap jobs in its DDL history
    /// (jobs 3 .. 116) and its next user table is 117 with job 118.
    #[test]
    fn a_classic_store_has_the_bootstrap_jobs_in_its_history() {
        if tidb_config_kerneltype::is_next_gen() {
            return;
        }
        let mut session = Session::new();
        let text = crate::tests_support::row_text;
        let jobs = text(session.run("ADMIN SHOW DDL JOBS 100"));
        // Go master (32438d055a8): the last bootstrap job creates `test`
        // (./gorun-master's newest job is 127, and 63 jobs in all).
        assert_eq!(jobs.len(), 63);
        assert_eq!(
            (jobs[0][0].as_str(), jobs[0][3].as_str()),
            ("127", "create schema")
        );
        assert_eq!((jobs[62][0].as_str(), jobs[62][1].as_str()), ("3", "sys"));
        session.run("CREATE TABLE test.layout_t (a INT)").unwrap();
        let newest = text(session.run("ADMIN SHOW DDL JOBS 1"));
        assert_eq!(newest[0][0], "129");
        assert_eq!(newest[0][6], "128");
    }
}
