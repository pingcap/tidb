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

//! Go `pkg/ddl/session`: the sessions the domain hands the DDL package, and
//! the plan values the work done through them carries.

/// Go `ReorgMeta.SQLMode` / `ReorgMeta.Location`: the session variables a
/// reorganization runs under, which its worker turns into its statement
/// context (`newReorgSessCtx`).
#[derive(Clone, Debug)]
pub struct ReorgSessionVars {
    /// The job's SQL mode.
    pub sql_mode: i64,
    /// The job's time zone (`ReorgMeta.Location.GetLocation`).
    pub time_zone: tidb_datatype::SessionTimeZone,
}

impl ReorgSessionVars {
    /// The job's reorganization variables.
    #[must_use]
    pub fn of_job(job: &tidb_model::Job) -> Self {
        let utc = tidb_datatype::SessionTimeZone::utc();
        let zone = job
            .reorg_meta
            .as_ref()
            .and_then(|meta| meta.read().location.clone())
            .map_or(utc.clone(), |location| {
                let location = location.read();
                let name = location.name.to_string();
                if location.offset == 0 {
                    match tidb_timeutil::load_location(&name) {
                        Ok(tidb_timeutil::TimeZone::Named(zone)) => {
                            tidb_datatype::SessionTimeZone::Named(zone)
                        }
                        Ok(tidb_timeutil::TimeZone::Local) => {
                            tidb_datatype::SessionTimeZone::Local
                        }
                        Ok(tidb_timeutil::TimeZone::Fixed { name, offset_secs }) => {
                            tidb_datatype::SessionTimeZone::Fixed { name: name.into(), offset_secs }
                        }
                        Err(_) => utc,
                    }
                } else {
                    tidb_datatype::SessionTimeZone::Fixed {
                        name: name.into(),
                        offset_secs: location.offset as i32,
                    }
                }
            });
        let sql_mode = job
            .reorg_meta
            .as_ref()
            .map_or(job.sql_mode as i64, |meta| meta.read().sql_mode as i64);
        Self {
            sql_mode,
            time_zone: zone,
        }
    }
}

/// Go `checkForeignKeyConstrain(ctx, w, job.SchemaName, tblInfo.Name.L,
/// fkInfo, fkCheck)`'s arguments, owed by an `ADD FOREIGN KEY` under
/// `foreign_key_checks = ON` before the key becomes public.
#[derive(Clone, Debug)]
pub struct ForeignKeyCheck {
    /// `job.SchemaName`.
    pub schema: String,
    /// The child table's lowercase name.
    pub table: String,
    /// The key being added.
    pub foreign_key: Box<tidb_model::table::FKInfo>,
}

/// Go `sessPool.Get()`'s session as the DDL's analyze checks use it: its
/// `GetRestrictedSQLExecutor()` (the session itself) and
/// `GetSessionVars().TimeZone`.
pub trait DdlSysSession {
    /// Go `GetRestrictedSQLExecutor()`.
    fn get_restricted_sql_executor(&self) -> &dyn tidb_sqlexec::RestrictedSqlExecutor;

    /// Go `GetSessionVars().TimeZone`, by name.
    fn time_zone(&self) -> String;

    /// Go `GetSessionVars().TimeZone = tz`.
    ///
    /// # Errors
    ///
    /// The zone name is not one the session accepts.
    fn set_time_zone(&self, name: &str) -> Result<(), tidb_terror::MysqlError>;

    /// Go `GetSessionVars().SetAnalyzeDistSQLScanConcurrency(n)`.
    ///
    /// # Errors
    ///
    /// The session's failure to set the variable.
    fn set_analyze_dist_sql_scan_concurrency(&self, n: i64) -> Result<(), tidb_terror::MysqlError>;
}

/// Go `autoPreSplitStatsProvider` (`pkg/ddl/index_auto_presplit.go`): what
/// the automatic index pre-split asks the statistics handle.
pub trait AutoPreSplitStatsProvider: Send + Sync {
    /// Go `GetPhysicalTableStats`; `None` stands for a `PseudoTable`.
    fn get_physical_table_stats(
        &self,
        physical_table_id: i64,
        tbl_info: &tidb_model::TableInfo,
    ) -> Option<std::sync::Arc<tidb_stats::Table>>;

    /// Go `ReadColumnDistributionStats`, on a session of its own under
    /// `ctx`. `None` when the column has no histogram row.
    ///
    /// # Errors
    ///
    /// The read's own error.
    fn read_column_distribution_stats(
        &self,
        ctx: &tidb_gocontext::Context,
        physical_table_id: i64,
        col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
    ) -> Result<Option<tidb_stats::Column>, tidb_terror::MysqlError>;
}

/// Go `pkg/ddl/session.Pool` as the DDL package uses it: the sessions the
/// domain hands DDL, for a job the domain submits itself and for the data
/// checks the owner runs as restricted SQL -- `checkModifyColumnData` and
/// `checkForNullValue`, `checkForeignKeyConstrain`,
/// `verifyRemainRecordsForCheckConstraint` and
/// `checkExchangePartitionRecordValidation`, whose queries the DDL package
/// builds. The node's SQL layer implements it; the DDL code only holds it.
pub trait DdlSessionPool: Send + Sync {
    /// Go `ddl.sessPool` (`sess.NewSessionPool` over the domain's system
    /// sessions): what `systable.Manager` and the job scheduler take their
    /// sessions from. `None` until a node binds the pool.
    fn sess_pool(&self) -> Option<std::sync::Arc<tidb_ddl_session::DynPool>> {
        None
    }

    /// The keyspace ID of the store the DDL runs on (`u32::MAX` for an
    /// API-V1 store). Job IDs are per keyspace: what the DDL keys by job
    /// in the process it keys by this too (design §6.4).
    fn keyspace_id(&self) -> u32;

    /// The keyspace values of the vardef global statics the DDL runs with
    /// (multi-keyspace design §6.3): its domain's. `None` where no node is
    /// bound, which reads the process statics.
    fn vardef(&self) -> Option<std::sync::Arc<tidb_vardef::VardefSnapshot>> {
        None
    }

    /// The PD managers of the keyspace the DDL serves (design §6.2): its
    /// domain's info syncer. `None` where no node is bound, which reads the
    /// process's.
    fn info_syncer(&self) -> Option<std::sync::Arc<tidb_domain_infosync::info_syncer::InfoSyncer>> {
        None
    }

    /// Go `sessionctx.Context.GetAdvisoryLock`'s backend for the DDL
    /// worker's session (`w.sess`): each lock is an internal session of the
    /// domain. `None` where no node is bound.
    fn advisory_lock_service(
        &self,
    ) -> Option<std::sync::Arc<dyn tidb_sessionctx::advisory_lock_state::AdvisoryLockService>> {
        None
    }

    /// Go `jobCtx.oldDDLCtx.ddlEventCh` (`ddl.RegisterStatsHandle`): the
    /// statistics handle's DDL event channel, which a test build's
    /// `asyncNotifyEvent` also sends every event to. `None` where no node is
    /// bound.
    fn ddl_event_ch(
        &self,
    ) -> Option<tidb_goruntime::chan::Sender<tidb_ddl_notifier::SchemaChangeEvent>> {
        None
    }

    /// Go `w.ddlCtx.statsHandle` as the automatic index pre-split reads it.
    /// `None` where no node is bound.
    fn auto_pre_split_stats_provider(&self) -> Option<std::sync::Arc<dyn AutoPreSplitStatsProvider>> {
        None
    }

    /// A system session's DDL context, for a job no user session submits
    /// (Go's domain takes one from its system session pool).
    fn system_session(&self) -> Box<dyn crate::session_context::DdlSessionContext>;

    /// Go `w.sessPool.Get()` and that session's
    /// `GetRestrictedSQLExecutor()`: each statement runs on an internal
    /// session in that session's own transaction, so it reads committed data
    /// rather than the job's.
    fn restricted_sql_executor(&self) -> std::sync::Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>;

    /// `ExecRestrictedSQL(kv.WithInternalSourceType(ctx, kv.InternalTxnDDL),
    /// nil, sql)` on [`Self::restricted_sql_executor`].
    ///
    /// # Errors
    ///
    /// The statement's own error, as Go's `errors.Trace(err)` returns it.
    fn exec_restricted_sql(
        &self,
        sql: &str,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        self.exec_restricted_sql_with(sql, &[])
    }

    /// [`Self::exec_restricted_sql`] over Go's `%n` / `%?` template and its
    /// arguments: `ExecRestrictedSQL(ctx, nil, sql, params...)`, which escapes
    /// them as `sqlescape.EscapeSQL` does.
    ///
    /// # Errors
    ///
    /// The escaping's error, or the statement's.
    fn exec_restricted_sql_with(
        &self,
        sql: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        let ctx = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            tidb_kv::INTERNAL_TXN_DDL,
        );
        self.restricted_sql_executor()
            .exec_restricted_sql(&ctx, &[], sql, args)
            .map(|(rows, _)| rows)
            .map_err(tidb_store_driver_error::sql_query_error::mysql_error_of)
    }

    /// Go `ddl/util.LoadGlobalVars` on a pool session: the stored GLOBAL
    /// values of `names`, read through restricted SQL. (Go then sets them on
    /// that session; the caller here takes the pairs.)
    ///
    /// # Errors
    ///
    /// The statement's error.
    fn load_global_vars(&self, names: &[&str]) -> Result<Vec<(String, String)>, tidb_terror::MysqlError> {
        let mut sql = "SELECT HIGH_PRIORITY variable_name, variable_value from mysql.global_variables where variable_name in (".to_owned();
        sql.push_str(&vec!["%?"; names.len()].join(", "));
        sql.push(')');
        let args = names.iter().map(|name| tidb_sqlescape::SqlArg::String(name.as_bytes())).collect::<Vec<_>>();
        Ok(self
            .exec_restricted_sql_with(&sql, &args)?
            .into_iter()
            .map(|row| {
                let text = |datum: Option<&tidb_datatype::Datum>| {
                    datum
                        .and_then(tidb_datatype::Datum::as_string)
                        .map(|text| String::from_utf8_lossy(text.bytes()).into_owned())
                        .unwrap_or_default()
                };
                (text(row.first()), text(row.get(1)))
            })
            .collect())
    }

    /// Go `w.sessPool.Get()`: one of the pool's sessions, which the caller
    /// sets up and runs its restricted SQL on.
    ///
    /// # Errors
    ///
    /// The pool has no session to hand out.
    fn get(&self) -> Result<Box<dyn DdlSysSession>, tidb_terror::MysqlError> {
        Err(tidb_terror::MysqlError::unknown("not restricted SQL executor"))
    }

    /// Go `sctx.GetStore().CurrentVersion(kv.GlobalTxnScope)` on one of the
    /// pool's sessions (`getNowTSO`): a fresh timestamp from the store.
    ///
    /// # Errors
    ///
    /// The store's failure to hand out a timestamp.
    fn current_version(&self) -> Result<u64, tidb_terror::MysqlError> {
        Err(tidb_terror::MysqlError::unknown(
            "this DDL session pool has no store",
        ))
    }

    /// Go `store.GetMinSafeTS(kv.GlobalTxnScope)` (`getStoreGlobalMinSafeTS`);
    /// zero without a store.
    fn min_safe_ts(&self) -> u64 {
        0
    }

    /// Go `store.Name()`: `TiKV`, or `mock-storage` for the embedded store.
    fn store_name(&self) -> &'static str {
        "TiKV"
    }

    /// Go `infoschema.GetTiFlashStoreCount(ctx.GetStore())` over one of the
    /// pool's sessions: the TiFlash stores PD lists.
    ///
    /// # Errors
    ///
    /// The store lookup's failure.
    fn tiflash_store_count(&self) -> Result<u64, tidb_terror::MysqlError> {
        Err(tidb_terror::MysqlError::unknown(
            "this DDL session pool has no store",
        ))
    }

    /// Go `ctx.GetDomain().GetGlobalVar(name)` over one of the pool's
    /// sessions; `None` without a running node.
    fn get_global_var(&self, _name: &str) -> Option<String> {
        None
    }

    /// Go `sess.NewSession(sessPool.Get())`: a system session of the pool
    /// whose statements run in their own transactions.
    ///
    /// # Errors
    ///
    /// The session's failure to open.
    fn open_sql_session(&self) -> Result<tidb_ddl_session::DdlSession, tidb_terror::MysqlError> {
        Err(tidb_terror::MysqlError::unknown(
            "this DDL session pool has no sessions",
        ))
    }

    /// Go `w.sess` for one job step (`w.sess.Begin`): an internal session in
    /// an optimistic transaction that reads at the step's `start_ts` and
    /// stages its writes, key flags included, into the step's `buffer`; the
    /// step commits them with its meta writes. Every statement of the step
    /// runs on the one session, as Go's do. Dropping the last handle ends the
    /// session and leaves its writes in the step's buffer.
    ///
    /// # Errors
    ///
    /// The session's failure to open or begin.
    fn open_step_session(
        &self,
        _start_ts: u64,
        _buffer: &tidb_store_driver_txn::cluster_storage::MutationBuffer,
    ) -> Result<tidb_ddl_session::DdlSession, tidb_terror::MysqlError> {
        Err(tidb_terror::MysqlError::unknown(
            "this DDL session pool has no step session",
        ))
    }
}

/// Go `Session.Execute`'s rows, its error as the MySQL error it carries.
///
/// # Errors
///
/// The escaping's or the statement's error.
pub fn execute(
    se: &tidb_ddl_session::DdlSession,
    sql: &str,
    label: &str,
    args: &[tidb_sqlescape::SqlArg<'_>],
) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
    se.execute(&tidb_sqlexec::BackgroundContext, sql, label, args)
        .map(Option::unwrap_or_default)
        .map_err(tidb_store_driver_error::sql_query_error::mysql_error_of)
}

/// Go `Session.Begin`, `Commit` and `BeginPessimistic`'s error as a MySQL
/// error.
pub fn session_error(error: tidb_ddl_session::Error) -> tidb_terror::MysqlError {
    let source = error.source_error();
    if let Some(error) = source.downcast_ref::<tidb_terror::MysqlError>() {
        return error.clone();
    }
    match source.downcast_ref::<tidb_store_driver_error::sql_query_error::SqlQueryError>() {
        Some(error) => error.clone().into(),
        None => tidb_terror::MysqlError::unknown(error.to_string()),
    }
}

/// A MySQL error as the error of a `Session.RunInTxn` callback.
pub fn txn_error(error: tidb_terror::MysqlError) -> tidb_ddl_session::Error {
    tidb_ddl_session::Error::from_source(Box::new(error))
}
