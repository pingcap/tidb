//! Go `pkg/executor/ddl.go`: `DDLExec.Next` over the connection that runs
//! it. The DDL executor's checks against the catalog, the statement lowered
//! to the job(s) the cluster runs (`ddlExecutor.DoDDLJob`), the DDL a session
//! answers itself, and `ModifySchemaSetTiFlashReplica`. The session state and
//! the store-side steps it reaches are [`DdlExec`]'s primitives.
//! [`TemporaryTableDdlExec`] is `Next`'s cases over the session's LOCAL
//! temporary tables, which it answers before (or instead of) a job.

use std::sync::Arc;
use tidb_ddl::real_tikv_ddl::ClusterDdlReport;
use tidb_hack::GoCaseCompare as _;
use tidb_sessionctx::StmtContext;

use tidb_ast::{DdlStmt, Stmt};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_log::{Field, Value};
use tidb_terror::MysqlError;

use crate::{DriverError, StmtOutput};

/// What one statement reported for its OK packet.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WriteOutcome {
    /// Rows to report in the MySQL OK packet.
    pub affected_rows: u64,
    /// The auto-increment id this statement generated, which the OK packet
    /// carries as `last_insert_id`. Zero when the statement generated none.
    pub last_insert_id: u64,
}

/// A DDL shape this node does not plan.
fn unplanned_ddl() -> MysqlError {
    MysqlError::unknown(
        "this node changes the cluster's catalog for CREATE TABLE, DROP TABLE, \
         CREATE DATABASE, DROP DATABASE, CREATE/DROP VIEW, placement policy \
         changes, index changes, and single-action ALTER INDEX changes only; \
         run this statement on a TiDB server",
    )
}

/// Go `convertKillFlag`: a killed batch answers ErrQueryInterrupted; the
/// failpoint-only abort answers nothing.
fn convert_kill_flag(killed: u32) -> Result<(), MysqlError> {
    tidb_ddl_build::ddl_executor::convert_kill_flag(killed)
        .map_err(|error| crate::MysqlError::from_terror(&error))
}

/// A DDL planning refusal as Go's executor raises it.
fn ddl_error(error: &tidb_ddl_build::plan_error::DdlPlanError) -> DriverError {
    DriverError::Mysql(error.to_statement_error())
}

/// Go `oracle.Future` for a transaction's start timestamp: requested already,
/// waited on only when it is needed.
pub type StartTsFuture = Box<dyn FnOnce() -> Result<u64, String> + Send>;

/// The connection Go's `DDLExec` runs over: the session (Go `sctx`) and the
/// store-side steps its node takes for it.
pub trait DdlExec {
    /// Go `DDLExec.Next`'s error path: "If the owner return ErrTableNotExists
    /// error when running this DDL, it may be caused by schema changed,
    /// otherwise, ErrTableNotExists can be returned before putting this DDL
    /// job to the job queue" -- then `toErr` answers `ErrInfoSchemaChanged`
    /// when the statement's schema (`stmt_schema_ver`) is outdated. A
    /// connection without a schema validator answers the error as it is.
    fn ddl_to_err(&mut self, error: MysqlError, _start_ts: StartTsFuture, _stmt_schema_ver: i64) -> MysqlError {
        error
    }

    /// Go `DDLExec.Next`'s deferred `StmtCtx.IsDDLJobInQueue.Store(false)`.
    fn clear_ddl_job_in_queue(&mut self) {}
    /// Go `executor.ModifySchemaSetTiFlashReplica` calling its per-table method.
    fn run_set_tiflash_replica(
        &mut self,
        sql: &str,
        parsed: &Stmt,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
    ) -> Result<Option<i64>, DriverError>;

    /// Go `DDLExec.executeCreateView` calling the owning DDL method.
    fn run_create_view(
        &mut self,
        sql: &str,
        parsed: &Stmt,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
    ) -> Result<Option<i64>, DriverError>;

    /// Go `executor.DoDDLJobWrapper` for the job built by the owning method.
    fn run_ddl_job_wrapper(
        &mut self,
        sql: &str,
        parsed: &Stmt,
        job: tidb_ddl::JobWrapper,
    ) -> Result<Option<i64>, DriverError>;

    /// Go `DDLExec.Next`'s statement checks before `NewTxnInStmt`.
    fn begin_ddl_statement(&mut self, parsed: &Stmt) -> Result<(), DriverError>;
    /// Go `DDLExec.executeLockTables` / `executeCleanupTableLock`: a LOCAL
    /// temporary table among the names is refused (`statement` names the
    /// statement) before the DDL executor runs.
    fn refuse_local_temporary_lock_targets(
        &self,
        tables: &[tidb_ast::NamePath],
        statement: &str,
    ) -> Result<(), DriverError>;
    /// A DROP that also names LOCAL temporary tables: the DROP without them
    /// and the LOCAL tables `dropLocalTemporaryTables` drops after the job;
    /// `None` for every other DDL that runs as a job.
    fn drop_table_job(
        &self,
        ddl: &tidb_ast::DdlStmt,
    ) -> Option<(tidb_ast::DropTableStmt, Vec<tidb_ast::NamePath>)>;
    /// Go `BuildContext` for the statement's DDL executor methods.
    fn ddl_statement_context(&self) -> crate::StmtContext;
    /// The session's current database.
    fn current_database(&self) -> &str;
    /// The session's variables.
    fn session_vars(&self) -> &tidb_variable::SessionVars;
    /// The DDL executor's target checks against the session's catalog.
    fn ddl_target_checks(&mut self, stmt: &Stmt) -> Result<(), DriverError>;
    /// Go's preprocessor resolving one named table (1146 / 1046).
    fn require_table_exists(&mut self, path: &[tidb_ast::Name]) -> Result<(), DriverError>;
    /// Starts the statement's own warnings.
    fn begin_routed_statement_warnings(&mut self);
    /// Appends the DDL build context's warnings to the statement's.
    fn drain_context_warnings(&mut self, ctx: &crate::StmtContext);
    /// Go `dropLocalTemporaryTables`.
    fn drop_local_temporary_tables(&mut self, names: &[tidb_ast::NamePath]) -> Result<(), DriverError>;
    /// The session's statement-kill switch.
    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller>;
    /// Appends one warning to the statement context.
    fn append_warning(
        &mut self,
        level: tidb_context::WarningLevel,
        code: u16,
        message: String,
    );
    /// The statement's OK-packet message.
    fn set_statement_message(&mut self, message: String);
    /// Go `ExecStmt`'s `tidb_snapshot` write refusal.
    fn validate_snapshot_write(&self, stmt: &Stmt) -> Result<(), DriverError>;
    /// Whether Go `DDLExec.Next` returns before `NewTxnInStmt`.
    fn ddl_preserves_transaction(&self, stmt: &Stmt) -> bool;
    /// See [`TemporaryTableDdlExec::check_local_temporary_ddl`].
    fn check_local_temporary_ddl(&self, stmt: &Stmt) -> Result<(), DriverError>;
    /// Go `ExecStmt.Exec` for a DDL the session answers itself.
    fn exec_statement_parsed(&mut self, stmt: Stmt, sql: &str) -> Result<StmtOutput, DriverError>;
    /// The auto-increment id the statement generated.
    fn statement_insert_id(&self) -> u64;
    /// Go `sessiontxn.NewTxnInStmt`: commits the open transaction.
    fn new_txn_in_stmt(&mut self) -> Result<(), MysqlError>;
    /// The start timestamp of the transaction `NewTxnInStmt` opened.
    fn new_txn_start_ts(&mut self) -> StartTsFuture;
    /// Records the transaction `NewTxnInStmt` opened as `@@tidb_last_txn_info`.
    fn record_new_txn_in_stmt(&mut self);
    /// Go `executor.AddResourceGroup` and its siblings' checks, run over a
    /// statement snapshot (DROP reads `mysql.user`).
    fn probe_resource_group_job(
        &mut self,
        ddl: &tidb_ast::DdlStmt,
        sql: &str,
    ) -> Result<Option<tidb_ddl::JobWrapper>, MysqlError>;
    /// Go `DDLExec.executeFlashBackCluster` and `executor.FlashbackCluster`
    /// up to the job: the `TO TSO` value or the `TO TIMESTAMP` expression's
    /// timestamp, and the warning for a local clock away from PD's.
    fn flashback_cluster_job(
        &mut self,
        stmt: &tidb_ast::FlashbackToTimestampStmt,
        sql: &str,
    ) -> Result<tidb_ddl::JobWrapper, MysqlError>;
    /// Go `executeCreateView`'s preprocess of the body, over a statement
    /// snapshot: the database, `OR REPLACE` and the view's metadata.
    fn probe_cluster_view(
        &mut self,
        stmt: &Stmt,
    ) -> Result<Option<(String, bool, tidb_model::TableInfo)>, MysqlError>;
    /// The catalog the node publishes (Go's latest infoschema).
    fn published_catalog(&self) -> Arc<SessionExtendedInfoSchema>;

    /// Go `DDLExec.Next` calling a Go-named DDL executor method.
    fn run_executor_statement(
        &mut self,
        sql: &str,
        parsed: &Stmt,
    ) -> Result<Option<i64>, DriverError>;
    /// The cluster's TiFlash stores, for a replica count's check.
    fn tiflash_store_count(&self) -> Result<u64, String>;
    /// Go `preSplitAndScatterTable` for the tables a DDL created.
    fn pre_split_created_tables(&mut self, created: &[i64]);

    /// Go `DDLExec.Next` after its `NewTxnInStmt` (`executor/ddl.go:151`):
    /// the DDL executor's checks against this node's catalog and the
    /// statement lowered to the job(s) the cluster runs. Every refusal here
    /// comes after the implicit commit, as Go's do.
    fn execute_ddl(&mut self, sql: &str, stmt: &Stmt) -> Result<(), MysqlError> {
        // A multi-keyspace node writes no PD state or AutoID service for a
        // tenant until those services are per keyspace (design §10 phase 2).
        if let Stmt::Ddl(ddl) = stmt {
            crate::multi_keyspace::refuse_pd_backed_ddl(ddl).map_err(MysqlError::from)?;
        }
        // Go `DDLExec.executeCleanupTableLock` after the planner's
        // SUPER check: the `IsCleanup` unlock job, none when no named
        // table is locked.
        if let Stmt::Ddl(ddl) = stmt {
            if let tidb_ast::DdlStmt::CleanupTableLock(cleanup) = ddl.as_ref() {
                self.refuse_local_temporary_lock_targets(&cleanup.tables, "ADMIN CLEANUP TABLE LOCK")
                    .map_err(MysqlError::from)?;
                self.run_executor_statement(sql, stmt).map_err(MysqlError::from)?;
                return Ok(());
            }
        }
        // Go `DDLExec.Next`: the DDL the session answers runs there;
        // a DROP that also names LOCAL temporary tables runs the job
        // for the rest and then drops them.
        if let Stmt::Ddl(ddl) = stmt {
            if let Some((persistent, local)) = self.drop_table_job(ddl) {
                let persistent = Stmt::Ddl(tidb_ast::NodeBox::new(tidb_ast::DdlStmt::DropTable(
                    Box::new(persistent),
                )));
                self.run_executor_statement(sql, &persistent)
                    .map_err(MysqlError::from)?;
                return self.drop_local_temporary_tables(&local).map_err(MysqlError::from);
            }
        }
        // The DDL executor's target checks; the ALTER spec walk's own
        // refusals are the lowering's (`cluster_ddl`).
        self.ddl_target_checks(stmt).map_err(MysqlError::from)?;
        if matches!(stmt, Stmt::Ddl(ddl) if matches!(&**ddl, DdlStmt::RecoverTable(..) | DdlStmt::FlashbackTable(..) | DdlStmt::FlashbackDatabase(..) | DdlStmt::CreateIndex(..) | DdlStmt::DropIndex(..) | DdlStmt::CreatePlacementPolicy(..) | DdlStmt::AlterPlacementPolicy(..) | DdlStmt::DropPlacementPolicy(..) | DdlStmt::CreateDatabase { .. } | DdlStmt::DropDatabase { .. } | DdlStmt::DropView { .. } | DdlStmt::DropTable(..) | DdlStmt::DropSequence(..) | DdlStmt::RenameTable(..) | DdlStmt::CreateTable(..) | DdlStmt::CreateSequence(..) | DdlStmt::AlterSequence(..) | DdlStmt::RepairTable(..) | DdlStmt::TruncateTable(..)))
        {
            self.begin_routed_statement_warnings();
            let created = self.run_executor_statement(sql, stmt).map_err(MysqlError::from)?;
            // Go `createTableWithInfoPost`; a TRUNCATE's new table is split
            // by the owner's `onTruncateTable` step.
            if matches!(stmt, Stmt::Ddl(ddl) if matches!(&**ddl, DdlStmt::CreateTable(_))) {
                self.pre_split_created_tables(created.as_slice());
            }
            return Ok(());
        }

        // Go `DDLExec.Next`'s `*ast.FlashBackToTimestampStmt` arm.
        if let Stmt::Ddl(ddl) = stmt {
            if let tidb_ast::DdlStmt::FlashbackToTimestamp(flashback) = &**ddl {
                let unsupported = |message: &str| {
                    MysqlError::from(DriverError::from(
                        tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack(message),
                    ))
                };
                // Go's preprocessor resolves the named tables first.
                for table in &flashback.tables {
                    self.require_table_exists(table).map_err(MysqlError::from)?;
                }
                if !flashback.tables.is_empty() {
                    return Err(unsupported("Unsupported FLASHBACK table TO TIMESTAMP"));
                }
                if !flashback.database_name.is_empty() {
                    return Err(unsupported("Unsupported FLASHBACK database TO TIMESTAMP"));
                }
                let job = self.flashback_cluster_job(flashback, sql)?;
                self.run_ddl_job_wrapper(sql, stmt, job)
                    .map_err(MysqlError::from)?;
                return Ok(());
            }
        }
        // Go `DDLExec.executeLockTables`/`executeUnlockTables` with
        // `enable-table-lock` on: the planner's privilege check, then
        // `executor.LockTables`' checks against this node's catalog
        // build the lock job; UNLOCK with nothing held submits none.
        if tidb_config::config_tree::config::table_lock_enabled() {
            if let tidb_ast::Stmt::Ddl(ddl) = stmt {
                match &**ddl {
                    tidb_ast::DdlStmt::LockTables(locks) => {
                        let tables: Vec<tidb_ast::NamePath> =
                            locks.iter().map(|lock| lock.table.clone()).collect();
                        self.refuse_local_temporary_lock_targets(&tables, "LOCK TABLES")
                            .map_err(MysqlError::from)?;
                        self.run_executor_statement(sql, stmt).map_err(MysqlError::from)?;
                        return Ok(());
                    }
                    tidb_ast::DdlStmt::UnlockTables => {
                        self.run_executor_statement(sql, stmt).map_err(MysqlError::from)?;
                        return Ok(());
                    }
                    _ => {}
                }
            }
        }
        // go `SimpleExec.executeLockTables`/`executeUnlockTables`:
        // with the experimental table lock disabled
        // (`enable-table-lock=false`), both statements answer OK
        // with Warning 1235 pointing at the configuration
        // (`pkg/ddl/tests/serial/serial_test.go:1057`).
        if let tidb_ast::Stmt::Ddl(ddl) = stmt {
            let notice = match &**ddl {
                // Go's preprocessor resolves every named table, each
                // under its own schema, before the warning: the first
                // missing one is 1146 and no current database 1046.
                tidb_ast::DdlStmt::LockTables(locks) => {
                    for lock in locks.iter() {
                        self.require_table_exists(&lock.table).map_err(MysqlError::from)?;
                    }
                    Some((
                        String::new(),
                        String::new(),
                        "LOCK TABLES is not supported. To enable this experimental \
                         feature, set 'enable-table-lock' in the configuration file."
                            .to_owned(),
                    ))
                }
                tidb_ast::DdlStmt::UnlockTables => Some((
                    String::new(),
                    String::new(),
                    "UNLOCK TABLES is not supported. To enable this experimental \
                     feature, set 'enable-table-lock' in the configuration file."
                        .to_owned(),
                )),
                _ => None,
            };
            if let Some((_, _, message)) = notice {
                self.append_warning(tidb_context::WarningLevel::Warning, 1235, message);
                return Ok(());
            }
        }
        // Go `executor.AddResourceGroup` / `AlterResourceGroup` /
        // `DropResourceGroup` check against the session's schema
        // before the job; an `IF [NOT] EXISTS` that suppressed its
        // error submits none.
        if let Stmt::Ddl(ddl) = stmt {
            if matches!(
                &**ddl,
                tidb_ast::DdlStmt::CreateResourceGroup(_)
                    | tidb_ast::DdlStmt::AlterResourceGroup(_)
                    | tidb_ast::DdlStmt::DropResourceGroup(_)
            ) {
                // DROP reads `mysql.user` for an account bound to the
                // group (Go `MatchUserResourceGroupName`), so the
                // admission reads through a statement snapshot.
                if let Some(job) = self.probe_resource_group_job(ddl, sql)? {
                    self.run_ddl_job_wrapper(sql, stmt, job)
                        .map_err(MysqlError::from)?;
                }
                return Ok(());
            }
        }
        // Go `executor.CreateMaskingPolicy` (the `ALTER TABLE` masking specs
        // run in `executor.AlterTable`) and Go master's
        // `executor.CreateMaterializedViewLog`.
        if let Stmt::Ddl(ddl) = stmt {
            if matches!(
                &**ddl,
                DdlStmt::CreateMaskingPolicy(_)
                    | DdlStmt::CreateMaterializedViewLog(_)
                    | DdlStmt::DropMaterializedViewLog(_)
                    | DdlStmt::AlterMaterializedViewLog(_)
                    | DdlStmt::CreateMaterializedView(_)
                    | DdlStmt::DropMaterializedView(_)
                    | DdlStmt::AlterMaterializedView(_)
            ) {
                self.begin_routed_statement_warnings();
                self.run_executor_statement(sql, stmt).map_err(MysqlError::from)?;
                return Ok(());
            }
        }
        // A CREATE VIEW resolves its body against this node's own
        // catalog FIRST — a bad body fails here, at CREATE time,
        // exactly where Go's `executeCreateView` preprocess fails —
        // and the finished definition becomes the published
        // `TableInfo`.
        // The body's meta run reads through cluster storage, so it
        // needs the same statement-snapshot lifecycle the PREPARE
        // probe uses — work the client did not ask to run, reading
        // at a fresh timestamp and unbinding afterwards.
        let resolved = self.probe_cluster_view(stmt)?;
        if let Some((database, or_replace, info)) = resolved {
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/afterCreateViewPreprocess", &mut ());
            // Go `executeCreateView` starts an empty transaction for the job.
            self.record_new_txn_in_stmt();
            self.run_create_view(sql, stmt, &database, info.name.original(), or_replace, &info)
                .map_err(MysqlError::from)?;
            return Ok(());
        }
        if let Stmt::Ddl(ddl) = stmt {
            if let DdlStmt::AlterDatabase { name, options } = &**ddl {
                let context = self.ddl_statement_context();
                let resolved =
                    tidb_ddl::cluster_ddl::alter_schema::resolve_schema_options(options, &context)
                        .map_err(|e| MysqlError::from(ddl_error(&e)))?;
                self.begin_routed_statement_warnings();
                // Each completed Go `ModifySchema*` job updates the session even if
                // a later job fails; validation above precedes all these calls.
                let mut parts = Vec::new();
                if let Some((charset, collate)) = resolved.charset_collate {
                    parts.push(vec![
                        tidb_ast::DatabaseOption::CharacterSet(charset),
                        tidb_ast::DatabaseOption::Collate(collate),
                    ]);
                }
                if let Some(policy) = resolved.placement_policy {
                    parts.push(vec![tidb_ast::DatabaseOption::PlacementPolicy(policy)]);
                }
                if parts.is_empty() && resolved.tiflash_replica.is_none() && resolved.read_only.is_none() {
                    parts.push(Vec::new());
                }
                for options in parts {
                    let part = Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::AlterDatabase {
                        name: name.clone(),
                        options,
                    }));
                    self.run_executor_statement(sql, &part).map_err(MysqlError::from)?;
                }
                if let Some((count, labels)) = resolved.tiflash_replica {
                    let name = name
                        .clone()
                        .unwrap_or_else(|| self.current_database().to_owned());
                    self.modify_schema_set_tiflash_replica(sql, stmt, &name, count, &labels)?;
                }
                // Go `AlterSchema` (bf712cf67f6): the read-only change runs
                // last, as `modifySchemaReadOnlyState`.
                if let Some(read_only) = resolved.read_only {
                    let part = Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::AlterDatabase {
                        name: name.clone(),
                        options: vec![tidb_ast::DatabaseOption::ReadOnly(
                            if read_only { "1" } else { "0" }.to_owned(),
                        )],
                    }));
                    self.run_executor_statement(sql, &part).map_err(MysqlError::from)?;
                }
                return Ok(());
            }
        }
        if let Stmt::Ddl(ddl) = stmt {
            if let DdlStmt::AlterTable(alter) = &**ddl {
                let context = self.ddl_statement_context();
                let ddl_context: tidb_ddl::cluster_ddl::DdlContext = Arc::new(context.clone());
                let resolved = tidb_ddl::cluster_ddl::resolve_alter_table_spec(alter, &ddl_context);
                self.begin_routed_statement_warnings();
                self.drain_context_warnings(&context);
                let resolved = resolved.map_err(|e| e.to_mysql_error())?;
                let parts = match tidb_ddl::cluster_ddl::split_table_option_alter(&resolved) {
                    Some(parts) => {
                        if let [tidb_ast::AlterTableAction::SetTableOptions { options }] = resolved.actions.as_slice() {
                            tidb_ddl::cluster_ddl::check_alter_table_options(options)?;
                        }
                        parts
                    }
                    None => vec![resolved],
                };
                for part in parts {
                    let part =
                        Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::AlterTable(Box::new(part))));
                    self.run_executor_statement(sql, &part).map_err(MysqlError::from)?;
                }
                return Ok(());
            }
        }
        tidb_ddl::cluster_ddl::cached_table::check_cached_table_ddl(
            &self.published_catalog(),
            self.current_database(),
            stmt,
        )?;
        Err(unplanned_ddl())
    }

    /// Go `DDLExec.Next` for a DDL that runs as a job: `Compile` checked the
    /// plan and its privileges and `ExecStmt` the `tidb_snapshot` write while
    /// this connection's transaction was intact; `NewTxnInStmt` then commits
    /// it, and only then does the DDL executor check the statement against
    /// the catalog, lower it and run its job(s) -- a refusal from here on
    /// leaves the earlier writes committed, as Go's does.
    fn run_ddl_exec(&mut self, sql: &str, parsed: &Stmt) -> Result<WriteOutcome, MysqlError> {
        self.begin_ddl_statement(parsed).map_err(MysqlError::from)?;
        // Go `DDLExec.is`: the information schema the statement was built
        // against.
        let stmt_schema_ver = self.published_catalog().schema_meta_version();
        self.check_local_temporary_ddl(parsed).map_err(MysqlError::from)?;
        // Go `DDLExec.Next`'s `NewTxnInStmt` (`executor/ddl.go:151`).
        self.new_txn_in_stmt()?;
        self.record_new_txn_in_stmt();
        // The start timestamp of the transaction it opened, which `toErr`
        // checks the schema at.
        let start_ts = self.new_txn_start_ts();
        // Go `exec.Next`'s recover (`executor/internal/exec/executor.go:451`):
        // a panic in `DDLExec.Next` answers `util.GetRecoverError`, after
        // Next's deferred `IsDDLJobInQueue` reset and without `toErr`.
        let executed = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.execute_ddl(sql, parsed)
        })) {
            Ok(executed) => executed.map_err(|error| self.ddl_to_err(error, start_ts, stmt_schema_ver)),
            Err(payload) => Err(MysqlError::from(DriverError::from(
                tidb_driver_error::panic_recovery::get_recover_error(payload.as_ref()),
            ))),
        };
        // Go `DDLExec.Next`'s deferred `StmtCtx.IsDDLJobInQueue.Store(false)`.
        self.clear_ddl_job_in_queue();
        executed?;
        // Go answers a DDL with an OK packet carrying no rows and no insert
        // id, whether it changed anything or was an IF [NOT] EXISTS no-op.
        Ok(WriteOutcome {
            affected_rows: 0,
            last_insert_id: 0,
        })
    }

    /// Go `ModifySchemaSetTiFlashReplica`: an `ActionSetTiFlashReplica` job
    /// for each table of the database whose replica changes. A table TiFlash
    /// cannot carry is a note and is skipped; a failed job is counted, not
    /// returned; every 100 jobs (and after a timed-out wait) the loop waits
    /// for the unavailable replicas to drop below
    /// `tidb_batch_pending_tiflash_count`; a killed session stops it. The
    /// totals are the statement's message.
    fn modify_schema_set_tiflash_replica(
        &mut self,
        sql: &str,
        parsed: &tidb_ast::Stmt,
        name: &str,
        count: u64,
        labels: &[String],
    ) -> Result<(), MysqlError> {
        const CHECK_PENDING_TABLES_LIMIT: usize = 100;
        let catalog = self.published_catalog();
        let (database, tables) =
            tidb_ddl::cluster_ddl::alter_schema::schema_tiflash_replica_tables(&catalog, name)
                .map_err(|error| MysqlError::from(ddl_error(&error)))?;
        let (database_id, schema) = {
            let database = database.read();
            (database.id, database.name.original().to_owned())
        };
        tidb_ddl::cluster_ddl::alter_table::check_tiflash_replica_count(count, &|| {
            self.tiflash_store_count()
        })
        .map_err(|error| MysqlError::from(ddl_error(&error)))?;
        let total = tables.len();
        let (mut succeeded, mut failed, mut skipped, mut one_fail) =
            (0_usize, 0_usize, 0_usize, 0_i64);
        let threshold = self
            .session_vars()
            .system_value(tidb_vardef::tidb_vars::TIDB_BATCH_PENDING_TIFLASH_COUNT)
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(4000);
        let killer = self.sql_killer();
        let mut columnar_gate_checked = false;
        let (mut origin_version, mut pending_count, mut force_check) = (0_i64, 0_u32, false);
        let logger = tidb_ddl_logutil::ddl_logger();
        let schema_id = Field::new("schemaID", Value::I64(database_id));
        logger.info(
            "start batch add TiFlash replicas",
            &[Field::new("total", Value::I64(total as i64)), schema_id.clone()],
        );
        let abort = |killed: u32| {
            logger.info(
                "abort batch add TiFlash replica",
                &[schema_id.clone(), Field::new("isKilled", Value::U64(killed.into()))],
            );
        };
        for table in tables {
            let table = table.read();
            let table_fields = || {
                vec![
                    Field::new("tableID", Value::I64(table.id)),
                    schema_id.clone(),
                    Field::string("tableName", table.name.original()),
                    Field::string("schemaName", schema.as_str()),
                ]
            };
            let (done, killed) = tidb_ddl_build::ddl_executor::is_session_done(&killer);
            if done {
                abort(killed);
                return convert_kill_flag(killed);
            }
            let current = table
                .tiflash_replica
                .as_ref()
                .map(|replica| replica.read().clone());
            if !tidb_ddl_build::ddl_executor::should_modify_tiflash_replica(
                current.as_ref(),
                count,
                labels,
            ) {
                logger.info("skip repeated processing table", &table_fields());
                skipped += 1;
                continue;
            }
            if let Err(error) =
                tidb_ddl_build::ddl_executor::is_table_tiflash_supported(&schema, &table)
            {
                let mut fields = table_fields();
                fields.push(tidb_logutil::zap_error(&error));
                logger.info("skip processing table", &fields);
                self.append_warning(tidb_context::WarningLevel::Note, error.code, error.message);
                skipped += 1;
                continue;
            }
            if count > 0 && !columnar_gate_checked {
                let globals = self.session_vars().global_sysvar_accessor();
                tidb_ddl::cluster_ddl::alter_table::check_columnar_storage_enabled(&|name| {
                    globals.get_global_sysvar(name)
                })
                .map_err(|error| MysqlError::from(ddl_error(&error)))?;
                columnar_gate_checked = true;
            }
            if (succeeded + failed) % CHECK_PENDING_TABLES_LIMIT == 0 || force_check {
                let (finished, killed);
                (finished, origin_version, pending_count, force_check, killed) = self
                    .wait_pending_tiflash_table_threshold(
                        &killer,
                        (database_id, table.id),
                        origin_version,
                        pending_count,
                        threshold,
                    );
                if finished {
                    abort(killed);
                    return convert_kill_flag(killed);
                }
            }
            match self.run_set_tiflash_replica(
                sql,
                parsed,
                &schema,
                table.name.original(),
                count,
                labels,
            ) {
                Ok(_) => succeeded += 1,
                Err(error) => {
                    let mut fields = table_fields();
                    fields.push(tidb_logutil::zap_error(error.error_string()));
                    logger.info("processing schema table error", &fields);
                    // KILL cancelled this job; return the error and do not
                    // process remaining tables.
                    let code = error.clone().to_mysql_error().code;
                    if code == tidb_errno::errcode::ErrCancelledDDLJob
                        || code == tidb_errno::errcode::ErrQueryInterrupted
                    {
                        return Err(MysqlError::from(error));
                    }
                    one_fail = table.id;
                    failed += 1;
                }
            }
        }
        let fail_stmt = if failed > 0 {
            format!("(including table {one_fail})")
        } else {
            String::new()
        };
        self.set_statement_message(format!(
            "In total {total} tables: {succeeded} succeed, {failed} failed{fail_stmt}, {skipped} skipped"
        ));
        logger.info("finish batch add TiFlash replica", &[schema_id.clone()]);
        Ok(())
    }

    /// Go `waitPendingTableThreshold`: up to seven checks, three seconds
    /// apart, of the unavailable TiFlash replicas in the latest schema
    /// (`getPendingTiFlashTableCount`, recounted only on a new schema
    /// version). Answers whether the session is done, the version and count
    /// seen, whether the wait timed out (a forced check next time), and the
    /// kill flag.
    fn wait_pending_tiflash_table_threshold(
        &self,
        killer: &tidb_sqlkiller::SqlKiller,
        (schema_id, table_id): (i64, i64),
        mut origin_version: i64,
        mut pending_count: u32,
        threshold: u32,
    ) -> (bool, i64, u32, bool, u32) {
        // Go `tiflashCheckPendingTablesRetry` / `tiflashCheckPendingTablesWaitTime`.
        let mut retry: usize = 7;
        let mut wait = std::time::Duration::from_millis(3000);
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/FastFailCheckTiFlashPendingTables", |value| {
            retry = value.int() as usize;
            wait = std::time::Duration::from_millis(200);
        });
        let logger = tidb_ddl_logutil::ddl_logger();
        let schema_id = Field::new("schemaID", Value::I64(schema_id));
        let table_id = Field::new("tableID", Value::I64(table_id));
        for _ in 0..retry {
            let (done, killed) = tidb_ddl_build::ddl_executor::is_session_done(killer);
            if done {
                logger.info(
                    "abort batch add TiFlash replica",
                    &[schema_id.clone(), Field::new("isKilled", Value::U64(killed.into()))],
                );
                return (true, origin_version, pending_count, false, killed);
            }
            let latest = self.published_catalog();
            if latest.schema_meta_version() != origin_version {
                origin_version = latest.schema_meta_version();
                pending_count =
                    tidb_ddl::cluster_ddl::alter_schema::pending_tiflash_table_count(&latest);
            }
            if pending_count < threshold {
                return (false, origin_version, pending_count, false, 0);
            }
            logger.info(
                "too many unavailable tables, wait",
                &[
                    Field::new("threshold", Value::U64(threshold.into())),
                    Field::new("currentPendingCount", Value::U64(pending_count.into())),
                    schema_id.clone(),
                    table_id.clone(),
                    Field::duration("time", wait),
                ],
            );
            tidb_goruntime::proc::sleep(wait);
        }
        logger.info("too many unavailable tables, timeout", &[schema_id, table_id]);
        (false, origin_version, pending_count, true, 0)
    }

    /// Executes DDL whose metadata belongs to this connection rather than to
    /// the cluster catalog.
    fn run_session_ddl(
        &mut self,
        sql: &str,
        parsed: &tidb_ast::Stmt,
    ) -> Result<WriteOutcome, MysqlError> {
        // Go returns before NewTxnInStmt for local CREATE and local-only DROP.
        // Check before committing the cluster transaction (the staleness
        // check preceded `Compile`, which checked its privileges);
        // Session::run then owns the session-local table operation and
        // observation, its compile taking the node's plan.
        self.validate_snapshot_write(parsed).map_err(MysqlError::from)?;
        self.check_local_temporary_ddl(parsed).map_err(MysqlError::from)?;
        if !self.ddl_preserves_transaction(parsed) {
            self.new_txn_in_stmt()?;
        }
        match self
            .exec_statement_parsed(parsed.clone(), sql)
            .map_err(MysqlError::from)?
        {
            StmtOutput::Affected(affected_rows) => Ok(WriteOutcome {
                affected_rows,
                last_insert_id: self.statement_insert_id(),
            }),
            StmtOutput::Done(_) => Ok(WriteOutcome {
                affected_rows: 0,
                last_insert_id: 0,
            }),
            StmtOutput::Rows { .. } => Err(MysqlError::unknown(
                "LOCAL temporary-table DDL unexpectedly returned rows",
            )),
        }
    }
}

/// Go `DDLExec.Next`'s cases over the session's LOCAL temporary tables
/// (`SessionVars.LocalTemporaryTables`): the statements it answers without
/// a job (a LOCAL temporary CREATE, DROP or TRUNCATE) and the DDL it
/// refuses on one, judged before the job path (`getLocalTemporaryTable`).
pub trait TemporaryTableDdlExec:
    crate::stmt_ctx_build::ResetContextOfStmt + tidb_temptable::TemporaryTableContext
{
    /// Whether `schema`.`name` is one of the session's LOCAL temporary
    /// tables (Go `SessionTables.TableByName`).
    fn has_local_temporary_table(&self, schema: &str, name: &str) -> bool;

    /// Go `checkLatestSchemaReadOnly(sctx, database)`.
    ///
    /// # Errors
    ///
    /// `ErrSchemaInReadOnlyMode`.
    fn check_latest_schema_read_only(&self, database: &str) -> Result<(), DriverError>;

    /// The session's infoschema (Go `sctx.GetInfoSchema()`).
    fn session_info_schema(
        &self,
    ) -> Option<std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>>;

    /// An `IF [NOT] EXISTS` refusal, kept as the statement's note.
    fn append_suppressed(&mut self, error: DriverError);

    /// The warnings `ctx` collected while the table was built.
    fn drain_eval_warnings(&mut self, ctx: &crate::StmtContext);

    /// [`Self::has_local_temporary_table`] for a written name path, an
    /// unqualified one in the current database.
    fn local_temporary_path(&self, path: &[tidb_ast::Name]) -> bool {
        match path {
            [table] => self.has_local_temporary_table(&self.session_vars().current_db, table),
            [schema, table] => self.has_local_temporary_table(schema, table),
            _ => false,
        }
    }

    /// Go `DDLExec.Next`'s statement switch: where it takes `ddl`, judged
    /// against the session's LOCAL temporary tables (`getLocalTemporaryTable`).
    fn ddl_exec_next<'a>(&self, ddl: &'a DdlStmt) -> DdlExecNext<'a> {
        let refuse = |path: &[tidb_ast::Name], statement| {
            self.local_temporary_path(path)
                .then_some(DdlExecNext::UnsupportedLocalTempTableDdl(statement))
        };
        let next = match ddl {
            DdlStmt::CreateTable(create)
                if create.temporary == tidb_ast::CreateTableTemporary::Local =>
            {
                Some(DdlExecNext::CreateSessionTemporaryTable(create))
            }
            DdlStmt::DropTable(drop) => Some(self.drop_table_next(drop)),
            DdlStmt::TruncateTable(path) => self
                .local_temporary_path(path)
                .then_some(DdlExecNext::TruncateLocalTemporaryTable(path)),
            DdlStmt::AlterTable(alter) => refuse(&alter.name, "ALTER TABLE"),
            DdlStmt::CreateIndex(create) => refuse(&create.table, "CREATE INDEX"),
            DdlStmt::DropIndex(drop) => refuse(&drop.table, "DROP INDEX"),
            // `executeRenameTable` checks every source before any job.
            DdlStmt::RenameTable(rename) => rename
                .pairs
                .iter()
                .find_map(|(from, _)| refuse(from, "RENAME TABLE")),
            _ => None,
        };
        next.unwrap_or(DdlExecNext::Job)
    }

    /// Go `DDLExec.Next`'s `DropTableStmt` case: the LOCAL temporary tables
    /// come out of the statement, walked backwards so the rest keep their
    /// order; `DROP TEMPORARY TABLE` must name nothing else; a DROP left
    /// naming nothing returns without a job.
    fn drop_table_next<'a>(&self, drop: &tidb_ast::DropTableStmt) -> DdlExecNext<'a> {
        let (persistent, local) = tidb_ddl_build::table_lifecycle::split_drop_table_targets(drop, |path| {
            self.local_temporary_path(path)
        });
        if drop.temporary == tidb_ast::DropTemporary::Local && !persistent.names.is_empty() {
            return DdlExecNext::DropTemporaryNonLocal {
                names: persistent.names,
                if_exists: drop.if_exists,
            };
        }
        if persistent.names.is_empty() {
            return DdlExecNext::DropLocalTemporaryTables(local);
        }
        if local.is_empty() {
            return DdlExecNext::Job;
        }
        DdlExecNext::DropTableJob { persistent, local }
    }

    /// What Go `DDLExec.Next` checks before `NewTxnInStmt`: the latest
    /// schema of each LOCAL temporary table `stmt` creates, drops ("Validate
    /// all local targets before dropping any of them.") or truncates.
    ///
    /// # Errors
    ///
    /// `ErrSchemaInReadOnlyMode`.
    fn check_local_temporary_ddl(&self, stmt: &Stmt) -> Result<(), DriverError> {
        let Stmt::Ddl(ddl) = stmt else {
            return Ok(());
        };
        let check = |path: &[tidb_ast::Name]| {
            let (schema, _) = tidb_infoschema::split_table_path_pub(path, &self.session_vars().current_db)?;
            self.check_latest_schema_read_only(schema)
        };
        match &**ddl {
            DdlStmt::CreateTable(create) if create.temporary == tidb_ast::CreateTableTemporary::Local => check(&create.name),
            DdlStmt::DropTable(drop) => {
                drop.names.iter().filter(|path| self.local_temporary_path(path)).try_for_each(|path| check(path))
            }
            DdlStmt::TruncateTable(path) if self.local_temporary_path(path) => check(path),
            _ => Ok(()),
        }
    }

    /// Whether Go `DDLExec.Next` returns before `sessiontxn.NewTxnInStmt`
    /// for `stmt`, keeping the user's transaction: a LOCAL temporary CREATE,
    /// any `DROP TEMPORARY TABLE`, and a DROP of LOCAL temporary tables only.
    fn ddl_preserves_transaction(&self, stmt: &Stmt) -> bool {
        matches!(stmt, Stmt::Ddl(ddl) if self.ddl_exec_next(ddl).returns_before_new_txn())
    }

    /// Go `DDLExec.Next` for the DDL the session answers: a LOCAL temporary
    /// table's and the refusals of the DDL one cannot take. `None` for a job, which the session's node
    /// runs. The caller has already ended the transaction where `Next`
    /// calls `NewTxnInStmt` (see [`Self::ddl_preserves_transaction`]).
    fn ddl_exec(&mut self, stmt: &Stmt) -> Result<Option<crate::StmtOutput>, DriverError> {
        let Stmt::Ddl(ddl) = stmt else {
            return Ok(None);
        };
        match self.ddl_exec_next(ddl) {
            DdlExecNext::CreateSessionTemporaryTable(create) => {
                self.create_session_temporary_table(create)?;
            }
            DdlExecNext::DropTemporaryNonLocal { names, if_exists } => {
                let current_db = self.session_vars().current_db.clone();
                let names = names
                    .iter()
                    .map(|path| {
                        tidb_infoschema::split_table_path_pub(path, &current_db)
                            .map(|(schema, name)| format!("{schema}.{name}"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let error = DriverError::from(
                    tidb_infoschema::infoschema_errors::ERR_TABLE_DROP_EXISTS
                        .gen_with_stack_by_args(&[(names.join(",")).into()]),
                );
                if !if_exists {
                    return Err(error);
                }
                self.append_suppressed(error);
            }
            DdlExecNext::DropLocalTemporaryTables(local) => {
                self.drop_local_temporary_tables(&local)?;
            }
            DdlExecNext::TruncateLocalTemporaryTable(path) => {
                let current_db = self.session_vars().current_db.clone();
                let (schema, table) =
                    tidb_infoschema::split_table_path_pub(path, &current_db)?;
                tidb_temptable::get_temporary_table_ddl(self)
                    .truncate_local_temporary_table(schema, table)?;
            }
            DdlExecNext::UnsupportedLocalTempTableDdl(statement) => {
                return Err(DriverError::from(
                    tidb_dbterror::ERR_UNSUPPORTED_LOCAL_TEMP_TABLE_DDL
                        .gen_with_stack_by_args(&[(statement).into()]),
                ));
            }
            DdlExecNext::DropTableJob { .. } => return Ok(None),
            DdlExecNext::Job => return Ok(None),
        }
        Ok(Some(crate::StmtOutput::Affected(0)))
    }

    /// Go `DDLExec.dropLocalTemporaryTables`.
    fn drop_local_temporary_tables(
        &mut self,
        local: &[tidb_ast::NamePath],
    ) -> Result<(), DriverError> {
        let current_db = self.session_vars().current_db.clone();
        for path in local {
            let (schema, name) = tidb_infoschema::split_table_path_pub(path, &current_db)?;
            tidb_temptable::get_temporary_table_ddl(self)
                .drop_local_temporary_table(schema, name)?;
        }
        Ok(())
    }

    /// Go `DDLExec.createSessionTemporaryTable`.
    fn create_session_temporary_table(
        &mut self,
        create: &tidb_ast::CreateTableStmt,
    ) -> Result<(), DriverError> {
        let current_db = self.session_vars().current_db.clone();
        let (schema, table) =
            tidb_infoschema::split_table_path_pub(&create.name, &current_db)?;
        let info_schema = self.session_info_schema().ok_or_else(|| {
            DriverError::unsupported("a LOCAL temporary table needs the session's infoschema")
        })?;
        // Go's preprocessor resolves the LIKE source first.
        let like = match &create.like_table {
            Some(source) => {
                let (source_schema, source_table) =
                    tidb_infoschema::split_table_path_pub(source, &current_db)?;
                let source = tidb_ddl::cluster_ddl::create_object::resolve_like_source(
                    &info_schema,
                    source_schema,
                    source_table,
                )
                .map_err(|error| temporary_table_ddl_error(&error))?;
                Some((source_schema, source))
            }
            None => None,
        };
        let like = like
            .as_ref()
            .map(|(source_schema, source)| (*source_schema, source.read()));
        let Some(database) = info_schema.schema_by_name(schema) else {
            return Err(DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(schema.to_owned()).into()]),
            ));
        };
        if self.has_local_temporary_table(schema, table) {
            let exists = DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                    .gen_with_stack_by_args(&[(format!("{schema}.{table}")).into()]),
            );
            if create.if_not_exists {
                self.append_suppressed(exists);
                return Ok(());
            }
            return Err(exists);
        }
        let ctx = self.ddl_statement_context();
        let mut warnings = Vec::new();
        let built = tidb_ddl::cluster_ddl::create_object::build_session_temporary_table_info(
            &database.read(),
            create,
            table,
            like.as_ref().map(|(source_schema, source)| (*source_schema, &**source)),
            &ctx,
            &mut warnings,
        );
        // What the build warned about (a discarded CHECK, a LINEAR
        // partitioning, a truncated key part), in the order it filed them.
        self.drain_eval_warnings(&ctx);
        let info = built.map_err(|error| temporary_table_ddl_error(&error))?;
        for warning in warnings {
            self.append_sql_warning(warning);
        }
        let database = database.read().clone();
        tidb_temptable::get_temporary_table_ddl(self).create_local_temporary_table(&database, info)
    }
}

/// Where Go `DDLExec.Next` takes one DDL statement.
pub enum DdlExecNext<'a> {
    /// Before `NewTxnInStmt`: `createSessionTemporaryTable`.
    CreateSessionTemporaryTable(&'a tidb_ast::CreateTableStmt),
    /// Before `NewTxnInStmt`: a `DROP TEMPORARY TABLE` that names tables
    /// which are not the session's LOCAL temporary ones. They are one
    /// `ErrTableDropExists` (a Note under `IF EXISTS`), and nothing is
    /// dropped.
    DropTemporaryNonLocal {
        /// The tables the statement names, as written.
        names: Vec<tidb_ast::NamePath>,
        /// `IF EXISTS`.
        if_exists: bool,
    },
    /// Before `NewTxnInStmt`: a DROP naming only LOCAL temporary tables,
    /// which `dropLocalTemporaryTables` drops without a job.
    DropLocalTemporaryTables(Vec<tidb_ast::NamePath>),
    /// After `NewTxnInStmt`: `executeTruncateTable` of a LOCAL temporary
    /// table, `TruncateLocalTemporaryTable`.
    TruncateLocalTemporaryTable(&'a [tidb_ast::Name]),
    /// After `NewTxnInStmt`: `ErrUnsupportedLocalTempTableDDL` naming the
    /// statement (`executeAlterTable`, `executeCreateIndex`,
    /// `executeDropIndex`, `executeRenameTable`).
    UnsupportedLocalTempTableDdl(&'static str),
    /// After `NewTxnInStmt`: the job drops `persistent` (the DROP without
    /// its LOCAL temporary tables), and once it succeeds
    /// `dropLocalTemporaryTables` drops `local`.
    DropTableJob {
        /// The DROP the job runs.
        persistent: tidb_ast::DropTableStmt,
        /// The LOCAL temporary tables dropped after it.
        local: Vec<tidb_ast::NamePath>,
    },
    /// After `NewTxnInStmt`: the DDL executor's, which runs the statement's
    /// job or changes the session's hypothetical indexes and TiFlash
    /// replicas.
    Job,
}

impl DdlExecNext<'_> {
    /// Whether `Next` returns before `sessiontxn.NewTxnInStmt`, which keeps
    /// the user's transaction open.
    pub fn returns_before_new_txn(&self) -> bool {
        matches!(
            self,
            Self::CreateSessionTemporaryTable(_)
                | Self::DropTemporaryNonLocal { .. }
                | Self::DropLocalTemporaryTables(_)
        )
    }
}

/// A DDL package error as the statement's error.
fn temporary_table_ddl_error(error: &tidb_ddl_build::plan_error::DdlPlanError) -> DriverError {
    DriverError::Mysql(tidb_terror::MysqlError::from_sql_error(
        error.to_sql_error(),
    ))
}

/// Go `ddl.Executor` for one parsed statement: publishes the change,
/// then brings the caller's own catalog up to it before answering.
///
/// The two halves are one method because a caller that published without
/// refreshing would answer the next statement from a catalog it knows to be
/// stale. `job_context` is what Go's submitter copies from the issuing
/// session into the job: the statement text (`Job.Query`), SQL mode and
/// `tidb_cdc_write_source`.
pub trait DdlService {
    /// Go `executor.AlterTableSetTiFlashReplica` for a database-level change.
    fn set_tiflash_replica(
        &self,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
        context: &StmtContext,
    ) -> Result<ClusterDdlReport, DriverError>;

    /// Go `executor.CreateView` with the preprocessed view definition.
    fn create_view(
        &self,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
        context: &StmtContext,
    ) -> Result<ClusterDdlReport, DriverError>;

    /// Go `executor.DoDDLJobWrapper`.
    fn do_ddl_job_wrapper(
        &self,
        context: &StmtContext,
        job: tidb_ddl::JobWrapper,
    ) -> Result<ClusterDdlReport, DriverError>;

    /// Go `DDLExec.Next` calling the DDL executor for the parsed statement.
    fn execute_ddl(
        &self,
        statement: &tidb_ast::Stmt,
        current_db: &str,
        job_context: &StmtContext,
    ) -> Result<ClusterDdlReport, DriverError>;

    /// Go's DDL executor entry refusals for a cached table
    /// (`ErrOptOnCacheTable`), against the latest schema the DDL holds.
    fn check_cached_table_ddl(
        &self,
        stmt: &tidb_ast::Stmt,
        current_db: &str,
    ) -> Result<(), DriverError>;

    /// Go `infoschema.GetTiFlashStoreCount(ctx.GetStore())`.
    fn tiflash_store_count(&self) -> Result<u64, String>;

    /// Go `store.Name()`: `TiKV`, or `mock-storage` for the embedded store.
    fn store_name(&self) -> &'static str {
        "TiKV"
    }

    /// Go master `executor.CreateMaterializedViewShadowTable`.
    fn create_materialized_view_shadow_table(
        &self,
        _schema_id: i64,
        _schema_name: &str,
        _shadow: tidb_model::TableInfo,
        _context: &StmtContext,
    ) -> Result<ClusterDdlReport, DriverError> {
        Err(DriverError::unsupported("materialized view complete out-of-place refresh"))
    }

    /// Go master `executor.DropMaterializedViewShadowTable`.
    fn drop_materialized_view_shadow_table(
        &self,
        _schema_name: &str,
        _shadow_name: &str,
        _context: &StmtContext,
    ) -> Result<ClusterDdlReport, DriverError> {
        Err(DriverError::unsupported("materialized view complete out-of-place refresh"))
    }

    /// Go master `executor.RefreshMaterializedViewCompleteOutOfPlaceCutover`.
    fn refresh_materialized_view_complete_out_of_place_cutover(
        &self,
        _schema_id: i64,
        _schema_name: &str,
        _view_name: &str,
        _args: tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
        _context: &StmtContext,
    ) -> Result<ClusterDdlReport, DriverError> {
        Err(DriverError::unsupported("materialized view complete out-of-place refresh"))
    }

    /// Go `ddl.CancelJobs` / `PauseJobs` / `ResumeJobs` on a system session
    /// (`CommandDDLJobsExec.Open`'s `GetSysSession`): one error per id,
    /// `None` where the command succeeded.
    ///
    /// # Errors
    ///
    /// The command's transaction error.
    fn command_ddl_jobs(
        &self,
        kind: tidb_ast::AdminDdlJobControlKind,
        job_ids: &[i64],
    ) -> Result<Vec<Option<String>>, DriverError> {
        let _ = kind;
        Ok(crate::admin::ddl_jobs_not_found(job_ids))
    }

    /// Go `AlterDDLJobExec.Open` on a system session (`GetSysSession`). A
    /// session without the domain's DDL finds no job, as Go's executor does
    /// in an empty `mysql.tidb_ddl_job`.
    ///
    /// # Errors
    ///
    /// Go `processAlterDDLJobConfig`'s error.
    fn alter_ddl_job(
        &self,
        plan: &tidb_planner::common_plans::AlterDdlJob,
    ) -> Result<(), DriverError> {
        Err(DriverError::Mysql(crate::operate_ddl_jobs::ddl_job_not_running(plan.job_id)))
    }
}

/// The session state Go's `DDLExec.Next` reads and writes around the DDL
/// executor's call.
pub trait DdlExecSession {
    /// The session's table-lock change a statement makes once its job ran.
    type LockEffect;
    /// The session's current database.
    fn current_database(&self) -> &str;
    /// Go `DDLExec.Next`'s checks of the names the statement refers to.
    ///
    /// # Errors
    ///
    /// The first refused reference.
    fn validate_executor_ddl_references(&mut self, parsed: &Stmt) -> Result<(), DriverError>;
    /// The table-lock change `parsed` makes once its job ran.
    fn cluster_executor_lock_effect(&self, parsed: &Stmt) -> Self::LockEffect;
    /// Applies a lock change after the job (`created_id` is the created table's).
    fn finish_cluster_ddl_lock_effect(&mut self, effect: Self::LockEffect, created_id: Option<i64>);
    /// Go `BuildContext` for the statement's DDL executor methods.
    fn ddl_statement_context(&self) -> crate::StmtContext;
    /// The constant-folding warnings the build stashed, onto the statement.
    fn drain_fold_stash(&mut self);
    /// Go `SessionVars.LastDDLInfo`.
    fn record_last_ddl_info(&mut self, query: &str, seq_num: u64);
    /// Appends one warning to the statement.
    fn append_sql_warning(&mut self, warning: tidb_context::SqlWarn);
    /// Go `sessionVars.CurrentDB = ""` after a dropped current database.
    fn deselect_database(&mut self);
    /// Go `SessionVars.SetSystemVar`.
    ///
    /// # Errors
    ///
    /// The variable's refusal.
    fn set_system_var(&mut self, name: &str, value: String) -> Result<(), DriverError>;
    /// Go `addHypoIndexIntoCtx` / `dropHypoIndexFromCtx`'s result.
    fn set_hypo_indexes(&mut self, indexes: tidb_variable::hypo_index::HypoIndexes);
    /// Go `setHypoTiFlashReplica`.
    fn set_hypo_tiflash_replica(&mut self, schema: &str, table: &str, add: bool);

    /// Go `DDLExec.Next`: the statement calls its DDL executor method
    /// after `NewTxnInStmt`, with the session context carried through the job.
    fn run_executor_statement(
        &mut self,
        sql: &str,
        parsed: &tidb_ast::Stmt,
        service: &dyn DdlService,
    ) -> Result<Option<i64>, DriverError> {
        let current_db = self.current_database().to_owned();
        self.run_executor_call(sql, parsed, service, |service, context| {
            service.execute_ddl(parsed, &current_db, context)
        })
    }

    /// Go `executor.ModifySchemaSetTiFlashReplica` calling its per-table method.
    fn run_set_tiflash_replica(
        &mut self,
        sql: &str,
        parsed: &tidb_ast::Stmt,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
        service: &dyn DdlService,
    ) -> Result<Option<i64>, DriverError> {
        self.run_executor_call(sql, parsed, service, |service, context| {
            service.set_tiflash_replica(schema, table, count, labels, context)
        })
    }

    /// Go `DDLExec.executeCreateView` calling the owning DDL method.
    fn run_create_view(
        &mut self,
        sql: &str,
        parsed: &tidb_ast::Stmt,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
        service: &dyn DdlService,
    ) -> Result<Option<i64>, DriverError> {
        self.run_executor_call(sql, parsed, service, |service, context| {
            service.create_view(schema, name, or_replace, info, context)
        })
    }

    /// Go `executor.DoDDLJobWrapper` with the statement's session effects.
    fn run_ddl_job_wrapper(
        &mut self,
        sql: &str,
        parsed: &tidb_ast::Stmt,
        job: tidb_ddl::JobWrapper,
        service: &dyn DdlService,
    ) -> Result<Option<i64>, DriverError> {
        self.run_executor_call(sql, parsed, service, |service, context| {
            service.do_ddl_job_wrapper(context, job)
        })
    }

    /// Go `DDLExec.Next`: common context and session effects around an executor call.
    fn run_executor_call(
        &mut self,
        sql: &str,
        parsed: &tidb_ast::Stmt,
        service: &dyn DdlService,
        execute: impl FnOnce(&dyn DdlService, &StmtContext) -> Result<ClusterDdlReport, DriverError>,
    ) -> Result<Option<i64>, DriverError> {
        let drop_database = match parsed {
            tidb_ast::Stmt::Ddl(ddl) => match &**ddl {
                tidb_ast::DdlStmt::DropDatabase { name, .. } => Some(name.as_str()),
                _ => None,
            },
            _ => None,
        };
        if drop_database.is_some_and(|name| name.go_lower_eq("mysql")) {
            return Err(DriverError::from(
                tidb_dbterror::ERR_FORBIDDEN_DDL
                    .gen_with_stack("Drop 'mysql' database is forbidden".to_owned()),
            ));
        }
        service.check_cached_table_ddl(parsed, self.current_database())?;
        self.validate_executor_ddl_references(parsed)?;
        let lock_effect = self.cluster_executor_lock_effect(parsed);
        let context = self.ddl_statement_context().with_ddl_query(sql);
        let report = execute(service, &context);
        self.finish_ddl_statement_context(&context);
        self.drain_fold_stash();
        let (created_id, applied, warnings) = match report? {
            ClusterDdlReport::Applied {
                created_id,
                warnings,
                seq_num,
                ..
            } => (created_id, Some(seq_num), warnings),
            ClusterDdlReport::AlreadySatisfied { warnings, .. } => (None, None, warnings),
        };
        self.finish_cluster_ddl_lock_effect(lock_effect, created_id);
        if let Some(seq_num) = applied {
            self.record_last_ddl_info(sql, seq_num);
        }
        for warning in warnings {
            self.append_sql_warning(warning);
        }
        if drop_database.is_some_and(|name| self.current_database().go_lower_eq(name)) {
            self.deselect_database();
            self.set_system_var("character_set_database", tidb_mysql::DefaultCharset.to_owned())?;
            self.set_system_var("collation_database", tidb_mysql::DefaultCollationName.to_owned())?;
        }
        Ok(created_id)
    }

    /// Go `executor` changes the issuing statement's context while building its job.
    fn finish_ddl_statement_context(&mut self, job_context: &StmtContext) {
        // What the executor functions noted while building the job (Go's
        // `StmtCtx.AppendNote` as each runs) stays whether or not the
        // statement then fails.
        for warning in job_context.take_warnings() {
            self.append_sql_warning(warning);
        }
        // So do the hypothetical indexes and TiFlash replicas Go's
        // `addHypoIndexIntoCtx`, `dropHypoIndexFromCtx` and
        // `setHypoTiFlashReplica` wrote into `SessionVars`.
        if let Some(indexes) = job_context.take_hypo_indexes() {
            self.set_hypo_indexes(indexes);
        }
        for (schema, table, add) in job_context.take_hypo_tiflash_replicas() {
            self.set_hypo_tiflash_replica(&schema, &table, add);
        }
    }
}
