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

//! Transaction control on the session side: Go's `SessionVars.TxnCtx` (with
//! `InTxn`), the `SimpleExec` transaction statements (`executeBegin`,
//! `executeCommit`, `executeRollback`, `executeSavepoint`,
//! `executeReleaseSavepoint`, `pkg/executor/simple.go`) and the doors every
//! statement reaches the catalog through.
//!
//! The session owns no transaction. The store transaction is the store
//! session's ([`crate::txn_manager::TxnManager`], Go `LazyTxn` behind
//! `sessiontxn.TxnManager`), which the transaction statements reach through
//! [`TxnManagerOps`] as Go's executors reach `sessiontxn.GetTxnManager(sctx)`.

use tidb_goruntime::sync::MutexGuard;

use tidb_ast::{SessionStmt, Stmt};
use tidb_datatype::Datum;
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use tidb_store_driver_txn::cluster_storage::BufferCheckpoint;
use tidb_driver_error::DriverError;
use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt as _;
use tidb_infoschema::SessionExtendedInfoSchema;

use crate::txn_mode_for_begin;
use tidb_log::{Field, Value};
use tidb_metrics::ttl::TTL_INSERT_ROWS_COUNT;
use crate::{Session, SessionTxnMode};

/// A persisted schema image and the storage authority's retained timestamp guard.
pub struct HistoricalRead {
    /// The schema at the read timestamp.
    pub catalog: SessionExtendedInfoSchema,
    /// Go's stale-read `sctx.Txn()`: the store the historical catalog's
    /// tables read through.
    pub store: Box<dyn tidb_kv::storage::TableStorage>,
    /// Keeps the read timestamp from GC while the read is in use.
    pub timestamp_hold: std::sync::Arc<dyn Send + Sync>,
}

/// Domain/storage callback shared by explicit and one-statement historical reads.
pub type HistoricalReadProvider =
    dyn Fn(u64, &str, Option<&SessionExtendedInfoSchema>) -> Result<HistoricalRead, DriverError> + Send + Sync;

/// A server's Go `sessionctx.Context.Txn(true)` for the running statement:
/// opens the statement's (lazily activated) transaction, which publishes its
/// start timestamp to the session's `CurrentTso`.
pub type StatementTxnActivator = dyn Fn() -> Result<(), tidb_kv::storage::StorageError> + Send + Sync;

/// Go `kv.Storage.GetMinSafeTS(txnScope)`.
pub type MinSafeTsProvider = dyn Fn(&str) -> u64 + Send + Sync;

/// Go `GetOracle().GetStaleTimestamp(ctx, oracle.GlobalTxnScope, 0)`.
pub type StaleTimestampProvider = dyn Fn() -> Result<u64, String> + Send + Sync;

/// SET-time validation and schema loading, without replacing the active row snapshot.
pub type SnapshotSchemaProvider =
    dyn Fn(u64, &str, bool) -> Result<SessionExtendedInfoSchema, DriverError> + Send + Sync;

/// Go `SessionVars.TxnCtx` of the open transaction; `Some` is Go's `InTxn`.
///
/// It holds the transaction's context and none of its data: the rows a
/// transaction writes are staged in the store session's `MutationBuffer`, and
/// its reads go through the statement's snapshot.
pub(crate) struct TxnCtx {
    /// Go `TransactionContext.LockExpire`, shared with the client TTL manager.
    pub(crate) lock_expire: std::sync::Arc<std::sync::atomic::AtomicU32>,
    /// The mode the transaction opened in, resolved from the `BEGIN` keyword
    /// and `@@tidb_txn_mode` exactly as Go resolves it (`TxnCtx.IsPessimistic`).
    mode: SessionTxnMode,
    /// Go `TxnCtx.Isolation`: a later `SET SESSION` affects the next
    /// transaction, not this one's provider or missing-key lock policy.
    isolation: std::borrow::Cow<'static, str>,
    /// Go `StalenessTxnContextProvider`: the as-of timestamp, which is also
    /// the transaction's `StartTS`, and the historical schema and timestamp
    /// hold every statement of the transaction reads (`TxnCtx.InfoSchema`).
    pub(crate) stale: Option<(u64, HistoricalRead)>,
    /// The transaction's savepoint stack, oldest first -- Go
    /// `TxnCtx.Savepoints` (`pkg/sessionctx/variable/session.go`).
    savepoints: tidb_variable::savepoints::SavepointStack<Savepoint>,
    /// Go `EnterNewTxnWithBeginStmt`: a `BEGIN` opened the transaction, and
    /// whether it said `WITH CAUSAL CONSISTENCY ONLY` (the provider's
    /// `causalConsistencyOnly`); `None` for one a statement opened.
    begin_stmt: Option<bool>,
    /// Go `TxnCtx.IsStaleness`: a staleness provider's transaction (`AS OF`,
    /// `READ ONLY AS OF`, `tidb_read_staleness`, `tidb_txn_read_ts`), not a
    /// `tidb_snapshot` read.
    pub(crate) is_staleness: bool,
    /// Go `TxnCtx.RedactDiagnostics`: a statement of the transaction read a
    /// masked column, so the data values in the diagnostics of every later
    /// one are redacted until the transaction ends.
    pub(crate) redact_diagnostics: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl TxnCtx {
    pub(crate) const fn is_stale_read(&self) -> bool {
        self.stale.is_some()
    }
}

/// The store half of the transaction statements: Go
/// `sessiontxn.GetTxnManager(sctx)` as the `SimpleExec` arms reach it. The
/// store session implements it over its `TxnManager`.
pub trait TxnManagerOps {
    /// Go `CommitTxn` of the store transaction (`session.go:982`), under its
    /// `session.CommitTxn` / `doCommitWithRetry` regions.
    fn commit_txn(&mut self, session: &mut Session) -> Result<(), DriverError>;
    /// Go `RollbackTxn` (`session.go:1022`): the store transaction, entered
    /// or pending, and every write it staged are dropped.
    fn rollback_txn(&mut self, session: &mut Session) -> Result<(), DriverError>;
    /// Go `EnterNewTxn(EnterNewTxnWithBeginStmt)`: the transaction activates
    /// at once (`OnInitialize`'s `activeNow`, `isolation/base.go:88`), with
    /// the latest schema (`GetSnapshotInfoSchema(startTS)`).
    fn enter_new_txn_with_begin(&mut self, session: &mut Session) -> Result<(), DriverError>;
    /// Go `executeSavepoint`'s `Txn(true)` and `GetMemBuffer().Checkpoint()`:
    /// activates a pending `autocommit = 0` transaction and marks its
    /// membuffer. `None` when no transaction is open (autocommit).
    fn savepoint_checkpoint(
        &mut self,
        session: &mut Session,
    ) -> Result<Option<BufferCheckpoint>, DriverError>;
    /// Go `RollbackMemDBToCheckpoint`.
    fn rollback_to_checkpoint(&mut self, checkpoint: &BufferCheckpoint);
    /// Go `txn.Valid()` in `executeRollback`: whether the open transaction
    /// is active, whether it is pessimistic and when it was created.
    fn valid_txn(&self) -> Option<(bool, std::time::Instant)>;
}

/// The driver error `error` was rendered from, when its client-visible code
/// and message are still that error's own (a caller that reworded the
/// message has made the cause stale).
pub(crate) fn driver_cause(error: &SqlQueryError) -> Option<&DriverError> {
    let cause = error.cause_of::<DriverError>()?;
    let rendered = cause.clone().to_mysql_error();
    (rendered.code == error.code && rendered.message == error.message).then_some(cause)
}

/// A store-session error as a driver error, its typed cause (Go
/// `errors.Cause`) kept when it has one.
pub(crate) fn driver_error_of(error: SqlQueryError) -> DriverError {
    if let Some(cause) = driver_cause(&error) {
        // The carrier keeps every annotation, the cause's own included.
        return match cause.clone() {
            DriverError::Mysql(mysql) => DriverError::Mysql(mysql.with_annotation(error.annotation)),
            cause => cause,
        };
    }
    DriverError::Mysql(error.into())
}

/// One entry of a transaction's savepoint stack: Go `SavepointRecord`.
///
/// Kept even after a `ROLLBACK TO` restores from it, because Go's
/// `RollbackToSavepoint` truncates the stack to `[:idx+1]` -- the named
/// savepoint SURVIVES its own rollback and can be rolled back to again.
pub(crate) struct Savepoint {
    /// Go `MemDBCheckpoint`: the store transaction's membuffer position, which
    /// `RollbackMemDBToCheckpoint` truncates back to. `None` for a transaction
    /// no store transaction backs (a stale read).
    buffer: Option<BufferCheckpoint>,
    /// The written rows' part of Go's `TxnCtx` alongside the row checkpoint.
    txn_writes: tidb_variable::table_delta::TxnWritesSavepoint,
}

/// The session's LOCAL temporary tables while they are OFF the catalog, and
/// the two moves that put them on and take them back.
///
/// Go does this in two pieces, both per statement:
///
/// * `temptable.AttachLocalTemporaryTableInfoSchema` wraps the statement's
///   infoschema so `TableByName` finds a LOCAL temporary table before the
///   shared one of the same name;
/// * `temptable.SessionSnapshotInterceptor` routes reads of a temporary
///   table's key range away from TiKV and into the session's own membuffer,
///   for which the session publishes which ids are temporary.
///
/// A GLOBAL temporary table's `TableInfo` is shared and stays where it is;
/// its transaction state (allocator, size) is `TxnCtx.TemporaryTables`,
/// which the table reaches through its mutate context.
struct TemporaryTableOverlay {
    local: Vec<(String, String, tidb_table::tables::TableCommon)>,
}

impl TemporaryTableOverlay {
    /// Attaches the overlay to `catalog`, runs `body`, and takes the overlay
    /// back.
    ///
    /// A PANIC inside `body` leaves the overlay attached, which is safe only
    /// because of what a panic already costs here: on the shared-catalog path
    /// the mutex is poisoned and every later statement is refused with
    /// `CatalogPoisoned`, and on the transaction path the catalog being
    /// mutated is the transaction's private copy, which is dropped. Neither
    /// leaves a temporary table visible to another session.
    fn run<T>(
        &mut self,
        catalog: &mut SessionExtendedInfoSchema,
        temporary: &crate::temptable::SessionTemporaryTables,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        let mut kinds: std::collections::HashMap<i64, tidb_model::TempTableType> = self
            .local
            .iter()
            .map(|(_, _, table)| (table.table_id(), tidb_model::TempTableType::LOCAL))
            .collect();
        catalog.attach_local_temporary_table_info_schema(std::mem::take(&mut self.local));
        global_temporary_kinds(catalog, &mut kinds);
        temporary.publish(kinds);
        let value = body(catalog);
        self.local = catalog.detach_local_temporary_table_info_schema();
        value
    }
}

/// Adds every GLOBAL temporary table's id to `kinds`.
///
/// Memoized walk (Go answers this from `temptable`'s session map, not by
/// iterating infoschema).
fn global_temporary_kinds(
    catalog: &SessionExtendedInfoSchema,
    kinds: &mut std::collections::HashMap<i64, tidb_model::TempTableType>,
) {
    for (database, name) in catalog.global_temporary_table_ids_memo() {
        if let Some((_, table)) = catalog.table_info_by_name(database, name) {
            kinds.insert(table.read().id, tidb_model::TempTableType::GLOBAL);
        }
    }
}

/// Runs a statement for a session that owns no LOCAL temporary tables,
/// returning the overlay when the statement creates its first one.
///
/// The metadata-version check keeps the ordinary OLTP path at one memoized
/// GLOBAL-table check: row statements cannot create temporary metadata, so
/// they do not need the post-statement catalog sweep.
fn run_discovering_temporary_overlay<T>(
    catalog: &mut SessionExtendedInfoSchema,
    temporary: &crate::temptable::SessionTemporaryTables,
    body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
) -> (Result<T, DriverError>, Option<TemporaryTableOverlay>) {
    if !catalog.global_temporary_table_ids_memo().is_empty() {
        let mut overlay = TemporaryTableOverlay { local: Vec::new() };
        let value = overlay.run(catalog, temporary, body);
        let discovered = (!overlay.local.is_empty()).then_some(overlay);
        return (value, discovered);
    }

    let metadata_version = catalog.metadata_version();
    let value = body(catalog);
    if catalog.metadata_version() == metadata_version {
        return (value, None);
    }

    // A metadata-changing statement may have created the session's first
    // LOCAL or GLOBAL temporary table. Detach it exactly as the ordinary
    // overlay path would have done around the statement.
    let mut kinds = std::collections::HashMap::new();
    global_temporary_kinds(catalog, &mut kinds);
    let overlay = TemporaryTableOverlay {
        local: catalog.detach_local_temporary_table_info_schema(),
    };
    kinds.extend(
        overlay
            .local
            .iter()
            .map(|(_, _, table)| (table.table_id(), tidb_model::TempTableType::LOCAL)),
    );
    temporary.publish(kinds);
    let discovered = (!overlay.local.is_empty()).then_some(overlay);
    (value, discovered)
}

/// Go `serverStatus2Str` over the two status bits this tier owns, in Go's
/// `ascServerStatus` order.
#[must_use]
pub(crate) const fn server_status_2_str_static(in_trans: bool, autocommit: bool) -> &'static str {
    match (in_trans, autocommit) {
        (true, true) => "in transaction; autocommit",
        (true, false) => "in transaction",
        (false, true) => "autocommit",
        (false, false) => "",
    }
}

impl Session {
    /// Go `SessionVars.IsAutocommit()`: whether each statement stands on its
    /// own, or joins a transaction the session keeps open for it.
    ///
    /// Public because a front end over cluster storage has to open the same
    /// transaction this session will: `SET autocommit = 0` opens one with no
    /// `BEGIN` keyword for anyone to route on, so the variable itself is the
    /// only thing there is to ask, and asking the session keeps it the ONE
    /// answer rather than a second copy that can disagree.
    #[must_use]
    pub fn is_autocommit(&self) -> bool {
        self.vars.is_autocommit()
    }

    /// The session half of Go's lazy `autocommit = 0` transaction: a
    /// statement that reads or writes data activates the pending transaction
    /// the store session entered for it (`PrepareTxnCtx`), and Go's
    /// `ActivateTxn` then sets `InTxn` (`isolation/base.go:322`), so a later
    /// `ROLLBACK` can discard it. `BEGIN` opens one explicitly; this only
    /// covers the statements that would otherwise have none.
    pub(crate) fn begin_implicit_transaction(&mut self) -> Result<(), DriverError> {
        // Go's condition: `!IsAutocommit() && SnapshotTS == 0`; a read under
        // `tidb_snapshot` activates no transaction of the session's.
        if self.txn_ctx.is_some() || self.is_autocommit() || self.vars.snapshot_ts() != 0 {
            return Ok(());
        }
        let mode = self.resolve_begin_txn_mode(tidb_ast::TransactionMode::Default);
        self.open_txn_ctx(mode, None);
        Ok(())
    }

    /// Ends the session's transaction context: Go `SetInTxn(false)` with it.
    fn take_txn_ctx(&mut self) -> Option<TxnCtx> {
        self.vars.set_in_txn(false);
        self.txn_ctx.take()
    }

    /// Whether a transaction is open (Go `SessionVars.InTxn`, the wire's
    /// `SERVER_STATUS_IN_TRANS`).
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        self.txn_ctx.is_some()
    }

    /// Go's `ServerStatusInTrans` bit as the status word carries it: set by
    /// `BEGIN` (`EnterNewTxnWithBeginStmt`), and for the pending transaction
    /// an autocommit-off statement enters (`PrepareTxnCtx`) only once it
    /// activates (`ActivateTxn`'s `SetInTxn(true)`), so a statement that
    /// reads no data leaves it clear.
    #[must_use]
    pub fn server_status_in_trans(&self) -> bool {
        self.txn_ctx
            .as_ref()
            .is_some_and(|txn| txn.begin_stmt.is_some() || self.current_tso().value() != 0)
    }

    /// Go `doCommitWithRetry`'s deferred
    /// `SetTxnIsolationLevelOneShotStateForNextTxn`: every `CommitTxn` -- a
    /// `COMMIT`, an implicit commit, an autocommit statement's, with or
    /// without a valid transaction -- moves `SET TRANSACTION`'s level on.
    pub fn set_txn_isolation_level_one_shot_state_for_next_txn(&mut self) {
        self.statement_committed_txn = true;
        self.vars
            .set_txn_isolation_level_one_shot_state_for_next_txn();
    }

    /// Go keeps an ended transaction's `TxnCtx` until the next statement
    /// builds a new one, so the statement that ended it still finishes with
    /// that context: its slow log carries the transaction's start timestamp
    /// (`FinishExecuteStmt(origTxnCtx.StartTS, ...)`) and `IsExplicitTxn`.
    fn record_statement_ended_txn(&mut self) {
        if self.statement_ended_txn_start_ts.is_none() {
            self.statement_ended_txn_start_ts =
                Some(u64::try_from(self.vars.current_tso.value()).unwrap_or(0));
        }
    }

    /// Go `TxnCtx.StartTS` of the transaction now ending.
    pub(crate) fn txn_ctx_start_ts(&self) -> u64 {
        u64::try_from(self.vars.current_tso.value()).unwrap_or(0)
    }

    /// Go SessionVars.ConstraintCheckInPlacePessimistic, read live per statement.
    pub fn pessimistic_constraint_check_in_place(&self) -> bool {
        self.vars.constraint_check_in_place_pessimistic()
    }

    /// The mode the open transaction runs in, if one is open (Go
    /// `TxnCtx.IsPessimistic`).
    #[must_use]
    pub fn txn_mode(&self) -> Option<SessionTxnMode> {
        self.txn_ctx.as_ref().map(|txn| txn.mode)
    }

    /// Go `TxnCtx.Isolation` of the open transaction, else
    /// `IsolationLevelForNewTxn`: the level `newProviderWithRequest` picks a
    /// pessimistic provider by.
    pub fn isolation_for_provider(&self) -> std::borrow::Cow<'static, str> {
        self.txn_ctx.as_ref().map_or_else(
            || self.vars.isolation_level_for_new_txn(self.in_transaction()),
            |txn| txn.isolation.clone(),
        )
    }

    /// Whether locking reads must acquire only existing keys after reading.
    /// This is Go's IsIsolation(ReadCommitted) decision, retained by the
    /// open transaction. Before a lazy transaction starts, use its setting.
    /// Go `SessionVars.IsIsolation(ast.ReadCommitted)` for the transaction
    /// in force (or, before one starts, the session's setting).
    #[must_use]
    pub fn is_read_committed(&self) -> bool {
        self.read_committed_locking()
    }

    pub(crate) fn read_committed_locking(&self) -> bool {
        self.is_isolation("READ-COMMITTED")
    }

    /// Go `SessionVars.IsIsolation`: the open transaction's level
    /// (`TxnCtx.Isolation`), else a waiting `SET TRANSACTION` level, else
    /// `transaction_isolation`.
    pub(crate) fn is_isolation(&self, isolation: &str) -> bool {
        // Go: `if s.TxnCtx.Isolation != ""`; a transaction that never set
        // its level (a stale read's) falls through like no transaction.
        if let Some(txn) = self.txn_ctx.as_ref().filter(|txn| !txn.isolation.is_empty()) {
            return txn.isolation.eq_ignore_ascii_case(isolation);
        }
        match self.vars.txn_isolation_level_one_shot_in_use() {
            Some(level) => level.eq_ignore_ascii_case(isolation),
            None => self
                .vars
                .system_value("transaction_isolation")
                .is_ok_and(|value| value.eq_ignore_ascii_case(isolation)),
        }
    }

    /// Go `TxnCtx.IsPessimistic` for the running statement: an explicit or
    /// `autocommit = 0` pessimistic transaction, or the autocommit
    /// statement's implicit transaction when `decideTxnMode` chose
    /// pessimistic (see [`Self::set_autocommit_pessimistic_statement`]).
    pub fn statement_is_pessimistic(&self) -> bool {
        ((!self.is_autocommit() || self.in_transaction())
            && self.statement_txn_mode().is_pessimistic())
            || self.autocommit_pessimistic_statement
    }

    /// Go `decideTxnMode` at `PrepareTxnCtx`: an autocommit statement's
    /// implicit transaction is pessimistic under `pessimistic-auto-commit`
    /// for an INSERT / UPDATE / DELETE, seen through EXECUTE and EXPLAIN
    /// (`isDMLStatement`). The answer stands until the next statement, as
    /// Go's `TxnCtx` does.
    pub(crate) fn decide_autocommit_statement_txn_mode(&mut self, stmt: &Stmt) {
        let pessimistic = !self.in_transaction()
            && self.is_autocommit()
            && !self.vars.restricted_sql
            && crate::txn_mode::decide_txn_mode(crate::txn_mode::StatementTxnModeInputs {
                txn_mode_var: self.vars.txn_mode().as_str(),
                retrying: false,
                autocommit: true,
                pessimistic_auto_commit: tidb_config::config_tree::config::get_global_config()
                    .pessimistic_txn
                    .pessimistic_auto_commit
                    .load(),
                is_dml: !self.vars.bulk_dml_enabled() && self.is_pessimistic_auto_commit_dml(stmt),
            })
            .is_pessimistic();
        self.autocommit_pessimistic_statement = pessimistic;
    }

    /// Go `session.isDMLStatement`.
    fn is_pessimistic_auto_commit_dml(&self, stmt: &Stmt) -> bool {
        match stmt {
            Stmt::Dml(dml) => matches!(
                dml.as_ref(),
                tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
            ),
            Stmt::Admin(admin) => match admin.as_ref() {
                tidb_ast::AdminStmt::Explain(explain) => {
                    explain.statement().is_some_and(|inner| self.is_pessimistic_auto_commit_dml(inner))
                }
                _ => false,
            },
            Stmt::Session(control) => match control.as_ref() {
                SessionStmt::Execute { name, .. } => self
                    .prepared_statements
                    .get(name)
                    .is_some_and(|prepared| self.is_pessimistic_auto_commit_dml(prepared.ast.statement())),
                _ => false,
            },
            _ => false,
        }
    }

    /// Records that the storage owner runs this autocommit statement in a
    /// pessimistic implicit transaction (Go `decideTxnMode`), so its point
    /// plans carry `Lock` as Go's `tryUpdatePointPlan` sets it.
    pub fn set_autocommit_pessimistic_statement(&mut self, pessimistic: bool) {
        self.autocommit_pessimistic_statement = pessimistic;
    }

    /// The transaction mode a statement will use, including autocommit.
    ///
    /// Go's `optimizeDupKeyCheckForNormalInsert` asks the transaction returned
    /// by `Txn(true)`, so an autocommit statement still observes the session's
    /// `@@tidb_txn_mode` default before that implicit transaction is materialized.
    /// Explicit `BEGIN <mode>` continues to win over the variable.
    #[must_use]
    pub fn statement_txn_mode(&self) -> SessionTxnMode {
        self.txn_mode()
            .unwrap_or_else(|| self.resolve_begin_txn_mode(tidb_ast::TransactionMode::Default))
    }

    /// Go `NewTxn`'s fresh `TxnCtx`: the context of a transaction the store
    /// session opens alongside it. The store transaction publishes its own
    /// `StartTS` (`@@tidb_current_ts`) and `TIDB_TRX` row when it activates.
    fn open_txn_ctx(&mut self, mode: SessionTxnMode, begin_stmt: Option<bool>) {
        // Go `txnManager.newProviderWithRequest` picks the provider from
        // `IsolationLevelForNewTxn`, which honors `SET TRANSACTION`.
        let isolation = self.vars.isolation_level_for_new_txn(self.in_transaction());
        // A fresh transaction gets a fresh, empty staged-write tracker --
        // Go's own membuffer is empty the moment a transaction activates.
        self.staged_writes = std::sync::Arc::default();
        self.vars.set_in_txn(true);
        self.txn_ctx = Some(TxnCtx {
            lock_expire: Default::default(),
            mode,
            isolation,
            stale: None,
            savepoints: tidb_variable::savepoints::SavepointStack::default(),
            begin_stmt,
            is_staleness: false,
            redact_diagnostics: Default::default(),
        });
    }

    /// Go `pkg/sessiontxn/failpoint.go`'s counters (`TsoRequestCount` and
    /// the others), which Go keeps as session values.
    #[must_use]
    pub fn tso_counters(&self) -> &std::sync::Arc<tidb_sessiontxn::failpoint::TsoCounters> {
        &self.tso_counters
    }

    /// Go `Session.SetValue(sessiontxn.AssertLockErr, nil)`.
    pub fn clear_assert_lock_errors(&mut self) { self.assert_lock_errors = None; }

    /// Go `Session.Value(sessiontxn.AssertLockErr)`.
    pub fn assert_lock_errors(&self) -> Option<&std::collections::BTreeMap<String, usize>> {
        self.assert_lock_errors.as_ref()
    }

    /// Go `SetValue(sessiontxn.AssertRecordsKey, nil)`.
    pub fn clear_assert_records(&mut self) {
        self.assert_records = None;
    }

    /// Go `Value(sessiontxn.AssertRecordsKey)`.
    pub fn assert_records(&self) -> Option<&std::collections::BTreeSet<String>> {
        self.assert_records.as_ref()
    }

    /// Go `SetValue(sessiontxn.AssertTxnInfoSchemaKey, is)`: the schema
    /// version the transaction manager must answer.
    pub fn set_assert_txn_info_schema(&mut self, version: Option<i64>) {
        self.assert_txn_info_schema = version;
    }

    /// Go `sessiontxn.RecordAssert(sctx, name, true)`.
    pub(crate) fn record_assert(&mut self, name: &str) {
        self.assert_records.get_or_insert_with(Default::default).insert(name.to_owned());
    }

    /// Go `sessiontxn.AssertTxnManagerInfoSchema(sctx, is)`: the
    /// transaction's information schema has `expected`'s version and the one
    /// the session expects (`AssertTxnInfoSchemaKey`); Go panics otherwise.
    pub(crate) fn assert_txn_manager_info_schema(&self, expected: Option<i64>) {
        let Ok(got) = self.txn_info_schema_version() else {
            return;
        };
        for expect in [expected, self.assert_txn_info_schema].into_iter().flatten() {
            assert_eq!(got, expect, "Txn schema version not match, expect:{expect}, got:{got}");
        }
    }

    /// Go `ExecStmt.RebuildPlan`'s `assertTxnManagerInRebuildPlan`. A
    /// retried statement is a write, which Go's preprocess finds no
    /// staleness in.
    pub(crate) fn assert_txn_manager_in_rebuild_plan(&mut self) {
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/assertTxnManagerInRebuildPlan", |_| {
            if let Some(is) = self.assert_txn_info_schema_after_retry.take() {
                self.assert_txn_info_schema = Some(is);
            }
            self.record_assert("assertTxnManagerInRebuildPlan");
            self.assert_txn_manager_info_schema(None);
            self.assert_stmt_staleness(false);
        });
    }

    /// Go `staleread.AssertStmtStaleness(sctx, expected)`: the statement's
    /// staleness, and a stale statement's transaction is the stale one
    /// (Go's `StalenessTxnContextProvider`, which sets `TxnCtx.IsStaleness`).
    pub(crate) fn assert_stmt_staleness(&self, expected: bool) {
        let actual = self.is_stmt_staleness();
        if actual != expected {
            panic!("stmtctx isStaleness wrong, expected:{expected}, got:{actual}");
        }
        if expected && !self.is_staleness_txn() {
            panic!("stale read should be StalenessTxnContextProvider but current provider is not");
        }
    }

    /// Go `Compiler.Compile`, `runStmt` and `ExecStmt.buildExecutor`'s
    /// checks for a statement that runs as a `SimpleExec` (transaction
    /// control).
    pub(crate) fn assert_simple_statement_path(&mut self) {
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/assertTxnManagerInCompile", |_| {
            self.record_assert("assertTxnManagerInCompile");
            self.assert_txn_manager_info_schema(None);
        });
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/session/assertTxnManagerInRunStmt", |_| {
            self.record_assert("assertTxnManagerInRunStmt");
            self.assert_txn_manager_info_schema(None);
        });
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/assertTxnManagerAfterBuildExecutor", |_| {
            self.record_assert("assertTxnManagerAfterBuildExecutor");
            self.assert_txn_manager_info_schema(None);
        });
    }

    /// Go `ExecStmt.handlePessimisticLockError` / `AddAssertEntranceForLockError`.
    pub(crate) fn record_pessimistic_lock_error(&mut self, code: u16) {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertPessimisticLockErr").is_none() { return; }
        // Go compares `kv.ErrWriteConflict` and `kv.ErrKeyExists`.
        let name = match code {
            tidb_errno::errcode::ErrWriteConflict => "errWriteConflict",
            tidb_errno::errcode::ErrDupEntry => "errDuplicateKey",
            _ => return,
        };
        *self.assert_lock_errors.get_or_insert_with(Default::default).entry(name.into()).or_default() += 1;
    }

    /// The `updateState` of Go `LazyTxn.Commit` and `Rollback`.
    pub(crate) fn update_transaction_state(&self, state: tidb_txninfo::txn_info::TxnRunningState) {
        if let Some(process) = &self.process {
            process.transaction_state(state);
        }
    }

    /// Go `SessionVars.ForeignKeyCheckInSharedLock`.
    pub(crate) fn foreign_key_check_in_shared_lock(&self) -> bool {
        self.vars.foreign_key_check_in_shared_lock()
    }

    /// Go `staleread.IsStmtStaleness`.
    pub fn is_stmt_staleness(&self) -> bool { self.statement_is_staleness }

    /// Go `SessionVars.TxnCtx.LockExpire`.
    pub fn txn_lock_expire(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicU32>> {
        self.txn_ctx.as_ref().map(|ctx| std::sync::Arc::clone(&ctx.lock_expire))
    }

    /// Go `session.checkTxnAborted`: only transaction-ending statements may proceed.
    pub(crate) fn check_txn_aborted(&self, stmt: &Stmt) -> Result<(), DriverError> {
        if self.txn_ctx.as_ref().is_none_or(|ctx| ctx.lock_expire.load(std::sync::atomic::Ordering::Acquire) == 0) {
            return Ok(());
        }
        // Go `isEndTxnStmt` recursively resolves SQL EXECUTE before classifying it.
        if let Stmt::Session(control) = stmt {
            if let SessionStmt::Execute { name, .. } = control.as_ref() {
                let prepared = self.prepared_statements.get(name).ok_or_else(|| DriverError::from(
                    tidb_plannererrors::ERR_STMT_NOT_FOUND.gen_with_stack_by_args(&[])))?;
                return self.check_txn_aborted(prepared.ast.statement());
            }
        }
        if matches!(stmt, Stmt::Session(control) if matches!(&**control, SessionStmt::Commit(_) | SessionStmt::Rollback { .. })) {
            return Ok(());
        }
        Err(tidb_kv::kv_errors::ERR_LOCK_EXPIRE.clone().into())
    }

    /// Go `SetOptionsOnTxnActive`'s `kv.GuaranteeLinearizability`: off under
    /// `tidb_guarantee_linearizability = OFF` or `WITH CAUSAL CONSISTENCY
    /// ONLY`; otherwise on unless the transaction is an autocommit statement's
    /// (its start timestamp already follows every earlier commit).
    pub(crate) fn guarantee_linearizability(&self) -> bool {
        let begin_stmt = self.txn_ctx.as_ref().and_then(|ctx| ctx.begin_stmt);
        if begin_stmt == Some(true)
            || !self.vars.guarantee_linearizability()
        {
            return false;
        }
        !self.is_autocommit() || self.vars.snapshot_ts() > 0 || begin_stmt.is_some()
    }

    /// Go `CalculateAsOfTsExpr` (`pkg/sessiontxn/staleread/util.go:41-86`),
    /// over this session's own expression engine.
    ///
    /// Order is Go's exactly: NULL refuses; the value as a TIMESTAMP(3) is
    /// tried first, and only then a raw TSO -- a positive integer or a string
    /// of digits. A raw TSO whose physical half is before 2013-01-01 refuses
    /// with Go's own message.
    pub(crate) fn calculate_as_of_ts_expr(&mut self, expr: &tidb_ast::Expr) -> Result<u64, DriverError> {
        // Go `SetStaleTSOProviderIfNotExist`: the statement's `NOW()` reads
        // the store's stale timestamp (`mockStaleReadTSO` in tests).
        if self.stale_tso_now.is_none() {
            let stale = match tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/staleread/mockStaleReadTSO") {
                Some(value) => Ok(value.int() as u64),
                None => self
                    .stale_timestamp_provider
                    .as_ref()
                    .map_or(Ok(0), |provider| provider()),
            };
            match stale {
                // Go `oracle.GetTimeFromTS`: the physical milliseconds.
                Ok(ts) if ts != 0 => self.stale_tso_now = Some((ts >> 18) as f64 / 1000.0),
                Ok(_) => {}
                // Go logs "get stale tso failed" and reads the wall clock.
                Err(error) => tidb_log::error("get stale tso failed", &[tidb_logutil::zap_error(&error)]),
            }
        }
        self.as_of_value_to_ts(expr)
    }

    /// The rest of Go `CalculateAsOfTsExpr`: the expression's value as a
    /// datetime, else as a raw TSO.
    pub(crate) fn as_of_value_to_ts(&mut self, expr: &tidb_ast::Expr) -> Result<u64, DriverError> {
        // 2013-01-01 00:00:00 UTC in milliseconds, Go's `minTSO` bound.
        const MIN_PHYSICAL_MS: i64 = 1_356_998_400_000;
        let as_of_error = |cause: &str| {
            DriverError::from(tidb_plannererrors::ERR_AS_OF.gen_with_stack_by_args(&[cause.to_owned().into()]))
        };
        let ctx = self.statement_context(false);
        let value = self.eval_ast_expr_with_plan_ctx(expr, &ctx);
        let converted = value.map(|value| {
            let datetime = as_datetime_ts(&value, &ctx);
            (value, datetime)
        });
        self.drain_eval_warnings(&ctx);
        let (value, datetime) = converted?;
        if matches!(value, Datum::Null) {
            return Err(as_of_error("as of timestamp cannot be NULL"));
        }
        if let Some(ts) = datetime {
            return Ok(ts);
        }
        // Go `tsoFromDatum`, whose `strconv.ParseUint` takes no sign.
        let digits = |text: &[u8]| {
            std::str::from_utf8(text)
                .ok()
                .filter(|text| text.bytes().all(|byte| byte.is_ascii_digit()))
                .and_then(|text| text.parse::<u64>().ok())
        };
        let tso = match &value {
            Datum::String(text) => digits(text.bytes()),
            Datum::Bytes(text) => digits(text),
            Datum::Int(tso) => u64::try_from(*tso).ok().filter(|tso| *tso > 0),
            Datum::UInt(tso) => Some(*tso).filter(|tso| *tso > 0),
            _ => None,
        };
        let Some(tso) = tso else {
            return Err(as_of_error("cannot parse AS OF TIMESTAMP expression as datetime or TSO"));
        };
        // Only a raw TSO is bounded (util.go:77-80); a datetime before 2013
        // is a valid read timestamp that the GC safe point then refuses.
        if tikv_client::oracle::extract_physical(tso) <= MIN_PHYSICAL_MS {
            return Err(as_of_error("invalid TSO timestamp: TSO is before 2013-01-01"));
        }
        // client-go `pdOracle.ValidateReadTS`; the snapshot's opening refuses
        // the other future timestamps.
        if tso == u64::MAX {
            return Err(DriverError::unsupported(tikv_client::oracle::LatestStaleReadError.to_string()));
        }
        if tso >= i64::MAX as u64 {
            return Err(DriverError::unsupported(format!("MaxInt64 <= readTS < MaxUint64, readTS={tso}")));
        }
        Ok(tso)
    }

    /// Go `plannerutil.EvalAstExprWithPlanCtx` for a session expression.
    fn eval_ast_expr_with_plan_ctx(
        &mut self,
        expr: &tidb_ast::Expr,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<Datum, DriverError> {
        // The rewriter has no window map here.
        if let Some(name) = tidb_planner::plan_builder::aggregation::first_window_func(expr) {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_WINDOW_INVALID_WINDOW_FUNC_USE.gen_with_stack_by_args(&[name.into()]),
            ));
        }
        let expr = self.bind_variables_in(expr)?;
        let database = self.current_database().to_owned();
        // No plan is optimized for the expression itself, so it never warms
        // the statement's transaction up (`AdviseTxnWarmup`).
        let advisor = self.stmt_txn_plan_advisor.take();
        let value = self.with_catalog_retrieving(ctx, |catalog| {
            tidb_executor::driver::eval_ast_expr_with_plan_ctx(&expr, catalog, &database, ctx)
        });
        self.stmt_txn_plan_advisor = advisor;
        value
    }

    /// Installs the existing store/Domain authority for historical schema and rows.
    pub fn set_historical_read_provider(
        &mut self,
        provider: std::sync::Arc<HistoricalReadProvider>,
    ) {
        self.historical_read_provider = Some(provider);
    }

    /// Installs the server's activation of a statement's transaction, which
    /// owns the statement snapshot this session only reads through.
    pub fn set_statement_txn_activator(
        &mut self,
        activator: std::sync::Arc<StatementTxnActivator>,
    ) {
        self.statement_txn_activator = Some(activator);
    }

    /// Go `Ctx().Txn(true)` from an executor builder that needs the
    /// statement's start timestamp without reading a row
    /// (`executorBuilder.buildShow` for `SHOW MASTER STATUS`): activating the
    /// transaction is what publishes `TxnCtx.StartTS`. An open transaction
    /// already published its own; a session no server drives has no lazy
    /// statement transaction to activate.
    pub(crate) fn activate_statement_txn(&self) {
        if let Some(activate) = &self.statement_txn_activator {
            // The read of the timestamp reports the failure.
            let _ = activate();
        }
    }

    /// Installs the store's SET-time schema loader. The boolean requests timestamp
    /// and GC validation when a new nonzero timestamp is selected, as in Go SetExecutor.
    /// Installs the store's min SafeTS (Go `GetMinSafeTS`).
    pub fn set_min_safe_ts_provider(&mut self, provider: std::sync::Arc<MinSafeTsProvider>) {
        self.min_safe_ts_provider = Some(provider);
    }

    /// Installs the store's stale-timestamp oracle (`AS OF`'s `NOW()`).
    pub fn set_stale_timestamp_provider(&mut self, provider: std::sync::Arc<StaleTimestampProvider>) {
        self.stale_timestamp_provider = Some(provider);
    }

    /// The provider of the schema at a snapshot timestamp (`tidb_snapshot`).
    pub fn set_snapshot_schema_provider(
        &mut self,
        provider: std::sync::Arc<SnapshotSchemaProvider>,
    ) {
        self.snapshot_schema_provider = Some(provider);
    }

    /// Domain's internal sessions must ignore the external timestamp read switch.
    pub fn set_restricted_sql(&mut self, restricted: bool) {
        self.vars.restricted_sql = restricted;
    }

    /// Go `TxnCtx.IsStaleness`.
    pub fn is_staleness_txn(&self) -> bool {
        self.txn_ctx.as_ref().is_some_and(|txn| txn.is_staleness)
    }

    /// The timestamp a historical read (`tidb_snapshot` or a stale read) reads at.
    pub fn historical_read_ts(&self) -> Option<u64> {
        self.statement_snapshot
            .as_ref()
            .map(|(ts, _)| *ts)
            .or_else(|| {
                self.txn_ctx
                    .as_ref()
                    .and_then(|txn| txn.stale.as_ref().map(|(ts, _)| *ts))
            })
    }

    /// `START TRANSACTION READ ONLY AS OF TIMESTAMP <resolved ts>`: the Go
    /// stale transaction (`StalenessTxnContextProvider`), whose `StartTS` IS
    /// the as-of timestamp and whose reads all see the store as of it.
    /// `in_txn` is Go `SetInTxn`: whether it lasts beyond this statement.
    pub(crate) fn open_stale_transaction(
        &mut self,
        ts: u64,
        is_staleness: bool,
        in_txn: bool,
    ) -> Result<(), DriverError> {
        let provider = self.historical_read_provider.as_ref().ok_or_else(|| {
            DriverError::unsupported(
                "historical reads require the store's historical read provider",
            )
        })?;
        let schema = self
            .snapshot_schema
            .as_ref()
            .filter(|(selected, _)| *selected == ts)
            .map(|(_, catalog)| catalog);
        let read = provider(ts, self.current_resource_group(), schema)?;
        // Go `EnterNewTxnWithReplaceProvider` / `activateStaleTxn`: the
        // staleness provider replaces the statement's, and its
        // `AdviseWarmup` requests no timestamp.
        self.stmt_txn_plan_advisor = None;
        // A historical read also has an empty transaction membuffer.
        self.staged_writes = std::sync::Arc::default();
        self.vars.set_in_txn(in_txn);
        self.txn_ctx = Some(TxnCtx {
            lock_expire: Default::default(),
            mode: SessionTxnMode::Optimistic,
            isolation: std::borrow::Cow::Borrowed(""),
            stale: Some((ts, read)),
            savepoints: tidb_variable::savepoints::SavepointStack::default(),
            begin_stmt: Some(false),
            is_staleness,
            redact_diagnostics: Default::default(),
        });
        self.current_tso().publish(ts);
        if let Some(observer) = self.transaction_observer() {
            observer.activated(ts);
        }
        if let Some(process) = &self.process {
            process.transaction_started(ts);
        }
        // Go `StalenessTxnContextProvider.activateStaleTxn`:
        // `SetSystemVar(TiDBSnapshot, "")`, so `SnapshotTS` and
        // `SnapshotInfoschema` end with the stale transaction's start. A
        // `tidb_snapshot` read is no staleness transaction and keeps them.
        if !is_staleness {
            return Ok(());
        }
        let old_ts = self.vars.snapshot_ts();
        self.vars
            .set_system_var_without_validation("tidb_snapshot", String::new())
            .map_err(crate::variables::var_error)?;
        self.load_snapshot_schema_after_set(old_ts, false)
    }

    pub(crate) fn cleanup_txn_read_ts(&mut self) {
        if self.vars.cleanup_txn_read_ts() {
            self.snapshot_schema = None;
        }
    }

    /// Ends the one-statement stale transaction the as-of interception
    /// opened: nothing to publish (read-only by construction), the
    /// start-only `LastTxnInfo` record a read-only end leaves, and the
    /// published timestamp goes with it.
    pub(crate) fn discard_stale_statement_transaction(&mut self) {
        self.cleanup_txn_read_ts();
        if let Some((ts, _)) = self.take_txn_ctx().and_then(|txn| txn.stale) {
            self.set_last_txn_info_started(ts);
        }
        if let Some(process) = &self.process {
            process.transaction_finished();
        }
        self.current_tso().clear();
    }

    /// Go `newProviderWithRequest`: `BEGIN <mode>` wins over `@@tidb_txn_mode`.
    fn resolve_begin_txn_mode(&self, mode: tidb_ast::TransactionMode) -> SessionTxnMode {
        txn_mode_for_begin(mode, self.vars.txn_mode().as_str())
    }

    /// Applies `BEGIN`/`START TRANSACTION`, `COMMIT`, `ROLLBACK` or a
    /// savepoint statement on a node-backed session, through its connection
    /// (a Go `testkit` session's transaction is its store transaction).
    ///
    /// Returns `Some(in_transaction)` for those statements and `None` for
    /// anything else, so a caller can answer with an OK packet carrying the
    /// right status flag without re-parsing.
    pub fn control_transaction(&mut self, sql: &str) -> Result<Option<bool>, DriverError> {
        self.node_conn().run_transaction_control(sql)
    }

    /// Go `sessiontxn.NewTxnInStmt`'s commit (`executor/ddl.go:151`,
    /// `grant.go:144`, `revoke.go:71`, `simple.go:153`): the executor commits
    /// the open transaction before its own work, and the statement goes on
    /// in a fresh transaction context. The caller asks only when the store
    /// holds a transaction; a commit that fails -- an undetermined one
    /// included -- is the statement's error.
    pub(crate) fn new_txn_in_stmt(&mut self, txn: &mut dyn TxnManagerOps) -> Result<(), DriverError> {
        self.reset_transaction_scope();
        self.leave_txn_ctx_for_commit();
        self.uncount_running_statement();
        let committed = txn.commit_txn(self);
        self.count_txn_statement(true);
        self.txn_temporary_tables = std::sync::Arc::default();
        self.txn_cached_tables = std::sync::Arc::default();
        committed
    }

    /// Go `sessiontxn.CommitBeforeEnterNewTxn`: an open transaction is
    /// committed before a new one is entered; a pending one no statement
    /// activated, or writes a finished autocommit statement left behind, are
    /// dropped, not committed (`txn.Valid()` is false for them).
    fn commit_before_enter_new_txn(
        &mut self,
        txn: &mut dyn TxnManagerOps,
    ) -> Result<(), DriverError> {
        if self.in_transaction() {
            let (start_ts, _) = self.txn_start_and_for_update_ts();
            self.leave_txn_ctx_for_commit();
            let committed = txn.commit_txn(self);
            if let Err(error) = committed {
                // A commit that fails has ended the transaction (Go rolls it
                // back); its staged writes go with it.
                let _ = txn.rollback_txn(self);
                return Err(error);
            }
            if start_ts != 0 {
                self.logger().info(
                    "Try to create a new txn inside a transaction auto commit",
                    &[
                        Field::new("schemaVersion", Value::I64(self.info_schema_version().unwrap_or(0))),
                        Field::new("txnStartTS", Value::U64(start_ts)),
                        Field::string("txnScope", tidb_kv::GLOBAL_TXN_SCOPE),
                    ],
                );
            }
        }
        txn.rollback_txn(self)
    }

    /// The session half of Go `CommitTxn`: `doCommitWithRetry`'s deferred
    /// one-shot isolation step and the slow log's ended transaction, then the
    /// context goes. Go `executeCommit` is only this (`SetInTxn(false)`); the
    /// store commit follows when the statement finishes.
    /// Go `ExecStmt.getMaxExecutionTime` for COMMIT (a `Simple` plan, also
    /// when prepared): the transactional DML budget, unless
    /// `tidb_batch_commit`; it is what the process info shows the watchdog.
    pub(crate) fn publish_commit_max_execution_time(&self) {
        let batch_commit = self
            .vars
            .system_value("tidb_batch_commit")
            .is_ok_and(|value| value.eq_ignore_ascii_case("ON") || value == "1");
        let max_execution_time = if batch_commit { 0 } else { self.vars.dml_max_execution_time() };
        self.process_plan_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .max_execution_time = max_execution_time;
    }

    pub(crate) fn leave_txn_ctx_for_commit(&mut self) {
        self.set_txn_isolation_level_one_shot_state_for_next_txn();
        if self.txn_ctx.is_some() {
            self.record_statement_ended_txn();
        }
        self.cleanup_txn_read_ts();
        let Some(txn) = self.take_txn_ctx() else {
            return;
        };
        if let Some((ts, _)) = txn.stale {
            // Go's stale transaction is read-only by construction; its
            // COMMIT publishes nothing, and `setLastTxnInfoBeforeTxnEnd`
            // leaves the start-only record (`pkg/session/session.go:1056`).
            self.set_last_txn_info_started(ts);
            self.current_tso().clear();
            if let Some(process) = &self.process {
                process.transaction_finished();
            }
        }
    }

    /// The session half of Go `RollbackTxn`: the context goes, and the rows
    /// of the local temporary tables go back to the transaction's start. The
    /// caller rolls the store transaction back.
    pub(crate) fn leave_txn_ctx_for_rollback(&mut self) {
        self.cleanup_txn_read_ts();
        if self.txn_ctx.is_some() {
            self.record_statement_ended_txn();
        }
        if let Some(ctx) = self.take_txn_ctx() {
            self.clear_txn_writes();
            // Go `setLastTxnInfoBeforeTxnEnd`: an activated transaction that
            // ends without a commit leaves the start-only record. The store
            // transaction records its own; a stale one is recorded here.
            if let Some((ts, _)) = &ctx.stale {
                self.set_last_txn_info_started(*ts);
            }
            self.current_tso().clear();
            // The staged writes go with the store transaction, temporary
            // tables' rows among them (Go keeps those in the membuffer
            // until `commitTxnWithTemporaryData`).
            if let Some(process) = &self.process {
                process.transaction_finished();
            }
        }
        tidb_metrics::ddl_ingest_collector::ddl_rollback_temp_index_write(self.connection_id());
    }

    /// Runs `body` over the catalog the open transaction reads: a stale
    /// transaction's historical schema (Go `TxnCtx.InfoSchema`), otherwise the
    /// session's catalog.
    pub(crate) fn with_txn_catalog<T>(
        &self,
        body: impl FnOnce(&SessionExtendedInfoSchema) -> T,
    ) -> Result<T, DriverError> {
        if let Some((_, read)) = self.txn_ctx.as_ref().and_then(|ctx| ctx.stale.as_ref()) {
            return Ok(body(&read.catalog));
        }
        let catalog = self.lock_catalog()?;
        Ok(body(&catalog))
    }

    /// A stale transaction's historical catalog (Go `TxnCtx.InfoSchema`).
    pub(crate) fn txn_ctx_stale_catalog(&self) -> Option<&SessionExtendedInfoSchema> {
        self.txn_ctx
            .as_ref()
            .and_then(|ctx| ctx.stale.as_ref())
            .map(|(_, read)| &read.catalog)
    }

    /// Whether the open transaction is a stale read (Go `TxnCtx.IsStaleness`).
    pub(crate) fn txn_is_stale_read(&self) -> bool {
        self.txn_ctx.as_ref().is_some_and(TxnCtx::is_stale_read)
    }

    /// Go `session.GetInfoSchema`: snapshot schema, transaction schema, then latest.
    pub fn info_schema_version(&self) -> Result<i64, DriverError> {
        if let Some((_, schema)) = &self.snapshot_schema {
            return Ok(schema.schema_meta_version());
        }
        self.txn_info_schema_version()
    }

    /// Go `TxnManager.GetTxnInfoSchema`: the active transaction's schema.
    pub fn txn_info_schema_version(&self) -> Result<i64, DriverError> {
        if let Some((_, schema)) = &self.snapshot_schema {
            return Ok(schema.schema_meta_version());
        }
        if let Some((_, read)) = self.txn_ctx.as_ref().and_then(|ctx| ctx.stale.as_ref()) {
            return Ok(read.catalog.schema_meta_version());
        }
        Ok(self.lock_catalog()?.schema_meta_version())
    }

    /// Go `vars.SnapshotTS = ts` and `vars.SnapshotInfoschema = schema`.
    pub(crate) fn bind_snapshot(&mut self, ts: u64, schema: SessionExtendedInfoSchema) {
        self.vars.restore_snapshot_ts(ts);
        self.snapshot_schema = Some((ts, schema));
    }

    /// Go `SessionVars.SnapshotInfoschema`: whether a SET-time snapshot is retained.
    pub fn has_snapshot_info_schema(&self) -> bool {
        self.snapshot_schema.is_some()
    }

    /// Borrows the shared catalog for one statement. The lock is held for the
    /// statement's duration only, which is the granularity Go's schema state
    /// is consumed at.
    pub(crate) fn lock_catalog(&self) -> Result<MutexGuard<'_, SessionExtendedInfoSchema>, DriverError> {
        self.catalog
            .lock()
            .map_err(|_| DriverError::CatalogPoisoned)
    }

    /// Runs `body` over the catalog this statement sees: the statement's
    /// snapshot catalog when one is bound, a stale transaction's historical
    /// catalog, otherwise the session's catalog. A transaction's own writes
    /// are read through the store session's buffer under its tables.
    pub(crate) fn with_catalog_mut<T>(
        &mut self,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        self.with_catalog_scope(true, body)
    }

    /// [`Self::with_catalog_mut`] outside any statement, over a committed
    /// snapshot: what a test that looks at stored rows directly reads.
    #[cfg(test)]
    pub(crate) fn with_committed_catalog_mut<T>(
        &mut self,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        self.with_committed_snapshot(|session| session.with_catalog_mut(body))?
    }

    /// Select the name scope while retaining the shared storage overlay lifecycle.
    pub(crate) fn with_catalog_scope<T>(
        &mut self,
        include_local: bool,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        // A session that already owns temporary state always takes the full
        // attach/detach path. This is the uncommon branch.
        //
        // An empty session still has to ask the catalog whether GLOBAL
        // temporary metadata exists: another session may have created it,
        // and its rows must never use the shared table storage. The memoized
        // lookup is an epoch comparison in the common no-temporary-table
        // case. `run_discovering_temporary_overlay` also captures a LOCAL or
        // GLOBAL table created by this very statement, closing the gap where
        // the old early return left the first temporary table shared.
        let temporary = self.temporary.clone();
        if !include_local || self.local_temporary_tables.is_empty() {
            let (value, discovered) = if let Some((_, read)) = &mut self.statement_snapshot {
                run_discovering_temporary_overlay(&mut read.catalog, &temporary, body)
            } else if let Some((_, read)) = self.txn_ctx.as_mut().and_then(|ctx| ctx.stale.as_mut())
            {
                run_discovering_temporary_overlay(&mut read.catalog, &temporary, body)
            } else {
                let mut catalog = self
                    .catalog
                    .lock()
                    .map_err(|_| DriverError::CatalogPoisoned)?;
                run_discovering_temporary_overlay(&mut catalog, &temporary, body)
            };
            if let Some(discovered) = discovered {
                if include_local {
                    self.local_temporary_tables = discovered.local;
                } else {
                    debug_assert!(discovered.local.is_empty());
                }
            }
            return value;
        }
        // Go wraps every statement's infoschema in a
        // `SessionExtendedInfoSchema` (`temptable.AttachLocalTemporaryTable
        // InfoSchema`) and installs a snapshot interceptor for the temporary
        // rows (`temptable.SessionSnapshotInterceptor`). Both are per
        // STATEMENT, and both are undone before the statement's catalog is
        // shared with anyone -- which is exactly why they belong here, at the
        // one door every statement reaches the catalog through, rather than
        // in each statement arm.
        let mut overlay = TemporaryTableOverlay {
            local: if include_local {
                std::mem::take(&mut self.local_temporary_tables)
            } else {
                Vec::new()
            },
        };
        let value = if let Some((_, read)) = &mut self.statement_snapshot {
            overlay.run(&mut read.catalog, &temporary, body)
        } else if let Some((_, read)) = self.txn_ctx.as_mut().and_then(|ctx| ctx.stale.as_mut()) {
            overlay.run(&mut read.catalog, &temporary, body)
        } else {
            let mut catalog = self
                .catalog
                .lock()
                .map_err(|_| DriverError::CatalogPoisoned)?;
            overlay.run(&mut catalog, &temporary, body)
        };
        if include_local {
            self.local_temporary_tables = std::mem::take(&mut overlay.local);
        } else {
            debug_assert!(overlay.local.is_empty());
        }
        value
    }

    /// Starts the transaction-scoped state a statement sees when it does not
    /// continue an open transaction.
    ///
    /// Go hands every statement that is not continuing an open transaction
    /// a FRESH membuffer, so `session.HasDirtyContent` answers false for
    /// every table at this point -- and `BEGIN` therefore starts from an
    /// empty one. This tier's `staged_writes` handle is that membuffer:
    /// replacing it with a fresh, empty one is the O(1) equivalent of Go
    /// discarding its old one, no catalog walk involved. Every statement door
    /// -- this session's dispatch and the cluster node's routes -- calls this
    /// first. See [`Session::staged_writes`]'s own doc.
    ///
    /// The same boundary is where a GLOBAL temporary table empties. Its rows
    /// live in Go's `TxnCtx.TemporaryTables`, which is built fresh for each
    /// transaction and whose keys `temporaryTableKVFilter` strips before
    /// commit, so nothing a previous transaction wrote is ever readable again
    /// -- `ON COMMIT DELETE ROWS` is that and nothing more, which is also why
    /// TiDB refuses `ON COMMIT PRESERVE ROWS` outright. In autocommit every
    /// statement is its own transaction, so clearing here covers both shapes:
    /// the statement before this one was the transaction that ended, and a
    /// `BEGIN` arriving here starts from empty.
    pub fn start_statement_transaction_scope(&mut self) {
        if !self.in_transaction() {
            // Go's fresh `TxnCtx` for the transaction this statement starts:
            // its `TemporaryTables` begin empty. The previous transaction's
            // stay until here, because its COMMIT reads them
            // (`commitTxnWithTemporaryData`) after the scope reset above.
            // A map no other handle reaches any more (the previous
            // transaction's statement contexts went back to the session's
            // pool, which releases them) is emptied in place.
            empty_unshared(&mut self.txn_temporary_tables, std::collections::HashMap::clear);
            empty_unshared(&mut self.txn_cached_tables, std::collections::BTreeMap::clear);
            self.reset_transaction_scope();
        }
    }

    /// [`Self::start_statement_transaction_scope`] for a door that owns the
    /// transaction itself -- the cluster node, whose explicit transaction is
    /// its own and which knows no transaction continues into this statement.
    pub fn reset_transaction_scope(&mut self) {
        self.staged_writes = std::sync::Arc::default();
    }

    /// Runs one DML statement over the catalog this statement sees.
    ///
    /// Go's statement-level rollback stages the transaction's membuffer
    /// (`MemBuffer.Staging()`, then `StmtCommit`'s `Release()` or
    /// `StmtRollback`'s `Cleanup()`); every table writes through the
    /// session's transaction store, whose `MutationBuffer` the statement
    /// lifecycle checkpoints around each statement (`statement_lifecycle`),
    /// so a failed statement inside `BEGIN` discards only its own writes.
    /// AUTO_INCREMENT and `_tidb_rowid` ids a failed statement consumed stay
    /// consumed, as Go allocates them outside transaction semantics.
    pub(crate) fn with_staged_catalog<T>(
        &mut self,
        body: impl FnOnce(&mut SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        self.with_catalog_mut(body)
    }

    /// Go `serverStatus2Str` over this session's status bits: the `State`
    /// column of `SHOW PROCESSLIST`.
    ///
    /// The typed autocommit state and transaction presence are the two status
    /// bits this tier owns, in the same order as Go's `ascServerStatus`.
    #[must_use]
    pub(crate) fn server_status_2_str_static(&self) -> &'static str {
        server_status_2_str_static(self.server_status_in_trans(), self.is_autocommit())
    }

    /// Go `ServerStatus2Str`: the processlist state text.
    #[must_use]
    pub fn server_status_2_str(&self) -> String {
        self.server_status_2_str_static().to_owned()
    }

    /// Go `ServerStatusInTrans` as it will read once the statement's executor
    /// is built: a `BEGIN` transaction, or the pending one once the build
    /// activated it (published to `CurrentTso`).
    pub(crate) fn server_status_in_trans_after_build(&self) -> InTransAfterBuild {
        let (has_txn, begin) = self
            .txn_ctx
            .as_ref()
            .map_or((false, false), |txn| (true, txn.begin_stmt.is_some()));
        InTransAfterBuild {
            has_txn,
            begin,
            current_tso: self.current_tso().clone(),
        }
    }
}

/// [`Session::server_status_in_trans_after_build`]: whether the session is
/// in a transaction once the statement's executor is built (a lazily opened
/// snapshot sets the shared TSO).
pub(crate) struct InTransAfterBuild {
    has_txn: bool,
    begin: bool,
    current_tso: tidb_exprctx::CurrentTso,
}

impl InTransAfterBuild {
    pub(crate) fn get(&self) -> bool {
        self.has_txn && (self.begin || self.current_tso.value() != 0)
    }
}

/// Go `SimpleExec`'s transaction statements' `sctx`
/// (`tidb_executor::simple::txn_control`): `sessiontxn` and `TxnCtx`.
impl<'a> tidb_executor::simple::txn_control::TxnControlSession<dyn TxnManagerOps + 'a> for Session {
    fn gate_noop_clause(&mut self, clause: &'static str, global: bool) -> Result<(), DriverError> {
        Session::gate_noop_clause(self, clause, global)
    }

    fn calculate_as_of_ts_expr(&mut self, expr: &tidb_ast::Expr) -> Result<u64, DriverError> {
        Session::calculate_as_of_ts_expr(self, expr)
    }

    fn txn_read_ts_is_set(&self) -> bool {
        self.vars.txn_read_ts() != 0
    }

    fn refuse_begin_as_of_after_txn_read_ts(&mut self, ts: u64) -> Result<(), DriverError> {
        if let Some(provider) = &self.snapshot_schema_provider {
            provider(ts, self.current_resource_group(), false)?;
        }
        Err(DriverError::unsupported(
            "start transaction read only as of is forbidden after set transaction read only as of",
        ))
    }

    fn enter_new_txn_with_begin(
        &mut self,
        begin: &tidb_ast::BeginStmt,
        as_of: Option<u64>,
        txn: &mut (dyn TxnManagerOps + 'a),
    ) -> Result<(), DriverError> {
        // Go's `NewTxn` gives the transaction a fresh `TxnCtx`, so the
        // statement's own (`origTxnCtx`) is not the one it opens. Its GLOBAL
        // temporary rows never reach a commit (`temporaryTableKVFilter`), and
        // a BEGIN refused before this leaves the open transaction's untouched.
        self.statement_began_txn = true;
        self.reset_transaction_scope();
        self.commit_before_enter_new_txn(txn)?;
        // The fresh `TxnCtx`'s `TemporaryTables`, after the old transaction
        // committed under its own.
        self.txn_temporary_tables = std::sync::Arc::default();
        self.txn_cached_tables = std::sync::Arc::default();
        let stale_ts = match as_of {
            Some(ts) => Some(ts),
            None => match self.vars.use_txn_read_ts() {
                0 => self.external_read_ts()?,
                read_ts => Some(read_ts),
            },
        };
        match stale_ts {
            Some(ts) => self.open_stale_transaction(ts, true, true)?,
            None => {
                let mode = self.resolve_begin_txn_mode(begin.mode);
                self.open_txn_ctx(mode, Some(begin.causal_consistency_only));
            }
        }
        // Go sets `InTxn` only once `ActivateTxn` succeeded
        // (`isolation/base.go:108-114`): a failed activation leaves no
        // transaction open.
        if let Err(error) = txn.enter_new_txn_with_begin(self) {
            drop(self.take_txn_ctx());
            self.current_tso().clear();
            return Err(error);
        }
        Ok(())
    }

    fn leave_txn_ctx_for_commit(&mut self) {
        self.publish_commit_max_execution_time();
        Session::leave_txn_ctx_for_commit(self);
    }

    fn rollback_txn(&mut self, txn: &mut (dyn TxnManagerOps + 'a)) -> Result<(), DriverError> {
        // Go `finishStmt`: the statement ends outside a transaction, so
        // `CommitTxn` counts its `TxnCtx`'s rows.
        TTL_INSERT_ROWS_COUNT.inc_by(self.txn_writes.take_insert_ttl_rows_count() as f64);
        self.leave_txn_ctx_for_rollback();
        // Go `executeRollback`: a valid transaction's duration under the
        // `rollback` label (`RollbackTxn` itself observes nothing).
        if let Some((pessimistic, created)) = txn.valid_txn() {
            let mode = if pessimistic { "pessimistic" } else { "optimistic" };
            let scope = if self.vars().restricted_sql { "internal" } else { "general" };
            tidb_metrics::session::TRANSACTION_DURATION
                .with_label_values(&[mode, "rollback", scope])
                .observe(created.elapsed().as_secs_f64());
        }
        txn.rollback_txn(self)
    }

    fn activate_txn(&mut self) -> Result<(), DriverError> {
        self.begin_implicit_transaction()
    }

    fn in_transaction(&self) -> bool {
        Session::in_transaction(self)
    }

    fn pessimistic_without_constraint_check_in_place(&self) -> bool {
        self.statement_txn_mode().is_pessimistic() && !self.pessimistic_constraint_check_in_place()
    }

    /// Redefining an existing name is `AddSavepoint`: DELETE the old entry,
    /// then APPEND the new one, which moves the name to the END of the stack.
    fn add_savepoint(&mut self, name: &str, txn: &mut (dyn TxnManagerOps + 'a)) -> Result<(), DriverError> {
        let buffer = txn.savepoint_checkpoint(self)?;
        let txn_writes = self.txn_writes_savepoint();
        let Some(ctx) = &mut self.txn_ctx else {
            return Ok(());
        };
        ctx.savepoints.add(name, Savepoint { buffer, txn_writes });
        Ok(())
    }

    /// Restores the transaction's data to the savepoint (Go
    /// `RollbackMemDBToCheckpoint`) and truncates the stack to `[:idx+1]`;
    /// the transaction stays OPEN.
    fn rollback_to_savepoint(&mut self, name: &str, txn: &mut (dyn TxnManagerOps + 'a)) -> bool {
        let found = self.txn_ctx.as_mut().and_then(|ctx| {
            ctx.savepoints
                .rollback_to_savepoint(name)
                .map(|savepoint| (savepoint.buffer.clone(), savepoint.txn_writes.clone()))
        });
        let Some((buffer, txn_writes)) = found else {
            return false;
        };
        if let Some(buffer) = &buffer {
            txn.rollback_to_checkpoint(buffer);
        }
        self.restore_txn_writes_savepoint(txn_writes);
        true
    }

    fn release_savepoint(&mut self, name: &str) -> bool {
        self.txn_ctx.as_mut().is_some_and(|ctx| ctx.savepoints.release(name))
    }

    fn append_driver_error(&mut self, level: tidb_context::WarningLevel, error: &DriverError) {
        Session::append_driver_error(self, level, error);
    }
}

/// Go `hasMockAutoIncIDRetry` (`pkg/session/txn.go`), a process global.
static HAS_MOCK_AUTO_INC_ID_RETRY: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
/// Go `mockAutoRandIDRetryCount`, a process global.
static MOCK_AUTO_RAND_ID_RETRY_COUNT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Go `enableMockAutoIncIDRetry`.
pub(crate) fn enable_mock_auto_inc_id_retry() {
    HAS_MOCK_AUTO_INC_ID_RETRY.store(1, std::sync::atomic::Ordering::SeqCst);
}

/// Go `mockAutoIncIDRetry`.
pub(crate) fn mock_auto_inc_id_retry() -> bool {
    HAS_MOCK_AUTO_INC_ID_RETRY.load(std::sync::atomic::Ordering::SeqCst) == 1
}

/// Go `needMockAutoRandIDRetry`.
pub(crate) fn need_mock_auto_rand_id_retry() -> bool {
    MOCK_AUTO_RAND_ID_RETRY_COUNT.load(std::sync::atomic::Ordering::SeqCst) > 0
}

/// Go `decreaseMockAutoRandIDRetryCount`.
pub(crate) fn decrease_mock_auto_rand_id_retry_count() {
    MOCK_AUTO_RAND_ID_RETRY_COUNT.fetch_add(-1, std::sync::atomic::Ordering::SeqCst);
}

/// Empties a shared map that no other handle reaches, or replaces it with a
/// new empty one: either way the holder sees an empty map no one else does.
fn empty_unshared<T: Default>(
    map: &mut std::sync::Arc<tidb_goruntime::sync::Mutex<T>>,
    clear: impl FnOnce(&mut T),
) {
    match std::sync::Arc::get_mut(map).map(tidb_goruntime::sync::Mutex::get_mut) {
        Some(Ok(inner)) => clear(inner),
        _ => *map = std::sync::Arc::default(),
    }
}

/// Go `parseTsExprAsDatetime`: `value` as a TIMESTAMP(3) in the session
/// zone, as a timestamp; `None` when it is no such datetime.
fn as_datetime_ts(value: &Datum, ctx: &tidb_sessionctx::StmtContext) -> Option<u64> {
    use tidb_exprctx::Columns as _;
    let mut target = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Timestamp);
    // At least the millisecond.
    target.set_decimal(3);
    let warnings = tidb_expr::constant::ConversionWarnings(ctx);
    let zone = ctx.time_zone();
    let conversion = tidb_datatype::ConversionContext::new(
        ctx.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    let converted = value.convert_to_in_context(&target, &conversion, &zone).ok()?;
    let (Datum::Time(time), None) = (converted.value, converted.error) else {
        return None;
    };
    let instant = time.core_time().to_datetime(&zone).ok()?;
    Some(tikv_client::oracle::compose_ts(instant.timestamp_millis(), 0))
}
