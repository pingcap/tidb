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

//! The session's transaction manager over the store seam: Go
//! `sessiontxn.TxnManager` with the `LazyTxn` it drives.
//!
//! It owns the open transaction of the session -- the store transaction
//! (`BEGIN`'s, or the pending one an `autocommit = 0` statement enters), the
//! schema pin that stands for Go's metadata lock, and the staged writes --
//! and the moves that start and end it: `EnterNewTxn`
//! (`pkg/session/txnmanager.go:156`), `CommitTxn` / `RollbackTxn`
//! (`pkg/session/session.go:982`, `:1022`) and the membuffer checkpoints the
//! savepoint statements take (`pkg/executor/simple.go:662`). The savepoint
//! stack itself is the session's `TxnCtx.Savepoints`. The server that drives a statement hands in
//! the pieces only it owns -- the schema lease checker, the binding cache and
//! the catalog a write-conflict message is rewritten against -- as
//! [`CommitHooks`], the way Go's commit reads them off the session.

use tidb_store_driver_txn::session_commit_protocol::PrewriteEncounterLockPolicy;
use tidb_sessiontxn::isolation::{optimistic::is_optimistic_txn_retryable, ProviderSessionVars};
use tidb_sessiontxn::isolation::optimistic::OptimisticTxnContextProvider;
use tidb_sessiontxn::isolation::readcommitted::PessimisticRCTxnContextProvider;
use tidb_sessiontxn::isolation::repeatable_read::PessimisticRRTxnContextProvider;
use tidb_sessiontxn::isolation::serializable::PessimisticSerializableTxnContextProvider;
use tidb_sessiontxn::staleread::provider::StalenessTxnContextProvider;
use tidb_sessiontxn::{EnterNewTxnRequest, EnterNewTxnType, TxnContext, TxnContextProvider, TxnMode};
use std::sync::Arc;

use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;
use tidb_terror::MysqlError;

use crate::session_traceevent::CommitTrace;
use tidb_store_driver_txn::cluster_storage::{BufferCheckpoint, MutationBuffer};
use tidb_kv::storage::StorageError;
use tidb_domain::schema_checker::SchemaChecker;

use tidb_domain_core::cluster_transactions::ClusterTransactions;
use tidb_store_driver_txn::open_transaction::OpenClusterTransaction;
use crate::lazy_transaction::{ConstantFuture, LazyTxn, OracleFuture, TransactionOpener};
use crate::Session;
use tidb_metrics::ttl::TTL_INSERT_ROWS_COUNT;
use tidb_txninfo::txn_info::TxnRunningState;



/// What a commit reads off this node: the schema lease checker, the binding
/// cache and the catalog a write-conflict message is rewritten against.
pub struct CommitHooks {
    /// What every statement's hooks share: cloned from the node once per
    /// session, so building a statement's hooks takes no node-wide count.
    shared: Arc<NodeCommitShared>,
    schema_version: i64,
}

/// The node's half of a session's [`CommitHooks`].
pub struct NodeCommitShared {
    pub(crate) schema_validator: Option<Arc<tidb_infoschema_isvalidator::SchemaValidator>>,
    /// The node's MDL record and this connection's key in it, where the
    /// tables the transaction skipped MDL on are kept (fd418040e3b).
    pub(crate) schema_pins: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>,
    pub(crate) connection_id: u64,
    /// This connection's slot in `schema_pins`, kept once first read: a
    /// commit and each autocommit read's end ask it, with no lookup in the
    /// registry every connection shares.
    pub(crate) pin_slot: std::sync::OnceLock<Arc<tidb_ddl::schema_sync::ConnPinSlot>>,
    /// The session's catalog (Go `GetTxnInfoSchema`'s owner), taken from the
    /// session at its first statement: a node session keeps one catalog for
    /// its life, so the statements' hooks share it instead of each cloning
    /// the session's handles.
    pub(crate) catalog: std::sync::OnceLock<crate::SharedCatalog>,
}

impl CommitHooks {
    fn catalog(&self) -> &crate::SharedCatalog {
        self.shared.catalog.get().expect("a statement's commit hooks are built after its session's catalog")
    }
}

impl CommitHooks {
    /// Go `RecordSkippedMDL` records each skipped table with its physical
    /// partition IDs, and `SetOptionsBeforeCommit` leaves temporary tables
    /// out of the skipped IDs it validates (fd418040e3b); both are read here
    /// off the transaction's infoschema.
    pub(crate) fn non_temp_skipped_ids(&self, skipped_mdl_table_ids: &[i64]) -> Vec<i64> {
        let mut skipped = Vec::new();
        if !skipped_mdl_table_ids.is_empty() {
            let catalog = self
                .catalog()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for &table_id in skipped_mdl_table_ids {
                let info = catalog.table_info_by_id(table_id);
                if info
                    .as_ref()
                    .is_some_and(|info| info.read().temp_table_type != tidb_model::TempTableType::NONE)
                {
                    continue;
                }
                skipped.push(table_id);
                if let Some(partition) = info.and_then(|info| info.read().get_partition_info()) {
                    skipped.extend(partition.read().definitions.snapshot().iter().map(|def| def.id));
                }
            }
            skipped.sort_unstable();
            skipped.dedup();
        }
        skipped
    }

    /// Go `p.sctx.GetSchemaValidator()`, if the server has one.
    pub(crate) fn schema_validator(&self) -> Option<&Arc<tidb_infoschema_isvalidator::SchemaValidator>> {
        self.shared.schema_validator.as_ref()
    }

    /// Go `p.GetTxnInfoSchema().SchemaMetaVersion()`: the version pinned at
    /// `BEGIN`, or the autocommit statement's own.
    pub(crate) fn schema_version(&self) -> i64 {
        self.schema_version
    }

    /// Go `GetSkippedMDLTableIDs` with `HasReadOnlySkippedMDL`'s markers
    /// (fd418040e3b): the tables this connection's live transaction skipped
    /// MDL on, each with whether a read-only access skipped it.
    pub(crate) fn skipped_mdl_tables(&self) -> Vec<(i64, bool)> {
        self.shared
            .pin_slot
            .get_or_init(|| self.shared.schema_pins.connection(self.shared.connection_id))
            .skipped_mdl_tables()
    }

    /// Go `doCommitWithRetry`'s `tryReplaceWriteConflictError`
    /// (`pkg/session/session.go:862`), against the transaction's infoschema
    /// (`GetTxnInfoSchema`): the connection's catalog, which is not rebuilt
    /// while a transaction is open.
    pub(crate) fn rewrite_write_conflict(&self, error: MysqlError) -> MysqlError {
        if error.cause_of::<tidb_kv::driver::transaction_error::WriteConflictArgs>().is_none() {
            return error;
        }
        let catalog = self
            .catalog()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let redaction = tidb_mysql::errors::redaction_mode();
        tidb_domain_core::cluster_transactions::try_replace_write_conflict_error(error, redaction, |table_id| {
            catalog
                .table_names_by_id(table_id)
                .map(|(schema, table)| (Some(schema), table))
        })
    }
}

/// Where a statement's [`CommitHooks`] come from: the session's share and
/// the schema version the statement runs at. The hooks are built only when a
/// commit needs them; a read statement, which commits nothing, builds none.
pub struct CommitHooksSource<'a> {
    pub(crate) shared: &'a Arc<NodeCommitShared>,
    pub(crate) schema_version: i64,
}

impl CommitHooksSource<'_> {
    /// The statement's hooks.
    pub(crate) fn build(&self, session: &Session) -> CommitHooks {
        self.shared.catalog.get_or_init(|| session.shared_catalog());
        CommitHooks { shared: Arc::clone(self.shared), schema_version: self.schema_version }
    }
}

/// Go `session.CommitTxn` and, over a valid transaction, the
/// `session.doCommitWithRetry` it calls; the commit runs under both until
/// the value drops.
pub(crate) struct CommitTxnRegions {
    // Dropped in declaration order: the inner region ends first.
    _do_commit: Option<tidb_tracing::ThreadRegion>,
    _commit_txn: tidb_tracing::ThreadRegion,
}

impl CommitTxnRegions {
    pub(crate) fn begin(valid: bool) -> Self {
        let commit_txn = tidb_tracing::start_thread_region_ex("session.CommitTxn");
        let do_commit =
            valid.then(|| tidb_tracing::start_thread_region_ex("session.doCommitWithRetry"));
        Self {
            _do_commit: do_commit,
            _commit_txn: commit_txn,
        }
    }
}

/// The session's `SessionVars` as an optimistic provider reads them when its
/// transaction activates; `in_txn` is Go's `InTxn()` at that moment.
struct ActivationVars<'a> {
    session: &'a Session,
    in_txn: bool,
}

impl ProviderSessionVars for SessionTxnContext<'_> {
    fn retry_limit(&self) -> i64 {
        ActivationVars { session: self.session, in_txn: self.in_txn }.retry_limit()
    }
    fn snapshot_ts(&self) -> u64 {
        self.session.vars().snapshot_ts()
    }
    fn in_txn(&self) -> bool {
        self.in_txn
    }
    fn in_restricted_sql(&self) -> bool {
        self.session.vars().restricted_sql
    }
    fn disable_txn_auto_retry(&self) -> bool {
        ActivationVars { session: self.session, in_txn: self.in_txn }.disable_txn_auto_retry()
    }
}

impl ProviderSessionVars for ActivationVars<'_> {
    fn retry_limit(&self) -> i64 {
        self.session
            .vars()
            .retry_limit()
    }
    fn snapshot_ts(&self) -> u64 {
        self.session.vars().snapshot_ts()
    }
    fn in_txn(&self) -> bool {
        self.in_txn
    }
    fn in_restricted_sql(&self) -> bool {
        self.session.vars().restricted_sql
    }
    fn disable_txn_auto_retry(&self) -> bool {
        self.session.vars().system_bool(
            tidb_vardef::tidb_vars::TIDB_DISABLE_TXN_AUTO_RETRY,
            tidb_vardef::defaults::DEF_TIDB_DISABLE_TXN_AUTO_RETRY,
        )
    }
}

/// What `EnterNewTxn`'s initialization reads beyond Go's request (Go's
/// `OnInitialize` and `PrepareTxnCtx` read them from `sctx`).
#[derive(Clone, Copy)]
pub struct EnterNewTxnInputs<'a> {
    /// The statement's resource group.
    pub resource_group: &'a str,
    /// The catalog version an explicit transaction pins.
    pub schema_version: i64,
    /// An autocommit statement's read-ts record (`BeforeStmt` in
    /// autocommit).
    pub read_ts: Option<&'a tidb_domain_core::cluster_transactions::StatementReadTs>,
    /// The statement is an autocommit INSERT / UPDATE / DELETE (Go
    /// `isDMLStatement`).
    pub autocommit_write: bool,
}

/// What the session's one transaction is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TxnKind {
    /// Entered by `BEGIN` or an `autocommit = 0` statement (Go `InTxn()`).
    Explicit,
    /// An autocommit statement's implicit transaction (Go's `LazyTxn`
    /// entered by `EnterNewTxnBeforeStmt` or, for a statement's `AS OF`
    /// read, `EnterNewTxnWithReplaceProvider`), committed by the statement's
    /// `finishStmt`: a transaction that staged nothing reaches no store.
    Implicit,
    /// `START TRANSACTION READ ONLY AS OF`: Go's stale transaction. Its
    /// statements read through the staleness provider; it publishes nothing
    /// and ends without a commit.
    Stale,
}

/// The entered transaction and what it is.
struct EnteredTxn {
    kind: TxnKind,
    provider: Box<dyn TxnContextProvider>,
    /// Go `TxnCtx.CreateTime`.
    create_time: std::time::Instant,
}

/// What the start of a session's transactions takes from the session (Go
/// `newOracleFuture` and `PrepareTSFuture` read it off `sctx`).
struct TxnStart {
    low_resolution: bool,
    internal: bool,
    tso_counters: Arc<tidb_sessiontxn::failpoint::TsoCounters>,
    last_commit_ts: Arc<std::sync::atomic::AtomicU64>,
    /// Where the timestamp is published once the transaction is valid.
    read_ts: tidb_domain_core::cluster_transactions::StatementReadTs,
}

impl TxnStart {
    fn new(session: &Session, read_ts: tidb_domain_core::cluster_transactions::StatementReadTs) -> Self {
        Self {
            low_resolution: session.vars().use_low_resolution_tso(),
            internal: session.vars().restricted_sql,
            tso_counters: Arc::clone(session.tso_counters()),
            last_commit_ts: Arc::clone(&session.last_commit_ts_cell),
            read_ts,
        }
    }

    /// Go `prepareTxnWithOracleTS`: `newOracleFuture`, then `PrepareTSFuture`.
    fn prepare(
        &self,
        transactions: &dyn ClusterTransactions,
        resource_group: &str,
        pessimistic: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
    ) -> Box<dyn tidb_domain_core::cluster_transactions::TxnFuture> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/requestTsoFromPD").is_some() {
            self.tso_counters.tso_request_count_inc();
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/assertTSONotRequest").is_some() && !self.internal {
            panic!("tso shouldn't be requested");
        }
        let future = tidb_domain_core::cluster_transactions::TsFuture::Oracle { low_resolution: self.low_resolution };
        transactions.prepare_ts_future(future, resource_group, pessimistic, pipelined)
    }

    /// Go `ActivateTxn`'s wait for the future, its check of the timestamp and
    /// `TxnCtx.StartTS`.
    fn wait(
        self,
        future: Box<dyn tidb_domain_core::cluster_transactions::TxnFuture>,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn tidb_kv::kv_storage::Transaction>, StorageError> {
        let begin = tidb_goruntime::time::Instant::now();
        let transaction = future.wait(options);
        // Go `txnFuture.wait`.
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/txnFutureWait");
        self.read_ts.record_wait_ts(begin.elapsed());
        let transaction = transaction?;
        check_start_ts(transaction.start_ts(), &self.last_commit_ts)?;
        self.read_ts.record(transaction.start_ts());
        Ok(transaction)
    }
}

/// Go `newProviderWithRequest`: the staleness provider for a stale read,
/// else optimistic, else the pessimistic provider of the level the
/// transaction enters with (`IsolationLevelForNewTxn`), REPEATABLE-READ for
/// every level but READ-COMMITTED and SERIALIZABLE.
fn new_provider_with_request(
    stale: bool,
    pessimistic: bool,
    isolation: &str,
    txn: Box<dyn OpenClusterTransaction>,
) -> Box<dyn TxnContextProvider> {
    if stale {
        return Box::new(StalenessTxnContextProvider::new(txn));
    }
    if !pessimistic {
        return Box::new(OptimisticTxnContextProvider::new(txn));
    }
    match isolation.to_ascii_uppercase().as_str() {
        "READ-COMMITTED" => Box::new(PessimisticRCTxnContextProvider::new(txn)),
        "SERIALIZABLE" => Box::new(PessimisticSerializableTxnContextProvider::new(txn)),
        _ => Box::new(PessimisticRRTxnContextProvider::new(txn)),
    }
}

/// The session as Go's providers read `sctx` (see [`TxnContext`]).
pub(crate) struct SessionTxnContext<'a> {
    pub(crate) session: &'a mut Session,
    /// Go `sctx.GetStore()`, which the provider's `updateForUpdateTS` asks
    /// for a `CurrentVersion`.
    pub(crate) transactions: &'a Arc<dyn ClusterTransactions>,
    /// Go `InTxn()` at the moment of the call.
    pub(crate) in_txn: bool,
}

impl TxnContext for SessionTxnContext<'_> {
    fn rc_check_ts(&self) -> bool {
        self.session.stmt_rc_check_ts()
    }
    fn set_rc_check_ts(&mut self) {
        self.session.set_stmt_rc_check_ts();
    }
    fn pessimistic_fair_locking(&self) -> bool {
        let vars = self.session.vars();
        vars.pessimistic_transaction_fair_locking()
            && vars.connection_id.is_some_and(|id| id != 0)
            && !vars.restricted_sql
    }
    fn need_set_rc_check_ts_flag(&self, node: &tidb_ast::Stmt) -> bool {
        self.session.need_set_rc_check_ts_flag(node)
    }
    fn pessimistic_lock_cache(&self) -> &tidb_kv::pessimistic_lock_cache::PessimisticLockCache {
        &self.session.txn_writes.pessimistic_lock_cache
    }
    fn oracle(&self) -> tidb_sessiontxn::Oracle {
        let transactions = Arc::clone(self.transactions);
        let counters = Arc::clone(self.session.tso_counters());
        Arc::new(move || {
            // Go `newOracleFuture`: the request is sent as the future is made.
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/requestTsoFromPD").is_some() {
                counters.tso_request_count_inc();
            }
            transactions.store().get_oracle().get_timestamp_async()
        })
    }

    fn for_update_ts(&self) -> &tidb_exprctx::CurrentTso {
        self.session.current_for_update_ts()
    }

    fn current_version(&self) -> Result<u64, MysqlError> {
        self.transactions.store().get_oracle().get_timestamp().map_err(MysqlError::unknown)
    }

    fn lock_wait_start_time(&self) -> std::time::SystemTime {
        self.session.statement_kv_context.lock_wait_start_time()
    }

    fn lock_wait_timeout(&self) -> u64 {
        self.session.vars().lock_wait_timeout()
    }

    fn enable_redact_log(&self) -> &str {
        self.session.vars().enable_redact_log()
    }

    fn sql_for_log(&self) -> String {
        self.session.sql_for_log()
    }

    fn phase_durations(&self) -> tidb_variable::phase_durations::SessionPhaseDurations {
        self.session.phase_durations()
    }

    fn tso_counters(&self) -> Arc<tidb_sessiontxn::failpoint::TsoCounters> {
        Arc::clone(self.session.tso_counters())
    }
}

/// See the module documentation.
pub struct TxnManager {
    transactions: Arc<dyn ClusterTransactions>,
    schema_pins: Arc<crate::domain::cluster_session_node::NodeSchemaPins>,
    connection_id: u64,
    /// The session's staged writes: a handle shared with the tables it reads
    /// and writes through.
    buffer: MutationBuffer,
    /// Go's one `LazyTxn`: the transaction a `BEGIN` holds open (or the
    /// pending one an `autocommit = 0` statement entered), or an autocommit
    /// statement's implicit one, pending on its timestamp future (Go
    /// `txnFuture`) until a read, a lock or the commit activates it.
    txn: Option<EnteredTxn>,
    /// Go `LazyTxn` captures this policy when the transaction becomes valid.
    lazy_uniqueness_check_enabled: bool,
    /// Held from `BEGIN` to `COMMIT`/`ROLLBACK`.
    pin: Option<Box<dyn Send>>,
    /// Held while a statement runs.
    statement_pin: Option<Box<dyn Send>>,
    /// Go `TxnCtx.CouldRetry`: decided by the optimistic provider when the
    /// transaction is entered (`isOptimisticTxnRetryable`); a pessimistic or
    /// stale-read transaction never sets it.
    could_retry: bool,
    /// Go `doCommitWithRetry`'s `txnSize`, read from the buffer just before
    /// the autocommit commit that may fail: the commit resets the buffer, and
    /// the retry budget is decided after it.
    autocommit_txn_bytes: usize,
    /// Go `doCommitWithRetry`'s `isPipelined` of the implicit transaction
    /// last ended, which no retry replays.
    implicit_txn_pipelined: bool,
    /// The autocommit transaction whose commit failed, until
    /// [`Self::finish_failed_commit`]: a retry may still commit it.
    failed_commit: Option<EndedTxn>,
    /// Go `txnManager`'s slow transaction log events.
    events: TxnEvents,
}

/// What Go's `TxnCtx` still says of a transaction that has ended.
#[derive(Clone, Copy)]
struct EndedTxn {
    pessimistic: bool,
    /// Go `CreateTime`.
    created: std::time::Instant,
    start_ts: u64,
}

impl TxnManager {
    /// Go `txnManager`'s slow transaction log events.
    pub(crate) fn events_mut(&mut self) -> &mut TxnEvents {
        &mut self.events
    }

    /// Go `finishStmt`'s `StmtCommit`, or `StmtRollback` for a failed
    /// statement, of a valid transaction: a read-only statement has neither.
    pub(crate) fn record_finish_stmt(&mut self, read_only: bool, failed: bool) {
        let valid = self.current().and_then(|txn| txn.start_ts_if_active()).is_some();
        if read_only || !valid {
            return;
        }
        if failed {
            self.events.on_stmt_rollback();
        } else {
            self.events.on_stmt_commit();
        }
    }

    /// Go `txnManager`'s slow transaction log events.
    #[cfg(test)]
    pub(crate) fn events(&self) -> &TxnEvents {
        &self.events
    }

    /// Go `OnTxnEnd`'s events for the transaction that started at
    /// `start_ts` (Go `TxnCtx.StartTS`).
    pub(crate) fn on_txn_end(&mut self, session: &Session, start_ts: u64) {
        let vars = session.vars();
        let (duration, slow) =
            self.events.on_txn_end(vars.slow_txn_threshold(), vars.connection_id.unwrap_or(0), start_ts);
        session.trace_txn_end(duration, slow);
    }

    /// Go `LazyTxn.GoString`.
    pub fn go_string(&self) -> String {
        match self.explicit() {
            None => "Txn{state=invalid}".into(),
            Some(txn) => match txn.start_ts_if_active() {
                Some(ts) => format!("Txn{{state=valid, txnStartTS={ts}}}"),
                None => "Txn{state=pending}".into(),
            },
        }
    }

    /// A manager for one connection's session over the store seam.
    #[must_use]
    pub(crate) fn new(
        transactions: Arc<dyn ClusterTransactions>,
        schema_pins: Arc<crate::domain::cluster_session_node::NodeSchemaPins>,
        connection_id: u64,
        buffer: MutationBuffer,
    ) -> Self {
        Self {
            transactions,
            schema_pins,
            connection_id,
            buffer,
            txn: None,
            lazy_uniqueness_check_enabled: false,
            pin: None,
            statement_pin: None,
            could_retry: false,
            autocommit_txn_bytes: 0,
            implicit_txn_pipelined: false,
            failed_commit: None,
            events: TxnEvents::default(),
        }
    }

    /// Go `txn.IsPipelined()` of the implicit transaction last ended.
    #[must_use]
    pub fn implicit_txn_pipelined(&self) -> bool {
        self.implicit_txn_pipelined
    }

    /// Go `GetSkippedMDLTableIDs` for the committing transaction; a
    /// read-only skip turns off transparent retry (Go `RecordSkippedMDL`'s
    /// `CouldRetry = false` and `isOptimisticTxnRetryable`'s
    /// `HasReadOnlySkippedMDL`, fd418040e3b).
    fn note_skipped_mdl_tables(&mut self, hooks: &CommitHooks) -> Vec<i64> {
        let skipped = hooks.skipped_mdl_tables();
        if skipped.iter().any(|(_, read_only)| *read_only) {
            self.could_retry = false;
        }
        skipped.into_iter().map(|(table_id, _)| table_id).collect()
    }

    /// Go `TxnCtx.CouldRetry` of the transaction last entered.
    #[must_use]
    pub fn could_retry(&self) -> bool {
        self.could_retry
    }

    /// Go `OptimisticTxnContextProvider.onTxnActive`: an optimistic
    /// transaction's `CouldRetry`; the pessimistic providers leave the new
    /// `TxnCtx`'s `false`.
    pub(crate) fn decide_could_retry(&mut self, session: &Session, pessimistic: bool, tp: EnterNewTxnType, in_txn: bool) {
        self.could_retry = !pessimistic
            && is_optimistic_txn_retryable(
                &ActivationVars { session, in_txn },
                tp,
                false,
            );
        // Go `onTxnActive`'s `injectOptimisticTxnRetryable`.
        if !pessimistic {
            if let Some(value) =
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectOptimisticTxnRetryable")
            {
                self.could_retry = value.bool();
            }
        }
    }

    /// The statement's transaction: the explicit one, else an autocommit
    /// write's implicit one (Go's one `LazyTxn`).
    #[must_use]
    pub fn current(&self) -> Option<&dyn OpenClusterTransaction> {
        self.txn.as_ref().map(|entered| entered.provider.txn())
    }

    /// The explicit transaction: Go's `LazyTxn` while `InTxn()`.
    #[must_use]
    pub fn explicit(&self) -> Option<&dyn OpenClusterTransaction> {
        self.txn
            .as_ref()
            .filter(|entered| entered.kind == TxnKind::Explicit)
            .map(|entered| entered.provider.txn())
    }

    /// Go `TxnCtx.CreateTime` of the session's transaction.
    pub(crate) fn create_time(&self) -> Option<std::time::Instant> {
        self.txn.as_ref().map(|entered| entered.create_time)
    }

    /// The provider of the session's transaction, read-only.
    #[must_use]
    pub fn provider(&self) -> Option<&dyn TxnContextProvider> {
        self.txn.as_ref().map(|entered| &*entered.provider)
    }

    /// The provider of the session's transaction beside the store it opens
    /// on, which its hooks' `SessionTxnContext` lends (Go reaches both
    /// through `sctx`).
    pub(crate) fn provider_and_transactions(
        &mut self,
    ) -> Option<(&mut (dyn TxnContextProvider + 'static), &Arc<dyn ClusterTransactions>)> {
        let transactions = &self.transactions;
        self.txn.as_mut().map(|entered| (&mut *entered.provider, transactions))
    }

    fn set_explicit(&mut self, txn: Box<dyn OpenClusterTransaction>, pessimistic: bool, isolation: &str) {
        // An autocommit statement ends its implicit transaction before the
        // next statement enters one.
        debug_assert!(self.txn.is_none(), "a transaction entered over another");
        self.txn = Some(EnteredTxn {
            kind: TxnKind::Explicit,
            provider: new_provider_with_request(false, pessimistic, isolation, txn),
            create_time: std::time::Instant::now(),
        });
    }

    /// Go `TxnManager.EnterNewTxn`: enters the transaction `request` asks
    /// for, under the provider `newProviderWithRequest` chooses, initialized
    /// as that provider's `OnInitialize` does for the request type:
    ///
    /// * `WithBeginStmt` / `Default`: `BEGIN` activates the transaction at
    ///   once (`activeNow`), a stale `BEGIN` at its as-of timestamp;
    /// * `BeforeStmt`: before a statement that finds no transaction, a lazy
    ///   one -- the `autocommit = 0` transaction (Go `InTxn` from its
    ///   activation), or an autocommit statement's implicit one;
    /// * `WithReplaceProvider`: a statement's `AS OF` read.
    pub fn enter_new_txn(
        &mut self,
        session: &Session,
        request: &EnterNewTxnRequest,
        inputs: EnterNewTxnInputs<'_>,
    ) -> Result<(), MysqlError> {
        self.enter_new_provider(session, request, inputs)?;
        session.trace_txn_enter(request.tp);
        // Go `EnterNewTxn`: `resetEvents`, `recordEvent("enter txn")`.
        self.events.on_enter_txn();
        Ok(())
    }

    fn enter_new_provider(
        &mut self,
        session: &Session,
        request: &EnterNewTxnRequest,
        inputs: EnterNewTxnInputs<'_>,
    ) -> Result<(), MysqlError> {
        // The new `TxnCtx` has no for-update timestamp and no locked values
        // of its own yet.
        session.current_for_update_ts().clear();
        session.txn_writes.pessimistic_lock_cache.reset();
        let pessimistic = match request.txn_mode {
            TxnMode::Pessimistic => true,
            TxnMode::Optimistic => false,
            TxnMode::FromVars => Self::is_pessimistic(session),
        };
        match request.tp {
            EnterNewTxnType::Default | EnterNewTxnType::WithBeginStmt => {
                self.begin(session, pessimistic, request.stale_read_ts, inputs.resource_group, inputs.schema_version)
            }
            // The `autocommit = 0` transaction: no statement read-ts record
            // (`enter_if_autocommit_off`); an autocommit statement passes its
            // own.
            EnterNewTxnType::BeforeStmt if inputs.read_ts.is_none() => {
                self.enter_pending(session, pessimistic, inputs.resource_group, inputs.schema_version);
                Ok(())
            }
            EnterNewTxnType::BeforeStmt => {
                let read_ts = inputs.read_ts.expect("checked by the arm above");
                self.decide_could_retry(session, pessimistic, EnterNewTxnType::BeforeStmt, false);
                self.enter_before_stmt(session, TxnKind::Implicit, pessimistic, inputs.resource_group, read_ts.clone());
                Ok(())
            }
            EnterNewTxnType::WithReplaceProvider => {
                let options = Self::statement_transaction_options(session);
                self.enter_stale(true, request.stale_read_ts, inputs.resource_group, options);
                Ok(())
            }
        }
    }

    /// Go `SetOptionsOnTxnActive`'s inputs: the validated session values and
    /// the statement ctx the transaction's requests report through.
    #[must_use]
    pub fn statement_transaction_options(session: &Session) -> SessionTransactionOptions {
        session.txn_options_from_vars()
            .with_statement_kv_context(session.statement_kv_context_cell())
            .with_temporary_tables(session.temporary_table_ids())
            .with_guarantee_linearizability(session.guarantee_linearizability())
            .with_kill_signal(session.kv_kill_signal())
            .with_lifecycle_hooks(session.commit_lifecycle_hooks())
            .with_commit_hook(session.commit_hook())
    }

    /// Ends the explicit transaction's hold on the slot (its commit or
    /// rollback follows).
    pub fn take_explicit(&mut self) -> Option<Box<dyn OpenClusterTransaction>> {
        self.explicit()?;
        self.txn.take().map(|entered| entered.provider.into_txn())
    }

    fn take_implicit(&mut self) -> Option<Box<dyn OpenClusterTransaction>> {
        if self.explicit().is_some() {
            return None;
        }
        let entered = self.txn.take()?;
        self.implicit_txn_pipelined = self.buffer.is_pipelined();
        Some(entered.provider.into_txn())
    }

    /// Go `PrepareTxnCtx` -> `EnterNewTxn(EnterNewTxnBeforeStmt)`: the
    /// transaction (Go's one `LazyTxn`, writable whatever the statement) is
    /// entered unprepared, an autocommit statement's or the `autocommit = 0`
    /// one, and pessimistic when `decideTxnMode` says so. `AdviseWarmup`
    /// requests its timestamp (Go `newOracleFuture`); an autocommit
    /// statement's optimistic provider may make it a `MaxUint64` read instead
    /// (`AdviseOptimizeWithPlan`'s `forcePrepareConstStartTS`); its first
    /// read, lock or write activates it (`ActivateTxn`) and records its start
    /// in `read_ts`. Fair locking starts per statement, from the pessimistic
    /// provider's `OnPessimisticStmtStart`.
    fn enter_before_stmt(
        &mut self,
        session: &Session,
        kind: TxnKind,
        pessimistic: bool,
        resource_group: &str,
        read_ts: tidb_domain_core::cluster_transactions::StatementReadTs,
    ) {
        let constant = (kind == TxnKind::Implicit && !pessimistic).then(|| ConstantFuture {
            transactions: Arc::clone(&self.transactions),
            resource_group: tidb_kv::resource_group_name_cow(resource_group),
            read_ts: read_ts.clone(),
        });
        let oracle: OracleFuture = {
            let transactions = Arc::clone(&self.transactions);
            let resource_group = tidb_kv::resource_group_name_cow(resource_group);
            let start = TxnStart::new(session, read_ts);
            Box::new(move |pipelined| {
                let future = start.prepare(&*transactions, &resource_group, pessimistic, pipelined);
                Box::new(move |options| start.wait(future, options))
            })
        };
        let txn = Box::new(LazyTxn::new_unprepared(
            pessimistic,
            Self::statement_transaction_options(session),
            self.buffer.clone(),
            oracle,
            constant,
            session.enter_related_table_for_read_only(),
        ));
        // An autocommit statement ends its implicit transaction before the
        // next statement enters one.
        debug_assert!(self.txn.is_none(), "a transaction entered over another");
        self.txn = Some(EnteredTxn {
            kind,
            provider: new_provider_with_request(false, pessimistic, &session.isolation_for_provider(), txn),
            create_time: std::time::Instant::now(),
        });
    }

    /// Go `StalenessTxnContextProvider.OnInitialize`: a read-only
    /// transaction at the as-of timestamp, its statements read through the
    /// staleness provider (`activateStaleTxn` for a stale `BEGIN`,
    /// `enterNewStaleTxnWithReplaceProvider` for one statement).
    fn enter_stale(
        &mut self,
        statement_only: bool,
        ts: u64,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) {
        let future = tidb_domain_core::cluster_transactions::TsFuture::Constant(ts);
        let future = self.transactions.prepare_ts_future(future, resource_group, false, None);
        let opener: TransactionOpener = Box::new(move |options| future.wait(options));
        let txn = Box::new(LazyTxn::new_implicit_read(options, opener));
        debug_assert!(self.txn.is_none(), "a transaction entered over another");
        self.could_retry = false;
        self.txn = Some(EnteredTxn {
            kind: if statement_only { TxnKind::Implicit } else { TxnKind::Stale },
            provider: new_provider_with_request(true, false, "", txn),
            create_time: std::time::Instant::now(),
        });
    }

    /// Ends a stale transaction (it publishes nothing).
    fn end_stale(&mut self) {
        if self.txn.as_ref().is_some_and(|entered| entered.kind == TxnKind::Stale) {
            if let Some(entered) = self.txn.take() {
                let _ = entered.provider.into_txn().rollback();
            }
        }
    }

    /// Go `RollbackTxn` for an autocommit statement that failed or is
    /// replayed: the implicit transaction ends without publishing.
    pub fn rollback_implicit(&mut self) {
        if let Some(transaction) = self.take_implicit() {
            let _ = transaction.rollback();
        }
    }

    /// Go `LazyTxn`'s captured uniqueness-check policy of the open transaction.
    #[must_use]
    pub fn lazy_uniqueness_check_enabled(&self) -> bool {
        self.lazy_uniqueness_check_enabled
    }

    /// The session's staged writes.
    #[must_use]
    pub fn buffer(&self) -> &MutationBuffer {
        &self.buffer
    }

    /// The store the session's transactions open on.
    #[must_use]
    pub fn transactions(&self) -> &Arc<dyn ClusterTransactions> {
        &self.transactions
    }

    /// Go's MDL considers a RUNNING statement a user of its schema version;
    /// this hold is what keeps a Go DDL owner from publishing a drop under a
    /// statement mid-flight. Dropped with the scope.
    #[must_use]
    pub fn hold_schema_pin(&self, schema_version: i64) -> Box<dyn Send> {
        self.schema_pins.hold(self.connection_id, schema_version)
    }

    /// [`Self::hold_schema_pin`] for the running statement, replacing the pin
    /// of the transaction it ran in before.
    pub(crate) fn pin_statement_schema(&mut self, schema_version: i64) {
        self.statement_pin = Some(self.hold_schema_pin(schema_version));
    }

    /// The statement ended.
    pub(crate) fn unpin_statement_schema(&mut self) {
        self.statement_pin = None;
    }

    /// This manager for the running statement's session to hold; the empty
    /// one left behind is overwritten when the statement returns it.
    pub(crate) fn take_for_statement(&mut self) -> Self {
        let empty = Self::new(
            Arc::clone(&self.transactions),
            Arc::clone(&self.schema_pins),
            self.connection_id,
            self.buffer.clone(),
        );
        std::mem::replace(self, empty)
    }

    /// Go `ActivateTxn` of the entered transaction.
    pub(crate) fn activate_current(&mut self) -> Result<(), MysqlError> {
        match self.txn.as_mut() {
            Some(entered) => entered.provider.activate_txn().map(|_| ()),
            None => Ok(()),
        }
    }

    /// Go `doCommitWithRetry`'s `txnSize` of the last autocommit commit.
    #[must_use]
    pub fn autocommit_txn_bytes(&self) -> usize {
        self.autocommit_txn_bytes
    }

    /// Go `resolveTxnMode` of `newProviderWithRequest`: `BEGIN <mode>` wins, a
    /// bare `BEGIN` falls back to `@@tidb_txn_mode` -- whose default is
    /// PESSIMISTIC (`vardef.DefTiDBTxnMode`). The session resolved the keyword
    /// half at `BEGIN`; the variable half covers `SET autocommit = 0`, which
    /// carries no keyword.
    fn is_pessimistic(session: &Session) -> bool {
        match session.txn_mode() {
            Some(mode) => mode.is_pessimistic(),
            None => session.vars().txn_mode().is_pessimistic(),
        }
    }

    /// Go `PrepareTxnCtx` for `autocommit = 0`: enters the transaction when the
    /// statement about to run needs one and none is entered.
    pub fn enter_if_autocommit_off(
        &mut self,
        session: &Session,
        resource_group: &str,
        schema_version: i64,
    ) {
        // Go `PrepareTxnCtx`: `if s.txn.validOrPending() { return nil }`.
        if self.txn.is_some() || session.is_autocommit() {
            return;
        }
        let request = EnterNewTxnRequest {
            tp: EnterNewTxnType::BeforeStmt,
            stale_read_ts: session.historical_read_ts().unwrap_or(0),
            ..EnterNewTxnRequest::default()
        };
        let inputs = EnterNewTxnInputs { resource_group, schema_version, read_ts: None, autocommit_write: false };
        // A pending transaction enters without failing; its activation
        // reports the error.
        let _ = self.enter_new_txn(session, &request, inputs);
    }

    /// Go `PrepareTxnCtx` -> `EnterNewTxn(EnterNewTxnBeforeStmt)`
    /// (`pkg/session/session.go:4908`): the `autocommit = 0` transaction is
    /// entered but left pending. It takes its timestamp, publishes
    /// `TxnCtx.StartTS` and registers in `information_schema.tidb_trx` at the
    /// first statement that activates it (`lazy_transaction`).
    fn enter_pending(&mut self, session: &Session, pessimistic: bool, resource_group: &str, schema_version: i64) {
        if let Some(ts) = session.historical_read_ts() {
            // A stale read publishes its own timestamp and opens no store
            // transaction.
            let _ = self.begin(session, pessimistic, ts, resource_group, schema_version);
            return;
        }
        self.decide_could_retry(session, pessimistic, EnterNewTxnType::BeforeStmt, true);
        self.enter_before_stmt(session, TxnKind::Explicit, pessimistic, resource_group, Self::txn_read_ts(session));
        self.pin_schema(session, schema_version);
    }

    /// Where the start timestamp of a transaction over several statements is
    /// published.
    fn txn_read_ts(session: &Session) -> tidb_domain_core::cluster_transactions::StatementReadTs {
        tidb_domain_core::cluster_transactions::StatementReadTs::new(
            session.current_tso().clone(),
            session.transaction_observer(),
            Some(session.phase_durations()),
        )
    }

    /// Go `LazyTxn.changeToInvalid` of a pending transaction, which
    /// `finishStmt` ("dispose the pending start ts") and `rollbackOnError`
    /// come to: a statement that did not activate the `autocommit = 0`
    /// transaction leaves none, so the next one enters its own.
    pub(crate) fn change_pending_to_invalid(&mut self) {
        if self.explicit().is_some_and(|txn| txn.start_ts_if_active().is_none()) {
            self.txn = None;
            self.pin = None;
        }
    }

    /// The transaction reads this catalog version until it ends; the pin is
    /// what a Go owner's `WaitVersionSynced` waits out (Go
    /// `CheckOldRunningTxn`, at this port's whole-transaction scope).
    fn pin_schema(&mut self, session: &Session, schema_version: i64) {
        self.lazy_uniqueness_check_enabled = !session.pessimistic_constraint_check_in_place();
        self.pin = Some(self.schema_pins.hold(self.connection_id, schema_version));
    }

    /// Go `EnterNewTxnWithBeginStmt`: `BEGIN` activates the transaction at
    /// once (`OnInitialize`'s `activeNow`, `isolation/base.go:88`), so its
    /// timestamp is taken here; a stale `BEGIN` (`stale_read_ts`) at its
    /// as-of timestamp.
    fn begin(
        &mut self,
        session: &Session,
        pessimistic: bool,
        stale_read_ts: u64,
        resource_group: &str,
        schema_version: i64,
    ) -> Result<(), MysqlError> {
        if stale_read_ts != 0 {
            let ts = stale_read_ts;
            session.current_tso().publish(ts);
            if let Some(observer) = session.transaction_observer() {
                observer.activated(ts);
            }
            self.enter_stale(false, ts, resource_group, Self::statement_transaction_options(session));
            return Ok(());
        }
        session.txn_writes.enter_mdl();
        self.decide_could_retry(session, pessimistic, EnterNewTxnType::WithBeginStmt, true);
        let related = session.enter_related_table_for_read_only();
        related.before_activate();
        let start = TxnStart::new(session, Self::txn_read_ts(session));
        let future = start.prepare(&*self.transactions, resource_group, pessimistic, None);
        let transaction =
            start.wait(future, Self::statement_transaction_options(session)).map_err(MysqlError::from)?;
        related.check_activated().map_err(|error| error.to_mysql_error())?;
        let txn = Box::new(LazyTxn::new_active(pessimistic, transaction, &self.buffer));
        self.set_explicit(txn, pessimistic, &session.isolation_for_provider());
        self.pin_schema(session, schema_version);
        Ok(())
    }

    /// Go `executeSavepoint`'s `Txn(true)` and `GetMemBuffer().Checkpoint()`:
    /// with autocommit OFF the SAVEPOINT is what ACTIVATES the pending
    /// transaction. In autocommit no transaction is open and there is nothing
    /// to mark (`None`), which is what leaves a later `ROLLBACK TO` to report
    /// 1305 (captured).
    pub fn savepoint_checkpoint(
        &mut self,
        session: &Session,
        resource_group: &str,
        schema_version: i64,
    ) -> Result<Option<BufferCheckpoint>, MysqlError> {
        self.enter_if_autocommit_off(session, resource_group, schema_version);
        let Some(transaction) = self.explicit() else {
            return Ok(None);
        };
        transaction.activate().map_err(|error| error.to_mysql_error())?;
        Ok(Some(self.buffer.checkpoint()))
    }

    /// Go `RollbackMemDBToCheckpoint`: the staged writes go back to the
    /// checkpoint a savepoint took.
    pub fn rollback_mem_db_to_checkpoint(&mut self, checkpoint: &BufferCheckpoint) {
        self.buffer.restore(checkpoint.clone());
    }

    /// Go `doCommit` -> `LazyTxn.Commit`: the store commit with their test
    /// failpoints, which fail it as a retryable commit (`kv.ErrTxnRetryable`;
    /// the caller rolls the transaction back, as `doCommitWithRetry` does) or
    /// report a future commit timestamp.
    fn commit_lazy_txn(
        transaction: Box<dyn OpenClusterTransaction>,
        buffer: &tidb_store_driver_txn::cluster_storage::MutationBuffer,
        has_temporary_data: bool,
    ) -> Result<u64, MysqlError> {
        let retryable = || -> MysqlError { tidb_terror::MysqlError::from_terror(&tidb_kv::kv_errors::ERR_TXN_RETRYABLE) };
        let mut fail = false;
        // Go `doCommit`: "mockCommitError and mockGetTSErrorInRetry use to
        // test PR #8743."
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockCommitError").is_some_and(|value| value.bool())
            && tidb_failpoint::eval("tikvclient/mockCommitErrorOpt").is_some()
        {
            fail = true;
        }
        // Go `LazyTxn.Commit`: "mockCommitError8942 is used for PR #8942."
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockCommitError8942").is_some_and(|value| value.bool()) {
            fail = true;
        }
        // "mockCommitRetryForAutoIncID is used to mock an commit retry for
        // adjustAutoIncrementDatum."
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockCommitRetryForAutoIncID")
            .is_some_and(|value| value.bool())
            && !crate::txn::mock_auto_inc_id_retry()
        {
            crate::txn::enable_mock_auto_inc_id_retry();
            fail = true;
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockCommitRetryForAutoRandID")
            .is_some_and(|value| value.bool())
            && crate::txn::need_mock_auto_rand_id_retry()
        {
            crate::txn::decrease_mock_auto_rand_id_retry_count();
            fail = true;
        }
        if fail {
            let _ = transaction.rollback();
            return Err(retryable());
        }
        // Go `commitTxnWithTemporaryData`, for a transaction without
        // temporary-table data.
        if !has_temporary_data {
            if let Some(ms) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockSleepBeforeTxnCommit") {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(u64::try_from(ms.int()).unwrap_or(0)));
            }
        }
        let commit_ts = transaction.commit(buffer)?;
        // Go `LazyTxn.Commit`: `lastCommitTS` from `mockFutureCommitTS`.
        Ok(tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockFutureCommitTS")
            .and_then(|value| u64::try_from(value.int()).ok())
            .unwrap_or(commit_ts))
    }

    /// Go `LazyTxn.Commit`'s `lastCommitTS = CommitTS()` once the commit
    /// succeeded; a read-only commit (0) keeps the previous one, as Go's
    /// `CommitTxn` does. `@@tidb_last_txn_info` was written by the commit
    /// hook.
    ///
    /// Go `doCommitWithRetry`: a commit timestamp before the session's last
    /// one fails the commit ("lastCommitTS could be the same, e.g. when the
    /// txn is considered readonly").
    fn record_commit_ts(session: &mut Session, commit_ts: u64) -> Result<(), MysqlError> {
        if commit_ts != 0 {
            if commit_ts < session.vars.last_commit_ts {
                tidb_logutil::bg_logger().error(
                    "check lastCommitTS failed",
                    &[
                        tidb_log::Field::uint("sessionLastCommitTS", session.vars.last_commit_ts),
                        tidb_log::Field::uint("txnLastCommitTS", commit_ts),
                        tidb_log::Field::string("sql", session.sql_for_log()),
                    ],
                );
                return Err(MysqlError::unknown(format!(
                    "txn commit_ts:{commit_ts} is before session last_commit_ts:{}",
                    session.vars.last_commit_ts
                )));
            }
            session.vars.last_commit_ts = commit_ts;
            session.last_commit_ts_cell.store(commit_ts, std::sync::atomic::Ordering::Release);
        }
        tidb_metrics::ddl_ingest_collector::ddl_commit_temp_index_write(session.connection_id());
        Ok(())
    }

    /// The staged writes' size and key count, read before the commit resets
    /// the buffer.
    #[must_use]
    pub fn buffer_write_details(&self) -> (isize, isize) {
        let (write_size, write_keys) = self.buffer.write_details();
        (write_size as isize, write_keys as isize)
    }

    /// Observes the committed transaction's write size.
    pub fn record_write_details(session: &mut Session, (write_size, write_keys): (isize, isize)) {
        if write_size > 0 {
            session
                .get_txn_write_throughput_sli()
                .add_txn_write_size(write_size, write_keys);
        }
    }

    /// Whether the current transaction has staged or pipelined writes (Go
    /// `!txn.IsReadOnly()`).
    #[must_use]
    pub fn has_pending_writes(&self) -> bool {
        !self.buffer.is_empty() || self.buffer.is_pipelined()
    }

    /// Commits the autocommit statement's implicit transaction when the
    /// session is not inside `BEGIN`: the statement's `CommitTxn` (Go
    /// `autoCommitAfterStmt`).
    ///
    /// A transaction that staged nothing -- every read statement -- reaches
    /// no store and spends no timestamp, as a Go COMMIT of a transaction that
    /// wrote nothing does.
    pub fn flush_if_autocommit(
        &mut self,
        session: &mut Session,
        hooks: &CommitHooksSource<'_>,
    ) -> Result<(), MysqlError> {
        if self.explicit().is_some() || session.in_transaction() {
            return Ok(());
        }
        // Go `CommitTxn` counts them whether the commit succeeds or not.
        TTL_INSERT_ROWS_COUNT.inc_by(session.txn_writes.take_insert_ttl_rows_count() as f64);
        // Go `doCommitWithRetry`'s deferred `OnTxnEnd`.
        let start_ts = session.txn_ctx_start_ts();
        let mut commit_trace = None;
        // Go `doCommitWithRetry` returns for a transaction that is not valid
        // (never activated); a read's is, a point read's at MaxTS too, and
        // counts.
        let ended = self
            .current()
            .filter(|_| session.current_tso().value() != 0)
            .zip(self.create_time())
            .map(|(txn, created)| EndedTxn { pessimistic: txn.is_pessimistic(), created, start_ts });
        let outcome = self.commit_autocommit_txn(session, hooks, &mut commit_trace);
        // Go `doCommit` ends a valid transaction with `ClearDiskFullOpt`.
        if ended.is_some() {
            session.vars.disk_full_opt = Default::default();
        }
        if let Some(commit_trace) = commit_trace {
            commit_trace.finish(session, &outcome);
        }
        if outcome.is_err() {
            self.failed_commit = ended;
        } else {
            // A replay enters its own `TxnCtx`, whose statements `s.retry`
            // does not count.
            let replayed = self.failed_commit.take().is_some();
            if let Some(ended) = ended {
                let statements = if replayed { 0 } else { session.txn_ctx_statement_count() };
                record_on_transaction_execution(session, false, statements, ended);
            }
        }
        self.on_txn_end(session, start_ts);
        outcome
    }

    /// Go `TxnCtx.StartTS` of the autocommit transaction whose commit failed.
    pub(crate) fn failed_commit_start_ts(&self) -> Option<u64> {
        self.failed_commit.map(|ended| ended.start_ts)
    }

    /// [`log_can_not_retry_txn`] of the autocommit transaction whose commit
    /// failed.
    pub(crate) fn log_can_not_retry(&self, session: &Session, error: &MysqlError) {
        if let Some(ended) = self.failed_commit {
            session.log_assertion_failure(error);
            log_can_not_retry_txn(session, error, ended.pessimistic);
        }
    }

    /// The end of Go `doCommitWithRetry` for an autocommit transaction that
    /// failed to commit and is not replayed (any more).
    pub(crate) fn finish_failed_commit(&mut self, session: &Session, error: &MysqlError, replayed: bool) {
        if let Some(ended) = self.failed_commit.take() {
            let statements = if replayed { 0 } else { session.txn_ctx_statement_count() };
            record_on_transaction_execution(session, true, statements, ended);
            log_commit_failed(session, error);
        }
    }

    /// Go `autoCommitAfterStmt`'s rollback of a statement that failed outside
    /// a transaction. `created` is Go `TxnCtx.CreateTime`.
    pub(crate) fn record_autocommit_abort(&self, session: &Session, pessimistic: bool, created: std::time::Instant) {
        // A replay fails inside `doCommitWithRetry`, which records its own.
        if self.failed_commit.is_some() {
            return;
        }
        tidb_logutil::bg_logger().info("rollbackTxn called due to ddl/autocommit failure", &[]);
        record_abort_txn_duration(session, pessimistic, created);
    }

    /// Rolls back a transaction refused before its commit.
    fn abandon_txn(&mut self, session: &mut Session, transaction: Box<dyn OpenClusterTransaction>) {
        self.pin = None;
        self.buffer
            .set_memory_footprint_change_hook(std::sync::Arc::new(|_: u64| {}));
        let _ = transaction.rollback();
        self.buffer.reset();
        session.clear_txn_writes();
        session.reset_txn_fair_locking();
        if let Some(observer) = session.transaction_observer() {
            observer.finished();
        }
    }

    /// Go `CommitTxn` of an autocommit statement's transaction.
    fn commit_autocommit_txn(
        &mut self,
        session: &mut Session,
        hooks: &CommitHooksSource<'_>,
        commit_trace: &mut Option<CommitTrace>,
    ) -> Result<(), MysqlError> {
        // Go `doCommitWithRetry` returns for `!txn.Valid()`, a transaction
        // no statement activated.
        let transaction = self
            .take_implicit()
            .filter(|transaction| transaction.start_ts_if_active().is_some() || !self.buffer.is_empty());
        // Go's autocommit `CommitTxn`, which a failed commit has run too.
        session.set_txn_isolation_level_one_shot_state_for_next_txn();
        let runaway = session.statement_runaway.write_checker();
        let nothing_written = |runaway: Option<Arc<dyn tidb_kv::WriteRunawayChecker>>| {
            runaway.map_or(Ok(()), |runaway| runaway.before_commit(Default::default()))
                .map_err(|error| tidb_terror::MysqlError::from_terror(&error))
        };
        let Some(mut transaction) = transaction else {
            // Go `doCommitWithRetry` returns for a transaction that is not
            // valid: a statement that entered none staged nothing (a write
            // activates the transaction it stages in).
            debug_assert!(self.buffer.is_empty(), "writes staged outside a transaction");
            self.autocommit_txn_bytes = 0;
            session.finish_txn_fair_locking(true);
            return nothing_written(runaway);
        };
        let write_details = self.buffer_write_details();
        self.autocommit_txn_bytes = write_details.0.unsigned_abs();
        let pipelined = self.buffer.is_pipelined();
        *commit_trace = CommitTrace::start(session, &*transaction, pipelined, write_details.0);
        // Go `doCommit` returns for `txn.IsReadOnly()`: every read
        // statement's transaction ends here, without the commit's checks,
        // lease renewal and write details.
        if transaction.is_read_only() && write_details.1 == 0 && !pipelined {
            // Go `changeToInvalid` drops the transaction with its MemDB.
            self.buffer.reset();
            session.publish_table_delta();
            session.finish_txn_fair_locking(true);
            return nothing_written(runaway);
        }
        // Go `doCommit` under `WriteChecker.CommitContext`: the execution was
        // cancelled after its last request.
        if let Some(runaway) = runaway.filter(|runaway| runaway.execution().is_cancelled()) {
            self.abandon_txn(session, transaction);
            return Err(crate::statement_lifecycle::handle_pending_sql_killer_signal(session)
                .or_else(|| runaway.execution_error().err().map(|error| MysqlError::from_terror(&error)))
                .unwrap_or_else(|| MysqlError::unknown("context canceled")));
        }
        // Go `autoCommitAfterStmt` -> `LazyTxn.Commit`: the transaction is
        // committing from here on.
        session.update_transaction_state(TxnRunningState::Committing);
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockSlowCommit");
        // Built only now: a statement that commits nothing needs none.
        let hooks = hooks.build(session);
        let hooks = &hooks;
        // Go `session.CommitTxn` (`pkg/session/session.go:544-554`): re-check
        // read-only mode before committing a non-read-only autocommit txn.
        if self.has_pending_writes() && session.is_restricted_by_read_only_mode() {
            self.abandon_txn(session, transaction);
            return Err(
                tidb_terror::MysqlError::from_terror(&tidb_plannererrors::ERR_SQLIN_READ_ONLY_MODE),
            );
        }
        let renew = session.start_cached_table_renew_lease()?;
        if let Err(error) = self.set_options_before_commit(session, hooks, &mut *transaction, renew.as_ref()) {
            self.abandon_txn(session, transaction);
            return Err(error);
        }
        let temporary = session
            .stage_temporary_data_commit(&self.buffer)
            .map_err(|error| MysqlError::unknown(format!("{error:?}")))?;
        let committed = Self::commit_lazy_txn(transaction, &self.buffer, temporary.is_some());
        drop(renew);
        Session::finish_temporary_data_commit(temporary, committed.is_ok());
        let outcome = match committed {
            Ok(committed) => match Self::record_commit_ts(session, committed) {
                Err(error) => {
                    session.clear_txn_writes();
                    Err(error)
                }
                Ok(()) => {
                    Self::record_write_details(session, write_details);
                    session.publish_table_delta();
                    Ok(())
                }
            },
            Err(error) => {
                self.buffer.reset();
                session.clear_txn_writes();
                Err(hooks.rewrite_write_conflict(error))
            }
        };
        // Go `finishStmt`'s `FinishExecuteStmt` after the commit ran.
        session.finish_txn_fair_locking(true);
        outcome
    }

    /// Go `SetOptionsBeforeCommit(txn, commitTSChecker)`.
    fn set_options_before_commit(
        &mut self,
        session: &Session,
        hooks: &CommitHooks,
        transaction: &mut dyn OpenClusterTransaction,
        renew: Option<&CachedTableRenewLease>,
    ) -> Result<(), MysqlError> {
        // A pipelined transaction already flushed its mutations into the
        // stores, so it takes no option; the invariants its designed use
        // keeps are checked instead.
        if self.buffer.is_pipelined() {
            return Self::check_pipelined_before_commit(session, renew.is_some());
        }
        let skipped = self.note_skipped_mdl_tables(hooks);
        let skipped = hooks.non_temp_skipped_ids(&skipped);
        // Go: "Schema change on global temporary tables doesn't affect
        // transactions."
        let mut related: Vec<i64> = {
            let temporary = session.txn_temporary_tables.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let deltas = session.txn_writes.table_delta_map.snapshot();
            deltas.keys().copied().filter(|id| !temporary.contains_key(id)).collect()
        };
        for id in &skipped {
            if !related.contains(id) {
                related.push(*id);
            }
        }
        let two_phase_commit = !skipped.is_empty();
        // "Set this option for 2 phase commit to validate schema lease. When
        // MDL is active, only tables that intentionally skipped MDL are
        // checked via schema delta so MDL-locked tables are not falsely
        // invalidated, while retaining all written/skipped IDs in case MDL is
        // disabled before commit validation runs."
        let schema_ver = hooks.schema_version();
        let mdl = session.txn_writes.enable_mdl() && tidb_vardef::is_mdl_enabled();
        let mut checker = hooks.schema_validator().map(|validator| {
            let validator = Arc::clone(validator);
            Arc::new(if mdl {
                SchemaChecker::new_with_skipped_mdl(validator, schema_ver, related, skipped)
            } else {
                SchemaChecker::new(validator, schema_ver, Some(related), true)
            })
        });
        let source = Self::txn_source(session)?;
        // Go: "If an auto-commit optimistic transaction can retry in
        // pessimistic mode, do not resolve locks when prewrite": the retry
        // waits for them, within `innodb_lock_wait_timeout`. COMMIT has left
        // `InTxn` when it reaches here.
        let no_resolve = self.could_retry && session.is_autocommit() && !transaction.is_pessimistic();
        transaction.set_options(&mut |transaction| {
            // Go: "transactions that skipped MDL on any table must use
            // standard 2PC to re-validate schema at commitTS after prewrite".
            if two_phase_commit {
                transaction.set_enable_async_commit(false);
                transaction.set_enable_1pc(false);
            }
            if let Some(checker) = checker.take() {
                transaction.set_schema_lease_checker(checker, schema_ver);
            }
            transaction.set_txn_source(source);
            if let Some(renew) = renew {
                transaction.set_commit_ts_upper_bound_check(renew.commit_ts_check().0);
            }
            if no_resolve {
                transaction.set_prewrite_encounter_lock_policy(PrewriteEncounterLockPolicy::NoResolve);
            }
        });
        Ok(())
    }

    /// Go `SetOptionsBeforeCommit`'s `kv.TxnSource`: a session TiCDC writes
    /// through marks its transactions, which TiCDC then does not replicate
    /// back.
    fn txn_source(session: &Session) -> Result<u64, MysqlError> {
        let mut source = 0;
        tidb_kv::set_cdc_write_source(&mut source, session.vars().cdc_write_source())
            .map_err(|error| MysqlError::unknown(error.to_string()))?;
        Ok(source)
    }

    /// Go `SetOptionsBeforeCommit`'s checks of a pipelined transaction.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn check_pipelined_before_commit(session: &Session, commit_ts_checker: bool) -> Result<(), MysqlError> {
        if !session.txn_writes.enable_mdl() {
            return Err(MysqlError::unknown(
                "cannot commit pipelined transaction without Metadata Lock: MDL is OFF",
            ));
        }
        if !session.txn_temporary_tables.lock().unwrap_or_else(std::sync::PoisonError::into_inner).is_empty() {
            return Err(MysqlError::unknown("pipelined dml with temporary tables is not allowed"));
        }
        if session.vars().cdc_write_source() != 0 {
            return Err(MysqlError::unknown("pipelined dml with CDC source is not allowed"));
        }
        if commit_ts_checker {
            return Err(MysqlError::unknown("pipelined dml with commitTS checker is not allowed"));
        }
        Ok(())
    }

    /// Ends the explicit transaction by publishing its buffer at its own start
    /// timestamp (Go `CommitTxn`).
    ///
    /// A `COMMIT` with no transaction open commits nothing: the previous
    /// statement's implicit transaction already ended.
    pub fn commit(
        &mut self,
        session: &mut Session,
        hooks: &CommitHooks,
    ) -> Result<(), MysqlError> {
        // Go `CommitTxn` counts them whether the commit succeeds or not.
        TTL_INSERT_ROWS_COUNT.inc_by(session.txn_writes.take_insert_ttl_rows_count() as f64);
        let start_ts = session.txn_ctx_start_ts();
        let mut commit_trace = None;
        let valid = session.current_tso().value() != 0;
        let result = self.commit_once(session, hooks, &mut commit_trace);
        // Go `doCommit` ends a valid transaction with `ClearDiskFullOpt`.
        if valid {
            session.vars.disk_full_opt = Default::default();
        }
        if let Some(commit_trace) = commit_trace {
            commit_trace.finish(session, &result);
        }
        // Go `doCommitWithRetry`'s deferred `OnTxnEnd`.
        self.on_txn_end(session, start_ts);
        // Go COMMIT's `FinishExecuteStmt` after `CommitTxn` ran.
        session.finish_txn_fair_locking(false);
        result
    }

    /// Takes the written cached tables' write leases and stages the local
    /// temporary tables' rows into the session data. The last value is the
    /// transaction's `kv.TxnSource`.
    #[allow(clippy::type_complexity)]
    fn prepare_commit(
        &self,
        session: &mut Session,
    ) -> Result<
        (
            Option<CachedTableRenewLease>,
            Option<(tidb_variable::temporary_table_data::SessionData, tidb_kv::StagingHandle)>,
        ),
        MysqlError,
    > {
        let renew = session.start_cached_table_renew_lease()?;
        let temporary = session
            .stage_temporary_data_commit(&self.buffer)
            .map_err(|error| MysqlError::unknown(format!("{error:?}")))?;
        Ok((renew, temporary))
    }

    fn commit_once(
        &mut self,
        session: &mut Session,
        hooks: &CommitHooks,
        commit_trace: &mut Option<CommitTrace>,
    ) -> Result<(), MysqlError> {
        // Go `session.CommitTxn` (`pkg/session/session.go:544-554`): prevent a
        // non-read-only explicit transaction from committing after read-only
        // mode is enabled.
        if self.explicit().is_some()
            && self.has_pending_writes()
            && session.is_restricted_by_read_only_mode()
        {
            let _ = self.rollback_explicit(session);
            return Err(
                tidb_terror::MysqlError::from_terror(&tidb_plannererrors::ERR_SQLIN_READ_ONLY_MODE),
            );
        }
        // What can refuse the commit before it starts runs while the manager
        // still owns the transaction, so a refusal rolls it back whole.
        let (renew, temporary) = match self.explicit() {
            None => (None, None),
            Some(_) => match self.prepare_commit(session) {
                Ok(prepared) => prepared,
                Err(error) => {
                    let _ = self.rollback_explicit(session);
                    return Err(error);
                }
            },
        };
        session.current_tso().clear();
        let created = self.create_time();
        let Some((mut transaction, created)) = self.take_explicit().zip(created) else {
            self.pin = None;
            self.end_stale();
            if let Some(observer) = session.transaction_observer() {
                observer.finished();
            }
            // Go `CommitTxn` -> `doCommitWithRetry` of a transaction that is
            // not valid: nothing to publish.
            debug_assert!(self.buffer.is_empty(), "writes staged outside a transaction");
            return Ok(());
        };
        // Before the pin releases the connection's related-table record, where
        // the skipped tables live.
        if let Err(error) = self.set_options_before_commit(session, hooks, &mut *transaction, renew.as_ref()) {
            self.abandon_txn(session, transaction);
            return Err(error);
        }
        self.pin = None;
        let write_details = self.buffer_write_details();
        // Go `session.Commit`'s `recordOnTransactionExecution`
        // (`session.go:897`): the transaction's wall-clock duration since
        // `BEGIN` and its statement count, labeled by pessimistic/optimistic
        // mode and the commit's outcome.
        *commit_trace = CommitTrace::start(session, &*transaction, self.buffer.is_pipelined(), write_details.0);
        let pessimistic = transaction.is_pessimistic();
        // Go `CommitTxn` -> `setLastTxnInfoBeforeTxnEnd`: the start-only
        // record is written before the commit, and the commit hook
        // overwrites it only when a commit really ran.
        let start_ts = transaction.start_ts_if_active();
        if let Some(start_ts) = start_ts {
            session.record_started_txn_info(start_ts);
        }
        // Go `LazyTxn.Commit`: the commit and its deferred cleanup may
        // release MemDB memory after the session tracker has been killed;
        // Rollback's dummy hook protects that terminal phase too.
        self.buffer
            .set_memory_footprint_change_hook(std::sync::Arc::new(|_: u64| {}));
        // Go `doCommit` leaves a read-only transaction uncommitted.
        if !transaction.is_read_only() || !self.buffer.is_empty() {
            session.update_transaction_state(TxnRunningState::Committing);
            // Go `LazyTxn.Commit`, after publishing TxnCommitting.
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockSlowCommit");
        }
        let commit_result = Self::commit_lazy_txn(transaction, &self.buffer, temporary.is_some());
        drop(renew);
        Session::finish_temporary_data_commit(temporary, commit_result.is_ok());
        if let Some(observer) = session.transaction_observer() {
            observer.finished();
        }
        // A pending transaction no statement activated has no commit to
        // observe (`doCommitWithRetry` returns for an invalid transaction).
        if start_ts.is_some() {
            record_on_transaction_execution(
                session,
                commit_result.is_err(),
                session.txn_ctx_statement_count(),
                EndedTxn { pessimistic, created, start_ts: start_ts.unwrap_or(0) },
            );
        }
        match commit_result {
            Ok(committed) => match Self::record_commit_ts(session, committed) {
                Err(error) => {
                    session.clear_txn_writes();
                    Err(error)
                }
                Ok(()) => {
                    Self::record_write_details(session, write_details);
                    session.publish_table_delta();
                    Ok(())
                }
            },
            Err(error) => {
                self.buffer.reset();
                session.clear_txn_writes();
                session.log_assertion_failure(&error);
                let error = hooks.rewrite_write_conflict(error);
                log_can_not_retry_txn(session, &error, pessimistic);
                log_commit_failed(session, &error);
                Err(error)
            }
        }
    }

    /// Drops the explicit transaction without publishing anything, along with
    /// every write it staged (Go `RollbackTxn`).
    pub fn rollback(&mut self, session: &mut Session) -> Result<(), MysqlError> {
        // Go `RollbackTxn`'s `OnTxnEnd`, at its end.
        let start_ts = session.txn_ctx_start_ts();
        session.trace_txn_rollback();
        let result = self.rollback_explicit(session);
        self.on_txn_end(session, start_ts);
        result
    }

    fn rollback_explicit(&mut self, session: &mut Session) -> Result<(), MysqlError> {
        session.reset_txn_fair_locking();
        session.clear_txn_writes();
        session.current_tso().clear();
        self.pin = None;
        let result = match self.take_explicit() {
            Some(transaction) => {
                // Go `RollbackTxn` observes no transaction metric; an
                // explicit `ROLLBACK` observes its own (`executeRollback`,
                // `Session::observe_rollback_statement`).
                // Go `RollbackTxn` -> `setLastTxnInfoBeforeTxnEnd`.
                let start_ts = transaction.start_ts_if_active();
                if let Some(start_ts) = start_ts {
                    session.record_started_txn_info(start_ts);
                }
                session.update_transaction_state(TxnRunningState::RollingBack);
                // Go `LazyTxn.Rollback`, after publishing TxnRollingBack.
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockSlowRollback");
                // When rolling back a txn, swap with a dummy hook to avoid
                // operations on an invalid memory tracker.
                self.buffer
                    .set_memory_footprint_change_hook(std::sync::Arc::new(|_: u64| {}));
                let result = transaction.rollback();
                if let Some(observer) = session.transaction_observer() {
                    observer.finished();
                }
                result.map_err(MysqlError::from)
            }
            None => {
                self.end_stale();
                if let Some(observer) = session.transaction_observer() {
                    observer.finished();
                }
                Ok(())
            }
        };
        // Rollback needs the native buffer's lock flags to release every key.
        self.buffer.reset();
        result
    }
}

/// Go `cachedTableRenewLease` (`session.go`): before a transaction that wrote
/// cached tables commits, each table's write lock is taken and kept alive
/// until the commit ends; the commit refuses a commit ts past any of the
/// write leases.
pub(crate) struct CachedTableRenewLease {
    leases: Vec<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    exits: Vec<tidb_goruntime::chan::Sender<()>>,
}

impl CachedTableRenewLease {
    /// Go `start`: waits until every table's `LockForWrite` returned.
    pub(crate) fn start(
        tables: &tidb_tblctx::temporary_table::CachedTables,
    ) -> Result<Option<Self>, MysqlError> {
        let tables: Vec<_> = tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        if tables.is_empty() {
            return Ok(None);
        }
        let (wg, done) = tidb_goruntime::chan::unbounded();
        let mut renew = Self {
            leases: Vec::with_capacity(tables.len()),
            exits: Vec::with_capacity(tables.len()),
        };
        for raw in tables {
            let table = raw
                .downcast::<tidb_table::tables::cache::CachedTable>()
                .map_err(|_| MysqlError::unknown("a cached table handle is not a cached table"))?;
            let lease = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let (exit, exit_rx) = tidb_goruntime::chan::unbounded();
            let (thread_lease, thread_wg) = (std::sync::Arc::clone(&lease), wg.clone());
            tidb_goruntime::go::spawn_os_thread(move || {
                table.write_lock_and_keep_alive(&exit_rx, &thread_lease, &thread_wg);
            });
            renew.leases.push(lease);
            renew.exits.push(exit);
        }
        drop(wg);
        let mut failure = None;
        for _ in 0..renew.leases.len() {
            if let Ok(Err(error)) = done.recv() {
                failure = Some(error);
            }
        }
        match failure {
            Some(error) => Err(MysqlError::unknown(error.to_string())),
            None => Ok(Some(renew)),
        }
    }

    /// Go `commitTSCheck`: a commit ts at or past a write lease fails the
    /// commit.
    pub(crate) fn commit_ts_check(&self) -> tidb_store_driver_txn::session_commit_protocol::CommitTsUpperBoundCheck {
        let leases = self.leases.clone();
        tidb_store_driver_txn::session_commit_protocol::CommitTsUpperBoundCheck(std::sync::Arc::new(
            move |commit_ts| {
                leases
                    .iter()
                    .all(|lease| commit_ts < lease.load(std::sync::atomic::Ordering::SeqCst))
            },
        ))
    }
}

/// Go `stop`: the keep-alives end with the commit.
impl Drop for CachedTableRenewLease {
    fn drop(&mut self) {
        self.exits.clear();
    }
}

/// Go `ActivateTxn`: "verify start_ts is later than any previous commit_ts
/// in the session" (a preset start timestamp -- a constant one, a
/// `tidb_snapshot` read -- is not checked; those open no oracle
/// transaction).
fn check_start_ts(start_ts: u64, last_commit_ts: &std::sync::atomic::AtomicU64) -> Result<(), StorageError> {
    let last = last_commit_ts.load(std::sync::atomic::Ordering::Acquire);
    if last > 0 && last > start_ts {
        tidb_logutil::bg_logger().error(
            "check session lastCommitTS failed",
            &[
                tidb_log::Field::uint("lastCommitTS", last),
                tidb_log::Field::uint("startTS", start_ts),
            ],
        );
        return Err(StorageError::Backend(format!("txn start_ts:{start_ts} is before session last_commit_ts:{last}")));
    }
    Ok(())
}

/// Go `maxDeferredSQLBytes`: the raw SQL a transaction keeps for redaction
/// deferred to the slow transaction log.
const MAX_DEFERRED_SQL_BYTES: usize = 64 * 1024;

/// Go `txnManager`'s slow transaction log state: `events`,
/// `deferredSQLBytes`, `lastInstant` and `enterTxnInstant`. A session keeps
/// it beside its transaction context, where Go's hooks fire.
#[derive(Debug, Default)]
pub(crate) struct TxnEvents {
    events: Vec<TxnEvent>,
    deferred_sql_bytes: usize,
    /// Go `lastInstant`; `None` is Go's zero time.
    last_instant: Option<tidb_goruntime::time::Instant>,
    /// Go `enterTxnInstant`; `None` is Go's zero time, also standing for
    /// Go's nil `events`.
    enter_txn_instant: Option<tidb_goruntime::time::Instant>,
    /// Whether this statement's `OnStmtStart` event is recorded: Go starts
    /// a statement once in `ExecuteStmt`, where a query here starts its
    /// provider again when it opens.
    stmt_started: bool,
    /// A plan is built outside a statement's execution (a PREPARE's), which
    /// Go's `finishStmt` does not end.
    building: bool,
}

/// A transaction event's text: a fixed name, or a statement's SQL shared
/// with the statement's observation (no copy per statement) or owned.
#[derive(Debug, Clone)]
pub(crate) enum EventText {
    Static(&'static str),
    Shared(std::sync::Arc<str>),
    Owned(String),
}

impl std::ops::Deref for EventText {
    type Target = str;

    fn deref(&self) -> &str {
        match self {
            Self::Static(text) => text,
            Self::Shared(text) => text,
            Self::Owned(text) => text,
        }
    }
}

impl PartialEq for EventText {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl Eq for EventText {}

impl From<&'static str> for EventText {
    fn from(text: &'static str) -> Self {
        Self::Static(text)
    }
}

impl From<String> for EventText {
    fn from(text: String) -> Self {
        Self::Owned(text)
    }
}

/// Go `event`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TxnEvent {
    event: EventText,
    duration: std::time::Duration,
    /// Go `redactMode`: the `tidb_redact_log` mode the event's SQL is
    /// normalized with when logged; empty when it is already final.
    redact_mode: String,
}

/// Go `time.Since` of a zero `time.Time`: `maxDuration`.
fn since(instant: Option<tidb_goruntime::time::Instant>) -> std::time::Duration {
    instant.map_or(std::time::Duration::from_nanos(i64::MAX as u64), |instant| instant.elapsed())
}

/// Go `parser.Normalize(sql, redact)`.
fn normalize_for_redact(sql: &str, redact: &str) -> String {
    tidb_parser::normalize(sql, tidb_parser::RedactionMode::parse(redact))
}

impl TxnEvent {
    /// Go `event.MarshalLogObject`: the SQL of a deferred event is
    /// normalized now, with the mode it was recorded under.
    fn log_object(&self) -> tidb_log::Value {
        tidb_log::Value::Object(vec![
            tidb_log::Field::string("event", self.logged_event()),
            tidb_log::Field::duration("gap", self.duration),
        ])
    }
}

impl TxnEvent {
    /// The `event` field Go's `MarshalLogObject` writes.
    pub(crate) fn logged_event(&self) -> String {
        if self.redact_mode.is_empty() {
            self.event.to_string()
        } else {
            normalize_for_redact(&self.event, &self.redact_mode)
        }
    }

    /// Go `event.event`, as recorded.
    #[cfg(test)]
    pub(crate) fn event(&self) -> &str {
        &self.event
    }

    /// Go `event.redactMode`.
    #[cfg(test)]
    pub(crate) fn redact_mode(&self) -> &str {
        &self.redact_mode
    }
}

impl TxnEvents {
    /// Go `txnManager.events`.
    #[cfg(test)]
    pub(crate) fn events(&self) -> &[TxnEvent] {
        &self.events
    }

    /// Go `recordEvent`.
    fn record_event(&mut self, name: EventText) -> &mut TxnEvent {
        if self.enter_txn_instant.is_none() {
            self.reset_events();
        }
        self.events.push(TxnEvent { event: name, duration: since(self.last_instant), redact_mode: String::new() });
        self.last_instant = Some(tidb_goruntime::time::Instant::now());
        self.events.last_mut().expect("just pushed")
    }

    /// Go `resetEvents`.
    fn reset_events(&mut self) {
        self.events.clear();
        self.deferred_sql_bytes = 0;
        self.enter_txn_instant = Some(tidb_goruntime::time::Instant::now());
    }

    /// Go `EnterNewTxn`'s events.
    pub(crate) fn on_enter_txn(&mut self) {
        self.reset_events();
        self.record_event("enter txn".into());
    }

    /// Go `OnStmtStart`'s event: the statement's original text, whose
    /// redaction (`tidb_redact_log` = `mode`) waits for the log while the
    /// transaction's budget holds it.
    /// `shared` is the statement's SQL as its observation holds it: the
    /// event shares it when it is the same text.
    pub(crate) fn on_stmt_start(&mut self, sql: &[u8], shared: Option<&std::sync::Arc<str>>, mode: &str) {
        if std::mem::replace(&mut self.stmt_started, true) {
            return;
        }
        let deferred_sql_bytes = self.deferred_sql_bytes;
        let text = match shared {
            Some(shared) if shared.as_bytes() == sql => EventText::Shared(std::sync::Arc::clone(shared)),
            _ => EventText::Owned(String::from_utf8_lossy(sql).into_owned()),
        };
        let event = self.record_event(text);
        if mode.is_empty() || mode == tidb_vardef::tidb_vars::OFF {
            return;
        }
        if sql.len() > MAX_DEFERRED_SQL_BYTES - deferred_sql_bytes {
            // Normalized eagerly once the budget cannot fit the statement;
            // an empty mode keeps MARKER output from being normalized again.
            event.event = normalize_for_redact(&String::from_utf8_lossy(sql), mode).into();
        } else {
            event.redact_mode = mode.to_owned();
            self.deferred_sql_bytes += sql.len();
        }
    }

    /// A new statement, whose `OnStmtStart` is still to come.
    pub(crate) fn begin_stmt(&mut self) {
        self.stmt_started = false;
    }

    /// Go `OnStmtEnd`.
    pub(crate) fn on_stmt_end(&mut self) {
        self.record_event("stmt end".into());
    }

    /// Marks the start or the end of a build no `finishStmt` follows.
    pub(crate) fn set_building(&mut self, building: bool) {
        self.building = building;
    }

    /// Go `OnStmtCommit`'s event.
    pub(crate) fn on_stmt_commit(&mut self) {
        if !self.building {
            self.record_event("stmt commit".into());
        }
    }

    /// Go `OnStmtRollback`'s event.
    pub(crate) fn on_stmt_rollback(&mut self) {
        if !self.building {
            self.record_event("stmt rollback".into());
        }
    }

    /// Go `OnTxnEnd`'s events: a transaction that took at least
    /// `threshold_ms` (when set) is logged with them, and the raw SQL kept
    /// for redaction is released.
    /// Answers the transaction's duration and whether it was slow.
    pub(crate) fn on_txn_end(&mut self, threshold_ms: u64, conn: u64, start_ts: u64) -> (std::time::Duration, bool) {
        self.events.push(TxnEvent {
            event: "txn end".into(),
            duration: since(self.last_instant),
            redact_mode: String::new(),
        });
        let duration = since(self.enter_txn_instant);
        let slow = threshold_ms > 0 && u64::try_from(duration.as_millis()).unwrap_or(u64::MAX) >= threshold_ms;
        if slow {
            tidb_logutil::bg_logger().info(
                "slow transaction",
                &[
                    tidb_log::Field::duration("duration", duration),
                    tidb_log::Field::uint("conn", conn),
                    tidb_log::Field::uint("txnStartTS", start_ts),
                    tidb_log::Field::new(
                        "events",
                        tidb_log::Value::Array(self.events.iter().map(TxnEvent::log_object).collect()),
                    ),
                ],
            );
        }
        // Go `clear(m.events)`: the raw SQL kept for lazy redaction goes.
        self.events.clear();
        self.deferred_sql_bytes = 0;
        self.last_instant = Some(tidb_goruntime::time::Instant::now());
        (duration, slow)
    }
}

/// Go `doCommitWithRetry`'s log of a failed commit it does not retry.
fn log_can_not_retry_txn(session: &Session, error: &MysqlError, pessimistic: bool) {
    if crate::session_log::err_is_noisy(error.identity) {
        return;
    }
    use tidb_log::Field;
    let vars = session.vars();
    session.logger().warn(
        "can not retry txn",
        &[
            Field::string("label", session.get_sql_label()),
            tidb_logutil::zap_error(error.error_string()),
            Field::bool("IsBatchInsert", vars.batch_insert()),
            Field::bool("IsPessimistic", pessimistic),
            Field::bool("InRestrictedSQL", vars.restricted_sql),
            Field::int("tidb_retry_limit", vars.retry_limit()),
            Field::bool("tidb_disable_txn_auto_retry", ActivationVars { session, in_txn: false }.disable_txn_auto_retry()),
        ],
    );
}

/// Go `doCommitWithRetry`'s last log; the transaction is over, so its
/// `GoString` is the invalid one.
fn log_commit_failed(session: &Session, error: &MysqlError) {
    if crate::session_log::err_is_noisy(error.identity) {
        return;
    }
    session.logger().warn(
        "commit failed",
        &[
            tidb_log::Field::string("finished txn", INVALID_TXN),
            tidb_logutil::zap_error(error.error_string()),
        ],
    );
}

/// Go `LazyTxn.GoString` of a transaction that has ended.
pub(crate) const INVALID_TXN: &str = "Txn{state=invalid}";

/// Go `recordAbortTxnDuration`: a rolled-back transaction's duration.
pub(crate) fn record_abort_txn_duration(session: &Session, pessimistic: bool, created: std::time::Instant) {
    use crate::session_metrics as m;
    let series = match (pessimistic, session.vars().restricted_sql) {
        (true, true) => &m::TRANSACTION_DURATION_PESSIMISTIC_ABORT_INTERNAL,
        (true, false) => &m::TRANSACTION_DURATION_PESSIMISTIC_ABORT_GENERAL,
        (false, true) => &m::TRANSACTION_DURATION_OPTIMISTIC_ABORT_INTERNAL,
        (false, false) => &m::TRANSACTION_DURATION_OPTIMISTIC_ABORT_GENERAL,
    };
    series.observe(created.elapsed().as_secs_f64());
}

/// The end of Go `doCommitWithRetry` for the transaction a statement's own
/// `NewTxnInStmt` opened, which is always optimistic.
pub(crate) fn record_new_txn_in_stmt_commit(session: &Session, statements: u64, created: std::time::Instant) {
    record_on_transaction_execution(session, false, statements, EndedTxn { pessimistic: false, created, start_ts: 0 });
}

/// Go `session.recordOnTransactionExecution`: a committed (or failed)
/// transaction's duration and statement count, on Go's bound series.
fn record_on_transaction_execution(session: &Session, failed: bool, statements: u64, txn: EndedTxn) {
    use crate::session_metrics as m;
    let EndedTxn { pessimistic, created, .. } = txn;
    let duration = created.elapsed().as_secs_f64();
    let counter = statements as f64;
    // Go `isInternalTxn`: the `RequestSourceInternal` option, which the
    // provider sets for a restricted-SQL session.
    let internal = session.vars().restricted_sql;
    let (duration_series, counter_series) = match (pessimistic, failed, internal) {
        (true, true, true) => (&m::TRANSACTION_DURATION_PESSIMISTIC_ABORT_INTERNAL, &m::STATEMENT_PER_TRANSACTION_PESSIMISTIC_ERROR_INTERNAL),
        (true, true, false) => (&m::TRANSACTION_DURATION_PESSIMISTIC_ABORT_GENERAL, &m::STATEMENT_PER_TRANSACTION_PESSIMISTIC_ERROR_GENERAL),
        (true, false, true) => (&m::TRANSACTION_DURATION_PESSIMISTIC_COMMIT_INTERNAL, &m::STATEMENT_PER_TRANSACTION_PESSIMISTIC_OK_INTERNAL),
        (true, false, false) => (&m::TRANSACTION_DURATION_PESSIMISTIC_COMMIT_GENERAL, &m::STATEMENT_PER_TRANSACTION_PESSIMISTIC_OK_GENERAL),
        (false, true, true) => (&m::TRANSACTION_DURATION_OPTIMISTIC_ABORT_INTERNAL, &m::STATEMENT_PER_TRANSACTION_OPTIMISTIC_ERROR_INTERNAL),
        (false, true, false) => (&m::TRANSACTION_DURATION_OPTIMISTIC_ABORT_GENERAL, &m::STATEMENT_PER_TRANSACTION_OPTIMISTIC_ERROR_GENERAL),
        (false, false, true) => (&m::TRANSACTION_DURATION_OPTIMISTIC_COMMIT_INTERNAL, &m::STATEMENT_PER_TRANSACTION_OPTIMISTIC_OK_INTERNAL),
        (false, false, false) => (&m::TRANSACTION_DURATION_OPTIMISTIC_COMMIT_GENERAL, &m::STATEMENT_PER_TRANSACTION_OPTIMISTIC_OK_GENERAL),
    };
    duration_series.observe(duration);
    counter_series.observe(counter);
}
