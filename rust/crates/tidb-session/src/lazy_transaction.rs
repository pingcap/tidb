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

//! Go's pending transaction (`LazyTxn` in the pending state) for the
//! cluster node.
//!
//! `session.PrepareTxnCtx` (`pkg/session/session.go:4908`) enters a new
//! transaction with `EnterNewTxnBeforeStmt` for any statement that finds no
//! valid or pending one, and `baseTxnContextProvider.OnInitialize`
//! (`pkg/sessiontxn/isolation/base.go:81`) leaves it unactivated
//! (`activeNow = false`): no timestamp is taken and `TxnCtx.StartTS` stays 0.
//! The transaction becomes valid at the first caller of `ActivateTxn`
//! (`base.go:283`) -- a table read, a point get, a DML builder, `SAVEPOINT`
//! -- which waits the timestamp future and publishes `StartTS`. `BEGIN`
//! (`EnterNewTxnWithBeginStmt`) activates at once ([`LazyTxn::new_active`]).
//!
//! [`LazyTxn`] holds the store's transaction, or the future of a pending
//! one: every method that needs the transaction activates it first, and the
//! few that Go answers without one (the pessimistic flag, a pending resource
//! group) are answered from what is kept for it. A statement's snapshot
//! activates the transaction at its first read.

use std::fmt;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize};
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, MutexGuard};

use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;
use tidb_kv::cluster_storage::{ClusterSnapshot, SnapshotPairs};
use tidb_store_driver_txn::cluster_storage::MutationBuffer;
use tidb_kv::storage::StorageError;
use tidb_kv::kv_storage::Transaction;
use tidb_kv::Key;

use tidb_store_driver_txn::cluster_table_storage::{
    bind_mutation_buffer, commit_mem_buffer, invalid_txn, lock_error, rollback_transaction, ForUpdateTsSource,
};
use tidb_store_driver_txn::open_transaction::{reads_at_start_ts, OpenClusterTransaction, TxnFuturePreparer};
use tidb_terror::MysqlError;

/// Opens the store transaction from the options in force at the activation
/// (Go `SetOptionsOnTxnActive`), and publishes its start timestamp.
pub type TransactionOpener = Box<
    dyn FnOnce(SessionTransactionOptions) -> Result<Box<dyn Transaction>, StorageError> + Send,
>;

/// Go `newOracleFuture` with `PrepareTSFuture`'s `txnFuture`: requests the
/// start timestamp, returning the opener that waits for it and begins the
/// transaction, pipelined with the given options (Go `txnFuture.pipelined`).
pub type OracleFuture = Box<dyn FnOnce(Option<tikv_client::PipelinedTxnOptions>) -> TransactionOpener + Send>;

/// Go `sessiontxn.ConstantFuture(ts)`: the opener of a transaction valid at
/// `ts` without a timestamp request -- the autocommit point get's read-only
/// transaction at `MaxUint64`. Plain data, as Go's is a `uint64`.
pub struct ConstantFuture {
    /// What the transaction reads through.
    pub transactions: Arc<dyn tidb_domain_core::cluster_transactions::ClusterTransactions>,
    /// The resource group it reads as.
    pub resource_group: std::borrow::Cow<'static, str>,
    /// Where the statement's read timestamp is published.
    pub read_ts: tidb_domain_core::cluster_transactions::StatementReadTs,
}

impl ConstantFuture {
    /// Opens the read-only transaction valid at `ts`.
    fn open(self, ts: u64) -> Box<dyn Transaction> {
        debug_assert_eq!(ts, u64::MAX, "the only constant start ts is the point get's MaxUint64");
        self.read_ts.activate_const_start_ts(ts);
        Box::new(tidb_domain_core::cluster_transactions::MaxTsReadTransaction::new(
            self.transactions,
            self.resource_group,
        ))
    }
}

/// The prepared future of a pending transaction (Go `isTxnPrepared`).
enum Opener {
    /// An oracle (or other) future.
    Future(TransactionOpener),
    /// Go `ConstantFuture`: valid at the timestamp, opening without a wait.
    Constant(ConstantFuture, u64),
}

/// Go `SessionVars.GetRelatedTableForReadOnly` as `ActivateTxn` reads it: the
/// databases the statements of a transaction bound tables of before it was
/// active. `ALTER DATABASE ... READ ONLY` waits for the transactions
/// `TIDB_TRX` lists, where one still to activate is missing, so the
/// activation checks whether the state changed since.
///
/// One per session, reused by each of its transactions. Only the session's
/// statements write it, so what every transaction reads and writes is atomic;
/// the databases are locked where a table is bound and where the schema has
/// moved on since.
#[derive(Default)]
pub struct RelatedTableForReadOnly {
    /// Go `GetLatestISWithoutSessExt` for the check.
    latest: Option<Arc<dyn crate::LatestInfoSchema>>,
    connection_id: AtomicU64,
    /// A transaction is entered and not active yet: an active one is waited
    /// for, so what it binds then needs no check.
    pending: AtomicBool,
    /// How many of `databases` are this transaction's; the rest keep their
    /// buffers.
    used: AtomicUsize,
    /// The latest schema version at which each database was seen in the state
    /// it has in the transaction's schema.
    version: AtomicI64,
    /// The databases' names and read-only states in the transaction's schema.
    databases: Mutex<Vec<(String, bool)>>,
}

impl RelatedTableForReadOnly {
    fn databases(&self) -> MutexGuard<'_, Vec<(String, bool)>> {
        self.databases.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    pub(crate) fn new(latest: Arc<dyn crate::LatestInfoSchema>) -> Self {
        Self { latest: Some(latest), ..Self::default() }
    }

    /// A transaction with no table bound yet is entered.
    pub(crate) fn enter(&self, connection_id: u64) {
        self.connection_id.store(connection_id, Relaxed);
        self.used.store(0, Relaxed);
        self.pending.store(true, Release);
    }

    /// A table of `db`, whose state in the transaction's schema is
    /// `read_only()`, is bound; the latest schema at `version` agreed.
    pub(crate) fn store(&self, db: &str, version: i64, read_only: impl FnOnce() -> Option<bool>) {
        if !self.pending.load(Acquire) {
            return;
        }
        let mut databases = self.databases();
        let used = self.used.load(Relaxed);
        if databases[..used].iter().any(|(name, _)| name == db) {
            return;
        }
        // Go: a database missing from the transaction's schema is not checked.
        let Some(read_only) = read_only() else {
            return;
        };
        let seen = if used == 0 { version } else { self.version.load(Relaxed).min(version) };
        self.version.store(seen, Relaxed);
        if let Some((name, state)) = databases.get_mut(used) {
            db.clone_into(name);
            *state = read_only;
        } else {
            databases.push((db.to_owned(), read_only));
        }
        self.used.store(used + 1, Release);
    }

    /// Go `InjectCall("beforeActivateTxnForSchemaReadOnly", p.sctx)`; the
    /// session is named by its connection.
    pub(crate) fn before_activate(&self) {
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/sessiontxn/isolation/beforeActivateTxnForSchemaReadOnly",
            &mut self.connection_id.load(Relaxed),
        );
    }

    /// Go `ActivateTxn`: "Once it becomes visible, recheck the published flag
    /// so a transition cannot miss both its scan and this transaction."
    pub(crate) fn check_activated(&self) -> Result<(), StorageError> {
        self.pending.store(false, Release);
        let used = self.used.load(Acquire);
        let Some(latest) = self.latest.as_ref().filter(|latest| {
            used > 0 && latest.schema_meta_version() != self.version.load(Relaxed)
        }) else {
            return Ok(());
        };
        let latest = latest.latest();
        for (db, read_only) in &self.databases()[..used] {
            check_read_only_state(db, Some(*read_only), &latest).map_err(StorageError::Sql)?;
        }
        Ok(())
    }
}

/// Go `ErrInfoSchemaChanged` when `db`, `read_only` in the transaction's
/// schema, is in the other state in `latest`; a database either lacks is
/// not checked.
pub(crate) fn check_read_only_state(
    db: &str,
    read_only: Option<bool>,
    latest: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Result<(), tidb_terror::MysqlError> {
    let latest = latest.schema_by_name(db).map(|db| db.read().read_only);
    if read_only.zip(latest).is_some_and(|(own, latest)| own != latest) {
        return Err(read_only_state_changed(db));
    }
    Ok(())
}

/// Go `ErrInfoSchemaChanged.GenWithStack("public schema %s read only state
/// has changed", dbName.L)`.
pub(crate) fn read_only_state_changed(db: &str) -> tidb_terror::MysqlError {
    tidb_terror::MysqlError::from_terror(&tidb_domain::domain_errors::ERR_INFO_SCHEMA_CHANGED.gen_with_stack(format!(
        "public schema {} read only state has changed",
        tidb_hack::go_to_lower(db)
    )))
}

/// A transaction's future and what was set while it is pending, for the
/// activation (Go `LazyTxn.txnFuture` and the provider's options).
struct Pending {
    /// The prepared future (Go `isTxnPrepared`); `None` until `prepareTxn`
    /// or `forcePrepareConstStartTS` for a transaction entered unprepared.
    opener: Option<Opener>,
    oracle_future: Option<OracleFuture>,
    constant_future: Option<ConstantFuture>,
    options: SessionTransactionOptions,
    resource_group: Option<String>,
    assertion_level: Option<tidb_proto::KvrpcAssertionLevel>,
    /// The session's SQL buffer, which the activation binds to the store
    /// transaction's MemDB (Go `GetMemBuffer` of the valid `LazyTxn`): what a
    /// statement staged before the activation moves into it, statement
    /// checkpoint included, which is the statement's one staging (Go
    /// `LazyTxn.stagingHandle`).
    buffer: Option<MutationBuffer>,
    /// The databases to check once the transaction is active.
    related: Option<Arc<RelatedTableForReadOnly>>,
}

impl Pending {
    /// A transaction just entered, with no future yet.
    fn new(options: SessionTransactionOptions, buffer: Option<MutationBuffer>) -> Self {
        Self {
            opener: None,
            oracle_future: None,
            constant_future: None,
            options,
            resource_group: None,
            assertion_level: None,
            buffer,
            related: None,
        }
    }

    /// Go `prepareTxn`: requests the timestamp of a transaction entered
    /// unprepared, `pipelined` answering `PrepareTSFuture`'s
    /// `usePipelinedDmlOrWarn` only when it does.
    fn prepare(&mut self, pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>) {
        if self.opener.is_some() {
            return;
        }
        if let Some(oracle) = self.oracle_future.take() {
            // Go `PrepareTSFuture`: the failpoint swaps the future for
            // `txnFailFuture`, whose `Wait` fails.
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockGetTSFail").is_some() {
                self.opener = Some(Opener::Future(Box::new(|_| Err(StorageError::Backend("mock get timestamp fail".to_owned())))));
                return;
            }
            self.opener = Some(Opener::Future(oracle(pipelined())));
        }
    }

    /// Go `ActivateTxn`: waits for the start timestamp, and gives the
    /// transaction what the session set while it was pending.
    fn activate(mut self) -> Result<Box<dyn Transaction>, StorageError> {
        if let Some(related) = &self.related {
            related.before_activate();
        }
        // Go `ActivateTxn` -> `prepareTxn`.
        self.prepare(&mut || None);
        let opener = self.opener.ok_or_else(invalid_txn)?;
        // Go `ActivateTxn`: "Inject delay before TSO wait for testing
        // maxExecutionTime".
        if let Some(delay) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectTSOWaitDelay") {
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(u64::try_from(delay.int()).unwrap_or(0)));
        }
        let mut transaction = match opener {
            Opener::Future(opener) => opener(self.options)?,
            Opener::Constant(constant, ts) => {
                let mut transaction = constant.open(ts);
                if let Some(context) = self.options.kv_context {
                    transaction.set_statement_kv_context(context);
                }
                transaction
            }
        };
        if let Some(Err(error)) = self.related.map(|related| related.check_activated()) {
            let _ = rollback_transaction(transaction);
            return Err(error);
        }
        if let Some(buffer) = &self.buffer {
            bind_mutation_buffer(&mut *transaction, buffer);
        }
        if let Some(group) = &self.resource_group {
            tidb_kv::set_txn_resource_group(&mut *transaction, group);
        }
        if let Some(level) = self.assertion_level {
            transaction.set_statement_assertion_level(level);
        }
        Ok(transaction)
    }
}

/// Go `LazyTxn`'s fields: valid with a `transaction`, pending with a
/// `pending` one, invalid with neither.
#[derive(Default)]
struct State {
    transaction: Option<Box<dyn Transaction>>,
    pending: Option<Pending>,
    /// The activation's own failure, reported by every later call that needs
    /// the transaction.
    failed: Option<StorageError>,
    /// Go `enterFairLockingOnValid`: fair locking was started while the
    /// transaction was pending, for the activation to start.
    enter_fair_locking_on_valid: bool,
}

impl State {
    /// Go `ActivateTxn`: the valid transaction, once its future is waited
    /// for.
    fn activate(&mut self) -> Result<&mut dyn Transaction, StorageError> {
        if let Some(pending) = self.pending.take() {
            match pending.activate() {
                Ok(transaction) => {
                    let transaction = self.transaction.insert(transaction);
                    if std::mem::take(&mut self.enter_fair_locking_on_valid) {
                        transaction.start_fair_locking().map_err(lock_error)?;
                    }
                }
                Err(error) => self.failed = Some(error),
            }
        }
        match &mut self.transaction {
            Some(transaction) => Ok(&mut **transaction),
            None => Err(self.failed.clone().unwrap_or_else(invalid_txn)),
        }
    }

    /// Fair locking ends before the transaction was active.
    fn leave_pending_fair_locking(&mut self, not_started: &str) -> Result<(), StorageError> {
        if std::mem::take(&mut self.enter_fair_locking_on_valid) { Ok(()) } else { Err(StorageError::Backend(not_started.to_owned())) }
    }
}

struct Shared {
    pessimistic: bool,
    /// The valid transaction's start timestamp, zero while there is none: the
    /// statements ask for it, and whether there is one, without the lock.
    start_ts: AtomicU64,
    state: Mutex<State>,
}

impl Shared {
    #[track_caller]
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// [`State::activate`], its start timestamp published.
    fn activate<'a>(&self, state: &'a mut State) -> Result<&'a mut dyn Transaction, StorageError> {
        let transaction = state.activate()?;
        if self.start_ts.load(Relaxed) == 0 {
            self.start_ts.store(transaction.start_ts(), Release);
        }
        Ok(transaction)
    }

    /// Go `LazyTxn.changeToInvalid`: the transaction, if it was valid.
    fn change_to_invalid(&self) -> Option<Box<dyn Transaction>> {
        self.start_ts.store(0, Release);
        std::mem::take(&mut *self.state()).transaction
    }

    /// The start timestamp of a valid transaction.
    fn start_ts_if_valid(&self) -> Option<u64> {
        Some(self.start_ts.load(Acquire)).filter(|start_ts| *start_ts != 0)
    }

    /// The start timestamp, the transaction activated first.
    fn start_ts(&self) -> Result<u64, StorageError> {
        match self.start_ts_if_valid() {
            Some(start_ts) => Ok(start_ts),
            None => self.with_txn(|transaction| Ok(transaction.start_ts())),
        }
    }

    /// Runs `use_txn` over the transaction, activated first (Go `Txn(true)`).
    fn with_txn<T>(
        &self,
        use_txn: impl FnOnce(&mut dyn Transaction) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut state = self.state();
        let error = match self.activate(&mut state) {
            Ok(transaction) => return use_txn(transaction),
            Err(error) => error,
        };
        drop(state);
        tidb_logutil::bg_logger().warn("active transaction fail", &[tidb_logutil::zap_error(&error)]);
        Err(error)
    }

    /// Runs `use_txn` over the transaction if it is active; what it sets is
    /// nothing to one that is not.
    fn with_valid_txn<T>(&self, use_txn: impl FnOnce(&mut dyn Transaction) -> T) -> Option<T> {
        self.state().transaction.as_mut().map(|transaction| use_txn(&mut **transaction))
    }

    /// Go `LazyTxn.LockKeysFunc`.
    fn lock_keys_func(&self, lock_ctx: &mut tidb_kv::LockCtx, keys: &[Key]) -> Result<(), StorageError> {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/beforeLockKeys");
        self.with_txn(|transaction| transaction.lock_keys(lock_ctx, keys).map_err(lock_error))
    }
}

impl TxnFuturePreparer for Shared {
    fn prepare_txn(&self) -> Result<(), StorageError> {
        self.prepare_txn_pipelined(&mut || None)
    }

    fn prepare_txn_pipelined(
        &self,
        pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>,
    ) -> Result<(), StorageError> {
        if let Some(pending) = &mut self.state().pending {
            pending.prepare(pipelined);
        }
        Ok(())
    }

    fn is_txn_prepared(&self) -> bool {
        let state = self.state();
        state.transaction.is_some() || state.pending.as_ref().is_some_and(|pending| pending.opener.is_some())
    }

    fn force_prepare_const_start_ts(&self, ts: u64) -> Result<(), StorageError> {
        let mut state = self.state();
        if state.transaction.is_some() {
            return Err(StorageError::Backend("cannot force prepare const start ts because txn is active".to_owned()));
        }
        let Some(pending) = &mut state.pending else {
            return Err(invalid_txn());
        };
        let Some(constant) = pending.constant_future.take() else {
            return Err(StorageError::Backend("the transaction's start timestamp cannot be a constant".to_owned()));
        };
        pending.oracle_future = None;
        pending.opener = Some(Opener::Constant(constant, ts));
        Ok(())
    }
}

/// Go `LazyTxn`: the session's transaction, pending until its first use; see
/// the module documentation.
pub struct LazyTxn {
    shared: Arc<Shared>,
}

impl LazyTxn {
    fn entered(pessimistic: bool, state: State) -> Self {
        let start_ts = state.transaction.as_ref().map_or(0, |transaction| transaction.start_ts());
        Self {
            shared: Arc::new(Shared {
                pessimistic,
                start_ts: AtomicU64::new(start_ts),
                state: Mutex::new(state),
            }),
        }
    }

    fn pending(pessimistic: bool, pending: Pending) -> Self {
        Self::entered(pessimistic, State { pending: Some(pending), ..State::default() })
    }

    /// `BEGIN`'s transaction, activated as it is entered, writing into
    /// `buffer`.
    #[must_use]
    pub fn new_active(pessimistic: bool, mut transaction: Box<dyn Transaction>, buffer: &MutationBuffer) -> Self {
        bind_mutation_buffer(&mut *transaction, buffer);
        Self::entered(pessimistic, State { transaction: Some(transaction), ..State::default() })
    }

    /// An autocommit read's implicit transaction: it never takes the SQL
    /// buffer over (a read stages nothing; a commit is handed the buffer).
    #[must_use]
    pub fn new_implicit_read(options: SessionTransactionOptions, opener: TransactionOpener) -> Self {
        Self::pending(false, Pending { opener: Some(Opener::Future(opener)), ..Pending::new(options, None) })
    }

    /// Go `EnterNewTxnBeforeStmt`: a transaction entered UNPREPARED (no
    /// timestamp requested); the provider's warm-up requests one (`oracle`),
    /// an optimistic autocommit provider's plan advice may replace it by a
    /// constant (`constant`), and activation prepares one if neither ran.
    #[must_use]
    pub fn new_unprepared(
        pessimistic: bool,
        options: SessionTransactionOptions,
        buffer: MutationBuffer,
        oracle: OracleFuture,
        constant: Option<ConstantFuture>,
        related: Arc<RelatedTableForReadOnly>,
    ) -> Self {
        Self::pending(
            pessimistic,
            Pending {
                oracle_future: Some(oracle),
                constant_future: constant,
                related: Some(related),
                ..Pending::new(options, Some(buffer))
            },
        )
    }

    fn statement_snapshot(&self, read_ts: u64, for_update_ts: Option<ForUpdateTsSource>) -> Arc<dyn ClusterSnapshot> {
        Arc::new(StatementSnapshot {
            shared: Arc::clone(&self.shared),
            read_ts: AtomicU64::new(read_ts),
            for_update_ts,
            settings: Default::default(),
        })
    }

    fn check_pessimistic(&self) -> Result<(), StorageError> {
        if self.shared.pessimistic { Ok(()) } else { Err(reads_at_start_ts()) }
    }
}

impl fmt::Debug for LazyTxn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LazyTxn")
            .field("pessimistic", &self.shared.pessimistic)
            .field("active", &self.shared.state().transaction.is_some())
            .finish()
    }
}

impl Drop for LazyTxn {
    /// A statement's leftover snapshot does not keep the transaction.
    fn drop(&mut self) {
        drop(self.shared.change_to_invalid());
    }
}

impl OpenClusterTransaction for LazyTxn {
    fn start_ts(&self) -> u64 {
        // `Txn(true)`: reading the start timestamp activates, and an
        // activation that failed is reported by the call that needs a
        // transaction, so the zero here is never used to read or commit.
        self.shared.start_ts().unwrap_or(0)
    }

    fn start_ts_if_active(&self) -> Option<u64> {
        self.shared.start_ts_if_valid()
    }

    /// Never activated (Go's invalid `LazyTxn`), or activated and neither
    /// written nor locked.
    fn is_read_only(&self) -> bool {
        self.shared.with_valid_txn(|transaction| transaction.is_read_only()).unwrap_or(true)
    }

    fn activate(&self) -> Result<(), StorageError> {
        self.shared.with_txn(|_| Ok(()))
    }

    fn set_activation_options(&self, options: &mut dyn FnMut() -> SessionTransactionOptions) {
        // Built only for a transaction still to activate: once it is active,
        // every later statement's values would be dropped unread.
        if self.shared.start_ts_if_valid().is_some() || self.shared.state().pending.is_none() {
            return;
        }
        let options = options();
        if let Some(pending) = &mut self.shared.state().pending {
            pending.options = options;
        }
    }

    fn set_activation_resource_group(&self, name: &str) -> Result<(), StorageError> {
        if self.shared.start_ts_if_valid().is_some() {
            return Ok(());
        }
        if let Some(pending) = &mut self.shared.state().pending {
            pending.resource_group = Some(name.to_owned());
        }
        Ok(())
    }

    fn set_resource_group_name(&self, name: &str) -> Result<(), StorageError> {
        let mut state = self.shared.state();
        if let Some(transaction) = &mut state.transaction {
            tidb_kv::set_txn_resource_group(&mut **transaction, name);
        } else if let Some(pending) = &mut state.pending {
            pending.resource_group = Some(name.to_owned());
        }
        Ok(())
    }

    fn set_statement_assertion_level(
        &self,
        level: tidb_proto::KvrpcAssertionLevel,
    ) -> Result<(), StorageError> {
        let mut state = self.shared.state();
        if let Some(transaction) = &mut state.transaction {
            transaction.set_statement_assertion_level(level);
        } else if let Some(pending) = &mut state.pending {
            pending.assertion_level = Some(level);
        }
        Ok(())
    }

    fn set_options(&mut self, set: &mut dyn FnMut(&mut dyn Transaction)) {
        self.shared.with_valid_txn(|transaction| set(transaction));
    }

    fn snapshot(&self) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        Ok(self.statement_snapshot(0, None))
    }

    fn commit(
        self: Box<Self>,
        buffer: &tidb_store_driver_txn::cluster_storage::MutationBuffer,
    ) -> Result<u64, MysqlError> {
        {
            let mut state = self.shared.state();
            // Go commits a transaction that never became valid by doing
            // nothing (`doCommitWithRetry` returns for `!txn.Valid()`). A
            // buffer that holds writes means a statement staged them without
            // activating, which the statement builders prevent; activate one
            // then so they are published rather than dropped.
            if state.transaction.is_none() && buffer.is_empty() {
                return Ok(0);
            }
            self.shared.activate(&mut state).map_err(|error| error.to_mysql_error())?;
        }
        let transaction = self.shared.change_to_invalid().expect("just activated");
        commit_mem_buffer(transaction, buffer, Vec::new())
    }

    fn rollback(self: Box<Self>) -> Result<(), StorageError> {
        self.shared.change_to_invalid().map_or(Ok(()), rollback_transaction)
    }

    fn is_pessimistic(&self) -> bool {
        self.shared.pessimistic
    }

    // Go `LazyTxn`'s `kv.FairLockingController`: the store transaction's once
    // it is active, and `enterFairLockingOnValid` while it is pending.
    fn start_fair_locking(&self) -> Result<(), StorageError> {
        let mut state = self.shared.state();
        match &mut state.transaction {
            Some(transaction) => transaction.start_fair_locking().map_err(lock_error),
            None => {
                state.enter_fair_locking_on_valid = true;
                Ok(())
            }
        }
    }

    fn retry_fair_locking(&self) -> Result<(), StorageError> {
        self.shared
            .with_valid_txn(|transaction| transaction.retry_fair_locking().map_err(lock_error))
            .unwrap_or(Ok(()))
    }

    fn cancel_fair_locking(&self) -> Result<(), StorageError> {
        let mut state = self.shared.state();
        match &mut state.transaction {
            Some(transaction) => transaction.cancel_fair_locking().map_err(lock_error),
            None => state.leave_pending_fair_locking("trying to cancel fair locking when it's not started"),
        }
    }

    fn done_fair_locking(&self) -> Result<(), StorageError> {
        let mut state = self.shared.state();
        match &mut state.transaction {
            Some(transaction) => transaction.done_fair_locking().map_err(lock_error),
            None => state.leave_pending_fair_locking("trying to finish fair locking when it's not started"),
        }
    }

    fn is_in_fair_locking_mode(&self) -> bool {
        let state = self.shared.state();
        match &state.transaction {
            Some(transaction) => transaction.is_in_fair_locking_mode(),
            None => state.enter_fair_locking_on_valid,
        }
    }

    fn reset_statement_reads(&self) {
        if self.shared.pessimistic {
            self.shared.with_valid_txn(|transaction| transaction.reset_statement_reads());
        }
    }

    fn deferred_statement_snapshot(
        &self,
        source: ForUpdateTsSource,
    ) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        self.check_pessimistic()?;
        Ok(self.statement_snapshot(0, Some(source)))
    }

    fn snapshot_at(&self, read_ts: u64) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        self.check_pessimistic()?;
        Ok(self.statement_snapshot(read_ts, None))
    }

    fn lock_keys(&self, lock_ctx: &mut tidb_kv::LockCtx, keys: &[Key]) -> Result<(), StorageError> {
        self.shared.lock_keys_func(lock_ctx, keys)
    }

    fn txn_future_preparer(&self) -> Option<Arc<dyn TxnFuturePreparer>> {
        Some(Arc::clone(&self.shared) as Arc<dyn TxnFuturePreparer>)
    }
}

/// One statement's view of the session's transaction, which its first read
/// activates (Go `getSnapshotByTS` with the statement's snapshot options).
///
/// It owns nothing of the transaction: dropping it is the end of the
/// statement, and the transaction stays open for the next one.
struct StatementSnapshot {
    shared: Arc<Shared>,
    /// The timestamp the statement reads at; zero until its first read finds
    /// the transaction's start timestamp or asks `for_update_ts`.
    read_ts: AtomicU64,
    /// Go's provider `getForUpdateTs`; `None` when the statement reads at a
    /// timestamp the transaction already has.
    for_update_ts: Option<ForUpdateTsSource>,
    /// The statement's snapshot settings (Go `SetOption` on the snapshot,
    /// under `KVSnapshot.mu`).
    settings: Mutex<StatementReadSettings>,
}

/// A statement's settings on its transaction's snapshot.
#[derive(Default)]
struct StatementReadSettings {
    read_options: tidb_kv::SnapshotReadOptions,
    /// Go `checkTSInWriteStmt`: the statement keeps the latest timestamp
    /// and reads it under `RCCheckTS` isolation.
    check_ts_in_write_stmt: bool,
}

impl StatementSnapshot {
    fn settings(&self) -> MutexGuard<'_, StatementReadSettings> {
        self.settings.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    /// The timestamp this statement reads at, which its first read settles.
    fn statement_read_ts(&self) -> Result<u64, StorageError> {
        match self.read_ts.load(Acquire) {
            0 => {}
            read_ts => return Ok(read_ts),
        }
        let start_ts = self.shared.start_ts()?;
        let Some(for_update_ts) = &self.for_update_ts else {
            self.read_ts.store(start_ts, Release);
            return Ok(start_ts);
        };
        let read_ts = for_update_ts().map_err(StorageError::Backend)?.max(start_ts);
        // Of two first reads at once, the statement reads at one's answer.
        Ok(self.read_ts.compare_exchange(0, read_ts, AcqRel, Acquire).map_or_else(|settled| settled, |_| read_ts))
    }

    /// Installs the statement's options on the transaction's snapshot (Go
    /// `SetOption`) and takes a reader of it under the transaction's lock; the
    /// read itself runs without it, so the statement's readers read at once.
    fn reader(
        &self,
        snapshot: fn(&mut dyn Transaction, u64) -> Result<Arc<dyn ClusterSnapshot>, tidb_kv::Error>,
    ) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        let settled = if self.for_update_ts.is_some() { self.statement_read_ts()? } else { self.read_ts.load(Acquire) };
        // The settings are read in place under their own lock (taken before
        // the transaction's, never after it): no copy per read.
        let settings = self.settings();
        self.shared.with_txn(|transaction| {
            transaction.set_snapshot_read_options(&settings.read_options);
            drop(settings);
            // The first read is the one that activates the transaction.
            let read_ts = if settled == 0 { transaction.start_ts() } else { settled };
            self.read_ts.store(read_ts, Release);
            snapshot(transaction, read_ts).map_err(tidb_store_driver_txn::cluster_table_storage::classify)
        })
    }

    /// The statement's reads, the transaction's own writes included.
    fn statement_reader(&self) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        self.reader(|transaction, read_ts| transaction.snapshot_at(read_ts))
    }

    /// Go `KVTxn.GetSnapshot()`: the committed rows alone.
    fn committed_reader(&self) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        self.reader(|transaction, read_ts| transaction.get_snapshot(read_ts))
    }
}

impl fmt::Debug for StatementSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StatementSnapshot")
            .field("read_ts", &self.read_ts)
            .finish_non_exhaustive()
    }
}

impl ClusterSnapshot for StatementSnapshot {
    fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
        self.statement_read_ts()
    }

    fn stmt_read_ts(&self) -> Result<u64, StorageError> {
        self.statement_read_ts()
    }

    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        let mut settings = self.settings();
        settings.read_options = options;
        settings.read_options.rc_check_ts |= settings.check_ts_in_write_stmt;
    }

    fn clear_snapshot_runtime_stats(&self) {
        self.settings().read_options.runtime_stats = None;
    }

    fn set_check_ts_in_write_stmt(&self, check_ts: bool) {
        // Go's `optimizeForNotFetchingLatestTS` is the provider's (its plan
        // advisor tells the `getForUpdateTs` this handle asks).
        let mut settings = self.settings();
        settings.check_ts_in_write_stmt = check_ts;
        settings.read_options.rc_check_ts |= check_ts;
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        let mut state = self.shared.state();
        if let Some(transaction) = &mut state.transaction {
            transaction.set_statement_kv_context(context.clone());
        } else if let Some(pending) = &mut state.pending {
            pending.options.kv_context = Some(context.clone());
        }
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        self.shared.with_valid_txn(|transaction| transaction.point_rpc_counts()).unwrap_or_default()
    }

    /// Go `txn.LockKeys(ctx, lockCtx, keys)` from the statement's executors.
    /// In an optimistic transaction it acquires no lock: each key only takes
    /// `flagKeyLocked`, so prewrite carries it as an `Op_Lock` mutation and
    /// COMMIT conflicts on a row a peer committed after the transaction's
    /// start.
    fn lock_keys(&self, lock_ctx: &mut tidb_kv::LockCtx, keys: &[Key]) -> Result<(), StorageError> {
        if keys.is_empty() {
            return Ok(());
        }
        self.shared.lock_keys_func(lock_ctx, keys)
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.statement_reader()?.get(key)
    }

    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.statement_reader()?.batch_get(keys)
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.statement_reader()?.scan(start, end, limit)
    }

    fn scan_committed(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.committed_reader()?.scan(start, end, limit)
    }

    fn get_committed(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.committed_reader()?.get(key)
    }

    fn batch_get_committed(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.committed_reader()?.batch_get(keys)
    }

    /// The timestamp the statement reads at, which a coprocessor request
    /// names. Go re-executes a retried pessimistic statement wholly at
    /// `forUpdateTS` (`handlePessimisticDML` -> `UpdateForUpdateTS`),
    /// pushdown included. `0` is the trait's "no MVCC timestamp" answer when
    /// the transaction or its timestamp fails; the read that follows reports
    /// it.
    fn start_ts(&self) -> u64 {
        self.statement_read_ts().unwrap_or(0)
    }

    fn activate(&self) -> Result<(), StorageError> {
        self.shared.with_txn(|_| Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A valid transaction that started at 100.
    struct StartedAt100;

    impl Transaction for StartedAt100 {
        fn start_ts(&self) -> u64 {
            100
        }

        fn commit(self: Box<Self>, _: &tidb_gocontext::Context) -> Result<u64, tidb_kv::Error> {
            Ok(0)
        }
    }

    /// Go re-executes a retried pessimistic statement wholly at `forUpdateTS`
    /// (`handlePessimisticDML` -> `UpdateForUpdateTS`): a coprocessor read
    /// names the timestamp the statement's point reads use, not the
    /// transaction's own.
    #[test]
    fn a_statement_snapshot_reports_the_timestamp_it_reads_at() {
        let txn = LazyTxn::new_active(true, Box::new(StartedAt100), &MutationBuffer::new());
        assert_eq!(txn.snapshot().unwrap().start_ts(), 100);
        assert_eq!(txn.snapshot_at(200).unwrap().start_ts(), 200);
        let asked = Arc::new(AtomicUsize::new(0));
        let deferred = |for_update_ts: u64| {
            let asked = Arc::clone(&asked);
            txn.deferred_statement_snapshot(Arc::new(move || {
                asked.fetch_add(1, Relaxed);
                Ok(for_update_ts)
            }))
            .unwrap()
        };
        let retried = deferred(300);
        assert_eq!((retried.start_ts(), retried.start_ts()), (300, 300));
        assert_eq!(asked.load(Relaxed), 1, "the statement keeps its for-update timestamp");
        assert_eq!(deferred(0).start_ts(), 100, "never before the transaction");
        assert_eq!(txn.start_ts(), 100);
    }

    /// Go `LazyTxn.changeToInvalid`: a statement's leftover snapshot answers
    /// `ErrInvalidTxn` once the transaction ended, and activates no other.
    #[test]
    fn a_snapshot_does_not_outlive_its_transaction() {
        let key = Key::from_bytes(b"k");
        let ended = LazyTxn::new_active(false, Box::new(StartedAt100), &MutationBuffer::new());
        let snapshot = ended.snapshot().unwrap();
        Box::new(ended).rollback().unwrap();
        assert_eq!(snapshot.get(&key).unwrap_err(), invalid_txn());
        let opener: TransactionOpener = Box::new(|_| panic!("the transaction never activates"));
        let options = SessionTransactionOptions::from(
            tidb_store_driver_txn::session_commit_protocol::bootstrap_commit_protocol(),
        );
        let pending = LazyTxn::new_implicit_read(options, opener);
        let snapshot = pending.snapshot().unwrap();
        drop(pending);
        assert_eq!(snapshot.get(&key).unwrap_err(), invalid_txn());
    }
}
