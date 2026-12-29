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
//! (`EnterNewTxnWithBeginStmt`) activates at once and does not come here.
//!
//! [`LazyClusterTransaction`] is that state over the store transaction a
//! `begin` call would have opened eagerly: every method that needs the store
//! transaction opens it first, and the few that Go answers without one (the
//! pessimistic flag, the statement count, a pending resource group) are
//! answered from what the wrapper holds. A snapshot handed out before the
//! activation opens the transaction at its first read.

use std::fmt;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize};
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, MutexGuard};
use std::time::Instant;

use tidb_store_driver_txn::cluster_table_storage::LockKeysOutcome;
use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;
use tidb_kv::cluster_storage::{ClusterSnapshot, SnapshotPairs};
use tidb_store_driver_txn::cluster_storage::MutationBuffer;
use tidb_kv::storage::StorageError;
use tidb_kv::transaction::SchemaLeaseChecker;
use tidb_kv::Key;

use tidb_domain_core::cluster_transactions::{OpenClusterTransaction, TxnFuturePreparer};
use tidb_terror::MysqlError;

/// Opens the store transaction from the options in force at the activation
/// (Go `SetOptionsOnTxnActive`), and publishes its start timestamp.
pub type TransactionOpener = Box<
    dyn FnOnce(&SessionTransactionOptions) -> Result<Box<dyn OpenClusterTransaction>, String> + Send,
>;

/// Go `newOracleFuture` with `PrepareTSFuture`'s `txnFuture`: requests the
/// start timestamp, returning the opener that waits for it and begins the
/// transaction, pipelined with the given options (Go `txnFuture.pipelined`).
/// It is lent the pending transaction's options, so a transaction that never
/// asks for a timestamp never copies them.
pub type OracleFuture = Box<
    dyn FnOnce(Option<tikv_client::PipelinedTxnOptions>, &SessionTransactionOptions) -> TransactionOpener + Send,
>;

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
    fn open(self, ts: u64) -> Box<dyn OpenClusterTransaction> {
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
    checker: Option<Arc<dyn SchemaLeaseChecker>>,
    /// Go `enterFairLockingOnValid`: fair locking was started while the
    /// transaction was pending, for the activation to start.
    enter_fair_locking_on_valid: bool,
    /// The activation's own failure, reported by every later call that needs
    /// the transaction.
    failed: Option<StorageError>,
    /// The databases to check once the transaction is active.
    related: Option<Arc<RelatedTableForReadOnly>>,
    open: Option<Box<dyn OpenClusterTransaction>>,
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
            checker: None,
            enter_fair_locking_on_valid: false,
            failed: None,
            related: None,
            open: None,
        }
    }

    /// Fair locking ends before the transaction was active.
    fn leave_pending_fair_locking(&mut self, not_started: &str) -> Result<(), String> {
        if std::mem::take(&mut self.enter_fair_locking_on_valid) { Ok(()) } else { Err(not_started.to_owned()) }
    }
}

struct Shared {
    pessimistic: bool,
    created_at: Instant,
    state: Mutex<Pending>,
}

impl Shared {
    #[track_caller]
    fn state(&self) -> MutexGuard<'_, Pending> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Go `ActivateTxn`: opens the store transaction the first time it is
    /// needed and replays what the session set while it was pending.
    fn activate_in(state: &mut Pending) -> Result<(), StorageError> {
        if state.open.is_some() {
            return Ok(());
        }
        if let Some(error) = &state.failed {
            return Err(error.clone());
        }
        let related = state.related.take();
        if let Some(related) = &related {
            related.before_activate();
        }
        // Go `ActivateTxn` -> `prepareTxn`.
        Self::prepare_in(state, &mut || None);
        let Some(opener) = state.opener.take() else {
            return Err(StorageError::Backend("the pending transaction was already consumed".to_owned()));
        };
        // Go `ActivateTxn`: "Inject delay before TSO wait for testing
        // maxExecutionTime".
        if let Some(delay) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectTSOWaitDelay") {
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(u64::try_from(delay.int()).unwrap_or(0)));
        }
        let opened = match opener {
            Opener::Future(opener) => opener(&state.options),
            Opener::Constant(constant, ts) => Ok(constant.open(ts)),
        };
        let opened = opened.map_err(StorageError::Backend).and_then(|transaction| {
            let checked = related.map_or(Ok(()), |related| related.check_activated());
            match checked {
                Ok(()) => Ok(transaction),
                Err(error) => {
                    let _ = transaction.rollback();
                    Err(error)
                }
            }
        });
        match opened {
            Ok(transaction) => {
                if let Some(buffer) = &state.buffer {
                    transaction.bind_mutation_buffer(buffer);
                }
                if std::mem::take(&mut state.enter_fair_locking_on_valid) {
                    transaction.start_fair_locking().map_err(StorageError::Backend)?;
                }
                if let Some(checker) = &state.checker {
                    let mut transaction = transaction;
                    transaction.set_schema_lease_checker(Arc::clone(checker));
                    Self::replay_statement_settings(state, transaction.as_ref()).map_err(StorageError::Backend)?;
                    state.open = Some(transaction);
                    return Ok(());
                }
                Self::replay_statement_settings(state, transaction.as_ref()).map_err(StorageError::Backend)?;
                state.open = Some(transaction);
                Ok(())
            }
            Err(error) => {
                state.failed = Some(error.clone());
                Err(error)
            }
        }
    }

    fn replay_statement_settings(
        state: &Pending,
        transaction: &dyn OpenClusterTransaction,
    ) -> Result<(), String> {
        if let Some(group) = &state.resource_group {
            transaction.set_resource_group_name(group)?;
        }
        if let Some(level) = state.assertion_level {
            transaction.set_statement_assertion_level(level)?;
        }
        Ok(())
    }

    /// Go `prepareTxn`: requests the timestamp of a transaction entered
    /// unprepared, `pipelined` answering `PrepareTSFuture`'s
    /// `usePipelinedDmlOrWarn` only when it does.
    fn prepare_in(
        state: &mut Pending,
        pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>,
    ) {
        if state.open.is_some() || state.opener.is_some() {
            return;
        }
        if let Some(oracle) = state.oracle_future.take() {
            // Go `PrepareTSFuture`: the failpoint swaps the future for
            // `txnFailFuture`, whose `Wait` fails.
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockGetTSFail").is_some() {
                state.opener = Some(Opener::Future(Box::new(|_| Err("mock get timestamp fail".to_owned()))));
                return;
            }
            state.opener = Some(Opener::Future(oracle(pipelined(), &state.options)));
        }
    }

    /// Runs `use_open` against the activated transaction.
    fn with_open<T>(
        &self,
        use_open: impl FnOnce(&dyn OpenClusterTransaction) -> Result<T, String>,
    ) -> Result<T, StorageError> {
        let mut state = self.state();
        if let Err(error) = Self::activate_in(&mut state) {
            drop(state);
            tidb_logutil::bg_logger().warn("active transaction fail", &[tidb_logutil::zap_error(&error)]);
            return Err(error);
        }
        use_open(state.open.as_deref().expect("just activated")).map_err(StorageError::Backend)
    }
}

impl TxnFuturePreparer for Shared {
    fn prepare_txn(&self) -> Result<(), String> {
        Self::prepare_in(&mut self.state(), &mut || None);
        Ok(())
    }

    fn prepare_txn_pipelined(
        &self,
        pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>,
    ) -> Result<(), String> {
        Self::prepare_in(&mut self.state(), pipelined);
        Ok(())
    }

    fn is_txn_prepared(&self) -> bool {
        let state = self.state();
        state.open.is_some() || state.opener.is_some()
    }

    fn force_prepare_const_start_ts(&self, ts: u64) -> Result<(), String> {
        let mut state = self.state();
        if state.open.is_some() {
            return Err("cannot force prepare const start ts because txn is active".to_owned());
        }
        let Some(constant) = state.constant_future.take() else {
            return Err("the transaction's start timestamp cannot be a constant".to_owned());
        };
        state.oracle_future = None;
        state.opener = Some(Opener::Constant(constant, ts));
        Ok(())
    }
}

/// A transaction that has entered but not yet activated; see the module
/// documentation.
pub struct LazyClusterTransaction {
    shared: Arc<Shared>,
}

impl LazyClusterTransaction {
    /// A transaction that opens on first use with `options`, writing into
    /// `buffer`.
    pub fn new(
        pessimistic: bool,
        options: SessionTransactionOptions,
        buffer: MutationBuffer,
        opener: TransactionOpener,
    ) -> Self {
        Self::entered(pessimistic, Pending { opener: Some(Opener::Future(opener)), ..Pending::new(options, Some(buffer)) })
    }

    fn entered(pessimistic: bool, state: Pending) -> Self {
        Self {
            shared: Arc::new(Shared {
                pessimistic,
                created_at: Instant::now(),
                state: Mutex::new(state),
            }),
        }
    }

    /// An autocommit read's implicit transaction: it never takes the SQL
    /// buffer over (a read stages nothing; a commit is handed the buffer).
    #[must_use]
    pub fn new_implicit_read(options: SessionTransactionOptions, opener: TransactionOpener) -> Self {
        Self::entered(false, Pending { opener: Some(Opener::Future(opener)), ..Pending::new(options, None) })
    }

    /// Go `EnterNewTxnBeforeStmt`: an autocommit statement's implicit
    /// transaction entered UNPREPARED (no timestamp requested); the
    /// provider's warm-up requests one (`oracle`), an optimistic provider's
    /// plan advice may replace it by a constant (`constant`), and activation
    /// prepares one if neither ran.
    #[must_use]
    pub fn new_unprepared_implicit(
        pessimistic: bool,
        options: SessionTransactionOptions,
        buffer: MutationBuffer,
        oracle: OracleFuture,
        constant: Option<ConstantFuture>,
        related: Arc<RelatedTableForReadOnly>,
    ) -> Self {
        Self::entered(
            pessimistic,
            Pending {
                oracle_future: Some(oracle),
                constant_future: constant,
                related: Some(related),
                ..Pending::new(options, Some(buffer))
            },
        )
    }

    /// Go `EnterNewTxn(EnterNewTxnBeforeStmt)` for an `autocommit = 0`
    /// transaction: entered UNPREPARED (`isTxnPrepared` is false until the
    /// warm-up's `prepareTxn` or the activation requests its timestamp).
    #[must_use]
    pub fn new_unprepared(
        pessimistic: bool,
        options: SessionTransactionOptions,
        buffer: MutationBuffer,
        oracle: OracleFuture,
        related: Arc<RelatedTableForReadOnly>,
    ) -> Self {
        Self::new_unprepared_implicit(pessimistic, options, buffer, oracle, None, related)
    }

    /// A snapshot that opens the transaction at its first read and is then
    /// the snapshot `make` builds over it.
    fn lazy_snapshot(
        &self,
        make: impl FnOnce(&dyn OpenClusterTransaction) -> Result<Box<dyn ClusterSnapshot>, String>
            + Send
            + 'static,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        let already_open = self.shared.state().open.is_some();
        if already_open {
            return self.shared.with_open(|transaction| make(transaction)).map_err(|error| error.to_string());
        }
        Ok(Box::new(LazySnapshot {
            opened: std::sync::OnceLock::new(),
            pending: Mutex::new(LazySnapshotState {
                shared: Arc::clone(&self.shared),
                make: Some(Box::new(make)),
                read_options: None,
                kv_context: None,
            }),
        }))
    }
}

impl fmt::Debug for LazyClusterTransaction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LazyClusterTransaction")
            .field("pessimistic", &self.shared.pessimistic)
            .field("active", &self.shared.state().open.is_some())
            .finish()
    }
}

impl OpenClusterTransaction for LazyClusterTransaction {
    fn pessimistic_lock_cache(&self) -> Option<std::sync::Arc<tidb_kv::pessimistic_lock_cache::PessimisticLockCache>> {
        self.shared.state().open.as_ref().and_then(|txn| txn.pessimistic_lock_cache())
    }

    fn bind_mutation_buffer(&self, buffer: &MutationBuffer) {
        let mut state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.bind_mutation_buffer(buffer),
            None => state.buffer = Some(buffer.clone()),
        }
    }

    fn start_ts(&self) -> u64 {
        // `Txn(true)`: reading the start timestamp activates, and an
        // activation that failed is reported by the call that needs a
        // transaction, so the zero here is never used to read or commit.
        self.shared
            .with_open(|transaction| Ok(transaction.start_ts()))
            .unwrap_or(0)
    }

    fn start_ts_if_active(&self) -> Option<u64> {
        self.shared
            .state()
            .open
            .as_ref()
            .map(|transaction| transaction.start_ts())
    }

    /// Never activated (Go's invalid `LazyTxn`), or activated as a
    /// transaction that cannot write.
    fn is_read_only(&self) -> bool {
        self.shared
            .state()
            .open
            .as_ref()
            .is_none_or(|transaction| transaction.is_read_only())
    }

    fn activate(&self) -> Result<(), StorageError> {
        self.shared.with_open(|_| Ok(()))
    }

    fn set_activation_options(&self, options: &mut dyn FnMut() -> SessionTransactionOptions) {
        // Built only for a transaction still to activate: once it is open,
        // every later statement's values would be dropped unread.
        if self.shared.state().open.is_some() {
            return;
        }
        let options = options();
        let mut state = self.shared.state();
        if state.open.is_none() {
            state.options = options;
        }
    }

    fn opened_at(&self) -> Instant {
        self.shared.created_at
    }

    fn set_activation_resource_group(&self, name: &str) -> Result<(), String> {
        let mut state = self.shared.state();
        if state.open.is_none() {
            state.resource_group = Some(name.to_owned());
        }
        Ok(())
    }

    fn set_resource_group_name(&self, name: &str) -> Result<(), String> {
        let mut state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.set_resource_group_name(name),
            None => {
                state.resource_group = Some(name.to_owned());
                Ok(())
            }
        }
    }

    fn set_statement_assertion_level(
        &self,
        level: tidb_proto::KvrpcAssertionLevel,
    ) -> Result<(), String> {
        let mut state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.set_statement_assertion_level(level),
            None => {
                state.assertion_level = Some(level);
                Ok(())
            }
        }
    }

    fn set_schema_lease_checker(&mut self, checker: Arc<dyn SchemaLeaseChecker>) {
        let mut state = self.shared.state();
        match state.open.as_mut() {
            Some(transaction) => transaction.set_schema_lease_checker(checker),
            None => state.checker = Some(checker),
        }
    }

    /// A transaction never opened wrote nothing for TiCDC to read.
    fn set_txn_source(&mut self, source: u64) {
        if let Some(transaction) = self.shared.state().open.as_mut() {
            transaction.set_txn_source(source);
        }
    }

    /// A transaction never opened wrote nothing, so it prewrites nothing.
    fn set_prewrite_encounter_lock_policy(
        &mut self,
        policy: tidb_store_driver_txn::session_commit_protocol::PrewriteEncounterLockPolicy,
    ) {
        if let Some(transaction) = self.shared.state().open.as_mut() {
            transaction.set_prewrite_encounter_lock_policy(policy);
        }
    }

    /// A transaction never opened wrote nothing, so it has no commit to
    /// check.
    fn set_commit_ts_upper_bound_check(
        &mut self,
        check: tidb_store_driver_txn::session_commit_protocol::CommitTsUpperBoundCheck,
    ) {
        if let Some(transaction) = self.shared.state().open.as_mut() {
            transaction.set_commit_ts_upper_bound_check(check);
        }
    }

    fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.lazy_snapshot(|transaction| transaction.snapshot())
    }

    fn snapshot_for(&self, locking: bool) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.lazy_snapshot(move |transaction| transaction.snapshot_for(locking))
    }

    fn commit(
        self: Box<Self>,
        buffer: &tidb_store_driver_txn::cluster_storage::MutationBuffer,
    ) -> Result<u64, MysqlError> {
        let activated = self.shared.state().open.is_some();
        // Go commits a transaction that never became valid by doing
        // nothing (`doCommitWithRetry` returns for `!txn.Valid()`). A buffer
        // that holds writes means a statement staged them without
        // activating, which the statement builders prevent; open one then so
        // they are published rather than dropped.
        if !activated && buffer.is_empty() {
            return Ok(0);
        }
        let transaction = {
            let mut state = self.shared.state();
            Shared::activate_in(&mut state).map_err(|error| error.to_mysql_error())?;
            state.open.take().expect("just activated")
        };
        transaction.commit(buffer)
    }

    fn rollback(self: Box<Self>) -> Result<(), String> {
        let transaction = self.shared.state().open.take();
        match transaction {
            Some(transaction) => transaction.rollback(),
            None => Ok(()),
        }
    }

    fn is_pessimistic(&self) -> bool {
        self.shared.pessimistic
    }

    fn for_update_ts(&self) -> u64 {
        self.shared
            .state()
            .open
            .as_ref()
            .map_or(0, |transaction| transaction.for_update_ts())
    }

    // Go `LazyTxn`'s `kv.FairLockingController`: the store transaction's once
    // it is active, and `enterFairLockingOnValid` while it is pending.
    fn start_fair_locking(&self) -> Result<(), String> {
        let mut state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.start_fair_locking(),
            None => {
                state.enter_fair_locking_on_valid = true;
                Ok(())
            }
        }
    }

    fn retry_fair_locking(&self) -> Result<(), String> {
        self.shared.state().open.as_ref().map_or(Ok(()), |transaction| transaction.retry_fair_locking())
    }

    fn cancel_fair_locking(&self) -> Result<(), String> {
        let mut state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.cancel_fair_locking(),
            None => state.leave_pending_fair_locking("trying to cancel fair locking when it's not started"),
        }
    }

    fn done_fair_locking(&self) -> Result<(), String> {
        let mut state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.done_fair_locking(),
            None => state.leave_pending_fair_locking("trying to finish fair locking when it's not started"),
        }
    }

    fn is_in_fair_locking_mode(&self) -> bool {
        let state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.is_in_fair_locking_mode(),
            None => state.enter_fair_locking_on_valid,
        }
    }

    fn set_for_update_ts(&self, timestamp: u64) -> Result<(), String> {
        let mut state = self.shared.state();
        Shared::activate_in(&mut state).map_err(|error| error.to_string())?;
        state.open.as_ref().expect("just activated").set_for_update_ts(timestamp)
    }

    fn reset_statement_reads(&self) {
        if let Some(transaction) = self.shared.state().open.as_ref() {
            transaction.reset_statement_reads();
        }
    }

    fn deferred_statement_snapshot(
        &self,
        locking: bool,
        source: tidb_domain_core::cluster_transactions::ForUpdateTsSource,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.lazy_snapshot(move |transaction| transaction.deferred_statement_snapshot(locking, source))
    }

    fn take_statement_lock_failure(
        &self,
    ) -> Option<tidb_store_driver_txn::cluster_table_storage::StatementLockFailure> {
        self.shared
            .state()
            .open
            .as_ref()
            .and_then(|transaction| transaction.take_statement_lock_failure())
    }

    fn snapshot_at(&self, read_ts: u64) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.lazy_snapshot(move |transaction| transaction.snapshot_at(read_ts))
    }

    fn snapshot_at_for(
        &self,
        read_ts: u64,
        locking: bool,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.lazy_snapshot(move |transaction| transaction.snapshot_at_for(read_ts, locking))
    }

    fn lock_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[tidb_kv::Key],
        duplicate_hints: tidb_store_driver_txn::cluster_storage::TableInfoCache,
    ) -> Result<LockKeysOutcome, String> {
        // Go `LazyTxn.LockKeysFunc`.
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/beforeLockKeys");
        match self.shared.with_open(|transaction| transaction.lock_keys(lock_ctx, keys, duplicate_hints)) {
            // The activation's own SQL error.
            Err(StorageError::Sql(error)) => Ok(LockKeysOutcome::TransactionError(error)),
            locked => locked.map_err(|error| error.to_string()),
        }
    }

    fn txn_future_preparer(&self) -> Option<Arc<dyn TxnFuturePreparer>> {
        Some(Arc::clone(&self.shared) as Arc<dyn TxnFuturePreparer>)
    }
}

type SnapshotMaker =
    Box<dyn FnOnce(&dyn OpenClusterTransaction) -> Result<Box<dyn ClusterSnapshot>, String> + Send>;

struct LazySnapshotState {
    shared: Arc<Shared>,
    make: Option<SnapshotMaker>,
    read_options: Option<tidb_kv::SnapshotReadOptions>,
    kv_context: Option<tidb_kv::StatementKvContextCell>,
}

/// One statement's read handle over a transaction that may still be pending:
/// the first act that reads opens the transaction. Once open, the snapshot
/// is read with no lock, by any number of readers at once (Go's snapshot
/// reads take none); the mutex guards only the open and the settings kept
/// for it.
struct LazySnapshot {
    opened: std::sync::OnceLock<Box<dyn ClusterSnapshot>>,
    pending: Mutex<LazySnapshotState>,
}

impl LazySnapshot {
    #[track_caller]
    fn pending(&self) -> MutexGuard<'_, LazySnapshotState> {
        self.pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// The opened snapshot, opening it (activating the transaction) on the
    /// first call.
    fn open(&self) -> Result<&dyn ClusterSnapshot, StorageError> {
        if let Some(opened) = self.opened.get() {
            return Ok(&**opened);
        }
        let mut pending = self.pending();
        // Another reader may have opened it while this one waited.
        if let Some(opened) = self.opened.get() {
            return Ok(&**opened);
        }
        let make = pending.make.take().ok_or_else(|| {
            StorageError::Backend("the snapshot was already consumed".to_owned())
        })?;
        let snapshot = pending
            .shared
            .with_open(|transaction| make(transaction))?;
        // Read once, here: the snapshot opens once (`make` is consumed).
        if let Some(options) = pending.read_options.take() {
            snapshot.set_snapshot_read_options(options);
        }
        if let Some(context) = pending.kv_context.take() {
            snapshot.set_statement_kv_context(&context);
        }
        // Set under the lock, so a setter that takes it next finds it.
        let _ = self.opened.set(snapshot);
        Ok(&**self.opened.get().expect("just opened"))
    }
}

impl fmt::Debug for LazySnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LazySnapshot")
            .field("opened", &self.opened.get().is_some())
            .finish()
    }
}

impl ClusterSnapshot for LazySnapshot {
    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        if let Some(opened) = self.opened.get() {
            opened.set_snapshot_read_options(options);
            return;
        }
        let mut pending = self.pending();
        // Kept only for the open still to come.
        match self.opened.get() {
            Some(opened) => opened.set_snapshot_read_options(options),
            None => pending.read_options = Some(options),
        }
    }

    fn clear_snapshot_runtime_stats(&self) {
        if let Some(opened) = self.opened.get() {
            opened.clear_snapshot_runtime_stats();
            return;
        }
        let mut pending = self.pending();
        match self.opened.get() {
            Some(opened) => opened.clear_snapshot_runtime_stats(),
            None => {
                if let Some(options) = &mut pending.read_options {
                    options.runtime_stats = None;
                }
            }
        }
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        if let Some(opened) = self.opened.get() {
            opened.set_statement_kv_context(context);
            return;
        }
        let mut pending = self.pending();
        // Kept only for the open still to come.
        match self.opened.get() {
            Some(opened) => opened.set_statement_kv_context(context),
            None => pending.kv_context = Some(context.clone()),
        }
    }

    fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
        self.open()?.stmt_for_update_ts()
    }

    fn stmt_read_ts(&self) -> Result<u64, StorageError> {
        self.open()?.stmt_read_ts()
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        self.opened.get().map_or((0, 0), |opened| opened.point_rpc_counts())
    }

    fn lock_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[Key],
    ) -> Result<(), StorageError> {
        self.open()?.lock_keys(lock_ctx, keys)
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.open()?.get(key)
    }

    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.open()?.batch_get(keys)
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.open()?.scan(start, end, limit)
    }

    fn scan_committed(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.open()?.scan_committed(start, end, limit)
    }

    fn get_committed(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.open()?.get_committed(key)
    }

    fn batch_get_committed(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.open()?.batch_get_committed(keys)
    }

    fn start_ts(&self) -> u64 {
        self.open().map_or(0, |opened| opened.start_ts())
    }

    fn activate(&self) -> Result<(), StorageError> {
        self.open().map(|_| ())
    }
}
