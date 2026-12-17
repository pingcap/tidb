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

use tidb_domain_core::cluster_transactions::{
    ClusterTransactions, MaxTsReadTransaction, OpenClusterTransaction, StatementReadTs,
    TxnFuturePreparer,
};
use tidb_store_driver_error::sql_query_error::SqlQueryError;

/// Opens the store transaction from the options in force at the activation
/// (Go `SetOptionsOnTxnActive`), and publishes its start timestamp.
pub type TransactionOpener = Box<
    dyn FnOnce(SessionTransactionOptions) -> Result<Box<dyn OpenClusterTransaction>, String> + Send,
>;

/// Go `newOracleFuture` with `PrepareTSFuture`'s `txnFuture`: requests the
/// start timestamp, returning the opener that waits for it and begins the
/// transaction, pipelined with the given options (Go `txnFuture.pipelined`).
pub type OracleFuture =
    Box<dyn FnOnce(Option<tikv_client::PipelinedTxnOptions>) -> TransactionOpener + Send>;

/// Go `sessiontxn.ConstantFuture(ts)`: the opener of a transaction valid at
/// `ts` without a timestamp request.
pub type ConstantFuture = Box<dyn FnOnce(u64) -> TransactionOpener + Send>;

/// Concrete specification for an unprepared autocommit implicit transaction.
/// Storing this directly avoids allocating boxed `OracleFuture` / `ConstantFuture`
/// / `TransactionOpener` closures and avoids cloning `SessionTransactionOptions`
/// on every autocommit point read.
pub struct ImplicitTxSpec {
    pub transactions: Arc<dyn ClusterTransactions>,
    pub resource_group: std::borrow::Cow<'static, str>,
    pub pessimistic: bool,
    pub low_resolution: bool,
    pub read_ts: StatementReadTs,
    pub tso_counters: Arc<tidb_sessiontxn::failpoint::TsoCounters>,
    pub last_commit_ts: Arc<std::sync::atomic::AtomicU64>,
    pub internal: bool,
}

struct Pending {
    /// The prepared future (Go `isTxnPrepared`); `None` until `prepareTxn`
    /// or `forcePrepareConstStartTS` for a transaction entered unprepared.
    opener: Option<TransactionOpener>,
    prepared_opener: Option<Box<dyn FnOnce() -> Result<Box<dyn OpenClusterTransaction>, String> + Send>>,
    oracle_future: Option<OracleFuture>,
    constant_future: Option<ConstantFuture>,
    implicit_spec: Option<ImplicitTxSpec>,
    const_start_ts: Option<u64>,
    options: Option<SessionTransactionOptions>,
    resource_group: Option<String>,
    assertion_level: Option<tidb_proto::KvrpcAssertionLevel>,
    /// The session's SQL buffer, which the activation binds to the store
    /// transaction's MemDB (Go `GetMemBuffer` of the valid `LazyTxn`): what a
    /// statement staged before the activation moves into it, statement
    /// checkpoint included, which is the statement's one staging (Go
    /// `LazyTxn.stagingHandle`).
    buffer: Option<MutationBuffer>,
    checker: Option<Arc<dyn SchemaLeaseChecker>>,
    /// Go `enterFairLockingOnValid`: the statement's fair locking, set while
    /// the transaction was pending, for the activation to start.
    fair_locking_on_valid: Option<bool>,
    /// The activation's own failure, reported by every later call that needs
    /// the transaction.
    failed: Option<String>,
    open: Option<Box<dyn OpenClusterTransaction>>,
}

struct Shared {
    pessimistic: bool,
    created_at: Instant,
    statements: std::sync::atomic::AtomicU64,
    opened: std::sync::atomic::AtomicBool,
    state: Mutex<Pending>,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, Pending> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Go `ActivateTxn`: opens the store transaction the first time it is
    /// needed and replays what the session set while it was pending.
    fn activate_in(&self, state: &mut Pending) -> Result<(), String> {
        if state.open.is_some() {
            return Ok(());
        }
        if let Some(error) = &state.failed {
            return Err(error.clone());
        }
        // Go `ActivateTxn` -> `prepareTxn`.
        Self::prepare_in(state, &mut || None);
        // Fast path: autocommit optimistic PointGet prepared with `MaxUint64`.
        let opened_result = if let Some(ts) = state.const_start_ts.take() {
            let Some(spec) = state.implicit_spec.take() else {
                return Err("the pending transaction was already consumed".to_owned());
            };
            // Go `ActivateTxn`: "Inject delay before TSO wait for testing
            // maxExecutionTime".
            if let Some(delay) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectTSOWaitDelay") {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(u64::try_from(delay.int()).unwrap_or(0)));
            }
            debug_assert_eq!(ts, u64::MAX, "the only constant start ts is the point get's MaxUint64");
            spec.read_ts.activate_const_start_ts(ts);
            Ok(Box::new(MaxTsReadTransaction::new(spec.transactions, &spec.resource_group))
                as Box<dyn OpenClusterTransaction>)
        } else if let Some(prepared) = state.prepared_opener.take() {
            if let Some(delay) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectTSOWaitDelay") {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(u64::try_from(delay.int()).unwrap_or(0)));
            }
            prepared()
        } else {
            let Some(opener) = state.opener.take() else {
                return Err("the pending transaction was already consumed".to_owned());
            };
            // Go `ActivateTxn`: "Inject delay before TSO wait for testing
            // maxExecutionTime".
            if let Some(delay) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectTSOWaitDelay") {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(u64::try_from(delay.int()).unwrap_or(0)));
            }
            let Some(options) = state.options.take() else {
                return Err("the pending transaction options were already consumed".to_owned());
            };
            opener(options)
        };
        match opened_result {
            Ok(transaction) => {
                if let Some(buffer) = &state.buffer {
                    transaction.bind_mutation_buffer(buffer);
                }
                if let Some(enabled) = state.fair_locking_on_valid.take() {
                    transaction.set_fair_locking(enabled);
                }
                if let Some(checker) = &state.checker {
                    let mut transaction = transaction;
                    transaction.set_schema_lease_checker(Arc::clone(checker));
                    Self::replay_statement_settings(state, transaction.as_ref())?;
                    state.open = Some(transaction);
                    self.opened.store(true, std::sync::atomic::Ordering::Release);
                    return Ok(());
                }
                Self::replay_statement_settings(state, transaction.as_ref())?;
                state.open = Some(transaction);
                self.opened.store(true, std::sync::atomic::Ordering::Release);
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
        if state.open.is_some()
            || state.opener.is_some()
            || state.prepared_opener.is_some()
            || state.const_start_ts.is_some()
        {
            return;
        }
        if let Some(spec) = &state.implicit_spec {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockGetTSFail").is_some() {
                state.prepared_opener = Some(Box::new(|| Err("mock get timestamp fail".to_owned())));
                return;
            }
            crate::txn_manager::assert_tso_not_request(spec.internal);
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/requestTsoFromPD").is_some() {
                spec.tso_counters.tso_request_count_inc();
            }
            let Some(options) = state.options.take() else {
                state.prepared_opener = Some(Box::new(|| {
                    Err("the pending transaction options were already consumed".to_owned())
                }));
                return;
            };
            let pending = spec.transactions.prepare_autocommit_txn(
                &spec.resource_group,
                spec.pessimistic,
                false,
                spec.low_resolution,
                pipelined(),
                options,
            );
            state.prepared_opener = Some(crate::txn_manager::oracle_opener_no_options(
                pending,
                spec.read_ts.clone(),
                Arc::clone(&spec.last_commit_ts),
            ));
            return;
        }
        if let Some(oracle) = state.oracle_future.take() {
            // Go `PrepareTSFuture`: the failpoint swaps the future for
            // `txnFailFuture`, whose `Wait` fails.
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockGetTSFail").is_some() {
                state.opener = Some(Box::new(|_| Err("mock get timestamp fail".to_owned())));
                return;
            }
            state.opener = Some(oracle(pipelined()));
        }
    }

    /// Runs `use_open` against the activated transaction.
    fn with_open<T>(
        &self,
        use_open: impl FnOnce(&dyn OpenClusterTransaction) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut state = self.state();
        self.activate_in(&mut state)?;
        use_open(state.open.as_deref().expect("just activated"))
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
        state.open.is_some()
            || state.opener.is_some()
            || state.prepared_opener.is_some()
            || state.const_start_ts.is_some()
    }

    fn force_prepare_const_start_ts(&self, ts: u64) -> Result<(), String> {
        let mut state = self.state();
        if state.open.is_some() {
            return Err("cannot force prepare const start ts because txn is active".to_owned());
        }
        if let Some(spec) = &state.implicit_spec {
            if spec.pessimistic {
                return Err("the transaction's start timestamp cannot be a constant".to_owned());
            }
            state.prepared_opener = None;
            state.const_start_ts = Some(ts);
            return Ok(());
        }
        let Some(constant) = state.constant_future.take() else {
            return Err("the transaction's start timestamp cannot be a constant".to_owned());
        };
        state.oracle_future = None;
        state.opener = Some(constant(ts));
        Ok(())
    }
}

/// A transaction that has entered but not yet activated; see the module
/// documentation.
pub struct LazyClusterTransaction {
    shared: Arc<Shared>,
}

impl LazyClusterTransaction {
    pub fn new(
        pessimistic: bool,
        options: SessionTransactionOptions,
        buffer: MutationBuffer,
        opener: TransactionOpener,
    ) -> Self {
        Self::from_pending(
            pessimistic,
            Pending {
                opener: Some(opener),
                prepared_opener: None,
                oracle_future: None,
                constant_future: None,
                implicit_spec: None,
                const_start_ts: None,
                options: Some(options),
                resource_group: None,
                assertion_level: None,
                buffer: Some(buffer),
                checker: None,
                fair_locking_on_valid: None,
                failed: None,
                open: None,
            },
        )
    }

    fn from_pending(pessimistic: bool, pending: Pending) -> Self {
        Self {
            shared: Arc::new(Shared {
                pessimistic,
                created_at: Instant::now(),
                statements: std::sync::atomic::AtomicU64::new(0),
                opened: std::sync::atomic::AtomicBool::new(false),
                state: Mutex::new(pending),
            }),
        }
    }

    /// An autocommit read's implicit transaction: it never takes the SQL
    /// buffer over (a read stages nothing; a commit is handed the buffer).
    #[must_use]
    pub fn new_implicit_read(options: SessionTransactionOptions, _buffer: MutationBuffer, opener: TransactionOpener) -> Self {
        Self::from_pending(
            false,
            Pending {
                opener: Some(opener),
                prepared_opener: None,
                oracle_future: None,
                constant_future: None,
                implicit_spec: None,
                const_start_ts: None,
                options: Some(options),
                resource_group: None,
                assertion_level: None,
                buffer: None,
                checker: None,
                fair_locking_on_valid: None,
                failed: None,
                open: None,
            },
        )
    }

    /// Go `EnterNewTxnBeforeStmt`: an autocommit statement's implicit
    /// transaction entered UNPREPARED (no timestamp requested) directly from
    /// its concrete [`ImplicitTxSpec`], avoiding closure boxing and option cloning.
    #[must_use]
    pub fn new_unprepared_implicit_spec(
        options: SessionTransactionOptions,
        buffer: MutationBuffer,
        spec: ImplicitTxSpec,
    ) -> Self {
        Self::from_pending(
            spec.pessimistic,
            Pending {
                opener: None,
                prepared_opener: None,
                oracle_future: None,
                constant_future: None,
                implicit_spec: Some(spec),
                const_start_ts: None,
                options: Some(options),
                resource_group: None,
                assertion_level: None,
                buffer: Some(buffer),
                checker: None,
                fair_locking_on_valid: None,
                failed: None,
                open: None,
            },
        )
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
    ) -> Self {
        Self::from_pending(
            pessimistic,
            Pending {
                opener: None,
                prepared_opener: None,
                oracle_future: Some(oracle),
                constant_future: constant,
                implicit_spec: None,
                const_start_ts: None,
                options: Some(options),
                resource_group: None,
                assertion_level: None,
                buffer: Some(buffer),
                checker: None,
                fair_locking_on_valid: None,
                failed: None,
                open: None,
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
    ) -> Self {
        Self::new_unprepared_implicit(pessimistic, options, buffer, oracle, None)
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
            return self.shared.with_open(|transaction| make(transaction));
        }
        Ok(Box::new(LazySnapshot {
            inner: Mutex::new(LazySnapshotState {
                shared: Arc::clone(&self.shared),
                make: Some(Box::new(make)),
                opened: None,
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

    fn activate(&self) -> Result<(), String> {
        self.shared.with_open(|_| Ok(()))
    }

    fn needs_activation_options(&self) -> bool {
        !self.shared.opened.load(std::sync::atomic::Ordering::Acquire)
    }

    fn set_activation_options(&self, options: SessionTransactionOptions) {
        if self.shared.opened.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let mut state = self.shared.state();
        if state.open.is_none() {
            state.options = Some(options);
        }
    }

    fn opened_at(&self) -> Instant {
        self.shared.created_at
    }

    fn statement_count(&self) -> u64 {
        self.shared
            .statements
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn note_statement(&self) {
        self.shared
            .statements
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn set_activation_resource_group(&self, name: &str) -> Result<(), String> {
        if self.shared.opened.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(());
        }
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
    ) -> Result<u64, SqlQueryError> {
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
            self.shared.activate_in(&mut state).map_err(SqlQueryError::unknown)?;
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

    fn set_fair_locking(&self, enabled: bool) {
        let mut state = self.shared.state();
        match state.open.as_ref() {
            Some(transaction) => transaction.set_fair_locking(enabled),
            None => state.fair_locking_on_valid = Some(enabled),
        }
    }

    fn set_for_update_ts(&self, timestamp: u64) -> Result<(), String> {
        let mut state = self.shared.state();
        self.shared.activate_in(&mut state)?;
        state.open.as_ref().expect("just activated").set_for_update_ts(timestamp)
    }

    fn retry_fair_locking(&self) -> Result<(), String> {
        match self.shared.state().open.as_ref() {
            Some(transaction) => transaction.retry_fair_locking(),
            None => Ok(()),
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
        keys: Vec<Vec<u8>>,
        duplicate_hints: tidb_store_driver_txn::cluster_storage::TableInfoCache,
    ) -> Result<LockKeysOutcome, String> {
        // Go `LazyTxn.LockKeysFunc`.
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/beforeLockKeys");
        self.shared.with_open(|transaction| transaction.lock_keys(lock_ctx, keys, duplicate_hints))
    }

    fn txn_future_preparer(&self) -> Option<Arc<dyn TxnFuturePreparer>> {
        Some(Arc::clone(&self.shared) as Arc<dyn TxnFuturePreparer>)
    }

    fn finish_pessimistic_statement(&self, successful: bool) -> Result<(), String> {
        match self.shared.state().open.as_ref() {
            Some(transaction) => transaction.finish_pessimistic_statement(successful),
            None => Ok(()),
        }
    }
}

type SnapshotMaker =
    Box<dyn FnOnce(&dyn OpenClusterTransaction) -> Result<Box<dyn ClusterSnapshot>, String> + Send>;

struct LazySnapshotState {
    shared: Arc<Shared>,
    make: Option<SnapshotMaker>,
    opened: Option<Box<dyn ClusterSnapshot>>,
    read_options: Option<tidb_kv::SnapshotReadOptions>,
    kv_context: Option<tidb_kv::StatementKvContextCell>,
}

impl LazySnapshotState {
    /// Activates the transaction and builds the statement's snapshot over it.
    fn open(&mut self) -> Result<&mut dyn ClusterSnapshot, StorageError> {
        if self.opened.is_none() {
            let make = self.make.take().ok_or_else(|| {
                StorageError::Backend("the snapshot was already consumed".to_owned())
            })?;
            let snapshot = self
                .shared
                .with_open(|transaction| make(transaction))
                .map_err(StorageError::Backend)?;
            // Read once, here: the snapshot opens once (`make` is consumed).
            if let Some(options) = self.read_options.take() {
                snapshot.set_snapshot_read_options(options);
            }
            if let Some(context) = &self.kv_context {
                snapshot.set_statement_kv_context(context);
            }
            self.opened = Some(snapshot);
        }
        Ok(self.opened.as_deref_mut().expect("just opened"))
    }
}

/// One statement's read handle over a transaction that may still be pending:
/// the first act that reads opens the transaction.
struct LazySnapshot {
    inner: Mutex<LazySnapshotState>,
}

impl LazySnapshot {
    fn state(&self) -> MutexGuard<'_, LazySnapshotState> {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

impl fmt::Debug for LazySnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LazySnapshot")
            .field("opened", &self.state().opened.is_some())
            .finish()
    }
}

impl ClusterSnapshot for LazySnapshot {
    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        let mut state = self.state();
        // Kept only for the open still to come.
        match state.opened.as_mut() {
            Some(opened) => opened.set_snapshot_read_options(options),
            None => state.read_options = Some(options),
        }
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        let mut state = self.state();
        if let Some(opened) = state.opened.as_mut() {
            opened.set_statement_kv_context(context);
        }
        state.kv_context = Some(context.clone());
    }

    fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
        self.state().open()?.stmt_for_update_ts()
    }

    fn stmt_read_ts(&self) -> Result<u64, StorageError> {
        self.state().open()?.stmt_read_ts()
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        self.state()
            .opened
            .as_mut()
            .map_or((0, 0), |opened| opened.point_rpc_counts())
    }

    fn lock_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[Key],
    ) -> Result<(), StorageError> {
        self.state().open()?.lock_keys(lock_ctx, keys)
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.state().open()?.get(key)
    }

    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.state().open()?.batch_get(keys)
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.state().open()?.scan(start, end, limit)
    }

    fn scan_committed(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.state().open()?.scan_committed(start, end, limit)
    }

    fn get_committed(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.state().open()?.get_committed(key)
    }

    fn batch_get_committed(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.state().open()?.batch_get_committed(keys)
    }

    fn start_ts(&self) -> u64 {
        self.state().open().map_or(0, |opened| opened.start_ts())
    }
}
