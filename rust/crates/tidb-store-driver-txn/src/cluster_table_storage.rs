// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The production side of the cluster table storage: a real transaction behind
//! the executor's [`ClusterSnapshot`], and the COMMIT that publishes the
//! session's staged buffer through the existing optimistic 2PC.
//!
//! # The transaction lifecycle this chooses
//!
//! There are two lifecycles here, and which one applies is exactly Go's rule.
//!
//! **Autocommit.** One statement's implicit transaction (Go `LazyTxn`)
//! activates on its first read or write (`Txn(true)`); the statement reads at
//! that transaction's single `start_ts`, writes into its MemDB through the
//! session's [`MutationBuffer`], and commits at the end of the statement:
//! `BEGIN` is implicit and ends with the statement. A statement that touches
//! no cluster row never activates it at all: the cluster session driver
//! starts the open asynchronously after planning, but only the first read
//! waits for and exposes it. And a statement that
//! DECLARED its whole read is one point get on the clustered handle uses
//! [`MaxTsSnapshot`] instead, at `u64::MAX`, which is Go's
//! `AdviseOptimizeWithPlan` shortcut. That reader runs directly on the
//! connection worker and constructs no reusable transaction state; the
//! declaration is a statement-level fact and never inferred from a read,
//! because at this seam an `UPDATE`'s read-before-write is the same `get` on
//! the same key.
//!
//! **Explicit `BEGIN` ... `COMMIT`.** [`SessionTransaction`] opens *one*
//! transaction at `BEGIN` and keeps it open. Every statement in between reads
//! through [`SessionTransaction::snapshot`], which serves reads on that one
//! transaction at its original `start_ts`, and `COMMIT` prewrites the whole
//! staged buffer on that same transaction — so the prewrite carries the
//! `BEGIN` timestamp. That is what makes conflict detection faithful: TiKV
//! rejects a prewrite whose key has a commit newer than `start_ts`, so a writer
//! that raced this transaction between its read and its commit is reported as
//! `WriteConflict` (9007) rather than silently overwritten. It is also
//! repeatable read: a statement inside the transaction cannot see a commit made
//! after `BEGIN`, because there is no newer timestamp to see it at.
//!
//! The read path in both lifecycles is Go's `MemBuffer`-in-front-of-snapshot:
//! the session's staged writes win, and only an unstaged key reaches the
//! snapshot.
//!
//! [`ClusterSnapshot`]: tidb_kv::cluster_storage::ClusterSnapshot
//! [`MutationBuffer`]: crate::cluster_storage::MutationBuffer

use tidb_store_driver_error::coordinator::{coordinator_sql_error, engine_sql_error};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tidb_kv::cluster_storage::{ClusterSnapshot, SnapshotPairs};
use crate::cluster_storage::{MutationBuffer, TableInfoCache};
use tidb_kv::storage::StorageError;
use tidb_hack::GoToLower;
use tidb_kv::rpc::{UnaryCallContext, UnaryCancellation};
use tidb_kv::transaction::{BufferMutation, LockWaitTime, OptimisticCoordinatorError, PessimisticLockFailure, SchemaLease, SchemaLeaseChecker, TransactionCause};
use crate::transaction::{RealOptimisticTransactionOpener, TikvTxn, StoreClient};
use tidb_kv::Key;

use tidb_store_driver_error::pessimistic_lock_error::{
    duplicate_cause, duplicate_key_sql_error, transaction_cause_to_sql_error,
    is_retryable_statement_failure, lock_failure_to_sql_error, locked_with_conflict_error,
    LockSqlError, PessimisticStatementRetry,
};

/// What one statement's lock acquisition came to -- the session layer's
/// half of Go's `handlePessimisticDML` protocol.
#[derive(Debug)]
pub enum LockKeysOutcome {
    /// Every key is locked at `for_update_ts`; the statement stands.
    Locked {
        /// The statement timestamp the locks carry.
        for_update_ts: u64,
        /// The keys THIS call newly locked (already-held keys excluded), so
        /// the session can release exactly a failed statement's accumulation
        /// -- Go `OnPessimisticStmtEnd(isSuccessful=false)` ->
        /// `CancelFairLocking`.
        newly_locked: Vec<Vec<u8>>,
    },
    /// The locks are HELD, but a newer committed version beat the statement
    /// (fair locking's `locked_with_conflict`, or a write conflict during
    /// acquisition). The statement's effects must be rolled back and the
    /// statement RE-EXECUTED reading at this advanced `for_update_ts` --
    /// Go's `handlePessimisticLockError` -> `UpdateForUpdateTS` -> rebuild.
    RetryStatement {
        /// Go's `lockErr`: the write conflict (a locked-with-conflict result
        /// as `generateWriteConflictForLockedWithConflict` renders it) or the
        /// retryable deadlock. The statement's provider decides whether the
        /// statement retries (`OnStmtErrorForNextAction`).
        lock_error: LockSqlError,
        /// The keys THIS call newly locked and RETAINED across the retry
        /// (fair locking's whole point); see [`LockKeysOutcome::Locked`].
        newly_locked: Vec<Vec<u8>>,
    },
    /// The statement fails with this error and its locks are released; the
    /// transaction stays open (Go's statement-scoped 1205/1213 family).
    StatementError(LockSqlError),
    /// The transaction itself is no longer usable.
    TransactionError(LockSqlError),
}

/// What a lock taken DURING execution (Go `PointGetExecutor.getAndLock`)
/// left for the statement owner: the executor sees only a storage error, so
/// the outcome Go's `handlePessimisticLockError` acts on is kept here.
#[derive(Debug)]
pub enum StatementLockFailure {
    /// Re-execute the statement reading at this advanced `for_update_ts`.
    Retry {
        /// Go's `lockErr` (see [`LockKeysOutcome::RetryStatement`]).
        lock_error: LockSqlError,
    },
    /// The statement fails with this error; the transaction stays open.
    Statement(LockSqlError),
    /// The transaction itself is no longer usable.
    Transaction(LockSqlError),
}

/// Where a statement's lock leaves its [`StatementLockFailure`] for the
/// statement owner, which takes it back after the executor fails.
pub type StatementLockFailureSlot = Arc<Mutex<Option<StatementLockFailure>>>;

impl StatementLockFailure {
    /// The statement owner's next move for a lock outcome, `None` when the
    /// keys were locked (Go `handlePessimisticLockError`'s input).
    #[must_use]
    pub fn from_outcome(outcome: LockKeysOutcome) -> Option<Self> {
        match outcome {
            LockKeysOutcome::Locked { .. } => None,
            LockKeysOutcome::RetryStatement { lock_error, .. } => Some(Self::Retry { lock_error }),
            LockKeysOutcome::StatementError(error) => Some(Self::Statement(error)),
            LockKeysOutcome::TransactionError(error) => Some(Self::Transaction(error)),
        }
    }

    /// Leaves the failure in `slot` and returns the storage error the
    /// executor fails with; the statement owner consumes that error.
    pub fn record(self, slot: &StatementLockFailureSlot) -> StorageError {
        let message = match &self {
            Self::Retry { lock_error } => lock_error.message.clone(),
            Self::Statement(error) | Self::Transaction(error) => error.message.clone(),
        };
        *slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(self);
        StorageError::Backend(message)
    }
}

/// Failure while executing one restricted SQL statement in a pessimistic
/// transaction.
#[derive(Debug)]
pub enum PessimisticStatementTransactionError {
    /// Snapshot creation or statement planning failed before locking.
    Build(String),
    /// Locking or the final transaction commit produced a SQL error.
    Transaction(LockSqlError),
}

impl fmt::Display for PessimisticStatementTransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Build(detail) => formatter.write_str(detail),
            Self::Transaction(error) => formatter.write_str(&error.message),
        }
    }
}

impl std::error::Error for PessimisticStatementTransactionError {}

/// Converts a direct system-table mutation plan into the session transaction
/// buffer used by the ordinary pessimistic statement path.
///
/// Statistics restricted SQL and user SQL produce the same TiKV mutation
/// kinds. Keeping this conversion here makes both paths apply the same lazy
/// INSERT assertions and lock-key classifier.
#[must_use]
pub fn mutation_buffer_from_mutations(
    mutations: Vec<BufferMutation>,
) -> Result<MutationBuffer, StorageError> {
    let buffer = MutationBuffer::new();
    stage_mutations(&buffer, mutations)?;
    Ok(buffer)
}

/// Stages direct mutation-plan output into an existing transaction buffer.
pub fn stage_mutations(
    buffer: &MutationBuffer,
    mutations: Vec<BufferMutation>,
) -> Result<(), StorageError> {
    use tidb_kv::transaction::BufferMutationOp;

    buffer.stage_owned_batch(mutations.into_iter().filter_map(|mutation| {
        let (op, raw_key, value, presume, assertion) = mutation.into_parts();
        let key = Key::from_bytes(raw_key);
        match op {
            BufferMutationOp::Delete => Some((key, None, presume, assertion)),
            BufferMutationOp::Set => Some((key, Some(value), presume, assertion)),
            BufferMutationOp::Lock => None,
        }
    }))
}
/// Go `handlePessimisticDML`'s lock half for one statement's keys: acquire at
/// the current `for_update_ts` with the session lock-wait timeout, and turn
/// every outcome into the session layer's next move.
///
/// The internal retry is only for a RETRYABLE DEADLOCK, mirroring
/// `lock_keys`; a write conflict or a
/// fair-locking grant-with-conflict is NOT retried here, because its remedy
/// is re-executing the statement at the advanced `for_update_ts`, which only
/// the session layer can do.
fn acquire_statement_locks<S: StoreClient>(
    transaction: &mut TikvTxn<S>,
    lock_values: &mut PessimisticLockCache,
    keys: &[Vec<u8>],
    duplicate_hints: &TableInfoCache,
    return_values: bool,
    lock_only_if_exists: bool,
    in_share_mode: bool,
    wait: LockWaitTime,
    call: &UnaryCallContext,
) -> LockKeysOutcome {
    // KVTxn owns held-key filtering, existence checks, rollback of partial
    // lock attempts, and fair-lock retry state. TiDB only classifies the SQL
    // result and asks its statement provider for a newer read timestamp.
    let result = if in_share_mode {
        transaction.acquire_shared_locks(keys, wait, call)
    } else if lock_only_if_exists {
        transaction.acquire_locks_returning_values_if_exist(keys, wait, call)
    } else if return_values {
        transaction.acquire_locks_returning_values(keys, wait, call)
    } else {
        transaction.acquire_locks(keys, wait, call)
    };
    match result {
        Ok(acquired) => {
            if let Some(detail) = &acquired.lock_keys_detail {
                accumulate_lock_keys_detail(detail);
            }
            lock_values.current.extend(acquired.values);
            if acquired.locked_with_conflict.is_empty() {
                return LockKeysOutcome::Locked {
                    for_update_ts: acquired.for_update_ts,
                    newly_locked: acquired.keys,
                };
            }
            lock_values.current.clear();
            // Go `generateWriteConflictForLockedWithConflict`: the key with
            // the latest conflicting commit names the write conflict.
            let lock_error = acquired
                .locked_with_conflict
                .iter()
                .max_by_key(|(_, ts)| *ts)
                .map(|(key, ts)| locked_with_conflict_error(transaction.start_ts(), *ts, key))
                .expect("a locked-with-conflict result names its keys");
            LockKeysOutcome::RetryStatement {
                lock_error,
                newly_locked: acquired.keys,
            }
        }
        Err(failure) => {
            if let PessimisticLockFailure::Deadlock(detail) = &failure {
                tidb_deadlockhistory::recording::record_deadlock(detail);
            }
            // Go `handlePessimisticLockError`: `ErrKeyExists` fails the
            // statement only; the transaction keeps its earlier writes and
            // locks (StmtRollback), hinted message or not.
            if let PessimisticLockFailure::Transaction(cause) = &failure {
                if duplicate_cause(cause) {
                    let value = match cause {
                        TransactionCause::AlreadyExists { value, .. } if !value.is_empty() => value.clone(),
                        _ => transaction.select_staged_value(cause.key()),
                    };
                    return LockKeysOutcome::StatementError(duplicate_key_sql_error(
                        &duplicate_hints.extract_key_exists_err(cause.key(), &value),
                    ));
                }
            }
            if is_retryable_statement_failure(&failure) {
                lock_values.current.clear();
                return LockKeysOutcome::RetryStatement {
                    lock_error: lock_failure_to_sql_error(&failure),
                    newly_locked: Vec::new(),
                };
            }
            let error = lock_failure_to_sql_error(&failure);
            if failure.is_statement_scoped() {
                LockKeysOutcome::StatementError(error)
            } else {
                LockKeysOutcome::TransactionError(error)
            }
        }
    }
}

/// One statement's read snapshot: a real read-only transaction at one PD
/// timestamp, owned by the CONNECTION worker that opened it.
///
/// This is the autocommit shape. Inside an explicit transaction the session
/// reads through [`SessionTransaction::snapshot`] instead, so every statement
/// shares the one timestamp `BEGIN` took.
///
/// The transaction is held inline rather than behind a borrowed worker
/// thread. Go's autocommit read builds its `KVSnapshot` on the connection
/// goroutine and hands nothing to another thread, and there is nothing here
/// that needs one either: the transaction reads over the node's shared
/// client-rust store, and tidb-kv's `tests/transaction_send_source.rs`
/// asserts the production transactions are `Send`. Sampling a 200-row
/// range put 192 of 4195 samples in the handshake this removes -- the whole
/// cost of shipping a purely local `begin_read_only_at` to another thread and
/// waiting for it to come back.
pub struct StatementSnapshot<S = tikv_client::PdRpcClient>
where
    S: StoreClient,
{
    /// The statement's read transaction; a statement setting takes the lock
    /// (Go `SetOption` under `KVSnapshot.mu`). `None` once it has finished.
    transaction: std::sync::Mutex<Option<TikvTxn<S>>>,
    /// The transaction's reads, which the statement's readers share; `None`
    /// once the statement has finished, and every read after that is
    /// refused.
    snapshot: Option<crate::transaction::snapshot::TikvSnapshot<S>>,
    start_ts: u64,
    timeout: Duration,
    /// Reused by all reads in this statement; see `SessionSnapshot`.
    cancellation: UnaryCancellation,
}

/// One statement snapshot whose ordinary PD timestamp request is in flight.
///
/// Unlike [`StatementSnapshot`], this owns only the in-flight timestamp. Go's
/// warmup stores only an oracle future; the connection-worker transaction is
/// opened when [`Self::wait`] activates the snapshot for the first storage read.
pub struct PreparedStatementSnapshot<S = tikv_client::PdRpcClient>
where
    S: StoreClient,
{
    opener: Arc<RealOptimisticTransactionOpener<S>>,
    timeout: Duration,
    start_ts: tidb_kv::driver::tikv_store::StoreTimestampFuture,
}

impl<S: StoreClient> PreparedStatementSnapshot<S> {
    /// Waits for the timestamp prepared after planning, then opens the
    /// read-only transaction HERE. `begin_read_only_at` spends no timestamp
    /// and sends no request -- it is local state over an already-shared
    /// transport -- so handing it to another thread only bought a round trip.
    pub fn wait(self) -> Result<StatementSnapshot<S>, OptimisticCoordinatorError> {
        let start_ts = self
            .start_ts
            .wait()
            .map_err(|error| OptimisticCoordinatorError::Timestamp(error.to_string()))?;
        let transaction = self.opener.begin_read_only_at(start_ts)?;
        Ok(StatementSnapshot {
            snapshot: Some(transaction.snapshot()),
            transaction: std::sync::Mutex::new(Some(transaction)),
            start_ts,
            timeout: self.timeout,
            cancellation: UnaryCancellation::new(),
        })
    }
}

impl<S: StoreClient> fmt::Debug for StatementSnapshot<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StatementSnapshot")
            .field("start_ts", &self.start_ts)
            .field("open", &self.snapshot.is_some())
            .finish()
    }
}

impl StatementSnapshot {
    /// Opens a validated historical read through the ordinary snapshot owner.
    pub fn open_at<S: StoreClient>(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        start_ts: u64,
        timeout: Duration,
    ) -> Result<StatementSnapshot<S>, OptimisticCoordinatorError> {
        let transaction = opener.begin_read_only_at(start_ts)?;
        Ok(StatementSnapshot {
            snapshot: Some(transaction.snapshot()),
            transaction: std::sync::Mutex::new(Some(transaction)),
            start_ts,
            timeout,
            cancellation: UnaryCancellation::new(),
        })
    }

    /// Starts fetching one ordinary read-only transaction's PD timestamp
    /// without opening the transaction itself.
    pub fn prepare<S: StoreClient>(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        timeout: Duration,
        low_resolution: bool,
    ) -> Result<PreparedStatementSnapshot<S>, OptimisticCoordinatorError> {
        let start_ts = opener.prepare_read_only_start_ts(low_resolution)?;
        Ok(PreparedStatementSnapshot {
            opener,
            timeout,
            start_ts,
        })
    }

    /// Opens one read-only transaction on the CALLING thread, spending
    /// exactly one PD timestamp.
    pub fn open<S: StoreClient>(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        timeout: Duration,
    ) -> Result<StatementSnapshot<S>, OptimisticCoordinatorError> {
        StatementSnapshot::prepare(opener, timeout, false)?.wait()
    }
}

impl<S: StoreClient> StatementSnapshot<S> {
    /// The timestamp every read of this statement is served at.
    #[must_use]
    pub const fn start_ts(&self) -> u64 {
        self.start_ts
    }
}

impl<S: StoreClient> StatementSnapshot<S> {
    /// Ends the statement's read transaction, leaving no locks behind.
    ///
    /// Calling it twice is a no-op: the statement is already finished.
    pub fn finish(&mut self) -> Result<(), StorageError> {
        self.snapshot = None;
        let Some(transaction) = self.transaction.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner).take() else {
            return Ok(());
        };
        transaction
            .finish_without_writes()
            .map(|_| ())
            .map_err(|error| StorageError::Backend(error.to_string()))
    }

    /// One call context per read, never one for the snapshot.
    /// [`UnaryCallContext`] carries an ABSOLUTE deadline, so a context minted
    /// when the snapshot opened would charge a later read for the wall-clock
    /// time the statement spent between them.
    fn call(&self) -> UnaryCallContext {
        UnaryCallContext::with_deadline(Instant::now() + self.timeout, self.cancellation.clone())
    }

    fn reader(&self) -> Result<&crate::transaction::snapshot::TikvSnapshot<S>, StorageError> {
        self.snapshot
            .as_ref()
            .ok_or_else(|| StorageError::Backend("the transaction is already finished".to_owned()))
    }

    /// A statement setting on the open transaction.
    fn with_transaction(&self, set: impl FnOnce(&mut TikvTxn<S>)) {
        if let Some(transaction) = self
            .transaction
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
        {
            set(transaction);
        }
    }
}

impl<S: StoreClient> Drop for StatementSnapshot<S> {
    fn drop(&mut self) {
        // Go abandons an autocommit read snapshot after the statement: there
        // are no writes or locks whose cleanup the foreground must observe.
        // Ending it here costs nothing to wait for -- `finish_without_writes`
        // on a read-only transaction is a local state transition and sends no
        // request -- which is why this no longer has to be detached to keep
        // the next statement off its critical path.
        if let Some(transaction) = self
            .transaction
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = transaction.finish_without_writes();
        }
    }
}

impl<S: StoreClient> ClusterSnapshot for StatementSnapshot<S> {
    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        self.with_transaction(|transaction| transaction.set_snapshot_read_options(&options));
    }

    fn set_request_source(&self, source: &tidb_kv::RequestSource) {
        self.with_transaction(|transaction| transaction.set_request_source(source));
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        self.with_transaction(|transaction| transaction.set_statement_kv_context(context.clone()));
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        self.reader()
            .map_or((0, 0), |snapshot| snapshot.snapshot_point_rpc_counts())
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        let call = self.call();
        let read_ts = self.start_ts;
        let bytes = key.as_bytes();
        debug_assert_eq!(read_ts, self.reader()?.read_ts());
        self.reader()?
            .get(bytes, &call)
            .map(|result| result.value)
            .map_err(classify)
    }

    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        let call = self.call();
        let read_ts = self.start_ts;
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
        debug_assert_eq!(read_ts, self.reader()?.read_ts());
        self.reader()?
            .batch_get(&keys, &call)
            .map_err(classify)
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        let call = self.call();
        let read_ts = self.start_ts;
        let start = start.as_bytes();
        let end = end.as_bytes();
        debug_assert_eq!(read_ts, self.reader()?.read_ts());
        self.reader()?
            .scan(start, end, limit, &call)
            .map_err(classify)
    }

    fn start_ts(&self) -> u64 {
        self.start_ts
    }
}

/// One direct latest-committed point read with no writable transaction state.
///
/// The session creates this only after the root plan has declared Go's
/// autocommit point-get shape. A second read would not have snapshot isolation
/// at `u64::MAX`, so this handle consumes exactly one Get and refuses every
/// scan or later Get. Each accepted read opens only a shared read lease;
/// region retries, lock recovery, GC visibility, and the call deadline remain
/// those of the transaction snapshot reader.
pub struct MaxTsSnapshot<S = tikv_client::PdRpcClient>
where
    S: StoreClient,
{
    opener: Arc<RealOptimisticTransactionOpener<S>>,
    timeout: Duration,
    /// Reused for the one direct read (and retained for the defensive scan
    /// path) so MaxTS does not allocate a cancellation channel per operation.
    cancellation: UnaryCancellation,
    consumed: std::sync::atomic::AtomicBool,
    get_rpc_count: std::sync::atomic::AtomicU64,
    /// The statement's settings and ctx values for the direct read (Go
    /// `SetOption` under `KVSnapshot.mu`).
    settings: std::sync::Mutex<MaxTsSettings>,
}

#[derive(Default)]
struct MaxTsSettings {
    read_options: tidb_kv::SnapshotReadOptions,
    /// The session's statement ctx values for the direct read.
    kv_context: Option<tidb_kv::StatementKvContextCell>,
}

impl<S: StoreClient> MaxTsSnapshot<S> {
    /// Binds the direct read to the process transaction/read authority.
    #[must_use]
    pub fn new(opener: Arc<RealOptimisticTransactionOpener<S>>, timeout: Duration) -> Self {
        Self {
            opener,
            timeout,
            cancellation: UnaryCancellation::new(),
            consumed: Default::default(),
            get_rpc_count: Default::default(),
            settings: Default::default(),
        }
    }

    /// The read options of the direct read, with the statement ctx values
    /// bound to this snapshot unless the point reader supplied them.
    fn read_options(&self) -> tidb_kv::SnapshotReadOptions {
        let settings = self.settings();
        let mut options = settings.read_options.clone();
        if options.kv_context.is_none() {
            options.kv_context.clone_from(&settings.kv_context);
        }
        options
    }

    fn settings(&self) -> std::sync::MutexGuard<'_, MaxTsSettings> {
        self.settings.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn consume(&self) -> Result<(), StorageError> {
        if self.consumed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Err(StorageError::Backend(
                "a MaxTS point snapshot cannot serve a second read".to_owned(),
            ));
        }
        Ok(())
    }
}

impl<S: StoreClient> fmt::Debug for MaxTsSnapshot<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MaxTsSnapshot")
            .field("consumed", &self.consumed.load(std::sync::atomic::Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl<S: StoreClient> ClusterSnapshot for MaxTsSnapshot<S> {
    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        self.settings().read_options = options;
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        self.settings().kv_context = Some(context.clone());
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        (self.get_rpc_count.load(std::sync::atomic::Ordering::Acquire), 0)
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.consume()?;
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        let (value, rpc_count) = self
            .opener
            .snapshot_get_at_max_ts(key.as_bytes(), &call, &self.read_options())
            .map_err(classify)?;
        self.get_rpc_count
            .fetch_add(rpc_count, std::sync::atomic::Ordering::AcqRel);
        Ok(value)
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.consume()?;
        // A bounded single-row statement still has a range-shaped plan. Keep
        // its MaxTS declaration, but use the direct range reader rather than
        // activating an ordinary timestamped transaction for each scan.
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        self.opener
            .snapshot_scan_at_max_ts(
                start.as_bytes(),
                end.as_bytes(),
                limit,
                &call,
                &self.read_options(),
            )
            .map_err(classify)
    }

    fn start_ts(&self) -> u64 {
        u64::MAX
    }
}

/// One connection's open `BEGIN` ... `COMMIT`: a single transaction that every
/// statement in between reads through and that `COMMIT` prewrites on.
///
/// Holding one transaction is what makes conflict detection Go's. The prewrite
/// carries the timestamp `BEGIN` took, so TiKV refuses it when a key this
/// transaction touched was committed by someone else after that timestamp, and
/// every statement in between reads at that timestamp, which is repeatable
/// read.
pub struct SessionTransaction<S = tikv_client::PdRpcClient>
where
    S: StoreClient,
{
    state: Arc<Mutex<SessionTransactionState<S>>>,
    start_ts: u64,
    timeout: Duration,
    /// Wall clock of BEGIN, Go's
    /// `tidb_session_transaction_duration_seconds` start point.
    opened_at: std::time::Instant,
    /// Statements executed inside this transaction, Go's
    /// `tidb_session_transaction_statement_num` observation input.
    statement_count: std::cell::Cell<u64>,
    /// Whether this is a pessimistic transaction -- decided by the
    /// session's `tidb_txn_mode` at `BEGIN`, Go's `DefTiDBTxnMode`
    /// (pessimistic) being the default.
    pessimistic: bool,
    /// `@@tidb_pessimistic_txn_fair_locking` as it stood at `BEGIN`; reaches
    /// the locking transaction when the lazy pessimistic state is promoted
    /// (Go `OnPessimisticStmtStart` -> `KVTxn.StartFairLocking`).
    fair_locking: Arc<std::sync::atomic::AtomicBool>,
    /// The session's schema lease checker, carried into the commit together
    /// with the physical tables the commit writes (Go
    /// `SetOptionsBeforeCommit`, `base.go:560-616`).
    schema_lease_checker: Option<Arc<dyn SchemaLeaseChecker>>,
    /// Go `kv.CommitTSUpperBoundCheck` (`SetOptionsBeforeCommit`).
    commit_ts_upper_bound_check: Option<crate::session_commit_protocol::CommitTsUpperBoundCheck>,
    /// The outcome of a lock a statement handle took during execution,
    /// shared with every handle of this transaction and taken by the
    /// statement owner when the statement fails.
    statement_lock_failure: StatementLockFailureSlot,
    /// The executor buffer bound to this transaction, whose duplicate hints
    /// name a key a statement lock finds already present (Go builds the 1062
    /// text from the key and schema: `ExtractKeyExistsErrFromHandle`).
    bound_buffer: Arc<Mutex<Option<MutationBuffer>>>,
}

/// Go TxnCtx's transaction cache and CurrentStmtPessimisticLockCache.
#[derive(Default)]
struct PessimisticLockCache {
    previous: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    current: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}
impl PessimisticLockCache {
    fn get(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        self.current.get(key).or_else(|| self.previous.get(key))
    }
}

enum SessionTransactionState<S: StoreClient> {
    Optimistic(TikvTxn<S>),
    /// A transaction in pessimistic mode (Go's `onTxnActiveFunc` sets
    /// `kv.Pessimistic` when the transaction activates), with the values its
    /// statement locks returned.
    Pessimistic {
        transaction: TikvTxn<S>,
        lock_values: PessimisticLockCache,
    },
    Finished,
}

impl<S: StoreClient> SessionTransactionState<S> {
    fn set_snapshot_read_options(&mut self, options: &tidb_kv::SnapshotReadOptions) {
        match self {
            Self::Optimistic(transaction) | Self::Pessimistic { transaction, .. } => {
                transaction.set_snapshot_read_options(options)
            }
            Self::Finished => {}
        }
    }
}

/// Go `basePessimisticTxnContextProvider.OnPessimisticStmtStart`: the
/// session's fair-locking switch reaches the transaction as a locking
/// statement starts; `acquire_locks` applies Go's single-key `ForceLock` rule
/// per statement.
fn arm_fair_locking<S: StoreClient>(state: &mut SessionTransactionState<S>, fair_locking: bool) {
    if let SessionTransactionState::Pessimistic { transaction, .. } = state {
        transaction.set_fair_locking(fair_locking);
    }
}

/// Go `KVTxn.LockKeys` in a pessimistic transaction, as every statement lock
/// takes it: fair locking armed, the locks acquired at the for-update
/// timestamp, the lock duration observed, and the transaction ended when the
/// failure is the transaction's. `None` when the transaction is not
/// pessimistic; the caller decides what that means.
#[allow(clippy::too_many_arguments)]
fn lock_pessimistic<S: StoreClient>(
    state: &mut SessionTransactionState<S>,
    fair_locking: bool,
    timeout: Duration,
    keys: &[Vec<u8>],
    duplicate_hints: &TableInfoCache,
    return_values: bool,
    only_if_exists: bool,
    in_share_mode: bool,
    wait: LockWaitTime,
) -> Option<LockKeysOutcome> {
    arm_fair_locking(state, fair_locking);
    let SessionTransactionState::Pessimistic {
        transaction,
        lock_values,
        ..
    } = state
    else {
        return None;
    };
    let call = UnaryCallContext::with_timeout(timeout);
    let lock_started = Instant::now();
    let outcome = acquire_statement_locks(
        transaction,
        lock_values,
        keys,
        duplicate_hints,
        return_values,
        only_if_exists,
        in_share_mode,
        wait,
        &call,
    );
    if matches!(outcome, LockKeysOutcome::TransactionError(_)) {
        let _ = finish_session_transaction(state);
    } else {
        // Go `LockKeysDetail.TotalTime` feeds the client-go
        // `pessimistic_lock_keys_duration` histogram (`adapter.go:588`),
        // charged per lock acquisition through the client's own registry.
        let lock_elapsed = lock_started.elapsed();
        accumulate_lock_observation(keys.len() as u64, lock_elapsed);
        tidb_metrics::client_go_metrics::observe_pessimistic_lock_keys_duration(
            lock_elapsed.as_secs_f64(),
        );
    }
    Some(outcome)
}

impl<S: StoreClient> fmt::Debug for SessionTransaction<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let open = !matches!(&*state, SessionTransactionState::Finished);
        formatter
            .debug_struct("SessionTransaction")
            .field("start_ts", &self.start_ts)
            .field("open", &open)
            .finish()
    }
}

impl<S: StoreClient> SessionTransaction<S> {
    /// Go `TransactionContext.GetKeyInPessimisticLockCache`.
    pub fn get_key_in_pessimistic_lock_cache(&self, key: &[u8]) -> Option<Vec<u8>> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*state {
            SessionTransactionState::Pessimistic { lock_values, .. } => lock_values.get(key).cloned().flatten(),
            _ => None,
        }
    }

    /// Bind executor staging to the client's own transaction buffer.
    pub fn bind_mutation_buffer(&self, buffer: &MutationBuffer) {
        *self
            .bound_buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(buffer.clone());
        buffer.bind_native(self.start_ts, |local| {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &mut *state {
                SessionTransactionState::Optimistic(transaction)
                | SessionTransactionState::Pessimistic { transaction, .. } => {
                    crate::cluster_storage::init_stmt_buf(transaction.mem_buffer(), local);
                    Some(Arc::downgrade(transaction.mem_buffer()))
                }
                SessionTransactionState::Finished => None,
            }
        });
    }

    /// Wall clock of BEGIN (Go's transaction-duration start point).
    pub fn opened_at(&self) -> std::time::Instant {
        self.opened_at
    }

    /// Statements executed so far in this transaction.
    pub fn statement_count(&self) -> u64 {
        self.statement_count.get()
    }

    /// Counts one statement against this transaction (Go's
    /// `tidb_session_transaction_statement_num` observation input).
    pub fn note_statement(&self) {
        self.statement_count.set(self.statement_count.get() + 1);
    }

    /// Opens a locking statement at a fresh for-update timestamp, as Go's
    /// pessimistic repeatable-read provider does for non-point locking reads.
    pub fn fresh_locking_snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        self.fresh_statement_snapshot(true)
    }

    /// Opens one statement at a fresh timestamp that also becomes the
    /// for-update timestamp: Go `PessimisticRCTxnContextProvider.getStmtTS`,
    /// whose oracle future calls `SetForUpdateTS` with the new TSO, for reads
    /// and locks alike.
    pub fn fresh_statement_snapshot(
        &self,
        locking: bool,
    ) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        let read_ts = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            arm_fair_locking(&mut state, self.fair_locking.load(std::sync::atomic::Ordering::Acquire));
            match &mut *state {
                SessionTransactionState::Pessimistic { transaction, .. } => transaction
                    .advance_for_update_ts()
                    .map_err(|error| StorageError::Backend(error.to_string()))?,
                _ => {
                    return Err(StorageError::Backend(
                        "only a pessimistic transaction advances its locking snapshot".to_owned(),
                    ))
                }
            }
        };
        self.snapshot_at_for(read_ts, locking)
    }

    /// Changes the resource group stamped on subsequent reads, locks, prewrite,
    /// commit, cleanup, and lock-resolution requests of this transaction.
    /// Go refreshes the transaction option from each statement context; the
    /// transaction remains open while this per-statement property changes.
    /// Go `KVTxn.SetOption(kv.RequestSource...)`: every later request of the
    /// transaction carries `source`.
    pub fn set_request_source(&self, source: &tidb_kv::RequestSource) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let SessionTransactionState::Optimistic(transaction)
        | SessionTransactionState::Pessimistic { transaction, .. } = &mut *state
        {
            transaction.set_request_source(source);
        }
    }

    pub fn set_resource_group_name(&self, name: &str) -> Result<(), StorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *state {
            SessionTransactionState::Optimistic(transaction)
            | SessionTransactionState::Pessimistic { transaction, .. } => {
                tidb_kv::set_txn_resource_group(transaction, name);
            }
            SessionTransactionState::Finished => {
                return Err(StorageError::Backend(
                    "the transaction is already finished".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Refreshes Go `newLockCtx`'s per-statement assertion setting without
    /// changing the assertion level captured for commit at activation.
    pub fn set_statement_assertion_level(
        &self,
        level: tidb_proto::KvrpcAssertionLevel,
    ) -> Result<(), StorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *state {
            SessionTransactionState::Optimistic(transaction)
            | SessionTransactionState::Pessimistic { transaction, .. } => {
                transaction.set_statement_assertion_level(level);
            }
            SessionTransactionState::Finished => {
                return Err(StorageError::Backend(
                    "the transaction is already finished".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Opens the transaction `BEGIN` holds, spending exactly one PD timestamp.
    ///
    /// The native buffer validates actual writes against configured byte limits.
    pub fn begin(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        timeout: Duration,
        options: impl Into<crate::session_commit_protocol::SessionTransactionOptions>,
    ) -> Result<Self, OptimisticCoordinatorError> {
        let options = options.into();
        let mut transaction = opener.begin_with_oracle(options.low_resolution_tso)?;
        options.apply(&mut transaction);
        let start_ts = transaction.start_ts();
        Ok(Self {
            opened_at: std::time::Instant::now(),
            statement_count: std::cell::Cell::new(0),
            state: Arc::new(Mutex::new(SessionTransactionState::Optimistic(transaction))),
            start_ts,
            timeout,
            pessimistic: false,
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            schema_lease_checker: None,
            commit_ts_upper_bound_check: None,
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        })
    }

    /// [`Self::begin`] at a timestamp already obtained by
    /// [`RealOptimisticTransactionOpener::prepare_read_only_start_ts`], so the
    /// PD round trip can overlap the statement's own planning (Go's
    /// `txnFuture`: the timestamp request is dispatched at warm-up and waited
    /// for at first use).
    pub fn begin_at(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        start_ts: u64,
        timeout: Duration,
        options: impl Into<crate::session_commit_protocol::SessionTransactionOptions>,
    ) -> Result<Self, OptimisticCoordinatorError> {
        Ok(Self::optimistic_opened(opener.begin_at(start_ts)?, start_ts, timeout, options))
    }

    /// [`Self::begin_at`] as Go's pipelined transaction (`txnFuture.wait`
    /// with `tikv.WithPipelinedTxn`): its MemDB flushes while it runs.
    pub fn begin_pipelined_at(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        start_ts: u64,
        timeout: Duration,
        options: impl Into<crate::session_commit_protocol::SessionTransactionOptions>,
        pipelined: tikv_client::PipelinedTxnOptions,
    ) -> Result<Self, OptimisticCoordinatorError> {
        Ok(Self::optimistic_opened(opener.begin_pipelined_at(start_ts, pipelined)?, start_ts, timeout, options))
    }

    fn optimistic_opened(
        mut transaction: TikvTxn<S>,
        start_ts: u64,
        timeout: Duration,
        options: impl Into<crate::session_commit_protocol::SessionTransactionOptions>,
    ) -> Self {
        options.into().apply(&mut transaction);
        Self {
            opened_at: std::time::Instant::now(),
            statement_count: std::cell::Cell::new(0),
            state: Arc::new(Mutex::new(SessionTransactionState::Optimistic(transaction))),
            start_ts,
            timeout,
            pessimistic: false,
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            schema_lease_checker: None,
            commit_ts_upper_bound_check: None,
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        }
    }

    /// [`Self::begin_at`] for an autocommit read's implicit transaction: the
    /// native transaction is read-only (Go's optimistic `KVTxn` that never
    /// writes), so ending it sends nothing.
    pub fn begin_read_only_at(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        start_ts: u64,
        timeout: Duration,
        options: impl Into<crate::session_commit_protocol::SessionTransactionOptions>,
    ) -> Result<Self, OptimisticCoordinatorError> {
        let mut transaction = opener.begin_read_only_at(start_ts)?;
        options.into().apply(&mut transaction);
        Ok(Self {
            opened_at: std::time::Instant::now(),
            statement_count: std::cell::Cell::new(0),
            state: Arc::new(Mutex::new(SessionTransactionState::Optimistic(transaction))),
            start_ts,
            timeout,
            pessimistic: false,
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            schema_lease_checker: None,
            commit_ts_upper_bound_check: None,
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        })
    }

    /// [`Self::begin_pessimistic`] at a timestamp already obtained by
    /// [`RealOptimisticTransactionOpener::prepare_read_only_start_ts`].
    pub fn begin_pessimistic_at(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        start_ts: u64,
        timeout: Duration,
        options: impl Into<crate::session_commit_protocol::SessionTransactionOptions>,
    ) -> Result<Self, OptimisticCoordinatorError> {
        let mut transaction = opener.begin_at(start_ts)?;
        options.into().apply(&mut transaction);
        transaction.set_pessimistic(true);
        Ok(Self {
            opened_at: std::time::Instant::now(),
            statement_count: std::cell::Cell::new(0),
            state: Arc::new(Mutex::new(SessionTransactionState::Pessimistic {
                transaction,
                lock_values: PessimisticLockCache::default(),
            })),
            start_ts,
            timeout,
            pessimistic: true,
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            schema_lease_checker: None,
            commit_ts_upper_bound_check: None,
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        })
    }

    /// Opens the pessimistic transaction `BEGIN` holds under Go's default
    /// `tidb_txn_mode = 'pessimistic'`: the same one-timestamp transaction,
    /// which additionally serves the statement-lock protocol
    /// ([`Self::lock_keys`]) and commits with pessimistic constraints.
    pub fn begin_pessimistic(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        timeout: Duration,
        options: impl Into<crate::session_commit_protocol::SessionTransactionOptions>,
    ) -> Result<Self, OptimisticCoordinatorError> {
        let options = options.into();
        let mut transaction = opener.begin_with_oracle(options.low_resolution_tso)?;
        options.apply(&mut transaction);
        // Go `onTxnActiveFunc`: `txn.SetOption(kv.Pessimistic, true)`.
        transaction.set_pessimistic(true);
        let start_ts = transaction.start_ts();
        Ok(Self {
            opened_at: std::time::Instant::now(),
            statement_count: std::cell::Cell::new(0),
            state: Arc::new(Mutex::new(SessionTransactionState::Pessimistic {
                transaction,
                lock_values: PessimisticLockCache::default(),
            })),
            start_ts,
            timeout,
            pessimistic: true,
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            schema_lease_checker: None,
            commit_ts_upper_bound_check: None,
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        })
    }

    /// Whether this transaction locks per statement and commits with
    /// pessimistic constraints.
    #[must_use]
    pub const fn is_pessimistic(&self) -> bool {
        self.pessimistic
    }

    /// Go `TransactionContext.forUpdateTS` as client-go keeps it: the
    /// pessimistic transaction's current for-update timestamp, zero for an
    /// optimistic or finished transaction.
    #[must_use]
    pub fn for_update_ts(&self) -> u64 {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*state {
            SessionTransactionState::Pessimistic { transaction, .. } => transaction.for_update_ts(),
            _ => 0,
        }
    }

    /// Go `updateForUpdateTS`: a fresh timestamp becomes the pessimistic
    /// transaction's for-update timestamp, which a retried statement reads
    /// and locks at.
    ///
    /// # Errors
    ///
    /// The timestamp could not be fetched, or the transaction is not
    /// pessimistic.
    pub fn advance_for_update_ts(&self) -> Result<u64, StorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *state {
            SessionTransactionState::Pessimistic { transaction, .. } => transaction
                .advance_for_update_ts()
                .map_err(|error| StorageError::Backend(lock_failure_to_sql_error(&error).message)),
            _ => Err(StorageError::Backend(
                "only a pessimistic transaction advances its for-update timestamp".to_owned(),
            )),
        }
    }

    /// `@@tidb_pessimistic_txn_fair_locking` reaching this transaction. Only a
    /// pessimistic transaction locks, so only it can lock fairly; the flag
    /// reaches the transaction as each locking statement starts.
    pub fn set_fair_locking(&self, enabled: bool) {
        self.fair_locking.store(enabled, std::sync::atomic::Ordering::Release);
    }

    /// Whether the locking transaction locks fairly -- Go
    /// `KVTxn.IsInFairLockingMode`. `false` before the first locking
    /// statement, whatever the switch says.
    #[must_use]
    pub fn is_in_fair_locking_mode(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*state {
            SessionTransactionState::Pessimistic { transaction, .. } => {
                transaction.is_in_fair_locking_mode()
            }
            _ => false,
        }
    }

    /// Acquires pessimistic locks on one statement's written keys at the
    /// transaction's current `for_update_ts` -- Go `handlePessimisticDML`'s
    /// lock step. The outcome tells the session layer whether the statement
    /// stands, must be re-executed at an advanced timestamp, or failed.
    pub fn lock_keys(&self, keys: Vec<Vec<u8>>) -> Result<LockKeysOutcome, StorageError> {
        self.lock_keys_with_assertions(
            keys,
            TableInfoCache::default(),
            false,
            LockWaitTime::default(),
        )
    }

    /// Go `lockKeyIfExists` under read committed: locks only the keys that
    /// exist, caching every key's returned value for the statement's reads.
    pub fn lock_key_if_exists(
        &self,
        keys: Vec<Vec<u8>>,
        wait: LockWaitTime,
    ) -> Result<LockKeysOutcome, StorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let outcome = lock_pessimistic(
            &mut state,
            self.fair_locking.load(std::sync::atomic::Ordering::Acquire),
            self.timeout,
            &keys,
            &TableInfoCache::default(),
            true,
            true,
            false,
            wait,
        );
        match (outcome, &*state) {
            (Some(outcome), _) => Ok(outcome),
            (None, SessionTransactionState::Finished) => Err(StorageError::Backend(
                "the transaction is already finished".to_owned(),
            )),
            (None, _) => Ok(LockKeysOutcome::Locked {
                for_update_ts: 0,
                newly_locked: Vec::new(),
            }),
        }
    }

    /// [`Self::lock_keys`], asking TiKV to answer each newly locked key's row
    /// WITH the lock and serving later reads of those keys from the answers —
    /// Go's point-write fold (`InitReturnValues` /
    /// `TxnCtx.SetPessimisticLockCache`, `pkg/executor/point_get.go:612-624`).
    pub fn lock_keys_with_values(
        &self,
        keys: Vec<Vec<u8>>,
        return_values: bool,
        wait: LockWaitTime,
    ) -> Result<LockKeysOutcome, StorageError> {
        self.lock_keys_with_assertions(keys, TableInfoCache::default(), return_values, wait)
    }

    /// Acquires statement locks with the lazy INSERT assertions selected by
    /// Go's `getPessimisticLazyCheckMode`.
    pub fn lock_keys_with_assertions(
        &self,
        keys: Vec<Vec<u8>>,
        duplicate_hints: TableInfoCache,
        return_values: bool,
        wait: LockWaitTime,
    ) -> Result<LockKeysOutcome, StorageError> {
        self.lock_keys_in_mode(keys, duplicate_hints, return_values, false, wait)
    }

    /// Go `tryLockKeys(e, keys, shared=true)`: shared pessimistic locks.
    pub fn lock_keys_in_share_mode(
        &self,
        keys: Vec<Vec<u8>>,
        wait: LockWaitTime,
    ) -> Result<LockKeysOutcome, StorageError> {
        self.lock_keys_in_mode(keys, TableInfoCache::default(), false, true, wait)
    }

    fn lock_keys_in_mode(
        &self,
        keys: Vec<Vec<u8>>,
        duplicate_hints: TableInfoCache,
        return_values: bool,
        in_share_mode: bool,
        wait: LockWaitTime,
    ) -> Result<LockKeysOutcome, StorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let outcome = lock_pessimistic(
            &mut state,
            self.fair_locking.load(std::sync::atomic::Ordering::Acquire),
            self.timeout,
            &keys,
            &duplicate_hints,
            return_values,
            false,
            in_share_mode,
            wait,
        );
        match (outcome, &*state) {
            (Some(outcome), _) => Ok(outcome),
            (None, SessionTransactionState::Finished) => Err(StorageError::Backend(
                "the transaction is already finished".to_owned(),
            )),
            (None, _) => {
                let error = LockKeysOutcome::TransactionError(LockSqlError::from(
                    tidb_terror::MysqlError::unknown(
                        "a pessimistic lock requires a pessimistic transaction",
                    ),
                ));
                let _ = finish_session_transaction(&mut state);
                Ok(error)
            }
        }
    }

    /// Completes the client's fair-locking scope. Ordinary locks remain owned
    /// by the transaction when a statement fails, as Go's StmtRollback does.
    pub fn finish_statement(&self, successful: bool) -> Result<(), StorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let SessionTransactionState::Pessimistic {
            transaction,
            lock_values,
            ..
        } = &mut *state
        {
            transaction
                .finish_statement(successful)
                .map_err(|e| StorageError::Backend(e.to_string()))?;
            if successful {
                lock_values.previous.append(&mut lock_values.current);
            } else {
                lock_values.current.clear();
            }
        }
        Ok(())
    }

    /// The one timestamp every statement of this transaction reads at.
    #[must_use]
    pub const fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// A read handle onto this transaction, for one statement to bind.
    ///
    /// Dropping it ends the statement, not the transaction: that is the
    /// re-entry the shape exists for.
    pub fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        self.snapshot_for(false)
    }

    /// [`Self::snapshot`] told whether the statement it serves takes LOCKS --
    /// Go's `e.lock`, which is what admits the pessimistic lock cache
    /// (`pkg/executor/point_get.go:677`).
    pub fn snapshot_for(&self, locking: bool) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        Ok(Box::new(self.session_snapshot(None, locking, false)))
    }

    /// One pessimistic statement's handle whose for-update timestamp is
    /// resolved lazily, Go's statement timestamp future: the first read or
    /// lock fetches a fresh one (`GetStmtForUpdateTS`) and reads there,
    /// unless the plan advised keeping the latest one
    /// ([`ClusterSnapshot::advise_keep_for_update_ts`], Go
    /// `AdviseOptimizeWithPlan`).
    pub fn deferred_statement_snapshot(
        &self,
        locking: bool,
    ) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        if !self.pessimistic {
            return Err(StorageError::Backend(
                "only a pessimistic transaction advances its locking snapshot".to_owned(),
            ));
        }
        Ok(Box::new(self.session_snapshot(None, locking, true)))
    }

    fn session_snapshot(
        &self,
        read_ts: Option<u64>,
        locking: bool,
        advance_on_first_read: bool,
    ) -> SessionSnapshot<S> {
        SessionSnapshot {
            state: Arc::clone(&self.state),
            cancellation: UnaryCancellation::new(),
            start_ts: self.start_ts,
            timeout: self.timeout,
            read_ts,
            deferred_read_ts: std::sync::atomic::AtomicU64::new(0),
            advance_on_first_read: std::sync::atomic::AtomicBool::new(advance_on_first_read),
            settings: Default::default(),
            locking: std::sync::atomic::AtomicBool::new(locking),
            fair_locking: Arc::clone(&self.fair_locking),
            statement_lock_failure: Arc::clone(&self.statement_lock_failure),
            bound_buffer: Arc::clone(&self.bound_buffer),
        }
    }

    /// Takes the outcome of a lock this transaction's statement took during
    /// execution and the statement failed on (see [`StatementLockFailure`]).
    pub fn take_statement_lock_failure(&self) -> Option<StatementLockFailure> {
        self.statement_lock_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// A read handle whose reads happen at `read_ts` instead of `start_ts`:
    /// the retried pessimistic statement's view (Go rebuilds the retried
    /// executor reading at `forUpdateTS`).
    ///
    /// Refused for an optimistic transaction: only the pessimistic statement
    /// retry may read past `start_ts`, and an optimistic caller reaching here
    /// would silently break snapshot isolation with mixed-timestamp reads.
    pub fn snapshot_at(&self, read_ts: u64) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        self.snapshot_at_for(read_ts, false)
    }

    /// [`Self::snapshot_at`] told whether the statement takes locks.
    pub fn snapshot_at_for(
        &self,
        read_ts: u64,
        locking: bool,
    ) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        if !self.pessimistic {
            return Err(StorageError::Backend(
                "only a pessimistic transaction reads at a statement timestamp".to_owned(),
            ));
        }
        Ok(Box::new(self.session_snapshot(
            Some(read_ts),
            locking,
            false,
        )))
    }

    /// Publishes every staged write of the transaction at its own `start_ts`.
    ///
    /// An empty buffer publishes nothing and takes no commit timestamp, as
    /// Go's `COMMIT` of a transaction that wrote nothing does.
    ///
    /// # Errors
    ///
    /// Returns the client-visible error of any 2PC that did not commit -- the
    /// 9007 of a lost race above all. The value is Go `CommitTS()`, 0 when
    /// nothing was written.
    pub fn commit(self, buffer: &MutationBuffer) -> Result<u64, LockSqlError> {
        // The bound native transaction already owns the staged entries.
        // Commit consumes them directly without a second SQL mutation vector.
        self.commit_with(buffer, Vec::new())
    }

    /// Binds the session's schema lease checker to this transaction's commit
    /// (Go `txn.SetOption(kv.SchemaChecker, domain.NewSchemaChecker(...))`,
    /// `base.go:606-615`). The physical tables the checker is asked about are
    /// taken from the mutations at commit time.
    pub fn set_schema_lease_checker(&mut self, checker: Arc<dyn SchemaLeaseChecker>) {
        self.schema_lease_checker = Some(checker);
    }

    /// Go `SetOptionsBeforeCommit`'s `kv.CommitTSUpperBoundCheck`.
    pub fn set_commit_ts_upper_bound_check(
        &mut self,
        check: crate::session_commit_protocol::CommitTsUpperBoundCheck,
    ) {
        self.commit_ts_upper_bound_check = Some(check);
    }

    /// Publishes the staged writes together with `extra`, as one transaction at
    /// this transaction's own `start_ts`.
    ///
    /// The two sets are one commit because they are one change: an index
    /// change's meta keys say the index exists and its data keys are what it
    /// contains, and a reader that saw the first without the second would get
    /// the wrong rows with no error. Ordering between the sets is not the
    /// caller's business: the native client derives the complete mutation set
    /// from its MemDB before prewrite.
    ///
    /// # Errors
    ///
    /// Returns the client-visible error of any 2PC that did not commit.
    pub fn commit_with(
        self,
        buffer: &MutationBuffer,
        extra: Vec<BufferMutation>,
    ) -> Result<u64, LockSqlError> {
        // Go commits the same MemDB used by SQL. Transfer an unbound buffer
        // intact, including tombstone flags and assertions; an empty SQL handle
        // attaches to existing native lock metadata without replacing it.
        self.bind_mutation_buffer(buffer);
        // Go invalidates LazyTxn on every commit exit, including read-only
        // transactions and failures. Consume the owner before detaching its
        // SQL handle so no later statement can use a finished transaction.
        let result = self.commit_bound_buffer(buffer, extra);
        buffer.reset();
        result
    }

    fn commit_bound_buffer(
        self,
        buffer: &MutationBuffer,
        extra: Vec<BufferMutation>,
    ) -> Result<u64, LockSqlError> {
        let staged_keys = buffer.staged_keys();
        let schema_lease = schema_lease_for_keys(
            self.schema_lease_checker.clone(),
            staged_keys
                .iter()
                .map(Key::as_bytes)
                .chain(extra.iter().map(BufferMutation::key)),
        );
        if buffer.is_empty() && extra.is_empty() {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            finish_session_transaction(&mut state).map_err(storage_sql_error)?;
            return Ok(0);
        }
        let mutations = extra;
        let state = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::replace(&mut *state, SessionTransactionState::Finished)
        };
        let call = transaction_end_call();
        let receipt = match state {
            SessionTransactionState::Optimistic(mut transaction) => {
                if let Some(lease) = schema_lease {
                    transaction.set_schema_lease(lease);
                }
                if let Some(check) = self.commit_ts_upper_bound_check.clone() {
                    transaction.set_commit_ts_upper_bound_check(check);
                }
                transaction.set_idx_name_cache(buffer.table_info_cache());
                transaction.commit(mutations, &call)
            }
            SessionTransactionState::Pessimistic {
                mut transaction, ..
            } => {
                if let Some(lease) = schema_lease {
                    transaction.set_schema_lease(lease);
                }
                if let Some(check) = self.commit_ts_upper_bound_check.clone() {
                    transaction.set_commit_ts_upper_bound_check(check);
                }
                transaction.set_idx_name_cache(buffer.table_info_cache());
                transaction.commit(mutations, &call)
            }
            SessionTransactionState::Finished => {
                return Err(engine_sql_error(
                    "the transaction is already finished".to_owned(),
                ));
            }
        }
        .map_err(|error| commit_sql_error(error.as_ref()))?;
        Ok(receipt.commit_ts)
    }

    /// Ends the transaction without publishing anything.
    ///
    /// # Errors
    ///
    /// Returns the failure of ending the transaction's own read side.
    pub fn rollback(self) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        finish_session_transaction(&mut state).map_err(|error| error.to_string())
    }
}

/// Executes and commits one restricted SQL statement inside the ordinary
/// pessimistic transaction path.
///
/// The statement is rebuilt after Go-equivalent pessimistic lock conflicts at
/// the advanced `for_update_ts`; its transaction `start_ts` remains stable and
/// is supplied separately for version columns. Callers with multiple Go SQL
/// statements must call [`lock_pessimistic_statement`] once per statement and
/// commit their combined mutations only after every statement succeeds.
pub fn commit_pessimistic_statement<S: StoreClient, T>(
    opener: &RealOptimisticTransactionOpener<S>,
    timeout: Duration,
    build: impl FnMut(Box<dyn ClusterSnapshot>, u64) -> Result<(T, Vec<BufferMutation>), String>,
) -> Result<T, PessimisticStatementTransactionError> {
    let transaction = SessionTransaction::begin_pessimistic(
        Arc::new(opener.clone()),
        timeout,
        opener.commit_protocol(),
    )
    .map_err(|error| PessimisticStatementTransactionError::Build(error.to_string()))?;
    let staged = MutationBuffer::new();
    let value = lock_pessimistic_statement(&transaction, &staged, build)?;
    transaction
        .commit(&staged)
        .map_err(PessimisticStatementTransactionError::Transaction)?;
    Ok(value)
}

struct MutationOverlaySnapshot {
    snapshot: Box<dyn ClusterSnapshot>,
    staged: MutationBuffer,
}

/// Gives one later statement in a transaction read-your-own-writes over the
/// mutations staged by earlier statements.
pub fn overlay_staged_mutations(
    snapshot: Box<dyn ClusterSnapshot>,
    staged: &MutationBuffer,
) -> Box<dyn ClusterSnapshot> {
    Box::new(MutationOverlaySnapshot::new(snapshot, staged.clone()))
}

impl MutationOverlaySnapshot {
    fn new(snapshot: Box<dyn ClusterSnapshot>, staged: MutationBuffer) -> Self {
        Self { snapshot, staged }
    }
}

impl fmt::Debug for MutationOverlaySnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MutationOverlaySnapshot")
            .field("start_ts", &self.snapshot.start_ts())
            .finish()
    }
}

impl ClusterSnapshot for MutationOverlaySnapshot {
    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        self.snapshot.set_snapshot_read_options(options);
    }

    fn advise_keep_for_update_ts(&self, check_ts: bool) {
        self.snapshot.advise_keep_for_update_ts(check_ts);
    }

    fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
        self.snapshot.stmt_for_update_ts()
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        self.snapshot.set_statement_kv_context(context);
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        self.snapshot.point_rpc_counts()
    }

    fn prepare(&self) -> Result<(), StorageError> {
        self.snapshot.prepare()
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        match self.staged.get(key) {
            Some(value) => Ok(value),
            None => self.snapshot.get(key),
        }
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        let mut rows = self
            .snapshot
            .scan(start, end, None)?
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        for (key, value) in self.staged.range(start, end) {
            match value {
                Some(value) => {
                    rows.insert(key.as_bytes().to_vec(), value);
                }
                None => {
                    rows.remove(key.as_bytes());
                }
            }
        }
        Ok(rows.into_iter().take(limit.unwrap_or(usize::MAX)).collect())
    }

    fn scan_committed(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.snapshot.scan_committed(start, end, limit)
    }

    fn start_ts(&self) -> u64 {
        self.snapshot.start_ts()
    }
}

/// Locks one Go SQL statement and returns its mutations for the enclosing
/// transaction's eventual commit.
pub fn lock_pessimistic_statement<S: StoreClient, T>(
    transaction: &SessionTransaction<S>,
    staged: &MutationBuffer,
    build: impl FnMut(Box<dyn ClusterSnapshot>, u64) -> Result<(T, Vec<BufferMutation>), String>,
) -> Result<T, PessimisticStatementTransactionError> {
    transaction.bind_mutation_buffer(staged);
    let result = lock_pessimistic_statement_with(
        transaction.start_ts(),
        staged,
        |read_ts| {
            match read_ts {
                Some(for_update_ts) => transaction.snapshot_at_for(for_update_ts, true),
                None => transaction.snapshot_for(true),
            }
            .map(|snapshot| overlay_staged_mutations(snapshot, staged))
            .map_err(|error| error.to_string())
        },
        |keys, duplicate_hints| {
            transaction
                .lock_keys_with_assertions(
                    keys,
                    duplicate_hints,
                    false,
                    LockWaitTime::default(),
                )
                .map_err(|error| error.to_string())
        },
        || {
            transaction
                .advance_for_update_ts()
                .map_err(|error| error.to_string())
        },
        build,
    );
    transaction
        .finish_statement(result.is_ok())
        .map_err(|e| PessimisticStatementTransactionError::Build(e.to_string()))?;
    result
}

/// Shared Go pessimistic statement rebuild loop used by both the concrete
/// TiKV transaction and the server's testable transaction authority.
/// One pessimistic statement's lock observation, Go `LockKeysDetail`'s
/// dashboard counterpart: how many keys the statement locked, how many
/// pessimistic-statement retries it spent, and how long the lock acquisition
/// waited. Go charges these to `StatementLockKeysCount`,
/// `StatementPessimisticRetryCount`, and the client-go
/// `pessimistic_lock_keys_duration` histogram (`adapter.go:580-588`).
#[derive(Clone, Copy, Debug, Default)]
pub struct PessimisticLockObservation {
    /// Go `LockKeysDetail.LockKeys`.
    pub lock_keys: u64,
    /// Go `a.retryCount`.
    pub retries: usize,
    /// Go `LockKeysDetail.TotalTime`.
    pub lock_elapsed: std::time::Duration,
    /// Go `LockKeysDetail.AggressiveLockNewCount`.
    pub aggressive_lock_new_count: usize,
    /// Go `LockKeysDetail.AggressiveLockDerivedCount`.
    pub aggressive_lock_derived_count: usize,
    /// Go `LockKeysDetail.LockedWithConflictCount`.
    pub locked_with_conflict_count: usize,
}

thread_local! {
    /// The lock activity of the statement CURRENTLY RUNNING on this worker,
    /// accumulated across every lock RPC the statement makes and drained at
    /// the statement boundary. The generic lock loop knows the numbers; the
    /// dashboard families live one crate up, so the server's statement seam
    /// reads them here.
    static LAST_LOCK_OBSERVATION: std::cell::Cell<PessimisticLockObservation> =
        std::cell::Cell::new(PessimisticLockObservation {
            lock_keys: 0,
            retries: 0,
            lock_elapsed: std::time::Duration::ZERO,
            aggressive_lock_new_count: 0,
            aggressive_lock_derived_count: 0,
            locked_with_conflict_count: 0,
        });
}

/// Reads (and clears) the accumulated lock observation for this worker.
#[must_use]
pub fn take_last_pessimistic_lock_observation() -> Option<PessimisticLockObservation> {
    LAST_LOCK_OBSERVATION.with(|slot| {
        let observation = slot.replace(PessimisticLockObservation::default());
        (observation.lock_keys > 0 || observation.retries > 0).then_some(observation)
    })
}

/// The running statement's accumulated lock observation, left in place.
#[must_use]
pub fn peek_last_pessimistic_lock_observation() -> PessimisticLockObservation {
    LAST_LOCK_OBSERVATION.with(std::cell::Cell::get)
}

/// Go `execDetails.LockKeysDetail.Merge(lockKeysDetail)`: the fair-locking
/// half of one `LockKeys` call's details.
fn accumulate_lock_keys_detail(detail: &tikv_client::util::LockKeysDetails) {
    LAST_LOCK_OBSERVATION.with(|slot| {
        let mut observation = slot.get();
        observation.aggressive_lock_new_count += detail.aggressive_lock_new_count;
        observation.aggressive_lock_derived_count += detail.aggressive_lock_derived_count;
        observation.locked_with_conflict_count += detail.locked_with_conflict_count;
        slot.set(observation);
    });
}

fn accumulate_lock_observation(keys: u64, elapsed: std::time::Duration) {
    LAST_LOCK_OBSERVATION.with(|slot| {
        let mut observation = slot.get();
        observation.lock_keys += keys;
        observation.lock_elapsed += elapsed;
        slot.set(observation);
    });
}

fn record_lock_retries(retries: usize) {
    LAST_LOCK_OBSERVATION.with(|slot| {
        let mut observation = slot.get();
        observation.retries = retries;
        slot.set(observation);
    });
}

/// Go `handlePessimisticDML` for one restricted statement: the statement
/// stages its writes into the transaction's MemDB under a staging handle, the
/// keys its stage needs locked (`LazyTxn.KeysNeedToLock`) and the plan's
/// lock-only keys are locked, and a retry cleans the stage up
/// (`cleanupStmtBuf`) and rebuilds at the advanced `for_update_ts`.
pub fn lock_pessimistic_statement_with<T>(
    start_ts: u64,
    staged: &MutationBuffer,
    mut snapshot: impl FnMut(Option<u64>) -> Result<Box<dyn ClusterSnapshot>, String>,
    mut lock: impl FnMut(Vec<Vec<u8>>, TableInfoCache) -> Result<LockKeysOutcome, String>,
    mut advance_for_update_ts: impl FnMut() -> Result<u64, String>,
    mut build: impl FnMut(Box<dyn ClusterSnapshot>, u64) -> Result<(T, Vec<BufferMutation>), String>,
) -> Result<T, PessimisticStatementTransactionError> {
    let mut retry_read_ts = None;
    let mut retries = PessimisticStatementRetry::default();
    loop {
        let snapshot =
            snapshot(retry_read_ts).map_err(PessimisticStatementTransactionError::Build)?;
        let (value, mutations) =
            build(snapshot, start_ts).map_err(PessimisticStatementTransactionError::Build)?;
        let lock_only = mutations
            .iter()
            .filter(|mutation| mutation.kind() == tidb_kv::transaction::BufferMutationOp::Lock)
            .map(|mutation| mutation.key().to_vec())
            .collect::<Vec<_>>();
        let checkpoint = staged.checkpoint();
        let outcome = stage_mutations(staged, mutations)
            .map_err(|error| PessimisticStatementTransactionError::Build(error.to_string()))
            .and_then(|()| {
                let mut keys = lock_only;
                keys.extend(staged.pessimistic_keys_since(checkpoint));
                keys.sort();
                keys.dedup();
                if keys.is_empty() {
                    return Ok(None);
                }
                lock(keys, TableInfoCache::default())
                    .map(Some)
                    .map_err(PessimisticStatementTransactionError::Build)
            });
        match outcome {
            Ok(None) => {
                staged.release(checkpoint);
                return Ok(value);
            }
            Ok(Some(LockKeysOutcome::Locked { .. })) => {
                staged.release(checkpoint);
                record_lock_retries(retries.count());
                return Ok(value);
            }
            Ok(Some(LockKeysOutcome::RetryStatement { .. })) => {
                staged.restore(checkpoint);
                staged.release(checkpoint);
                retries
                    .retry()
                    .map_err(PessimisticStatementTransactionError::Transaction)?;
                // Go `updateForUpdateTS` before the statement retries.
                retry_read_ts = Some(
                    advance_for_update_ts().map_err(PessimisticStatementTransactionError::Build)?,
                );
            }
            Ok(Some(
                LockKeysOutcome::StatementError(error) | LockKeysOutcome::TransactionError(error),
            )) => {
                staged.restore(checkpoint);
                staged.release(checkpoint);
                return Err(PessimisticStatementTransactionError::Transaction(error));
            }
            Err(error) => {
                staged.restore(checkpoint);
                staged.release(checkpoint);
                return Err(error);
            }
        }
    }
}

fn finish_session_transaction<S: StoreClient>(
    state: &mut SessionTransactionState<S>,
) -> Result<(), StorageError> {
    match std::mem::replace(state, SessionTransactionState::Finished) {
        SessionTransactionState::Optimistic(transaction) => transaction
            .finish_without_writes()
            .map(|_| ())
            .map_err(|error| StorageError::Backend(error.to_string())),
        SessionTransactionState::Pessimistic { transaction, .. } => {
            let call = transaction_end_call();
            transaction
                .rollback(&call)
                .map(|_| ())
                .map_err(|error| StorageError::Backend(error.to_string()))
        }
        SessionTransactionState::Finished => Ok(()),
    }
}

impl<S: StoreClient> Drop for SessionTransaction<S> {
    fn drop(&mut self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = finish_session_transaction(&mut state);
    }
}

/// One statement's view of an open session transaction.
///
/// It carries no ownership of the transaction: dropping it is the end of the
/// statement, and the transaction stays open for the next one.
struct SessionSnapshot<S: StoreClient> {
    state: Arc<Mutex<SessionTransactionState<S>>>,
    /// Reused by all reads in this statement.  The transport does not cancel
    /// this carrier on an ordinary deadline, so sharing it avoids allocating
    /// one watch channel/condvar pair per point Get.
    cancellation: UnaryCancellation,
    /// The timestamp the transaction opened at, which every statement of it
    /// reads at; a remote scan has to name it.
    start_ts: u64,
    timeout: Duration,
    /// `Some` overrides the read timestamp for this statement -- the
    /// pessimistic retry's advanced `for_update_ts`. `None` reads at
    /// `start_ts`.
    read_ts: Option<u64>,
    /// The for-update timestamp a deferred handle advanced to at its first
    /// read; zero until then (see
    /// [`SessionTransaction::deferred_statement_snapshot`]).
    deferred_read_ts: std::sync::atomic::AtomicU64,
    /// Whether the first read still decides the read timestamp.
    advance_on_first_read: std::sync::atomic::AtomicBool,
    /// Whether this statement may use rows returned with pessimistic locks.
    locking: std::sync::atomic::AtomicBool,
    /// The statement's snapshot settings (Go `SetOption` on the snapshot,
    /// under `KVSnapshot.mu`).
    settings: Mutex<StatementReadSettings>,
    /// `@@tidb_pessimistic_txn_fair_locking` as the transaction captured it.
    fair_locking: Arc<std::sync::atomic::AtomicBool>,
    /// See [`SessionTransaction::take_statement_lock_failure`].
    statement_lock_failure: StatementLockFailureSlot,
    /// See `SessionTransaction::bound_buffer`.
    bound_buffer: Arc<Mutex<Option<MutationBuffer>>>,
}

/// Go `KVTxn.GetSnapshot().Iter` over a committed reader.
fn scan_committed<S: StoreClient>(
    mut committed: tikv_client::transaction::SyncTransaction<S>,
    start: &[u8],
    end: &[u8],
    limit: Option<usize>,
) -> Result<SnapshotPairs, StorageError> {
    use std::ops::Bound::{Excluded, Included, Unbounded};
    let range = (
        Included(start.to_vec()),
        if end.is_empty() { Unbounded } else { Excluded(end.to_vec()) },
    );
    Ok(crate::driver::tikv_transaction::run_kv_txn(&mut committed, |transaction| {
            transaction.scan(range, limit.unwrap_or(u32::MAX as usize).min(u32::MAX as usize) as u32)
        })
        .map_err(|error| classify(TikvTxn::<S>::client_read_error(error)))?
        .map(|pair| (Vec::from(pair.0), pair.1))
        .collect())
}

/// A statement's settings on its transaction's snapshot.
#[derive(Default)]
struct StatementReadSettings {
    read_options: tidb_kv::SnapshotReadOptions,
    /// Go `checkTSInWriteStmt`: the statement keeps the latest timestamp
    /// and reads it under `RCCheckTS` isolation.
    check_ts_in_write_stmt: bool,
}

/// What a statement read finds under the transaction lock: the
/// transaction's reads, and the rows its locks returned (Go's lock cache)
/// when the statement may use them.
struct StatementReader<S: StoreClient> {
    snapshot: crate::transaction::snapshot::TikvSnapshot<S>,
    lock_values: Option<std::collections::HashMap<Vec<u8>, Option<Vec<u8>>>>,
}

impl<S: StoreClient> SessionSnapshot<S> {
    fn settings(&self) -> std::sync::MutexGuard<'_, StatementReadSettings> {
        self.settings.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Installs the statement's options on the transaction's snapshot (Go
    /// `SetOption`) and takes its reads, and the lock cache's rows for
    /// `cached` keys, under the transaction lock; the read itself runs
    /// without it, so the statement's readers read at once.
    fn statement_reader(
        &self,
        cached: &[&[u8]],
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<StatementReader<S>, StorageError> {
        let options = self.settings().read_options.clone();
        let locking = self.locking.load(std::sync::atomic::Ordering::Acquire);
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.set_snapshot_read_options(&options);
        match &mut *state {
            SessionTransactionState::Optimistic(transaction) => Ok(StatementReader {
                snapshot: transaction.snapshot_at(read_ts, call).map_err(classify)?,
                lock_values: None,
            }),
            SessionTransactionState::Pessimistic {
                transaction,
                lock_values,
                ..
            } => Ok(StatementReader {
                snapshot: transaction.snapshot_at(read_ts, call).map_err(classify)?,
                lock_values: locking.then(|| {
                    cached
                        .iter()
                        .filter_map(|key| {
                            lock_values.get(*key).map(|value| (key.to_vec(), value.clone()))
                        })
                        .collect()
                }),
            }),
            SessionTransactionState::Finished => Err(StorageError::Backend(
                "the transaction is already finished".to_owned(),
            )),
        }
    }

    /// Go `KVTxn.GetSnapshot()` at `read_ts` for a committed read, built
    /// under the transaction lock and read without it.
    fn committed_reader(
        &self,
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<tikv_client::transaction::SyncTransaction<S>, StorageError> {
        let options = self.settings().read_options.clone();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.set_snapshot_read_options(&options);
        match &mut *state {
            SessionTransactionState::Optimistic(transaction)
            | SessionTransactionState::Pessimistic { transaction, .. } => {
                transaction.committed_snapshot_driver(read_ts, call).map_err(classify)
            }
            SessionTransactionState::Finished => Err(StorageError::Backend(
                "the transaction is already finished".to_owned(),
            )),
        }
    }

    /// The timestamp this statement reads at. A deferred handle's first read
    /// advances the for-update timestamp (Go `GetStmtForUpdateTS`) unless a
    /// locking point read came first.
    fn statement_read_ts(&self) -> Result<u64, StorageError> {
        use std::sync::atomic::Ordering;
        if let Some(read_ts) = self.read_ts {
            return Ok(read_ts);
        }
        if self.advance_on_first_read.swap(false, Ordering::AcqRel) {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            arm_fair_locking(&mut state, self.fair_locking.load(std::sync::atomic::Ordering::Acquire));
            let advanced = match &mut *state {
                SessionTransactionState::Pessimistic { transaction, .. } => transaction
                    .advance_for_update_ts()
                    .map_err(|error| StorageError::Backend(error.to_string()))?,
                _ => {
                    return Err(StorageError::Backend(
                        "only a pessimistic transaction advances its locking snapshot".to_owned(),
                    ))
                }
            };
            self.deferred_read_ts.store(advanced, Ordering::Release);
        }
        match self.deferred_read_ts.load(Ordering::Acquire) {
            0 => Ok(self.start_ts),
            advanced => Ok(advanced),
        }
    }
}

impl<S: StoreClient> fmt::Debug for SessionSnapshot<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionSnapshot")
            .field("start_ts", &self.start_ts)
            .finish()
    }
}

impl<S: StoreClient> ClusterSnapshot for SessionSnapshot<S> {
    fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
        self.statement_read_ts()
    }

    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        let mut settings = self.settings();
        settings.read_options = options;
        settings.read_options.rc_check_ts |= settings.check_ts_in_write_stmt;
    }

    fn advise_keep_for_update_ts(&self, check_ts: bool) {
        use std::sync::atomic::Ordering;
        // Go `getForUpdateTs` under `optimizeForNotFetchingLatestTS`: the
        // statement keeps the transaction's current for-update timestamp
        // (`TxnCtx.GetForUpdateTS`) instead of fetching a fresh one -- which,
        // once an earlier statement advanced it, is not the start timestamp.
        // Only a handle whose timestamp is still unresolved has one to keep.
        if self.deferred_read_ts.load(Ordering::Acquire) == 0
            && self.advance_on_first_read.swap(false, Ordering::AcqRel)
        {
            let kept = match &*self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
            {
                SessionTransactionState::Pessimistic { transaction, .. } => {
                    transaction.for_update_ts()
                }
                _ => 0,
            };
            self.deferred_read_ts.store(kept, Ordering::Release);
        }
        let mut settings = self.settings();
        settings.check_ts_in_write_stmt = check_ts;
        settings.read_options.rc_check_ts |= check_ts;
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *state {
            SessionTransactionState::Optimistic(transaction)
            | SessionTransactionState::Pessimistic { transaction, .. } => {
                transaction.set_statement_kv_context(context.clone());
            }
            SessionTransactionState::Finished => {}
        }
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *state {
            SessionTransactionState::Optimistic(transaction)
            | SessionTransactionState::Pessimistic { transaction, .. } => {
                transaction.snapshot_point_rpc_counts()
            }
            SessionTransactionState::Finished => (0, 0),
        }
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        let bytes = key.as_bytes();
        let read_ts = self.statement_read_ts()?;
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        let reader = self.statement_reader(&[bytes], read_ts, &call)?;
        if let Some(cached) = reader.lock_values.and_then(|mut values| values.remove(bytes)) {
            return Ok(cached);
        }
        reader
            .snapshot
            .get(bytes, &call)
            .map(|result| result.value)
            .map_err(classify)
    }

    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
        let read_ts = self.statement_read_ts()?;
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        let lookups = keys.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let reader = self.statement_reader(&lookups, read_ts, &call)?;
        let Some(lock_values) = reader.lock_values else {
            return reader
                .snapshot
                .batch_get(&keys, &call)
                .map_err(classify);
        };
        let mut answered = Vec::new();
        let mut uncached = Vec::with_capacity(keys.len());
        for key in keys {
            match lock_values.get(&key) {
                Some(Some(value)) => answered.push((key, value.clone())),
                Some(None) => {}
                None => uncached.push(key),
            }
        }
        if uncached.is_empty() {
            return Ok(answered);
        }
        reader
            .snapshot
            .batch_get(&uncached, &call)
            .map(|mut pairs| {
                pairs.extend(answered);
                pairs
            })
            .map_err(classify)
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        let read_ts = self.statement_read_ts()?;
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        self.statement_reader(&[], read_ts, &call)?
            .snapshot
            .scan(start.as_bytes(), end.as_bytes(), limit, &call)
            .map_err(classify)
    }

    fn scan_committed(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        let read_ts = self.statement_read_ts()?;
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        scan_committed(
            self.committed_reader(read_ts, &call)?,
            start.as_bytes(),
            end.as_bytes(),
            limit,
        )
    }

    fn get_committed(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        let read_ts = self.statement_read_ts()?;
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        let mut committed = self.committed_reader(read_ts, &call)?;
        crate::driver::tikv_transaction::run_kv_txn(&mut committed, |transaction| transaction.get(key.as_bytes().to_vec()))
            .map_err(|error| classify(TikvTxn::<S>::client_read_error(error)))
    }

    fn batch_get_committed(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
        let read_ts = self.statement_read_ts()?;
        let call = UnaryCallContext::with_deadline(
            Instant::now() + self.timeout,
            self.cancellation.clone(),
        );
        let mut committed = self.committed_reader(read_ts, &call)?;
        Ok(crate::driver::tikv_transaction::run_kv_txn(&mut committed, |transaction| transaction.batch_get_with_options(keys.iter().cloned(), &[]))
            .map_err(|error| classify(TikvTxn::<S>::client_read_error(error)))?
            .into_iter()
            .map(|(key, entry)| (Vec::from(key), entry.value))
            .collect())
    }

    fn start_ts(&self) -> u64 {
        // The timestamp this snapshot READS at, which is the statement's when
        // it has one. Both callers stamp it into a request that names an MVCC
        // version -- `PushdownScanRequest::snapshot_ts`
        // (`tidb-executor/src/cluster_storage.rs`) -- so answering the
        // transaction's `start_ts` while the statement's point reads use its
        // advanced `for_update_ts` would read one statement at two
        // timestamps. Go re-executes a retried pessimistic statement wholly
        // at `forUpdateTS` (`handlePessimisticDML` -> `UpdateForUpdateTS`),
        // pushdown included. `0` is the trait's "no MVCC timestamp" answer
        // when a deferred advance fails; the read that follows reports it.
        self.statement_read_ts().unwrap_or(0)
    }

    /// Go `PointGetExecutor.lockKeyIfNeeded` / `BatchPointGetExec`'s
    /// `LockKeys` with `InitReturnValues`: lock the record keys at the
    /// transaction's for-update timestamp and cache the rows the locks
    /// return, which this statement's reads of those keys then answer from.
    /// The outcome Go's `handlePessimisticLockError` acts on is kept for the
    /// statement owner (see [`StatementLockFailure`]).
    fn lock_keys_for_read(
        &self,
        keys: &[Key],
        wait: LockWaitTime,
        only_if_exists: bool,
    ) -> Result<(), StorageError> {
        if keys.is_empty() {
            return Ok(());
        }
        // Go `newLockCtx` -> `GetStmtForUpdateTS`: the lock resolves the
        // statement's for-update timestamp as a read does.
        self.statement_read_ts()?;
        self.lock_in_statement(keys, wait, true, only_if_exists)
    }

    /// Go `doLockKeys` from `SelectLockExec.Next`: the keys of the rows the
    /// plan returned lock at the transaction's for-update timestamp, without
    /// returned values. The statement has read already, so its for-update
    /// timestamp stands.
    fn do_lock_keys(&self, keys: &[Key], wait: LockWaitTime) -> Result<(), StorageError> {
        self.statement_read_ts()?;
        self.lock_in_statement(keys, wait, false, false)
    }
}

impl<S: StoreClient> SessionSnapshot<S> {
    /// The lock both of the above take: the outcome Go's
    /// `handlePessimisticLockError` acts on is kept for the statement owner
    /// (see [`StatementLockFailure`]).
    fn lock_in_statement(
        &self,
        keys: &[Key],
        wait: LockWaitTime,
        return_values: bool,
        only_if_exists: bool,
    ) -> Result<(), StorageError> {
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let SessionTransactionState::Optimistic(transaction) = &mut *state {
            // Go `KVTxn.LockKeys` in an optimistic transaction acquires no
            // lock: each key only takes `flagKeyLocked`, so prewrite carries
            // it as an `Op_Lock` mutation and COMMIT conflicts on a row a
            // peer committed after the transaction's start. Nothing returns
            // values, so this statement keeps reading its snapshot.
            let call = UnaryCallContext::with_timeout(self.timeout);
            return transaction
                .acquire_locks(&keys, wait, &call)
                .map(|_| ())
                .map_err(|failure| StorageError::Backend(format!("{failure:?}")));
        }
        if !matches!(&*state, SessionTransactionState::Pessimistic { .. }) {
            return Ok(());
        }
        if return_values {
            // Go `PointGetExecutor.get`: a locking read answers from the lock
            // cache (`e.lock`), whichever statement shape opened this handle.
            self.locking.store(true, std::sync::atomic::Ordering::Release);
        }
        let hints = self
            .bound_buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(MutationBuffer::table_info_cache)
            .unwrap_or_default();
        let outcome = lock_pessimistic(
            &mut state,
            self.fair_locking.load(std::sync::atomic::Ordering::Acquire),
            self.timeout,
            &keys,
            &hints,
            return_values,
            only_if_exists,
            false,
            wait,
        )
        .expect("checked pessimistic above");
        drop(state);
        match StatementLockFailure::from_outcome(outcome) {
            None => Ok(()),
            Some(failure) => Err(failure.record(&self.statement_lock_failure)),
        }
    }
}

/// Maps a coordinator failure onto the seam's error kinds.
///
/// Registered exhausted retry budgets keep their terminal SQL identity. The
/// remaining untyped diagnostics retain the existing statement-retry heuristic;
/// their text must not override a registered storage error.
fn classify(error: OptimisticCoordinatorError) -> StorageError {
    if matches!(
        error,
        OptimisticCoordinatorError::SnapshotBackoff { .. }
            | OptimisticCoordinatorError::Storage(_)
            | OptimisticCoordinatorError::Visibility(_)
    ) {
        let sql = coordinator_sql_error(error);
        return StorageError::Sql(
            tidb_terror::MysqlError::from_parts(sql.code, sql.state, sql.message)
                .with_identity_opt(sql.identity),
        );
    }
    let message = error.to_string();
    let lowered = message.go_to_lower();
    let retryable = [
        "region", "epoch", "lock", "leader", "stale", "budget", "deadline",
    ]
    .iter()
    .any(|cause| lowered.contains(cause));
    if retryable {
        StorageError::Retryable(message)
    } else {
        StorageError::Backend(message)
    }
}

/// Go `SetOptionsBeforeCommit` (`base.go:585-596`): the physical table (or
/// partition) IDs a commit writes, which is what the schema lease check is
/// asked about. Go reads them off `TxnCtx.TableDeltaMap`, filled per DML
/// statement with the physical ID of every table written; here the same
/// set is the table prefix of every mutation key, which is by construction
/// the physical ID. A key outside the table space (`decode_table_id` answers
/// `0`) is not a table and is skipped, as Go's map never held it.
pub fn physical_table_ids(mutations: &[BufferMutation]) -> Vec<i64> {
    let mut ids: Vec<i64> = mutations
        .iter()
        .map(|mutation| tidb_tablecodec::table_key::decode_table_id(mutation.key()))
        .filter(|id| *id > 0)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Builds the same schema-lease table set from a native MemDB without
/// cloning its row/index values.
fn schema_lease_for_keys<'a>(
    checker: Option<Arc<dyn SchemaLeaseChecker>>,
    keys: impl Iterator<Item = &'a [u8]>,
) -> Option<SchemaLease> {
    checker.map(|checker| {
        let mut related_physical_table_ids: Vec<i64> = keys
            .map(tidb_tablecodec::table_key::decode_table_id)
            .filter(|id| *id > 0)
            .collect();
        related_physical_table_ids.sort_unstable();
        related_physical_table_ids.dedup();
        SchemaLease {
            checker,
            related_physical_table_ids,
        }
    })
}

/// Go session's commit error as the SQL error it reports:
/// `handleAssertionFailure`, then `terror.ToSQLError`. A write conflict keeps
/// its retry arguments.
pub fn commit_sql_error(error: &(dyn std::error::Error + 'static)) -> LockSqlError {
    if let Some(crate::txn_error::TransactionError::WriteConflict { conflict, redaction, .. }) =
        error.downcast_ref()
    {
        let args = crate::txn_error::new_write_conflict_args(conflict, *redaction);
        return transaction_cause_to_sql_error(&TransactionCause::WriteConflict {
            detail: args.detail(),
            args: Some(Box::new(args)),
        });
    }
    if let Some(error) = error.downcast_ref::<tidb_terror::TerrorError>() {
        return LockSqlError::from(tidb_terror::MysqlError::from_terror(error));
    }
    if let Some(error) = error.downcast_ref::<OptimisticCoordinatorError>() {
        return coordinator_sql_error(error.clone());
    }
    if let Some(schema) = tikv_client::error::chain(error)
        .find_map(|e| e.downcast_ref::<tidb_kv::transaction::SchemaLeaseError>())
    {
        return LockSqlError::from(tidb_terror::MysqlError::from_terror(&schema.error));
    }
    if let Some(failed) = tikv_client::error::chain(error)
        .find_map(|e| e.downcast_ref::<tikv_client::error::AssertionFailedError>())
    {
        let failed = &failed.assertion_failed;
        return transaction_cause_to_sql_error(&TransactionCause::AssertionFailed {
            key: failed.key.clone(),
            assertion: failed.assertion,
            start_ts: failed.start_ts,
            existing_start_ts: failed.existing_start_ts,
            existing_commit_ts: failed.existing_commit_ts,
            detail: String::new(),
        });
    }
    LockSqlError::from(tidb_terror::MysqlError::unknown(error.to_string()))
}

fn storage_sql_error(error: StorageError) -> LockSqlError {
    match error {
        StorageError::Sql(error) => LockSqlError::from(error),
        other => engine_sql_error(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go `tikvTxn.Commit`'s error (`extractKeyErr`) through the session's
    // `handleAssertionFailure` and `ToSQLError`.
    #[test]
    fn commit_errors_convert_as_go_session() {
        use crate::txn_error::extract_key_err;
        let sql = |error: tikv_client::Error| commit_sql_error(extract_key_err(Box::new(error)).as_ref());

        let retryable = sql(tikv_client::Error::RetryableKey(tikv_client::error::RetryableError {
            message: "txn lock not found".to_owned(),
        }));
        assert_eq!(retryable.code, 8022);
        assert_eq!(retryable.message, "Error: KV error safe to retry txn lock not found  [try again later]");

        let latch = sql(tikv_client::error::WriteConflictInLatchError { start_timestamp: 7 }.into());
        assert_eq!((latch.code, latch.message.as_str()), (8005, "Write conflict, txnStartTS 7 is stale [try again later]"));

        let conflict = sql(tikv_client::error::WriteConflictError {
            conflict: tikv_client::proto::kvrpcpb::WriteConflict { start_ts: 3, conflict_ts: 4, ..Default::default() },
        }
        .into());
        assert_eq!(conflict.code, 9007);
        assert!(conflict.write_conflict.is_some());

        let assertion = sql(tikv_client::error::AssertionFailedError {
            assertion_failed: tikv_client::proto::kvrpcpb::AssertionFailed { start_ts: 5, ..Default::default() },
        }
        .into());
        assert_eq!(assertion.code, 8141);

        // Go `ToTiDBErr`: an exhausted region-miss backoff's sentinel and an
        // undetermined commit keep their TiDB errors.
        let region = sql(tikv_client::Error::Static(tikv_client::error::StaticError::RegionUnavailable));
        assert_eq!(region.message, "Region is unavailable");
        let undetermined = sql(tikv_client::Error::UndeterminedError(Box::new(
            tikv_client::Error::StringError("commit response lost".to_owned()),
        )));
        assert_eq!(undetermined.message, "execution result undetermined");
        assert!(undetermined.is_result_undetermined());

        // Go `ToSQLError` on an error no terror stands for: 1105, its text.
        let plain = sql(tikv_client::Error::StringError("boom".to_owned()));
        assert_eq!((plain.code, plain.message.as_str()), (1105, "boom"));
    }

    #[test]
    fn stats_ndv_batch_reinsert_does_not_lock_a_tombstone_as_absent() {
        use tidb_kv::AssertionOp;
        let staged = MutationBuffer::new();
        stage_mutations(
            &staged,
            vec![BufferMutation::delete_existing(b"deleted".to_vec()).unwrap()],
        )
        .unwrap();
        let mut locked = Vec::new();
        lock_pessimistic_statement_with(
            1,
            &staged,
            |_| Ok(Box::new(MapSnapshot(BTreeMap::new()))),
            |keys, _| {
                // The statement is staged before its keys lock, as Go's
                // `handlePessimisticDML`: the deferred absence check rides
                // in the MemDB's flags, on the fresh key alone.
                for key in [b"deleted".as_slice(), b"fresh".as_slice()] {
                    assert_eq!(
                        staged.get_flags(key).unwrap().has_need_check_exists(),
                        key == b"fresh",
                    );
                }
                locked = keys.clone();
                Ok(LockKeysOutcome::Locked {
                    for_update_ts: 2,
                    newly_locked: keys,
                })
            },
            || Ok(3),
            |_, _| {
                Ok((
                    (),
                    [b"deleted".as_slice(), b"fresh".as_slice()]
                        .into_iter()
                        .map(|key| {
                            BufferMutation::set_with_flags(
                                key.to_vec(),
                                b"new".to_vec(),
                                true,
                                AssertionOp::AssertUnknown,
                            )
                            .unwrap()
                        })
                        .collect(),
                ))
            },
        )
        .unwrap();
        assert_eq!(locked, vec![b"deleted".to_vec(), b"fresh".to_vec()]);
        assert_eq!(
            staged.presume_not_exists_keys(),
            std::collections::BTreeSet::from([b"fresh".to_vec()])
        );
        assert!(staged.get_flags(b"deleted").unwrap().has_assert_exist());
    }

    #[test]
    fn coprocessor_snapshot_timestamp_follows_the_statement_retry() {
        let mut snapshot = SessionSnapshot::<tikv_client::PdRpcClient> {
            state: Arc::new(Mutex::new(SessionTransactionState::Finished)),
            cancellation: UnaryCancellation::new(),
            start_ts: 10,
            timeout: Duration::from_secs(1),
            read_ts: None,
            deferred_read_ts: std::sync::atomic::AtomicU64::new(0),
            advance_on_first_read: std::sync::atomic::AtomicBool::new(false),
            settings: Default::default(),
            locking: std::sync::atomic::AtomicBool::new(false),
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        };
        assert_eq!(ClusterSnapshot::start_ts(&snapshot), 10);
        snapshot.read_ts = Some(20);
        assert_eq!(ClusterSnapshot::start_ts(&snapshot), 20);
        assert_eq!(
            snapshot.start_ts, 10,
            "transaction identity remains unchanged"
        );
    }

    #[derive(Debug)]
    struct MapSnapshot(BTreeMap<Vec<u8>, Vec<u8>>);

    impl ClusterSnapshot for MapSnapshot {
        fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(self.0.get(key.as_bytes()).cloned())
        }

        fn scan(
            &self,
            start: &Key,
            end: &Key,
            limit: Option<usize>,
        ) -> Result<SnapshotPairs, StorageError> {
            Ok(self
                .0
                .range(start.as_bytes().to_vec()..end.as_bytes().to_vec())
                .take(limit.unwrap_or(usize::MAX))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect())
        }
    }

    #[test]
    fn later_restricted_statements_read_the_transactions_staged_writes() {
        let staged = MutationBuffer::new();
        staged
            .set(Key::from_bytes(b"b".to_vec()), b"new".to_vec())
            .unwrap();
        staged.delete(Key::from_bytes(b"c".to_vec())).unwrap();
        let snapshot = MutationOverlaySnapshot::new(
            Box::new(MapSnapshot(BTreeMap::from([
                (b"a".to_vec(), b"one".to_vec()),
                (b"b".to_vec(), b"old".to_vec()),
                (b"c".to_vec(), b"gone".to_vec()),
            ]))),
            staged,
        );

        assert_eq!(
            snapshot
                .get(&Key::from_bytes(b"b".to_vec()))
                .expect("overlay get"),
            Some(b"new".to_vec())
        );
        assert_eq!(
            snapshot
                .scan(
                    &Key::from_bytes(b"a".to_vec()),
                    &Key::from_bytes(b"d".to_vec()),
                    None,
                )
                .expect("overlay scan"),
            vec![
                (b"a".to_vec(), b"one".to_vec()),
                (b"b".to_vec(), b"new".to_vec()),
            ]
        );
    }

    #[test]
    /// A finished statement snapshot refuses further reads, and finishing it
    /// twice is a no-op.
    ///
    /// Owning the transaction inline means the lifecycle is enforced by the
    /// snapshot itself.
    fn a_finished_statement_snapshot_refuses_reads_and_finishes_once() {
        let mut snapshot: StatementSnapshot = StatementSnapshot {
            transaction: std::sync::Mutex::new(None),
            snapshot: None,
            start_ts: 42,
            timeout: Duration::from_secs(1),
            cancellation: UnaryCancellation::new(),
        };
        assert_eq!(snapshot.start_ts(), 42);
        assert!(
            snapshot.finish().is_ok(),
            "finishing an already-finished snapshot is a no-op, not an error"
        );
        let refused = snapshot.get(&Key::from_bytes(b"k".to_vec()));
        assert!(
            matches!(refused, Err(StorageError::Backend(ref message))
                if message.contains("already finished")),
            "a read after finish must be refused: {refused:?}"
        );
    }

    #[test]
    fn snapshot_backoff_errors_keep_their_registered_sql_identity() {
        for (kind, code, message) in [
            (
                tikv_client::retry::BO_TXN_LOCK_FAST,
                9004,
                "Resolve lock timeout",
            ),
            (
                tikv_client::retry::BO_REGION_MISS,
                9005,
                "Region is unavailable",
            ),
        ] {
            let error = OptimisticCoordinatorError::SnapshotBackoff {
                terminal: kind.terminal_error,
                detail: "exhausted".to_owned(),
            };
            let storage = classify(error.clone());
            assert!(
                matches!(&storage, StorageError::Sql(e) if e.code == code),
                "{storage:?}"
            );
            for sql in [coordinator_sql_error(error), storage_sql_error(storage)] {
                assert_eq!(sql.code, code);
                assert_eq!(sql.state, *b"HY000");
                assert_eq!(sql.message, message);
            }
        }
    }

    #[test]
    fn topology_and_lock_causes_are_retryable() {
        assert!(matches!(
            classify(OptimisticCoordinatorError::SnapshotGet(
                "region epoch is stale".to_owned()
            )),
            StorageError::Retryable(_)
        ));
        assert!(matches!(
            classify(OptimisticCoordinatorError::SnapshotGet(
                "snapshot lock retry budget exhausted".to_owned()
            )),
            StorageError::Retryable(_)
        ));
        assert!(matches!(
            classify(OptimisticCoordinatorError::ZeroClusterId),
            StorageError::Backend(_)
        ));
        assert!(matches!(
            classify(OptimisticCoordinatorError::SnapshotGet(
                "encoded key is empty".to_owned()
            )),
            StorageError::Backend(_)
        ));
    }

    /// A snapshot serving a RETRIED pessimistic statement reports the
    /// statement's timestamp, not the transaction's.
    ///
    /// `ClusterSnapshot::start_ts` is stamped into
    /// `PushdownScanRequest::snapshot_ts`, which names the MVCC version the
    /// coprocessor reads. A retried statement's point reads already use the
    /// advanced `for_update_ts` (`SessionTransaction::snapshot_at`), so
    /// answering `start_ts` here would read ONE statement at TWO timestamps
    /// and recompute from the row the statement just lost the lock race on.
    /// Go re-executes the whole retried statement at `forUpdateTS`
    /// (`handlePessimisticDML` -> `UpdateForUpdateTS`).
    #[test]
    fn a_statement_snapshot_reports_the_timestamp_it_reads_at() {
        let state = Arc::new(Mutex::new(
            SessionTransactionState::<tikv_client::PdRpcClient>::Finished,
        ));
        let at_transaction = SessionSnapshot {
            state: Arc::clone(&state),
            cancellation: UnaryCancellation::new(),
            start_ts: 100,
            timeout: Duration::from_secs(1),
            read_ts: None,
            deferred_read_ts: std::sync::atomic::AtomicU64::new(0),
            advance_on_first_read: std::sync::atomic::AtomicBool::new(false),
            settings: Default::default(),
            locking: std::sync::atomic::AtomicBool::new(false),
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        };
        assert_eq!(
            at_transaction.start_ts(),
            100,
            "an ordinary statement reads at the transaction's own timestamp"
        );

        let retried = SessionSnapshot {
            state,
            cancellation: UnaryCancellation::new(),
            start_ts: 100,
            timeout: Duration::from_secs(1),
            read_ts: Some(200),
            deferred_read_ts: std::sync::atomic::AtomicU64::new(0),
            advance_on_first_read: std::sync::atomic::AtomicBool::new(false),
            settings: Default::default(),
            locking: std::sync::atomic::AtomicBool::new(false),
            fair_locking: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            statement_lock_failure: Arc::default(),
            bound_buffer: Arc::default(),
        };
        assert_eq!(
            retried.start_ts(),
            200,
            "a retried statement reads at its advanced for_update_ts, and \
             every read of it must agree -- pushdown included"
        );
    }
}

/// The call for the commit, rollback and cleanup that end a transaction:
/// cancellation only, with no wall-clock deadline, unrelated to any
/// statement's remaining time.
///
/// This is client-go's rule. The 2PC runs on the committing `ctx`, and
/// `twoPhaseCommitter.cleanup` builds its context from the store, not from the
/// `ctx` the failing statement handed it:
///
/// ```text
/// cleanupKeysCtx := context.WithValue(c.store.Ctx(), retry.TxnStartKey, ctx.Value(retry.TxnStartKey))
/// ...
/// err = c.cleanupMutations(retry.NewBackofferWithVars(cleanupKeysCtx, cleanupMaxBackoff, c.txn.vars), c.mutations)
/// ```
///
/// and `doActionOnGroupMutations` takes the same decision for the secondary
/// commits:
///
/// ```text
/// secondaryBo := retry.NewBackofferWithVars(c.store.Ctx(), CommitSecondaryMaxBackoff, c.txn.vars)
/// ```
///
/// Neither context carries a deadline. What bounds them is each backoffer's
/// budget of SLEEP time (`PrewriteMaxBackoff`, `CommitMaxBackoff`,
/// `cleanupMaxBackoff = 20000`, ported in client-rust's 2PC) and each RPC's
/// own timeout -- not the wall-clock time the RPCs take. A 20-second deadline
/// on the whole commit failed a 100,000-row INSERT's prewrite with `context
/// deadline exceeded` whenever the machine was loaded (production replay,
/// `executor/admin`). Ending a transaction is the store's work, not the last
/// statement's, so a transaction a client held open for minutes must still be
/// able to publish or roll back.
///
/// Every path that ends a transaction shares it, including the served
/// cluster-session one in this module.
#[must_use]
pub fn transaction_end_call() -> UnaryCallContext {
    UnaryCallContext::with_optional_deadline(None, UnaryCancellation::new())
}
