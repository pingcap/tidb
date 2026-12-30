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
//! **Explicit `BEGIN` ... `COMMIT`.** The session's `LazyTxn` opens *one*
//! transaction at `BEGIN` and keeps it open. Every statement in between reads
//! through that one transaction at its original `start_ts`, and `COMMIT` prewrites the whole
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

use std::fmt;
use std::sync::Arc;

use tidb_kv::cluster_storage::{ClusterSnapshot, SnapshotPairs};
use crate::cluster_storage::MutationBuffer;
use tidb_kv::storage::StorageError;
use tidb_kv::kv_storage::Transaction;
use tidb_kv::transaction::BufferMutation;
use crate::transaction::snapshot::TikvSnapshot;
use crate::transaction::{TikvStorage, StoreClient};
use tidb_kv::Key;

use tidb_terror::MysqlError;
use tidb_store_driver_error::pessimistic_lock_error::{
    go_error_to_sql_error, lock_error_to_sql_error, write_conflict_sql_error,
};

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
/// Go `tikvSnapshot`'s reads under a context without a deadline.
impl<S: StoreClient> ClusterSnapshot for TikvSnapshot<S> {
    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        Self::set_snapshot_read_options(self, &options);
    }

    fn clear_snapshot_runtime_stats(&self) {
        self.set_snapshot_runtime_stats(None);
    }

    fn set_request_source(&self, source: &tidb_kv::RequestSource) {
        Self::set_request_source(self, source);
    }

    fn set_priority(&self, priority: tidb_kv::Priority) {
        Self::set_priority(self, priority);
    }

    fn set_resource_group_name(&self, name: &str) {
        Self::set_resource_group_name(self, name);
    }

    fn set_resource_group_tagger(&self, tagger: &tidb_kv::StatementResourceGroupTagger) {
        Self::set_resource_group_tagger(self, tagger);
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        self.state().kv_context = Some(context.clone());
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        self.snapshot_point_rpc_counts()
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        Self::get(self, key.as_bytes(), &tidb_gocontext::Context::background())
            .map(|result| result.value)
            .map_err(classify)
    }

    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
        Self::batch_get(self, &keys, &tidb_gocontext::Context::background()).map_err(classify)
    }

    fn scan(&self, start: &Key, end: &Key, limit: Option<usize>) -> Result<SnapshotPairs, StorageError> {
        Self::scan(self, start.as_bytes(), end.as_bytes(), limit, &tidb_gocontext::Context::background())
            .map_err(classify)
    }

    fn start_ts(&self) -> u64 {
        self.read_ts()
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
    opener: Arc<TikvStorage<S>>,
    /// Reused for the one direct read (and retained for the defensive scan
    /// path) so MaxTS does not allocate a cancellation channel per operation.
    cancellation: tidb_gocontext::Context,
    consumed: std::sync::atomic::AtomicBool,
    get_rpc_count: std::sync::atomic::AtomicU64,
    /// The statement's settings and ctx values for the direct read (Go
    /// `SetOption` under `KVSnapshot.mu`).
    settings: tidb_goruntime::sync::Mutex<MaxTsSettings>,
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
    pub fn new(opener: Arc<TikvStorage<S>>) -> Self {
        Self {
            opener,
            cancellation: tidb_gocontext::Context::background(),
            consumed: Default::default(),
            get_rpc_count: Default::default(),
            settings: Default::default(),
        }
    }

    /// The read options of the direct read, with the statement ctx values
    /// bound to this snapshot unless the point reader supplied them. Taken,
    /// not cloned: the snapshot serves one read ([`Self::consume`] refuses a
    /// second), so the options' shared handles move instead of being counted
    /// up and down.
    fn take_read_options(&self) -> tidb_kv::SnapshotReadOptions {
        let mut settings = self.settings();
        let mut options = std::mem::take(&mut settings.read_options);
        if options.kv_context.is_none() {
            options.kv_context = settings.kv_context.take();
        }
        options
    }

    fn settings(&self) -> tidb_goruntime::sync::MutexGuard<'_, MaxTsSettings> {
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

    fn clear_snapshot_runtime_stats(&self) {
        self.settings().read_options.runtime_stats = None;
    }

    fn set_statement_kv_context(&self, context: &tidb_kv::StatementKvContextCell) {
        self.settings().kv_context = Some(context.clone());
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        (self.get_rpc_count.load(std::sync::atomic::Ordering::Acquire), 0)
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.consume()?;
        let call = self.cancellation.clone();
        let (value, rpc_count) = self
            .opener
            .snapshot_get_at_max_ts(key.as_bytes(), &call, &self.take_read_options())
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
        // reading at an ordinary timestamp for each scan.
        let snapshot = self.opener.get_snapshot(u64::MAX);
        snapshot.set_snapshot_read_options(&self.take_read_options());
        snapshot
            .scan(start.as_bytes(), end.as_bytes(), limit, &self.cancellation)
            .map_err(classify)
    }

    fn start_ts(&self) -> u64 {
        u64::MAX
    }
}

/// Go's provider `getForUpdateTs` as a deferred statement snapshot asks it
/// at its first read: `TxnCtx.forUpdateTS`, a fresh one unless the statement
/// keeps the last (`optimizeForNotFetchingLatestTS`); zero for a transaction
/// that has none, which reads at its start timestamp (`GetForUpdateTS`).
pub type ForUpdateTsSource = Arc<dyn Fn() -> Result<u64, String> + Send + Sync>;

/// Gives the statements' `buffer` the transaction's own MemDB (Go
/// `LazyTxn.GetMemBuffer`), and the transaction the tables they cache. A
/// transaction that stages nothing leaves the buffer as it is.
pub fn bind_mutation_buffer(transaction: &mut dyn Transaction, buffer: &MutationBuffer) {
    let Some(native) = transaction.get_mem_buffer() else {
        return;
    };
    transaction.set_table_info_cache(buffer.table_info_cache());
    buffer.bind_native(transaction.start_ts(), |stages| {
        crate::cluster_storage::init_stmt_buf(&*native.upgrade()?, stages);
        Some(native)
    });
}

/// Go `doCommit`: publishes what `buffer` staged, and `extra`, at the
/// transaction's own start timestamp, and empties the buffer. The answer is
/// Go `CommitTS()`; a transaction that wrote nothing takes no commit
/// timestamp, and answers 0.
///
/// `extra` is one commit with the buffer because the two are one change: an
/// index change's meta keys say the index exists and its data keys are what
/// it contains.
///
/// # Errors
///
/// The client-visible error of a commit that failed, the 9007 of a lost race
/// above all.
pub fn commit_mem_buffer(
    mut transaction: Box<dyn Transaction + '_>,
    buffer: &MutationBuffer,
    extra: Vec<BufferMutation>,
) -> Result<u64, MysqlError> {
    bind_mutation_buffer(&mut *transaction, buffer);
    let result = if buffer.is_empty() && extra.is_empty() {
        // Go `doCommit` drops a transaction that only read.
        drop(transaction);
        Ok(0)
    } else {
        extra
            .into_iter()
            .try_for_each(|mutation| transaction.stage(mutation))
            .and_then(|()| transaction.commit(&transaction_end_call()))
            .map_err(|error| commit_sql_error(error.as_ref()))
    };
    buffer.reset();
    result
}

/// Ends a transaction without publishing anything.
///
/// # Errors
///
/// The transaction's locks could not be released.
pub fn rollback_transaction(mut transaction: Box<dyn Transaction + '_>) -> Result<(), StorageError> {
    // Go's statement always reaches `OnPessimisticStmtEnd`; one that was
    // dropped on its way leaves its fair locks to this.
    if transaction.is_in_fair_locking_mode() {
        transaction.cancel_fair_locking().map_err(classify)?;
    }
    transaction.rollback().map_err(classify)
}

/// Go's storage error at the seam: a TiDB error (its cause, as
/// `errors.Cause`) keeps its SQL identity; any other is its text.
pub fn classify(error: tidb_kv::Error) -> StorageError {
    if let Some(crate::txn_error::TransactionError::WriteConflict { conflict, redaction, .. }) = error.downcast_ref() {
        let conflict = write_conflict_sql_error(crate::txn_error::new_write_conflict_args(conflict, *redaction));
        return StorageError::Sql(tidb_terror::MysqlError::from_terror(
            &tidb_kv::kv_errors::ERR_WRITE_CONFLICT.gen_with_stack(conflict.message),
        ));
    }
    StorageError::from_kv_error(error)
}

/// Go session's commit error as the SQL error it reports:
/// `handleAssertionFailure`, then `terror.ToSQLError`. A write conflict keeps
/// its retry arguments.
pub fn commit_sql_error(error: &(dyn std::error::Error + 'static)) -> MysqlError {
    if let Some(crate::txn_error::TransactionError::WriteConflict { conflict, redaction, .. }) = error.downcast_ref() {
        return write_conflict_sql_error(crate::txn_error::new_write_conflict_args(conflict, *redaction));
    }
    go_error_to_sql_error(error)
}

/// The error of a transaction call as the statement reports it, for
/// `handlePessimisticLockError` to act on.
#[must_use]
pub fn lock_error(error: tidb_kv::Error) -> StorageError {
    StorageError::Sql(lock_error_to_sql_error(error.as_ref()))
}

/// client-go's `ErrInvalidTxn` for a transaction that already committed or
/// rolled back, as `ToTiDBErr` maps it (`kv.ErrInvalidTxn`).
#[must_use]
pub fn invalid_txn() -> StorageError {
    StorageError::Sql(tidb_terror::MysqlError::from_terror(&tidb_kv::ERR_INVALID_TXN))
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
        assert!(conflict.cause_of::<tidb_kv::driver::transaction_error::WriteConflictArgs>().is_some());

        let assertion = sql(tikv_client::error::AssertionFailedError {
            assertion_failed: tikv_client::proto::kvrpcpb::AssertionFailed { start_ts: 5, ..Default::default() },
        }
        .into());
        assert_eq!(assertion.code, 8141);

        // Go `ToTiDBErr`: an exhausted region-miss backoff's sentinel and an
        // undetermined commit keep their TiDB errors.
        let region = sql(tikv_client::Error::Static(tikv_client::error::StaticError::RegionUnavailable));
        assert_eq!(region.message, "Region is unavailable");
        // client-go's `ErrResultUndetermined` replaces the failure behind it.
        let retried = sql(tikv_client::Error::UndeterminedError(Box::new(tikv_client::Error::RetryableKey(
            tikv_client::error::RetryableError { message: "txn lock not found".to_owned() },
        ))));
        assert_eq!(retried.message, "execution result undetermined");
        let duplicate = || {
            tikv_client::Error::KeyExists(tikv_client::error::KeyExistsError {
                already_exist: tikv_client::proto::kvrpcpb::AlreadyExist { key: b"k".to_vec() },
                value: Vec::new(),
            })
        };
        assert!(crate::txn_error::key_exists_error(&duplicate()).is_some());
        let unknown = tikv_client::Error::UndeterminedError(Box::new(duplicate()));
        assert!(crate::txn_error::key_exists_error(&unknown).is_none());
        assert_eq!(sql(unknown).message, "execution result undetermined");
        let undetermined = sql(tikv_client::Error::UndeterminedError(Box::new(
            tikv_client::Error::StringError("commit response lost".to_owned()),
        )));
        assert_eq!(undetermined.message, "execution result undetermined");
        assert!(undetermined.is_result_undetermined());

        // Go `ToSQLError` on an error no terror stands for: 1105, its text.
        let plain = sql(tikv_client::Error::StringError("boom".to_owned()));
        assert_eq!((plain.code, plain.message.as_str()), (1105, "boom"));
    }

    /// Go `handlePessimisticDML` stages a statement before locking its keys:
    /// the deferred absence check rides in the MemDB's flags on the fresh key
    /// alone; a reinsert over this transaction's tombstone asserts existence.
    #[test]
    fn stats_ndv_batch_reinsert_does_not_lock_a_tombstone_as_absent() {
        use tidb_kv::AssertionOp;
        let staged = MutationBuffer::new();
        stage_mutations(
            &staged,
            vec![BufferMutation::delete_existing(b"deleted".to_vec()).unwrap()],
        )
        .unwrap();
        stage_mutations(
            &staged,
            [b"deleted".as_slice(), b"fresh".as_slice()]
                .into_iter()
                .map(|key| {
                    BufferMutation::set_with_flags(key.to_vec(), b"new".to_vec(), true, AssertionOp::AssertUnknown)
                        .unwrap()
                })
                .collect(),
        )
        .unwrap();
        for key in [b"deleted".as_slice(), b"fresh".as_slice()] {
            assert_eq!(staged.get_flags(key).unwrap().has_need_check_exists(), key == b"fresh");
        }
        assert_eq!(
            staged.presume_not_exists_keys(),
            std::collections::BTreeSet::from([b"fresh".to_vec()])
        );
        assert!(staged.get_flags(b"deleted").unwrap().has_assert_exist());
    }

    #[test]
    fn snapshot_backoff_errors_keep_their_registered_sql_identity() {
        // client-go's `BoTxnLockFast` / `BoRegionMiss` sentinels, through
        // `tikvSnapshot`'s `ToTiDBErr`.
        for (sentinel, code, message) in [
            (tikv_client::error::StaticError::ResolveLockTimeout, 9004, "Resolve lock timeout"),
            (tikv_client::error::StaticError::RegionUnavailable, 9005, "Region is unavailable"),
        ] {
            let error = || {
                tidb_store_driver_error::driver_error::into_tidb_err(Box::new(tikv_client::Error::Static(sentinel)))
            };
            let storage = classify(error());
            assert!(
                matches!(&storage, StorageError::Sql(e) if e.code == code),
                "{storage:?}"
            );
            for sql in [go_error_to_sql_error(&*error()), MysqlError::from(storage)] {
                assert_eq!(sql.code, code);
                assert_eq!(sql.state, *b"HY000");
                assert_eq!(sql.message, message);
            }
        }
    }

    /// Go has no text-classified storage error: a failure without a TiDB
    /// identity is its text, whatever it names.
    #[test]
    fn untyped_failures_keep_their_text() {
        assert_eq!(
            classify("region epoch is stale".into()),
            StorageError::Backend("region epoch is stale".to_owned())
        );
        assert!(matches!(
            classify("real optimistic 2PC requires a nonzero cluster ID".into()),
            StorageError::Backend(_)
        ));
        assert!(matches!(
            classify("encoded key is empty".into()),
            StorageError::Backend(_)
        ));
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
pub fn transaction_end_call() -> tidb_gocontext::Context {
    // client-go `c.store.Ctx()`: the store's context, no deadline.
    tidb_gocontext::Context::background()
}
