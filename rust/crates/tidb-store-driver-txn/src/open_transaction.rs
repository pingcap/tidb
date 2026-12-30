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

//! The session's transaction as its statements use it, open or pending: what
//! Go's `LazyTxn` answers and its provider prepares.

use std::sync::Arc;

use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_kv::storage::StorageError;
use tidb_kv::kv_storage::Transaction;
use tidb_terror::MysqlError;

use crate::cluster_storage::MutationBuffer;
use crate::cluster_table_storage::ForUpdateTsSource;
use crate::session_commit_protocol::SessionTransactionOptions;

/// The transaction an explicit `BEGIN` holds open across its statements.
///
/// Every statement of the transaction reads through [`Self::snapshot`], so they
/// all share the timestamp `BEGIN` took, and [`Self::commit`] prewrites at that
/// same timestamp -- which is what makes a racing writer a write conflict
/// instead of a silent overwrite.
pub trait OpenClusterTransaction: Send {
    /// The transaction timestamp shared by every statement until it ends.
    fn start_ts(&self) -> u64;

    /// Go `baseTxnContextProvider.ActivateTxn`: waits the transaction's
    /// timestamp and makes it valid. An eagerly opened transaction is
    /// active already; a pending one (`lazy_transaction`) opens here.
    fn activate(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Go `TxnCtx.StartTS` as `setLastTxnInfoBeforeTxnEnd` reads it: the
    /// start timestamp, or `None` for a pending transaction that no
    /// statement activated. Asking never activates.
    fn start_ts_if_active(&self) -> Option<u64> {
        Some(self.start_ts())
    }

    /// Go `KVTxn.IsReadOnly`: the transaction wrote and locked nothing, so
    /// its commit does nothing (Go `doCommit` returns before committing).
    fn is_read_only(&self) -> bool {
        false
    }

    /// Go `SetOptionsOnTxnActive`: the session values a pending transaction
    /// opens with are the ones in force when it activates, so the session
    /// refreshes them at every statement until then.
    fn set_activation_options(&self, _options: &mut dyn FnMut() -> SessionTransactionOptions) {}

    /// Rebinds all subsequent requests to the statement's resolved resource
    /// group while retaining the transaction and its timestamp.
    fn set_resource_group_name(&self, name: &str) -> Result<(), StorageError>;

    /// Go `kv.SetTxnResourceGroup(txn, StmtCtx.ResourceGroupName)` at
    /// activation (`session/txn.go`): the group a transaction not yet
    /// activated starts with. An active transaction keeps its own.
    fn set_activation_resource_group(&self, name: &str) -> Result<(), StorageError> {
        let _ = name;
        Ok(())
    }

    /// Refreshes the current statement's pessimistic existence-check setting.
    fn set_statement_assertion_level(
        &self,
        level: tidb_proto::KvrpcAssertionLevel,
    ) -> Result<(), StorageError>;

    /// Go `txn.SetOption(...)`: `set` runs over the valid transaction. One no
    /// statement activated has nothing to commit, and takes no option.
    fn set_options(&mut self, _set: &mut dyn FnMut(&mut dyn Transaction)) {}

    /// One statement's read handle. Dropping it ends the statement, never the
    /// transaction.
    fn snapshot(&self) -> Result<Arc<dyn ClusterSnapshot>, StorageError>;

    /// Publishes the staged writes at the transaction's own start timestamp and
    /// empties the buffer.
    ///
    /// The error is the client-visible one: a transaction whose prewrite lost
    /// the race against a newer commit reports 9007, as Go's does. The value
    /// is Go `CommitTS()`: 0 when the commit wrote nothing.
    fn commit(self: Box<Self>, buffer: &MutationBuffer) -> Result<u64, MysqlError>;

    /// Ends the transaction without publishing anything.
    fn rollback(self: Box<Self>) -> Result<(), StorageError>;

    /// Whether this transaction locks per statement (Go's pessimistic mode).
    /// The default is the optimistic answer, which every mock and the
    /// optimistic transaction share.
    fn is_pessimistic(&self) -> bool {
        false
    }

    /// Go `txn.SetOption(kv.SnapshotTS, ts)` of a READ COMMITTED statement:
    /// its reads ask the store again, at whatever timestamp.
    fn reset_statement_reads(&self) {}

    /// Go `kv.FairLockingController.StartFairLocking`: the locks of the
    /// statement that starts are taken fairly.
    fn start_fair_locking(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Go `kv.FairLockingController.RetryFairLocking`.
    fn retry_fair_locking(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Go `kv.FairLockingController.CancelFairLocking`: the locks the
    /// statement took fairly go.
    fn cancel_fair_locking(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Go `kv.FairLockingController.DoneFairLocking`: the locks the statement
    /// took fairly are the transaction's.
    fn done_fair_locking(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Go `kv.FairLockingController.IsInFairLockingMode`.
    fn is_in_fair_locking_mode(&self) -> bool {
        false
    }

    /// A pessimistic statement handle whose for-update timestamp its first
    /// read or lock asks `source` for (the provider's `getForUpdateTs`).
    fn deferred_statement_snapshot(
        &self,
        _source: ForUpdateTsSource,
    ) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        Err(reads_at_start_ts())
    }

    /// A read handle at an explicit statement timestamp -- the pessimistic
    /// retry's advanced `for_update_ts`. Only a pessimistic transaction can
    /// serve one.
    fn snapshot_at(&self, _read_ts: u64) -> Result<Arc<dyn ClusterSnapshot>, StorageError> {
        Err(reads_at_start_ts())
    }

    /// Go `txn.LockKeys(ctx, lockCtx, keys)` of the statement's lock step
    /// (`handlePessimisticDML`, with the lazy INSERT assertions Go carries
    /// from `MemBuffer` into `KVTxn.LockKeys`; a foreign-key check's shared
    /// keys under `lockCtx.InShareMode`).
    fn lock_keys(
        &self,
        _lock_ctx: &mut tidb_kv::LockCtx,
        _keys: &[tidb_kv::Key],
    ) -> Result<(), StorageError> {
        Err(StorageError::Backend("only a pessimistic transaction locks statement keys".to_owned()))
    }

    /// The transaction's pending timestamp future, which Go's provider
    /// prepares (`prepareTxn`) or replaces by a constant
    /// (`forcePrepareConstStartTS`) until the transaction activates. `None`
    /// for a transaction opened with its future already chosen.
    fn txn_future_preparer(&self) -> Option<Arc<dyn TxnFuturePreparer>> {
        None
    }
}

/// Go's pessimistic providers alone read past the start timestamp: an
/// optimistic caller would mix timestamps under snapshot isolation.
#[must_use]
pub fn reads_at_start_ts() -> StorageError {
    StorageError::Backend("only a pessimistic transaction reads at a statement timestamp".to_owned())
}

/// Go `baseTxnContextProvider`'s steps on the session's pending transaction
/// future (`sctx.PrepareTSFuture` over the `LazyTxn`) before the
/// transaction activates.
pub trait TxnFuturePreparer: Send + Sync {
    /// Go `prepareTxn` (`AdviseWarmup`): requests the start timestamp now,
    /// unless the transaction is already prepared.
    ///
    /// # Errors
    ///
    /// The timestamp request could not be started.
    fn prepare_txn(&self) -> Result<(), StorageError>;

    /// Go `forcePrepareConstStartTS`: the transaction activates at `ts`
    /// (`sessiontxn.ConstantFuture`) without asking for a timestamp; a
    /// future already requested is dropped.
    ///
    /// # Errors
    ///
    /// Go's "cannot force prepare const start ts because txn is active".
    fn force_prepare_const_start_ts(&self, ts: u64) -> Result<(), StorageError>;
    /// Go `isTxnPrepared`: the start timestamp has been requested (or the
    /// transaction is active).
    fn is_txn_prepared(&self) -> bool;

    /// Go `prepareTxn` -> `sctx.PrepareTSFuture` as `ActivateTxn` runs it:
    /// requests the start timestamp of a transaction not yet prepared, its
    /// future pipelined as `pipelined` answers (Go `usePipelinedDmlOrWarn`,
    /// which only a prepare runs, and so warns only then).
    ///
    /// # Errors
    ///
    /// The timestamp request could not be started.
    fn prepare_txn_pipelined(
        &self,
        pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>,
    ) -> Result<(), StorageError> {
        let _ = pipelined;
        self.prepare_txn()
    }
}
