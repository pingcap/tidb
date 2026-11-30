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

//! TiDB transaction driver over the vendored client-rust transaction engine.
//!
//! This is the Rust counterpart of Go's `pkg/store/driver/txn.tikvTxn`: TiDB
//! keeps its typed transaction-buffer contract — staging scopes for statement
//! commit/rollback, key flags, assertions, tombstones, buffer iteration —
//! while two-phase commit, lock resolution, and snapshot reads are delegated
//! to `tikv_client`, the transcreated client-go engine.
//!
//! Staging goes into the transaction's own authoritative buffer
//! (`get_mem_buffer`, client-go's `KVTxn.GetMemBuffer`), so what TiDB stages
//! *is* what the engine commits: there is no second buffer and no
//! reconciliation step. Flags therefore reach prewrite the way client-go's
//! `initKeysAndMutations` reads them off the memdb — a presume-key-not-exists
//! flag makes the mutation an insert, assertions and prewrite constraint
//! checks ride along as per-key state.
//!
//! The driver's API is synchronous, like client-go's `KVTxn` and like the
//! TiDB transaction consumers it stands in for; the vendored crate's
//! `SyncTransaction` supplies the runtime and its nested-runtime guard.

use std::sync::Arc;

use tikv_client::transaction::{MutationAssertion, MutationOptions, SyncTransaction, Transaction};
use tikv_client::PdClient;
use tikv_client::TimestampExt;

use tidb_txnkv::batch_getter::GetOptions;
use crate::driver::mem_buffer::MemBufferDriver;
use tidb_txnkv::StagingHandle;
use crate::driver::tikv_mem_buffer::{TikvMemBufferBackend, TikvMemBufferError};
use tidb_txnkv::key_flags::AssertionState;
use tidb_txnkv::{AssertionOp, FlagsOp, Key, KeyFlags};
use crate::driver::mem_buffer::MemBufferBackend;

/// Error surface of the transaction driver: a buffer-level failure or a
/// client-engine failure, kept distinct so callers can classify retries the
/// way Go separates driver errors from client-go errors.
#[derive(Debug)]
pub enum TikvTransactionError {
    /// The staged transaction buffer failed.
    Buffer(TikvMemBufferError),
    /// The client transaction engine failed (2PC, snapshot read, rollback).
    Client(tikv_client::Error),
}

impl std::fmt::Display for TikvTransactionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Buffer(error) => write!(formatter, "transaction buffer error: {error}"),
            Self::Client(error) => write!(formatter, "tikv client error: {error}"),
        }
    }
}

impl std::error::Error for TikvTransactionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Buffer(error) => Some(error),
            Self::Client(error) => Some(error),
        }
    }
}

impl From<TikvMemBufferError> for TikvTransactionError {
    fn from(error: TikvMemBufferError) -> Self {
        Self::Buffer(error)
    }
}

impl From<tikv_client::Error> for TikvTransactionError {
    fn from(error: tikv_client::Error) -> Self {
        Self::Client(error)
    }
}

/// Per-mutation controls carried by one staged key, for callers that set them
/// through the engine's mutation surface rather than through buffer flags.
#[must_use]
pub fn mutation_options_from_flags(flags: KeyFlags) -> MutationOptions {
    let assertion = match flags.assertion() {
        AssertionState::Unset => MutationAssertion::None,
        AssertionState::Exists => MutationAssertion::Exist,
        AssertionState::NotExists => MutationAssertion::NotExist,
        AssertionState::Unknown => MutationAssertion::Unknown,
    };
    MutationOptions::default()
        .assertion(assertion)
        .need_constraint_check_in_prewrite(flags.has_need_constraint_check_in_prewrite())
}

/// TiDB-facing transaction over the client-rust engine.
pub struct TikvTransactionDriver<PdC: PdClient> {
    transaction: SyncTransaction<PdC>,
    start_ts: u64,
    pipelined_dml: bool,
    read_only: bool,
    /// Go `ctx.Value(util.CommitDetailCtxKey)` of the statement that
    /// commits.
    commit_details: Option<tikv_client::util::SharedCommitDetails>,
}

impl<PdC: PdClient> TikvTransactionDriver<PdC> {
    /// Wraps one begun writable client transaction.
    #[must_use]
    pub fn new(transaction: Transaction<PdC>, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        Self::with_mode(transaction, runtime, false)
    }

    /// Wraps one begun read-only client transaction.
    ///
    /// The mode has to be supplied by whoever built the transaction options:
    /// the engine's own `is_read_only` answers the *dynamic* question client-go
    /// `KVTxn.IsReadOnly` answers — "has this written anything yet" — which is
    /// true of every freshly opened writable transaction too.
    #[must_use]
    pub fn new_read_only(
        transaction: Transaction<PdC>,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Self {
        Self::with_mode(transaction, runtime, true)
    }

    fn with_mode(
        transaction: Transaction<PdC>,
        runtime: Arc<tokio::runtime::Runtime>,
        read_only: bool,
    ) -> Self {
        // The start timestamp is captured here because the source exposes it
        // on the async transaction, while every later call goes through the
        // blocking wrapper.
        let start_ts = transaction.start_timestamp().version();
        let pipelined_dml = transaction.is_pipelined();
        let mut driver = Self {
            transaction: SyncTransaction::new(transaction, runtime),
            start_ts,
            pipelined_dml,
            read_only,
            commit_details: None,
        };
        driver.set_size_limits(tidb_txnkv::txn_entry_size_limit(), tidb_txnkv::txn_total_size_limit());
        driver
    }

    /// The transaction's staged buffer under TiDB's typed contract: staging
    /// scopes, flags, assertions, tombstones, and ordered iteration.
    ///
    /// This borrows the *same* buffer the engine commits out of, so a caller
    /// holding this view is staging directly into the transaction, exactly
    /// like Go's `txn.GetMemBuffer()`.
    pub fn mem_buffer(&mut self) -> MemBufferDriver<TikvMemBufferBackend<'_>> {
        MemBufferDriver::new(
            TikvMemBufferBackend::new(self.transaction.get_mem_buffer()),
            self.pipelined_dml,
        )
    }

    /// The wrapped client transaction, for engine options TiDB sets directly
    /// (priorities, resource groups, schema hooks).
    pub fn transaction(&self) -> &SyncTransaction<PdC> {
        &self.transaction
    }

    /// The wrapped client transaction, for engine options TiDB sets directly
    /// (priorities, resource groups, schema hooks).
    pub fn transaction_mut(&mut self) -> &mut SyncTransaction<PdC> {
        &mut self.transaction
    }

    /// Runs one client transaction call to completion with Go's `ctx`: the
    /// calling thread's span, under which a traced statement's client spans
    /// (`tikvSnapshot.get`, `tikvTxn.Commit`, ...) report
    /// ([`tidb_txnkv::rpc::trace::with_span_ctx`]).
    pub fn run<'a, F, T>(
        &'a mut self,
        operation: impl FnOnce(&'a mut Transaction<PdC>) -> F,
    ) -> tikv_client::Result<T>
    where
        F: std::future::Future<Output = tikv_client::Result<T>> + 'a,
    {
        let span = tidb_tracing::current_span();
        self.transaction.block_on(move |transaction| {
            tidb_txnkv::rpc::trace::with_span_ctx(span, operation(transaction))
        })
    }

    /// The transaction's start timestamp, as Go `KVTxn.StartTS`.
    #[must_use]
    pub const fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// Number of keys staged in the transaction buffer.
    pub fn len(&mut self) -> usize {
        self.transaction.get_mem_buffer().len()
    }

    /// Whether the transaction has staged no keys.
    pub fn is_empty(&mut self) -> bool {
        self.len() == 0
    }

    /// Approximate staged size in bytes, as Go `KVTxn.Size`.
    pub fn size(&mut self) -> usize {
        self.transaction.get_mem_buffer().size()
    }

    /// Union read: the staged buffer overlays the transaction snapshot, and a
    /// buffered tombstone hides a committed value, like Go's union store.
    ///
    /// The engine's own `get` already consults the staged buffer first, since
    /// that buffer is authoritative; the tombstone mapping is this driver's,
    /// because TiDB reads an empty buffered value as "deleted", not as an
    /// empty value.
    pub fn get(&mut self, key: &Key) -> Result<Option<Vec<u8>>, TikvTransactionError> {
        match self
            .mem_buffer()
            .backend_mut()
            .get(key, GetOptions::default())
        {
            Ok(entry) => {
                if entry.is_value_empty() {
                    return Ok(None);
                }
                return Ok(Some(entry.value));
            }
            Err(TikvMemBufferError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(self.run(|transaction| transaction.get(key.as_bytes().to_vec()))?)
    }

    /// Snapshot range read, as Go `Snapshot.Iter`: committed data only, with
    /// the staged buffer overlaid by the caller's own buffer scan.
    pub fn scan(
        &mut self,
        start: &Key,
        end: &Key,
        limit: u32,
    ) -> Result<Vec<(Key, Vec<u8>)>, TikvTransactionError> {
        let range = start.as_bytes().to_vec()..end.as_bytes().to_vec();
        Ok(self
            .run(|transaction| transaction.scan(range, limit))?
            .map(|pair| (Key::from(Vec::<u8>::from(pair.0)), pair.1))
            .collect())
    }

    /// Stages one value into the transaction buffer.
    pub fn set(&mut self, key: Key, value: Vec<u8>) -> Result<(), TikvTransactionError> {
        self.mem_buffer().backend_mut().set(key, value)?;
        Ok(())
    }

    /// Stages one value and applies typed flags to its key.
    pub fn set_with_flags(
        &mut self,
        key: Key,
        value: Vec<u8>,
        operations: &[FlagsOp],
    ) -> Result<(), TikvTransactionError> {
        self.mem_buffer()
            .backend_mut()
            .set_with_flags(key, value, operations)?;
        Ok(())
    }

    /// Stages one deletion tombstone.
    pub fn delete(&mut self, key: Key) -> Result<(), TikvTransactionError> {
        self.mem_buffer().backend_mut().delete(key)?;
        Ok(())
    }

    /// Applies one assertion to a staged key, as Go's mutation assertions.
    pub fn update_assertion_flags(&mut self, key: &Key, operation: AssertionOp) {
        self.mem_buffer()
            .backend_mut()
            .update_assertion_flags(key, operation);
    }

    /// Returns the typed flags currently carried by one staged key.
    pub fn get_flags(&mut self, key: &Key) -> Result<KeyFlags, TikvTransactionError> {
        Ok(self.mem_buffer().backend_mut().get_flags(key)?)
    }

    /// Starts a statement staging scope (Go `StmtCommit`/`StmtRollback`).
    pub fn staging(&mut self) -> StagingHandle {
        self.mem_buffer().staging()
    }

    /// Rolls one staging scope back.
    pub fn cleanup(&mut self, handle: StagingHandle) {
        self.mem_buffer().cleanup(handle);
    }

    /// Commits one staging scope into its parent.
    pub fn release(&mut self, handle: StagingHandle) {
        self.mem_buffer().release(handle);
    }

    /// Acquires pessimistic locks at statement time, as Go `KVTxn.LockKeys`
    /// does for `SELECT ... FOR UPDATE` and for pessimistic DML.
    pub fn lock_keys(&mut self, keys: &[Key]) -> Result<(), TikvTransactionError> {
        self.run(|transaction| {
            transaction.lock_keys(keys.iter().map(|key| key.as_bytes().to_vec()))
        })?;
        Ok(())
    }

    /// Runs client-go two-phase commit over the staged buffer. Returns the
    /// commit timestamp for a transaction that wrote anything.
    pub fn commit(&mut self) -> Result<Option<u64>, TikvTransactionError> {
        let commit_details = self.commit_details.clone();
        Ok(self
            .run(move |transaction| async move {
                match commit_details {
                    // Go `doCommit`'s `context.WithValue(ctx,
                    // util.CommitDetailCtxKey, &commitDetail)`.
                    Some(slot) => {
                        let context = tikv_client::util::context_with_commit_details(
                            &tikv_client::trace::current_trace_context(),
                            slot,
                        );
                        // The client's commit state machine is large; keep it
                        // off the stack of the thread that blocks on it.
                        tikv_client::trace::with_trace_context(context, Box::pin(transaction.commit()))
                            .await
                    }
                    None => Box::pin(transaction.commit()).await,
                }
            })?
            .map(|timestamp| timestamp.version()))
    }

    /// Sets the statement's `CommitDetailCtxKey` slot a commit publishes
    /// into.
    pub fn set_commit_details(&mut self, slot: Option<tikv_client::util::SharedCommitDetails>) {
        self.commit_details = slot;
    }

    /// Rolls the transaction back; staged entries never reach the store.
    ///
    /// Only a writable transaction can be rolled back: a read-only one never
    /// took a lock or prewrote anything, so the engine rejects the call the
    /// way client-go does. Callers that do not know which they hold should use
    /// [`Self::finish_without_writes`].
    pub fn rollback(&mut self) -> Result<(), TikvTransactionError> {
        self.run(|transaction| transaction.rollback())?;
        Ok(())
    }

    /// Whether this transaction was opened read-only and so can never write.
    ///
    /// Distinct from the engine's `is_read_only`, which answers client-go
    /// `KVTxn.IsReadOnly`'s dynamic question ("nothing staged yet") and is
    /// therefore true of a fresh writable transaction as well.
    #[must_use]
    pub const fn is_read_only_mode(&self) -> bool {
        self.read_only
    }

    /// Whether nothing has been staged yet, as Go `KVTxn.IsReadOnly`.
    pub fn has_no_writes(&mut self) -> bool {
        self.is_empty()
    }

    /// Ends a transaction that wrote nothing.
    ///
    /// A writable transaction still has to be rolled back so its locks and
    /// staged state are released; a read-only one has neither, and the engine
    /// treats rolling it back as an invalid transition. This is the one call a
    /// statement path can make without tracking which kind it opened — and the
    /// engine's drop check requires making it, since dropping a still-active
    /// transaction is a bug it refuses to ignore.
    pub fn finish_without_writes(&mut self) -> Result<(), TikvTransactionError> {
        if self.read_only {
            return Ok(());
        }
        self.rollback()
    }
}

/// Commit-outcome parity with the coordinator facade.
///
/// This is the seam consumers branch on: every caller of the previous
/// coordinator matched on [`OptimisticCommitOutcome`], so the engine's simpler
/// result is mapped back onto exactly those four terminal states.
impl<PdC: PdClient> TikvTransactionDriver<PdC> {
    /// Stages one source mutation set and runs two-phase commit, reporting the
    /// terminal outcome in the coordinator facade's vocabulary.
    ///
    /// The kind-to-op/assertion mapping is the source's own
    /// (`BufferMutation::to_proto`), expressed here as buffer state because
    /// the engine reads its mutations off the staged buffer the way client-go's
    /// `initKeysAndMutations` does: a presume-key-not-exists flag makes the
    /// mutation an `Op_Insert`, and the assertion rides along per key.
    pub fn commit_mutations(
        &mut self,
        mutations: Vec<tidb_txnkv::transaction::BufferMutation>,
    ) -> Result<tidb_txnkv::transaction::OptimisticCommitOutcome, TikvTransactionError> {
        let mutation_count = mutations.len();
        let primary_key = mutations
            .iter()
            .map(|mutation| mutation.key().to_vec())
            .min()
            .unwrap_or_default();

        for mutation in mutations {
            self.stage_mutation(&mutation)?;
        }

        Ok(self.finish_commit(primary_key, mutation_count))
    }

    /// Stages one source mutation with its op and assertion, the way client-go's
    /// `initKeysAndMutations` reads them back off the memdb at commit.
    pub fn stage_mutation(
        &mut self,
        mutation: &tidb_txnkv::transaction::BufferMutation,
    ) -> Result<(), TikvTransactionError> {
        use tidb_txnkv::transaction::BufferMutationOp;
        let key = Key::from(mutation.key().to_vec());
        match mutation.kind() {
            BufferMutationOp::Set => {
                if mutation.presume_not_exists() && self.staged_value(&key).is_none() {
                    self.set_with_flags(
                        key.clone(),
                        mutation.value().to_vec(),
                        &[FlagsOp::SetPresumeKeyNotExists],
                    )?;
                } else {
                    self.set(key.clone(), mutation.value().to_vec())?;
                }
            }
            BufferMutationOp::Delete => self.delete(key.clone())?,
            BufferMutationOp::Lock => self
                .mem_buffer()
                .backend_mut()
                .update_flags(&key, &[FlagsOp::SetNeedLocked]),
        }
        if !self.get_flags(&key)?.has_assertion_flags() {
            self.update_assertion_flags(&key, mutation.assertion());
        }
        Ok(())
    }

    /// Commits whatever the transaction's statements have already staged.
    ///
    /// This is the multi-statement shape: statements stage into the buffer as
    /// they run, and the commit has no separate mutation set to hand over --
    /// client-go's `KVTxn.Commit` reads its mutations off the memdb the same
    /// way. The receipt's primary is the buffer's smallest key, which is the
    /// primary the engine pins.
    pub fn commit_staged(
        &mut self,
    ) -> Result<tidb_txnkv::transaction::OptimisticCommitOutcome, TikvTransactionError> {
        let (mutation_count, primary_key) = self.staged_stats_with_primary();
        Ok(self.finish_commit(primary_key, mutation_count))
    }

    fn finish_commit(
        &mut self,
        primary_key: Vec<u8>,
        mutation_count: usize,
    ) -> tidb_txnkv::transaction::OptimisticCommitOutcome {
        use tidb_txnkv::transaction::{
            CommittedTransaction, OptimisticCommitOutcome, OptimisticTransactionReceipt,
            RolledBackTransaction, TransactionCause, UndeterminedTransaction,
        };

        // The physical publication telemetry the previous receipt carried
        // (per-batch publications, observed region epochs) is now the engine's
        // own internal accounting and is not exposed; consumers read the
        // commit timestamp and the terminal state, which are.
        let mut receipt =
            OptimisticTransactionReceipt::new(0, self.start_ts, primary_key, mutation_count);

        match self.commit() {
            Ok(commit_ts) => {
                receipt.commit_ts = commit_ts.unwrap_or_default();
                OptimisticCommitOutcome::Committed(CommittedTransaction {
                    receipt,
                    secondary_failures: Vec::new(),
                })
            }
            Err(error) => {
                if is_undetermined(&error) {
                    // The primary was published and its result is unknown:
                    // retrying an ambiguously committed write is a correctness
                    // bug, so this stays its own terminal state.
                    return OptimisticCommitOutcome::Undetermined(UndeterminedTransaction {
                        receipt,
                        cause: TransactionCause::Transport {
                            detail: error.to_string(),
                        },
                    });
                }
                // Every other failure is definitive. The client schedules its
                // own cleanup on the store context, as Go does.
                let mut cause = classify_cause(&error);
                // Go `extractKeyExistsErr` reads the duplicated key's staged
                // value from the transaction's MemDB, which outlives the
                // failed commit there; here the commit's owner drops it next.
                if let TransactionCause::AlreadyExists { key, value, .. } = &mut cause {
                    if value.is_empty() {
                        *value = crate::cluster_storage::select_staged_value(
                            self.transaction.get_mem_buffer(),
                            key,
                        );
                    }
                }
                OptimisticCommitOutcome::RolledBack(RolledBackTransaction { receipt, cause })
            }
        }
    }
}

/// Whether the engine reported an ambiguous commit result.
fn is_undetermined(error: &TikvTransactionError) -> bool {
    matches!(
        error,
        TikvTransactionError::Client(tikv_client::Error::UndeterminedError(_))
    )
}

/// Maps one engine failure onto the facade's cause vocabulary.
pub(crate) fn classify_cause(error: &TikvTransactionError) -> tidb_txnkv::transaction::TransactionCause {
    use tidb_txnkv::transaction::TransactionCause;

    let TikvTransactionError::Client(client_error) = error else {
        return TransactionCause::Transport {
            detail: error.to_string(),
        };
    };
    classify_client_cause(client_error)
}

/// Go `newWriteConflictError`'s arguments for TiKV's `WriteConflict`.
fn write_conflict_args(
    conflict: &tikv_client::proto::kvrpcpb::WriteConflict,
) -> tidb_txnkv::driver::transaction_error::WriteConflictArgs {
    use tidb_txnkv::driver::transaction_error::{Redaction, WriteConflict};
    use crate::txn_error::new_write_conflict_args;
    let reason = tikv_client::proto::kvrpcpb::write_conflict::Reason::try_from(conflict.reason)
        .map_or_else(|_| conflict.reason.to_string(), |reason| reason.as_str_name().to_owned());
    new_write_conflict_args(
        &WriteConflict {
            start_ts: conflict.start_ts,
            conflict_ts: conflict.conflict_ts,
            conflict_commit_ts: conflict.conflict_commit_ts,
            key: conflict.key.clone(),
            primary: conflict.primary.clone(),
            reason,
        },
        Redaction::current(),
    )
}

pub(crate) fn classify_client_cause(
    client_error: &tikv_client::Error,
) -> tidb_txnkv::transaction::TransactionCause {
    use tidb_txnkv::transaction::TransactionCause;
    use tikv_client::Error as ClientError;
    if let Some(terminal) = tidb_store_driver_error::backoff::client_backoff_terminal(client_error) {
        return TransactionCause::BackoffExhausted {
            terminal,
            detail: client_error.to_string(),
        };
    }
    match client_error {
        ClientError::PessimisticLockError { inner, .. } => classify_client_cause(inner),
        ClientError::ExtractedErrors(errors) | ClientError::MultipleKeyErrors(errors)
            if !errors.is_empty() =>
        {
            classify_client_cause(&errors[0])
        }
        ClientError::SharedLockLost(lost) => TransactionCause::SharedLockLost {
            start_ts: lost.shared_lock_lost.start_ts,
            key: tikv_client::redact::key(&lost.shared_lock_lost.key),
        },
        ClientError::KeyExists(exists) => TransactionCause::AlreadyExists {
            key: exists.already_exist.key.clone(),
            value: exists.value.clone(),
            detail: client_error.to_string(),
        },
        ClientError::AssertionFailed(failed) => TransactionCause::AssertionFailed {
            key: failed.assertion_failed.key.clone(),
            assertion: failed.assertion_failed.assertion,
            start_ts: failed.assertion_failed.start_ts,
            existing_start_ts: failed.assertion_failed.existing_start_ts,
            existing_commit_ts: failed.assertion_failed.existing_commit_ts,
            detail: client_error.to_string(),
        },
        // Go `extractKeyErr` -> `newWriteConflictError`: TiKV's conflict
        // fields rendered into `ErrWriteConflict`, keys redacted under the
        // process redaction mode as terror's `RedactArgPos` redacts them.
        ClientError::WriteConflict(conflict) => {
            let args = write_conflict_args(&conflict.conflict);
            TransactionCause::WriteConflict {
                detail: args.detail(),
                args: Some(Box::new(args)),
            }
        }
        ClientError::WriteConflictInLatch(_) => TransactionCause::WriteConflict {
            detail: client_error.to_string(),
            args: None,
        },
        ClientError::ResolveLockError(locks) => TransactionCause::Lock {
            key: locks
                .first()
                .map(|lock| lock.key.clone())
                .unwrap_or_default(),
            detail: client_error.to_string(),
        },
        // Go: `pkg/store/driver/txn/error.go`'s `extractKeyErr` special-cases
        // `*tikverr.ErrSharedLockLost` before falling through to a generic
        // mapping. The client's own `KeyError` doesn't decode this into a
        // dedicated variant, so it surfaces here as the generic `KeyError`
        // fallback instead.
        ClientError::KeyError(key_error) if key_error.shared_lock_lost.is_some() => {
            let lost = key_error.shared_lock_lost.as_ref().unwrap();
            TransactionCause::SharedLockLost {
                start_ts: lost.start_ts,
                key: tikv_client::redact::key(&lost.key),
            }
        }
        // Go: `pkg/store/driver/error/error.go`'s `ToTiDBErr` special-cases
        // `*tikverr.ErrPDServerTimeout` distinctly from a generic transport
        // failure. client-go's own `Backoffer.BackoffWithCfgAndMaxSleep`
        // picks the config with the longest accumulated sleep and returns
        // *that* config's sentinel error once the overall budget is
        // exhausted; `retry.BoPDRPC`'s sentinel is exactly `ErrPDServerTimeout`
        // (`config/retry/config.go`). The vendored client models the same
        // "longest sleep wins" selection in `RetryError::Exhausted { terminal, .. }`.
        ClientError::RegionLookupRetry(retry_error) => match retry_error.as_ref() {
            tikv_client::retry::RetryError::Exhausted {
                terminal: Some(tikv_client::retry::RetryTerminal::PdServerTimeout),
                ..
            } => TransactionCause::BackoffExhausted {
                terminal: tikv_client::retry::RetryTerminal::PdServerTimeout,
                detail: retry_error.to_string(),
            },
            _ => TransactionCause::Region {
                detail: retry_error.to_string(),
            },
        },
        ClientError::RegionError(error) => TransactionCause::Region {
            detail: format!("{error:?}"),
        },
        ClientError::StringError(detail) => TransactionCause::InvalidResponse {
            detail: detail.clone(),
        },
        // Go `checkSchemaValid` returns the checker's own error.
        ClientError::External(error)
            if let Some(schema) =
                error.downcast_ref::<tidb_txnkv::transaction::SchemaLeaseError>() =>
        {
            TransactionCause::SchemaLease {
                error: schema.error.clone(),
            }
        }
        _ => TransactionCause::Transport {
            detail: client_error.to_string(),
        },
    }
}

/// Pessimistic-path surface, as Go `KVTxn`'s statement-time locking.
///
/// A pessimistic transaction takes its locks while statements run and then
/// finishes through the same two-phase commit; these are the calls the
/// statement layer makes between those two points.
impl<PdC: PdClient> TikvTransactionDriver<PdC> {
    /// Reads one key under a statement-time pessimistic lock, as Go
    /// `KVTxn.LockKeys` followed by the read for `SELECT ... FOR UPDATE`.
    pub fn get_for_update(&mut self, key: &Key) -> Result<Option<Vec<u8>>, TikvTransactionError> {
        Ok(self.run(|transaction| transaction.get_for_update(key.as_bytes().to_vec()))?)
    }

    /// Reads several keys under statement-time pessimistic locks.
    pub fn batch_get_for_update(
        &mut self,
        keys: &[Key],
    ) -> Result<Vec<(Key, Vec<u8>)>, TikvTransactionError> {
        Ok(self
            .run(|transaction| {
                transaction.batch_get_for_update(keys.iter().map(|key| key.as_bytes().to_vec()))
            })?
            .into_iter()
            .map(|pair| (Key::from(Vec::<u8>::from(pair.0)), pair.1))
            .collect())
    }

    /// The keys this transaction currently holds pessimistic locks on.
    ///
    /// Lock state is the *engine's* own: client-go records it as the
    /// `HasLocked` bit on its buffer entry, and TiDB's typed `KeyFlags`
    /// deliberately does not model that bit — `pkg/kv/keyflags.go` exposes
    /// `HasNeedLocked` ("this key must be locked"), which is a different fact.
    /// So this reads the engine's flags directly rather than TiDB's typed
    /// projection of them.
    pub fn locked_keys(&mut self) -> Vec<Key> {
        let memdb = self.transaction.get_mem_buffer();
        let mut keys = Vec::new();
        let mut iterator = memdb.iter_with_flags(None, None);
        while iterator.valid() {
            keys.push(iterator.key().to_vec());
            if iterator.next().is_err() {
                break;
            }
        }
        drop(iterator);
        keys.into_iter()
            .filter(|key| {
                memdb
                    .get_flags_readonly(key)
                    .is_ok_and(|flags| flags.has_locked() || flags.has_locked_in_share_mode())
            })
            .map(Key::from)
            .collect()
    }
}

/// Statement-scoped pessimistic locking, TiDB's fair locking.
///
/// `@@tidb_pessimistic_txn_fair_locking` is client-go's *aggressive locking*:
/// a statement's locks are taken inside a scope that can be retried at a fresh
/// `for_update_ts` (the statement re-runs against newer data) or cancelled
/// (the statement rolls back, releasing only its own locks) without ending the
/// transaction. These are the calls the previous facade spelled
/// `advance_for_update_ts`, `release_statement_locks`, and
/// `pessimistic_rollback`.
impl<PdC: PdClient> TikvTransactionDriver<PdC> {
    /// Opens a statement lock scope.
    pub fn start_statement_locking(&mut self) {
        self.transaction.inner_mut().start_aggressive_locking();
    }

    /// Whether a statement lock scope is open.
    pub fn is_statement_locking(&mut self) -> bool {
        self.transaction.inner_mut().is_in_aggressive_locking_mode()
    }

    /// Retries the statement at a fresh `for_update_ts`, keeping the locks it
    /// already holds that are still wanted. This is the facade's
    /// `advance_for_update_ts`.
    pub fn retry_statement_locking(&mut self) -> Result<(), TikvTransactionError> {
        self.run(|transaction| transaction.retry_aggressive_locking())?;
        Ok(())
    }

    /// Rolls the statement back, releasing the locks it took and nothing else.
    /// This is the facade's `release_statement_locks`/`pessimistic_rollback`.
    pub fn cancel_statement_locking(&mut self) -> Result<(), TikvTransactionError> {
        self.run(|transaction| transaction.cancel_aggressive_locking())?;
        Ok(())
    }

    /// Closes the statement scope, keeping its locks for the transaction.
    pub fn done_statement_locking(&mut self) -> Result<(), TikvTransactionError> {
        self.run(|transaction| transaction.done_aggressive_locking())?;
        Ok(())
    }
}

impl<PdC: PdClient> TikvTransactionDriver<PdC> {
    /// Bounds the staged buffer, as TiDB's transaction entry/total size limits.
    pub fn set_size_limits(&mut self, entry_limit: u64, buffer_limit: u64) {
        self.transaction
            .get_mem_buffer()
            .set_entry_size_limit(entry_limit, buffer_limit);
    }
}

/// Staged-buffer inspection, the union-scan half of read-your-own-writes.
///
/// Go's `UnionScanExec` builds its overlay from the `MemBuffer` entries in the
/// scanned range, and `tikvTxn.Get` answers a staged key from the buffer
/// before consulting the snapshot. Both read the same buffer these do.
impl<PdC: PdClient> TikvTransactionDriver<PdC> {
    /// This transaction's own staged value for one key, without consulting the
    /// snapshot. `None` means the transaction has not written the key; an
    /// empty value is its deletion tombstone.
    pub fn staged_value(&self, key: &Key) -> Option<Vec<u8>> {
        self.transaction
            .inner()
            .get_mem_buffer_readonly()
            .get_readonly(key.as_bytes())
            .ok()
    }

    /// Returns staged mutation count and encoded bytes without cloning values.
    pub fn staged_stats(&self) -> (usize, usize) {
        let memdb = self.transaction.inner().get_mem_buffer_readonly();
        let mut count = 0usize;
        let mut bytes = 0usize;
        let mut iterator = memdb.iter(None, None);
        while iterator.valid() {
            count += 1;
            bytes =
                bytes.saturating_add(iterator.key().len().saturating_add(iterator.value().len()));
            if iterator.next().is_err() {
                break;
            }
        }
        (count, bytes)
    }

    /// Returns staged count and smallest key without cloning row values.
    pub fn staged_stats_with_primary(&self) -> (usize, Vec<u8>) {
        let memdb = self.transaction.inner().get_mem_buffer_readonly();
        let mut count = 0usize;
        let mut primary = Vec::new();
        let mut iterator = memdb.iter(None, None);
        while iterator.valid() {
            if count == 0 {
                primary = iterator.key().to_vec();
            }
            count += 1;
            if iterator.next().is_err() {
                break;
            }
        }
        (count, primary)
    }

    /// Every key this transaction has staged, with its value, in key order.
    /// An empty value is a deletion tombstone.
    pub fn staged_entries(&self) -> Vec<(Key, Vec<u8>)> {
        let memdb = self.transaction.inner().get_mem_buffer_readonly();
        let mut entries = Vec::new();
        let mut iterator = memdb.iter(None, None);
        while iterator.valid() {
            entries.push((
                Key::from(iterator.key().to_vec()),
                iterator.value().to_vec(),
            ));
            if iterator.next().is_err() {
                break;
            }
        }
        entries
    }
}

/// One statement's pessimistic lock acquisition, as Go builds it.
///
/// TiDB fills a `kv.LockCtx` -- `InitReturnValues` when the statement needs
/// the rows it is about to modify, a `LockExpired` pointer so client-go's TTL
/// manager can report a timed-out transaction -- hands it to `LockKeys`, and
/// reads the results back out of the same context. This is that shape.
pub struct AcquiredStatementLocks {
    /// Rows TiKV returned with the locks, when return-values was requested.
    pub values: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// Set when fair locking granted a lock despite a newer committed version:
    /// the lock stands, but the statement's result is stale and must be
    /// recomputed at a timestamp that can see that version.
    pub max_locked_with_conflict_ts: u64,
}

impl<PdC: PdClient> TikvTransactionDriver<PdC> {
    /// Acquires this statement's pessimistic locks at its read timestamp.
    ///
    /// Go passes `TxnCtx.GetForUpdateTS()` through `LockCtx.ForUpdateTS`. Zero
    /// means optimistic lock bookkeeping in client-go; it must not be used as
    /// a placeholder for a pessimistic statement timestamp.
    ///
    /// `lock_expired` is TiDB's own flag, shared with the engine exactly as Go
    /// shares `&sessionVars.TxnCtx.LockExpire` through `lockCtx.LockExpired`:
    /// the TTL manager writes through it when the transaction outlives
    /// `MaxTxnTTL`, and TiDB then admits only COMMIT and ROLLBACK.
    pub fn lock_statement_keys(
        &mut self,
        keys: &[Key],
        return_values: bool,
        for_update_ts: u64,
        lock_wait_time_ms: i64,
        lock_expired: Option<Arc<std::sync::atomic::AtomicU32>>,
    ) -> Result<AcquiredStatementLocks, TikvTransactionError> {
        let mut context = tikv_client::kv::LockContext::new(
            for_update_ts,
            lock_wait_time_ms,
            std::time::SystemTime::now(),
        );
        if return_values {
            context.init_return_values(keys.len());
        }
        context.lock_expired = lock_expired;
        let raw: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
        self.run(|transaction| {
            let context = &mut context;
            let raw = raw.clone();
            async move { transaction.lock_keys_with_context(context, raw).await }
        })?;
        let values = if return_values {
            keys.iter()
                .map(|key| {
                    let (value, _) = context.value_not_locked(key.as_bytes());
                    (key.as_bytes().to_vec(), value)
                })
                .collect()
        } else {
            Vec::new()
        };
        Ok(AcquiredStatementLocks {
            values,
            max_locked_with_conflict_ts: context.max_locked_with_conflict_ts,
        })
    }
}

#[cfg(test)]
mod tests {
    /// client-go `checkSchemaValid` returns `errors.WithStack(err)`; Go
    /// `errors.Cause` unwraps it to the checker's own error.
    #[test]
    fn a_hook_error_is_the_commit_errors_cause() {
        let schema = tidb_txnkv::transaction::SchemaLeaseError {
            error: tidb_terror::TerrorError::synthesize(
                tidb_terror::TerrorClass::Domain,
                tidb_terror::TerrorCode::new(8028),
                "Information schema is changed",
            ),
        };
        let error = tikv_client::Error::External(Box::new(schema.clone()));
        assert_eq!(
            tidb_terror::root_cause(&error).downcast_ref::<tidb_txnkv::transaction::SchemaLeaseError>(),
            Some(&schema)
        );
        assert!(tidb_terror::error_equal(Some(&error), Some(&schema)));
    }

    use tikv_client::proto::kvrpcpb::{KeyError, SharedLockLost};

    use super::{classify_cause, TikvTransactionError};
    use tidb_txnkv::transaction::TransactionCause;

    // Go: `pkg/store/driver/txn/driver_test.go`'s
    // `TestSharedLockLostErrorMapping` proves the same classification for
    // `*tikverr.ErrSharedLockLost`.
    #[test]
    fn a_shared_lock_lost_key_error_classifies_as_shared_lock_lost() {
        let error =
            TikvTransactionError::Client(tikv_client::Error::KeyError(Box::new(KeyError {
                shared_lock_lost: Some(SharedLockLost {
                    key: b"primary".to_vec(),
                    start_ts: 42,
                }),
                ..KeyError::default()
            })));

        let cause = classify_cause(&error);
        assert!(matches!(
            cause,
            TransactionCause::SharedLockLost { start_ts: 42, .. }
        ));
        let TransactionCause::SharedLockLost { key, .. } = cause else {
            unreachable!()
        };
        assert_eq!(key, tikv_client::redact::key(b"primary"));
    }

    // Go: `extractKeyErr` -> `newWriteConflictError` renders TiKV's
    // conflict fields, with `prettyWriteKey` of both keys, into
    // `ErrWriteConflict`; the protobuf text of the client error never
    // reaches the message.
    #[test]
    fn a_write_conflict_classifies_with_go_s_write_conflict_detail() {
        use tikv_client::proto::kvrpcpb::{write_conflict::Reason, WriteConflict};

        // Table 28, handle 20.
        let key = b"t\x80\x00\x00\x00\x00\x00\x00\x1c_r\x80\x00\x00\x00\x00\x00\x00\x14".to_vec();
        let error = TikvTransactionError::Client(tikv_client::Error::WriteConflict(
            tikv_client::error::WriteConflictError {
                conflict: WriteConflict {
                    start_ts: 10,
                    conflict_ts: 11,
                    conflict_commit_ts: 12,
                    key: key.clone(),
                    primary: key,
                    reason: Reason::Optimistic as i32,
                    ..WriteConflict::default()
                },
            },
        ));

        let TransactionCause::WriteConflict { detail, args } = classify_cause(&error) else {
            panic!("write conflict identity lost");
        };
        assert_eq!(
            detail,
            "txnStartTS=10, conflictStartTS=11, conflictCommitTS=12, \
             key={tableID=28, handle=20}, originalKey=74800000000000001c5f728000000000000014, \
             primary={tableID=28, handle=20}, originalPrimaryKey=74800000000000001c5f728000000000000014, \
             reason=Optimistic"
        );
        // The arguments travel with the cause, split where Go splits them,
        // so the session can name the table in `args[3]`/`args[5]`.
        let args = args.expect("TiKV supplied the conflict fields");
        assert_eq!(
            args.key_table_id,
            tidb_txnkv::driver::transaction_error::RedactArg::Str("{tableID=28".to_owned())
        );
        assert_eq!(args.primary_table_id, args.key_table_id);
        assert_eq!(args.detail(), detail);
    }

    #[test]
    fn assertion_classification_retains_the_complete_wire_failure() {
        use tikv_client::proto::kvrpcpb::AssertionFailed;

        for assertion in [0, 1, 2, 99] {
            let error = tikv_client::Error::from(KeyError {
                assertion_failed: Some(AssertionFailed {
                    key: vec![0xab, 0xcd],
                    assertion,
                    start_ts: 42,
                    existing_start_ts: 7,
                    existing_commit_ts: 11,
                }),
                ..Default::default()
            });
            let error = TikvTransactionError::Client(tikv_client::Error::ExtractedErrors(vec![
                tikv_client::Error::MultipleKeyErrors(vec![error]),
            ]));
            let TransactionCause::AssertionFailed {
                key,
                assertion: actual_assertion,
                start_ts,
                existing_start_ts,
                existing_commit_ts,
                ..
            } = classify_cause(&error)
            else {
                panic!("assertion identity lost: {error:?}");
            };
            assert_eq!(key, [0xab, 0xcd]);
            assert_eq!(actual_assertion, assertion);
            assert_eq!(
                (start_ts, existing_start_ts, existing_commit_ts),
                (42, 7, 11)
            );
        }
    }

    // Go: `pkg/store/driver/error/error.go`'s `ToTiDBErr` maps
    // `*tikverr.ErrPDServerTimeout` distinctly from a generic transport
    // error; `retry.BoPDRPC` is the config whose sentinel is exactly that
    // error, so a PD region-lookup backoff exhaustion selecting it as the
    // longest-slept config must classify the same way.
    #[test]
    fn a_pd_rpc_backoff_exhaustion_classifies_as_pd_server_timeout() {
        let error = TikvTransactionError::Client(tikv_client::Error::RegionLookupRetry(Box::new(
            tikv_client::retry::RetryError::Exhausted {
                max_sleep_ms: 20_000,
                terminal: Some(tikv_client::retry::RetryTerminal::PdServerTimeout),
                reason: "pd region lookup backoff exhausted".to_owned(),
                recent_errors: Vec::new(),
            },
        )));

        let cause = classify_cause(&error);
        assert!(matches!(
            cause,
            TransactionCause::BackoffExhausted {
                terminal: tikv_client::retry::RetryTerminal::PdServerTimeout,
                ..
            }
        ));
    }

    // A `RegionLookupRetry` that is NOT a PD-timeout-terminal exhaustion
    // (cancellation, a cluster mismatch, or exhaustion under a different
    // terminal) has no Go sentinel to match; `Region` is the closest honest
    // classification, distinct from swallowing it into generic `Transport`.
    #[test]
    fn a_cancelled_region_lookup_retry_classifies_as_region_not_backoff_exhausted() {
        let error = TikvTransactionError::Client(tikv_client::Error::RegionLookupRetry(Box::new(
            tikv_client::retry::RetryError::Cancelled {
                reason: "context cancelled".to_owned(),
            },
        )));

        assert!(matches!(
            classify_cause(&error),
            TransactionCause::Region { .. }
        ));
    }
}
