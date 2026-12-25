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

//! The transaction seam: one fresh read snapshot per autocommit statement,
//! one publication of its staged writes, and the single transaction an
//! explicit `BEGIN` holds open. Split out of `cluster_session_node` because
//! it is one of the independent seams that accreted there; see that module's
//! doc comment for the statement lifecycle this seam is exercised by.
//!
//! # The pessimistic explicit transaction
//!
//! `BEGIN` under Go's default `tidb_txn_mode = 'pessimistic'` (and `BEGIN
//! PESSIMISTIC` outright) opens [`SessionTransaction::begin_pessimistic`]:
//! after each DML statement the session locks the statement's staged keys
//! (`OpenClusterTransaction::lock_keys`, Go `handlePessimisticDML`'s
//! lock step over `KeysNeedToLock`), a conflict rolls the STATEMENT back and
//! re-executes it reading at the advanced `for_update_ts`
//! ([`OpenClusterTransaction::snapshot_at`]), and `COMMIT` prewrites with
//! pessimistic constraints on the held locks. `BEGIN OPTIMISTIC` keeps the
//! old contract -- no locks, the loser's `COMMIT` reports 9007 -- exactly as
//! Go keeps it. Both are pinned by
//! `tests::unistore_cop::racing_pessimistic_updates_both_commit_with_serial_effect`
//! and its optimistic sibling; sysbench's parallel `oltp_read_write` was the
//! workload that demanded the wiring.
//!
//! # Locking reads
//!
//! Go's `SelectLockExec` sits above the reader and pessimistically locks each
//! produced row's key at the statement's `for_update_ts`, so a second
//! transaction's `FOR UPDATE` WAITS and then reads the committed value. It
//! does so inside `Next`, in the call that finds its child drained, which for
//! a single-table UPDATE or DELETE comes after the last chunk's writes
//! (`buildUpdate` / `buildDelete` plan the lock over the source). Here
//! `SelectLockExec` takes the same step through
//! [`ClusterSnapshot::lock_keys`]. A locking point plan (`PointGet.Lock`)
//! locks in its own `Next` through the same call, before the read under
//! repeatable read, with the rows' values. Either lock's failure is kept by the
//! statement's snapshot ([`StatementLockFailure`]) and the statement owner acts
//! on it as `handlePessimisticLockError` does: a conflict re-runs the statement
//! at the advanced `for_update_ts`. What the plan did not lock is locked by
//! the owner after the statement, as `handlePessimisticDML` does: the keys it
//! wrote and the matched rows an UPDATE left unchanged, in one request.
//! Ordinary reads keep their transaction snapshot and cannot use the
//! lock-value cache. Read-committed point reads lock only what exists.
//!
//! `LOCK IN SHARE MODE` is Go's own documented no-op and stays one.

pub use tidb_store_driver_txn::cluster_table_storage::ForUpdateTsSource;

/// A timestamp request already sent, answered by its wait (the store's
/// [`tidb_kv::driver::tikv_store::StoreTimestampFuture`]).
pub type TimestampFuture = Box<dyn FnOnce() -> Result<u64, String> + Send>;
use std::fmt;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use tidb_store_driver_txn::transaction::StoreClient;

use tidb_store_driver_txn::cluster_table_storage::{
    LockKeysOutcome, MaxTsSnapshot,
    PreparedStatementSnapshot, SessionTransaction, StatementSnapshot,
};
use tidb_store_driver_error::pessimistic_lock_error::LockSqlError;
use tidb_store_driver_txn::transaction::TikvStorage;
use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_store_driver_txn::cluster_storage::MutationBuffer;
use tidb_kv::storage::StorageError;
use tidb_kv::driver::transaction_error::{RedactArg, Redaction};
use tidb_kv::transaction::SchemaLeaseChecker;

use tidb_store_driver_error::sql_query_error::SqlQueryError;

/// Carries a commit's own client-visible triple onto the wire, so a 9007 stays
/// a 9007 instead of collapsing into the generic 1105.
pub fn sql_error(error: LockSqlError) -> SqlQueryError {
    tidb_store_driver_error::sql_query_error::lock_sql_error(&error)
}

/// Go `session.tryReplaceWriteConflictError` (`pkg/session/session.go:913`):
/// "adds more information about the table in the error message" of a
/// commit's write conflict, naming the table of the conflicting key
/// (`args[3]`) and of the primary key (`args[5]`) through the transaction's
/// infoschema. `table_by_id` is Go's `is.TableByID` followed by
/// `infoschema.SchemaByTable`: `None` for no table, otherwise the schema name
/// when the table has one, and the table name.
///
/// `redaction` is the process mode (`errors.RedactLogEnabled`). Go skips the
/// rewrite when it is `ON`. Under `MARKER` the key arguments are no longer
/// strings, so no table is named, but the new error still redacts its
/// arguments again, as Go's `FastGenByArgs` does.
pub fn try_replace_write_conflict_error(
    mut error: SqlQueryError,
    redaction: Redaction,
    table_by_id: impl Fn(i64) -> Option<(Option<String>, String)>,
) -> SqlQueryError {
    let Some(args) = error.write_conflict.take() else {
        return error;
    };
    if redaction == Redaction::Enabled {
        error.write_conflict = Some(args);
        return error;
    }
    let mut args = *args;
    if let Some(field) = add_table_name_in_table_id_field(&args.key_table_id, &table_by_id) {
        args.key_table_id = RedactArg::Str(field);
    }
    if let Some(field) = add_table_name_in_table_id_field(&args.primary_table_id, &table_by_id) {
        args.primary_table_id = RedactArg::Str(field);
    }
    let args = args.fast_gen_by_args(redaction);
    error.message = args.message();
    error.write_conflict = Some(Box::new(args));
    error
}

/// Go `addTableNameInTableIDField` (`pkg/session/session.go:944`): appends
/// `, tableName=<schema>.<table>` to a `{tableID=N` field, with Go's
/// `unknown` and `unknown.<table>` fallbacks. A field that is not a string
/// (a redaction marker) or does not end in a table ID is left alone.
fn add_table_name_in_table_id_field(
    table_id_field: &RedactArg,
    table_by_id: &impl Fn(i64) -> Option<(Option<String>, String)>,
) -> Option<String> {
    let RedactArg::Str(key_table_id) = table_id_field else {
        return None;
    };
    let table_id_str = key_table_id.split('=').next_back()?;
    let table_id = table_id_str.parse::<i64>().ok()?;
    let table_name = match table_by_id(table_id) {
        None => "unknown".to_owned(),
        Some((None, table)) => format!("unknown.{table}"),
        Some((Some(schema), table)) => format!("{schema}.{table}"),
    };
    Some(format!("{key_table_id}, tableName={table_name}"))
}

/// Everything a connection needs from the cluster's transaction tier: one
/// fresh read snapshot per autocommit statement, one publication of its staged
/// writes, and the single transaction an explicit `BEGIN` holds open.
///
/// The seam exists so the statement lifecycle -- which is the correctness core
/// of this mode -- is exercised without a cluster. The production
/// implementation is [`RealClusterTransactions`]; the tests drive the same
/// lifecycle against an in-memory committed store.
pub trait ClusterTransactions: Send + Sync {
    /// This store's handle for one session, which its statements open their
    /// snapshots and transactions through: Go's session holds the store
    /// pointer, so taking it costs nothing; a session-owned handle keeps each
    /// statement's count off the node-wide one every core shares. `None`
    /// shares this one.
    fn for_session(&self) -> Option<Arc<dyn ClusterTransactions>> {
        None
    }

    /// Go `IngestConcurrencyHandler`'s metadata transaction. `None` reads;
    /// `Some` persists a value, with retry on the write transaction.
    fn ingest_parameter(&self, _param: tidb_ingestor_ingestctrl::rate_limiter_param::IngestParam, _value: Option<f64>) -> Result<Option<f64>, String> {
        Err("ingest parameter metadata is unavailable from this storage owner".into())
    }
    /// Go `Domain.initDistTaskLoop`'s `InitializeRateLimiterParam` transaction.
    fn initialize_ingest_parameters(&self) -> Result<(), String> {
        Err("ingest parameter metadata is unavailable from this storage owner".into())
    }

    /// Go `kv.Storage.GetCodec().GetKeyspaceID`; API V1 uses NullspaceID.
    fn keyspace_id(&self) -> u32 { u32::MAX }
    /// Go `kv.Storage.GetKeyspace`: the keyspace the store serves; empty
    /// for an API-V1 store.
    fn store_keyspace(&self) -> String { String::new() }
    /// Go `session.store`: the same transaction authority used by this owner.
    fn kv_storage(&self) -> Arc<dyn tidb_kv::kv_storage::Storage>;
    /// A fresh TSO from the store's oracle (Go `GetOracle().GetTimestamp`):
    /// what `NewTxnInStmt` takes for the session transaction a DDL, account or
    /// ANALYZE statement runs under.
    fn fresh_timestamp(&self) -> Result<u64, String> {
        Err("a fresh timestamp is unavailable from this storage owner".into())
    }
    /// Go `GetOracle().GetTimestampAsync`: the request is sent now and the
    /// returned future waits for its answer (Go `oracle.Future.Wait`). An
    /// owner without an asynchronous oracle answers at once.
    fn timestamp_future(&self) -> TimestampFuture {
        let timestamp = self.fresh_timestamp();
        Box::new(move || timestamp)
    }
    /// Go `kv.Storage.GetOracle().GetExternalTimestamp`; unavailable without a
    /// store.
    fn external_timestamp(&self, _value: Option<u64>) -> Result<u64, String> {
        Err("external timestamp is unavailable from this storage owner".into())
    }
    /// Go `kv.Storage.GetMinSafeTS(txnScope)`; zero without a store (Go's
    /// `GetStmtMinSafeTime` over a nil store).
    fn min_safe_ts(&self, _txn_scope: &str) -> u64 {
        0
    }
    /// Go `GetOracle().GetStaleTimestamp(ctx, oracle.GlobalTxnScope, 0)`.
    fn stale_timestamp(&self) -> Result<u64, String> {
        Err("a stale timestamp is unavailable from this storage owner".into())
    }
    /// PD region count and approximate storage-key count for one physical
    /// table's record range. Embedded stores have no PD HTTP authority.
    fn record_region_stats(
        &self,
        _ctx: &tidb_gocontext::Context,
        _table_id: i64,
    ) -> Result<Option<tidb_pdhelper::RegionCountStats>, String> {
        Ok(None)
    }

    /// Reads current pessimistic lock waits from every store. A store-local
    /// RPC failure is skipped, matching Go `tikvStore.GetLockWaits`.
    fn lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        Ok(Vec::new())
    }

    /// Go `TxnGCStatesHandler`'s PD GC state; a store without PD refuses it
    /// with Go's error.
    fn get_gc_state(&self) -> Result<tidb_kv::driver::tikv_store::GcState, String> {
        Err("GC API only support storage with PD".to_owned())
    }

    /// Go `StorageWithPD.GetPDClient().LoadKeyspace`: stores without PD skip this lookup.
    fn load_keyspace(&self, _keyspace: &str) -> Result<(), String> { Ok(()) }

    /// Go `NewManager(ctx, store, ...)`'s `store` as the DXF owner's daemons
    /// read it, for the domain's keyspace `keyspace`; `None` for a store
    /// without PD.
    fn dxf_daemon_store(&self, _keyspace: &str) -> Option<Arc<dyn tidb_dxf_scheduler::DaemonStore>> {
        None
    }

    /// Go `TiFlashSystemTableRetriever`'s `CmdGetTiFlashSystemTable`
    /// request to the TiFlash store at `address`; a store that is not
    /// TiKV-compatible refuses it with Go's error.
    fn get_tiflash_system_table(
        &self,
        _address: &str,
        _sql: &str,
        _timeout: std::time::Duration,
    ) -> Result<Vec<u8>, String> {
        Err("Get tiflash system tables can only run with tikv compatible storage".to_owned())
    }

    /// Starts preparing one ordinary autocommit snapshot without waiting for
    /// its timestamp. The first read consumes the returned future.
    /// `low_resolution` is Go `newOracleFuture`'s `UseLowResolutionTSO`: the
    /// oracle's cached timestamp instead of a fresh one.
    fn prepare_snapshot(
        &self,
        resource_group: &str,
        low_resolution: bool,
    ) -> Result<Box<dyn PendingClusterSnapshot>, String>;

    /// Synchronously opens one autocommit statement's read snapshot at its own
    /// timestamp. This is the fail-closed fallback when no prepared future was
    /// installed; ordinary statements use [`Self::prepare_snapshot`].
    fn open_snapshot(&self, resource_group: &str) -> Result<Box<dyn ClusterSnapshot>, String>;

    /// The caller needs both schema and data at this historical timestamp.
    fn open_snapshot_at(
        &self,
        _read_ts: u64,
        _resource_group: &str,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        Err("historical snapshots are unavailable from this storage owner".into())
    }

    /// Opens one autocommit statement's read snapshot at `u64::MAX` -- the
    /// latest committed version -- spending no PD timestamp.
    ///
    /// Reached only through [`MaxTsReadTransaction`], the transaction an
    /// autocommit point get's plan advice made (Go `AdviseOptimizeWithPlan`
    /// -> `IsPointGetWithPKOrUniqueKeyByAutoCommit`).
    fn open_max_ts_snapshot(
        &self,
        resource_group: &str,
    ) -> Result<Box<dyn ClusterSnapshot>, String>;

    /// Opens the writable transaction owned by one autocommit UPDATE/DELETE.
    ///
    /// The statement reads and publishes through this same transaction.  The
    /// open is started before DML planning so its timestamp request can
    /// overlap the CPU work (Go's `txnFuture`), while the transaction itself
    /// remains statement owned and is handed back to the session at the
    /// statement boundary. `pessimistic` is Go `decideTxnMode`'s answer for
    /// this attempt: an autocommit DML runs optimistically unless it is the
    /// retry of a write conflict (or the non-default `pessimistic-auto-commit`
    /// config is on).
    /// `fair_locking` is Go `OnPessimisticStmtStart`'s gate
    /// (`pkg/sessiontxn/isolation/base.go:711`): the session's
    /// `@@tidb_pessimistic_txn_fair_locking`, false for an internal
    /// statement.
    /// `low_resolution` is Go `newOracleFuture`'s `UseLowResolutionTSO`;
    /// `pipelined` is Go `PrepareTSFuture`'s `usePipelinedDmlOrWarn` with the
    /// session's `PipelinedDMLConfig` (`tikv.WithPipelinedTxn`).
    fn prepare_autocommit_txn(
        &self,
        resource_group: &str,
        pessimistic: bool,
        fair_locking: bool,
        low_resolution: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn PendingClusterTransaction>, String>;

    /// Go `StalenessTxnContextProvider.activateStaleTxn`: a read-only
    /// transaction at the as-of timestamp (`PrepareTSFuture(ConstantFuture(ts))`).
    fn prepare_stale_read(
        &self,
        _ts: u64,
        _resource_group: &str,
        _options: SessionTransactionOptions,
    ) -> Result<Box<dyn PendingClusterTransaction>, String> {
        Err("stale reads need a cluster store".to_owned())
    }

    /// Publishes one restricted-session write plan at the snapshot timestamp
    /// that produced it.
    fn commit_optimistic_mutations(
        &self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
        read_ts: u64,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<(), SqlQueryError>;

    /// Opens the one transaction an explicit `BEGIN` holds until `COMMIT` or
    /// `ROLLBACK`. `pessimistic` is the session's `tidb_txn_mode` verdict at
    /// `BEGIN` -- Go's default is pessimistic (`DefTiDBTxnMode`), and the
    /// pessimistic transaction locks per statement instead of first learning
    /// of a conflict at `COMMIT`.
    fn begin(
        &self,
        pessimistic: bool,
        fair_locking: bool,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn OpenClusterTransaction>, String>;
}

/// One ordinary autocommit snapshot whose timestamp request is in flight.
pub trait PendingClusterSnapshot: Send {
    /// Waits for preparation and returns the snapshot every statement read
    /// will share.
    fn wait(self: Box<Self>) -> Result<Box<dyn ClusterSnapshot>, String>;
}

/// An autocommit write's transaction whose timestamp request is in flight.
///
/// Go keeps the `oracle.Future` from `AdviseWarmup` and only waits for it
/// when the statement first needs its transaction; this is that future for a
/// statement that will publish. Waiting opens the transaction on the calling
/// thread (`begin_at` is local state over the shared transport), so no thread
/// is spawned per statement to do it.
pub trait PendingClusterTransaction: Send {
    /// Waits for the timestamp and opens the statement's own transaction.
    fn wait(self: Box<Self>) -> Result<Box<dyn OpenClusterTransaction>, String>;
}

/// The transaction an explicit `BEGIN` holds open across its statements.
///
/// Every statement of the transaction reads through [`Self::snapshot`], so they
/// all share the timestamp `BEGIN` took, and [`Self::commit`] prewrites at that
/// same timestamp -- which is what makes a racing writer a write conflict
/// instead of a silent overwrite.
pub trait OpenClusterTransaction: Send {
    /// Go `TxnCtx`'s pessimistic lock cache (`GetKeyInPessimisticLockCache`,
    /// `FlushStmtPessimisticLockCache`); `None` for a transaction without
    /// one.
    fn pessimistic_lock_cache(&self) -> Option<std::sync::Arc<tidb_kv::pessimistic_lock_cache::PessimisticLockCache>> {
        None
    }

    /// Production stores expose the client MemDB to executor staging.
    fn bind_mutation_buffer(&self, _buffer: &MutationBuffer) {}

    /// The transaction timestamp shared by every statement until it ends.
    fn start_ts(&self) -> u64;

    /// Go `baseTxnContextProvider.ActivateTxn`: waits the transaction's
    /// timestamp and makes it valid. An eagerly opened transaction is
    /// active already; a pending one (`lazy_transaction`) opens here.
    fn activate(&self) -> Result<(), String> {
        Ok(())
    }

    /// Go `TxnCtx.StartTS` as `setLastTxnInfoBeforeTxnEnd` reads it: the
    /// start timestamp, or `None` for a pending transaction that no
    /// statement activated. Asking never activates.
    fn start_ts_if_active(&self) -> Option<u64> {
        Some(self.start_ts())
    }

    /// Go `KVTxn.IsReadOnly` for a transaction that cannot hold a write or
    /// a lock (one opened only to read at MaxTS): its commit does nothing
    /// (Go `doCommit` returns before committing).
    fn is_read_only(&self) -> bool {
        false
    }

    /// Go `SetOptionsOnTxnActive`: the session values a pending transaction
    /// opens with are the ones in force when it activates, so the session
    /// refreshes them at every statement until then.
    fn set_activation_options(&self, _options: &mut dyn FnMut() -> SessionTransactionOptions) {}

    /// The wall clock this transaction began at (Go's
    /// `tidb_session_transaction_duration_seconds` start point).
    fn opened_at(&self) -> std::time::Instant;

    /// Statements executed inside this transaction (Go's
    /// `tidb_session_transaction_statement_num` observation input).
    fn statement_count(&self) -> u64;

    /// Counts one statement against this transaction (Go's
    /// `TxnCtx.StatementCount`).
    fn note_statement(&self);

    /// Rebinds all subsequent requests to the statement's resolved resource
    /// group while retaining the transaction and its timestamp.
    fn set_resource_group_name(&self, name: &str) -> Result<(), String>;

    /// Go `kv.SetTxnResourceGroup(txn, StmtCtx.ResourceGroupName)` at
    /// activation (`session/txn.go`): the group a transaction not yet
    /// activated starts with. An active transaction keeps its own.
    fn set_activation_resource_group(&self, name: &str) -> Result<(), String> {
        let _ = name;
        Ok(())
    }

    /// Go `KVTxn.SetOption(kv.RequestSource...)` after `Begin`.
    fn set_request_source(&self, _source: &tidb_kv::RequestSource) {}

    /// Refreshes the current statement's pessimistic existence-check setting.
    fn set_statement_assertion_level(
        &self,
        level: tidb_proto::KvrpcAssertionLevel,
    ) -> Result<(), String>;

    /// Go `SetOptionsBeforeCommit`'s `kv.SchemaChecker` option
    /// (`base.go:606-615`): the session's schema lease checker, asked at
    /// commit whether the schema this transaction was planned against is
    /// still in force. A tier with no validator commits unchecked, as Go
    /// does without the option.
    fn set_schema_lease_checker(&mut self, _checker: Arc<dyn SchemaLeaseChecker>) {}

    /// Go `kv.TxnSource`: who writes the transaction, for TiCDC. A tier
    /// without a TiKV client has nobody to tell.
    fn set_txn_source(&mut self, _source: u64) {}

    /// Go `SetOptionsBeforeCommit`'s `kv.PrewriteEncounterLockPolicy`. A tier
    /// without a TiKV client prewrites nothing.
    fn set_prewrite_encounter_lock_policy(
        &mut self,
        _policy: tidb_store_driver_txn::session_commit_protocol::PrewriteEncounterLockPolicy,
    ) {
    }

    /// Go `SetOptionsBeforeCommit`'s `kv.CommitTSUpperBoundCheck`: the
    /// commit fails on a commit ts the check refuses. A tier with no commit
    /// ts commits unchecked.
    fn set_commit_ts_upper_bound_check(
        &mut self,
        _check: tidb_store_driver_txn::session_commit_protocol::CommitTsUpperBoundCheck,
    ) {
    }

    /// One statement's read handle. Dropping it ends the statement, never the
    /// transaction.
    fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, String>;

    /// [`Self::snapshot`] told whether the statement it serves takes LOCKS --
    /// Go's `e.lock`, the gate on the pessimistic lock cache
    /// (`pkg/executor/point_get.go:677`). Defaults to the non-locking
    /// snapshot so a tier that holds no lock cache is unaffected.
    fn snapshot_for(&self, _locking: bool) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.snapshot()
    }

    /// Publishes the staged writes at the transaction's own start timestamp and
    /// empties the buffer.
    ///
    /// The error is the client-visible one: a transaction whose prewrite lost
    /// the race against a newer commit reports 9007, as Go's does. The value
    /// is Go `CommitTS()`: 0 when the commit wrote nothing.
    fn commit(self: Box<Self>, buffer: &MutationBuffer) -> Result<u64, SqlQueryError>;

    /// Ends the transaction without publishing anything.
    fn rollback(self: Box<Self>) -> Result<(), String>;

    /// Whether this transaction locks per statement (Go's pessimistic mode).
    /// The default is the optimistic answer, which every mock and the
    /// optimistic transaction share.
    fn is_pessimistic(&self) -> bool {
        false
    }

    /// Go `TransactionContext.forUpdateTS`: the pessimistic transaction's
    /// current for-update timestamp. Zero (the optimistic answer) defers to
    /// the start timestamp in `GetForUpdateTS`.
    fn for_update_ts(&self) -> u64 {
        0
    }

    /// Go `txn.SetOption(kv.SnapshotTS, ts)` / `TxnCtx.SetForUpdateTS`: the
    /// for-update timestamp the provider fetched (`updateForUpdateTS`),
    /// which a retried statement reads and locks at.
    fn set_for_update_ts(&self, _timestamp: u64) -> Result<(), String> {
        Err("only a pessimistic transaction advances its for-update timestamp".to_owned())
    }

    /// Go `txn.SetOption(kv.SnapshotTS, ts)` of a READ COMMITTED statement:
    /// its reads ask the store again, at whatever timestamp.
    fn reset_statement_reads(&self) {}

    /// Go `KVTxn.RetryFairLocking` (`OnStmtRetry` in fair-locking mode).
    fn retry_fair_locking(&self) -> Result<(), String> {
        Ok(())
    }

    /// A pessimistic statement handle whose for-update timestamp its first
    /// read or lock asks `source` for (the provider's `getForUpdateTs`).
    fn deferred_statement_snapshot(
        &self,
        _locking: bool,
        _source: ForUpdateTsSource,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        Err("only a pessimistic transaction reads at a statement timestamp".to_owned())
    }

    /// The outcome of a lock the running statement took during execution
    /// (Go `PointGetExecutor.getAndLock`) when the statement failed on it.
    fn take_statement_lock_failure(
        &self,
    ) -> Option<tidb_store_driver_txn::cluster_table_storage::StatementLockFailure> {
        None
    }

    /// A read handle at an explicit statement timestamp -- the pessimistic
    /// retry's advanced `for_update_ts`. Only a pessimistic transaction can
    /// serve one.
    fn snapshot_at(&self, _read_ts: u64) -> Result<Box<dyn ClusterSnapshot>, String> {
        Err("only a pessimistic transaction reads at a statement timestamp".to_owned())
    }

    /// [`Self::snapshot_at`] told whether the statement takes locks.
    fn snapshot_at_for(
        &self,
        read_ts: u64,
        _locking: bool,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.snapshot_at(read_ts)
    }

    /// Go `txn.LockKeys(ctx, lockCtx, keys)` of the statement's lock step
    /// (`handlePessimisticDML`, with the lazy INSERT assertions Go carries
    /// from `MemBuffer` into `KVTxn.LockKeys`; a foreign-key check's shared
    /// keys under `lockCtx.InShareMode`), reporting the session layer's next
    /// move.
    fn lock_keys(
        &self,
        _lock_ctx: &mut tidb_kv::LockCtx,
        _keys: &[tidb_kv::Key],
        _duplicate_hints: tidb_store_driver_txn::cluster_storage::TableInfoCache,
    ) -> Result<LockKeysOutcome, String> {
        Err("only a pessimistic transaction locks statement keys".to_owned())
    }

    /// Releases the locks a FAILED statement accumulated across its retry
    /// rounds -- Go `OnPessimisticStmtEnd(isSuccessful=false)` ->
    /// `CancelFairLocking`. The optimistic default holds no locks and
    /// releases nothing.
    fn finish_pessimistic_statement(&self, _successful: bool) -> Result<(), String> {
        Ok(())
    }

    /// Go `OnPessimisticStmtStart` -> `StartFairLocking`: whether this
    /// statement's locks are taken fairly. The optimistic default locks
    /// nothing.
    fn set_fair_locking(&self, _enabled: bool) {}

    /// The transaction's pending timestamp future, which Go's provider
    /// prepares (`prepareTxn`) or replaces by a constant
    /// (`forcePrepareConstStartTS`) until the transaction activates. `None`
    /// for a transaction opened with its future already chosen.
    fn txn_future_preparer(&self) -> Option<Arc<dyn TxnFuturePreparer>> {
        None
    }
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
    fn prepare_txn(&self) -> Result<(), String>;

    /// Go `forcePrepareConstStartTS`: the transaction activates at `ts`
    /// (`sessiontxn.ConstantFuture`) without asking for a timestamp; a
    /// future already requested is dropped.
    ///
    /// # Errors
    ///
    /// Go's "cannot force prepare const start ts because txn is active".
    fn force_prepare_const_start_ts(&self, ts: u64) -> Result<(), String>;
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
    ) -> Result<(), String> {
        let _ = pipelined;
        self.prepare_txn()
    }
}

/// The transaction Go's `ActivateTxn` begins over
/// `ConstantFuture(math.MaxUint64)` for an autocommit point get
/// (`AdviseOptimizeWithPlan`): read-only, valid at `u64::MAX`, its one read
/// the latest committed version
/// ([`ClusterTransactions::open_max_ts_snapshot`]).
pub struct MaxTsReadTransaction {
    transactions: Arc<dyn ClusterTransactions>,
    resource_group: Mutex<std::borrow::Cow<'static, str>>,
    opened_at: std::time::Instant,
    statements: std::sync::atomic::AtomicU64,
}

impl MaxTsReadTransaction {
    /// The transaction, reading through `transactions` as `resource_group`.
    #[must_use]
    pub fn new(transactions: Arc<dyn ClusterTransactions>, resource_group: std::borrow::Cow<'static, str>) -> Self {
        Self {
            transactions,
            resource_group: Mutex::new(resource_group),
            opened_at: std::time::Instant::now(),
            statements: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

impl fmt::Debug for MaxTsReadTransaction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("MaxTsReadTransaction").finish_non_exhaustive()
    }
}

impl OpenClusterTransaction for MaxTsReadTransaction {
    fn start_ts(&self) -> u64 {
        u64::MAX
    }

    fn opened_at(&self) -> std::time::Instant {
        self.opened_at
    }

    fn statement_count(&self) -> u64 {
        self.statements.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn note_statement(&self) {
        self.statements.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn set_resource_group_name(&self, name: &str) -> Result<(), String> {
        *self.resource_group.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            tidb_kv::resource_group_name_cow(name);
        Ok(())
    }

    fn set_statement_assertion_level(&self, _level: tidb_proto::KvrpcAssertionLevel) -> Result<(), String> {
        Ok(())
    }

    fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, String> {
        let resource_group = self
            .resource_group
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        self.transactions.open_max_ts_snapshot(&resource_group)
    }

    // Go commits a read-only transaction without reaching the store.
    fn is_read_only(&self) -> bool {
        true
    }

    fn commit(self: Box<Self>, _buffer: &MutationBuffer) -> Result<u64, SqlQueryError> {
        Ok(0)
    }

    fn rollback(self: Box<Self>) -> Result<(), String> {
        Ok(())
    }
}

/// The timestamp one autocommit statement is at: written when the first read
/// waits for its prepared snapshot, read back by statement publication.
///
/// The two halves cannot share the read transaction itself, because the read
/// handle is unbound and dropped before the publication is decided — that
/// ordering is what keeps a read transaction from outliving its statement. So
/// the *number* outlives the handle, and this is where it lives.
///
/// `None` after the statement means it never read a cluster row. That is a
/// real, distinct case, not a missing value: an `INSERT ... VALUES` with no
/// read has nothing a racing commit could have made stale, so its publication
/// takes a fresh timestamp and is correct doing so.
///
/// A statement that read at the max-ts shortcut records `u64::MAX`, which is
/// not a timestamp; [`TikvStorage::begin_at`] refuses it,
/// so such a statement fails closed instead of publishing anywhere.
///
/// One reference count, whatever it carries: the statement, its transaction
/// manager and its pending transaction each hold it.
#[derive(Clone, Debug, Default)]
pub struct StatementReadTs(Arc<StatementReadTsState>);

#[derive(Debug, Default)]
struct StatementReadTsState {
    /// Zero, which no transaction starts at, is "never read".
    value: std::sync::atomic::AtomicU64,
    current_tso: tidb_exprctx::CurrentTso,
    /// Told the read timestamp as it is taken.
    observer: Option<tidb_sessmgr::ProcessTransactionObserver>,
    /// Where the open records Go's `DurationWaitTS`.
    phase_durations: Option<tidb_variable::phase_durations::SessionPhaseDurations>,
}

impl StatementReadTs {
    /// A statement's read timestamp, published to `current_tso` and the
    /// process `observer`; the wait for it goes to `phase_durations`.
    pub fn new(
        current_tso: tidb_exprctx::CurrentTso,
        observer: Option<tidb_sessmgr::ProcessTransactionObserver>,
        phase_durations: Option<tidb_variable::phase_durations::SessionPhaseDurations>,
    ) -> Self {
        Self(Arc::new(StatementReadTsState {
            value: 0.into(),
            current_tso,
            observer,
            phase_durations,
        }))
    }

    /// Go `LazyTxn.Wait`'s deferred `DurationWaitTS = time.Since(begin)`: the
    /// pending transaction became valid after `waited`.
    pub fn record_wait_ts(&self, waited: Duration) {
        if let Some(phase_durations) = &self.0.phase_durations {
            phase_durations.set_duration_wait_ts(waited);
        }
    }

    /// The statement's transaction is valid at `start_ts`.
    pub fn record(&self, start_ts: u64) {
        self.0.value.store(start_ts, std::sync::atomic::Ordering::SeqCst);
        self.0.current_tso.publish(start_ts);
        if let Some(observer) = &self.0.observer {
            observer.activated(start_ts);
        }
    }

    /// Go `ActivateTxn` over `forcePrepareConstStartTS(ts)`: the statement's
    /// transaction is valid at the constant start timestamp `ts` without
    /// waiting for one (an autocommit point get's `math.MaxUint64`).
    pub fn activate_const_start_ts(&self, ts: u64) {
        self.record(ts);
    }

    /// The timestamp the statement read at, or `None` if it never read.
    pub fn get(&self) -> Option<u64> {
        Some(self.0.value.load(std::sync::atomic::Ordering::SeqCst)).filter(|ts| *ts != 0)
    }
}

/// The production transaction tier: real read-only transactions and the
/// optimistic 2PC, both over the node's one process authority.
pub struct RealClusterTransactions<S = tikv_client::PdRpcClient>
where
    S: StoreClient,
{
    opener: Arc<TikvStorage<S>>,
    timeout: Duration,
    /// The opener stamped with each resource group already seen. Go keeps
    /// the group name on the request context; the Rust opener carries it,
    /// so every statement used to clone the whole opener for its group. A
    /// session's group rarely changes, so the stamped clone is kept and
    /// shared. Bounded by the number of distinct groups this node serves.
    group_openers: Arc<arc_swap::ArcSwap<Vec<GroupOpener<S>>>>,
}

/// One resource group's stamped opener; see `RealClusterTransactions::group_openers`.
type GroupOpener<S> = (Arc<str>, Arc<TikvStorage<S>>);

struct RealPendingSnapshot<S>(PreparedStatementSnapshot<S>)
where
    S: StoreClient;

impl<S> PendingClusterSnapshot for RealPendingSnapshot<S>
where
    S: StoreClient,
{
    fn wait(self: Box<Self>) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.0
            .wait()
            .map(|snapshot| Box::new(snapshot) as Box<dyn ClusterSnapshot>)
            .map_err(|error| error.to_string())
    }
}

impl<S> RealClusterTransactions<S>
where
    S: StoreClient,
{
    /// Binds the tier to an already-connected authority's write capability.
    #[must_use]
    pub fn new(opener: TikvStorage<S>, timeout: Duration) -> Self {
        Self {
            opener: Arc::new(opener),
            timeout,
            group_openers: Arc::new(arc_swap::ArcSwap::from_pointee(Vec::new())),
        }
    }

    fn opener_for_resource_group(
        &self,
        resource_group: &str,
    ) -> Arc<TikvStorage<S>> {
        // Read by every statement without a lock; a new group's opener is
        // published copy-on-write (groups are few and long-lived).
        let find = |cached: &[GroupOpener<S>]| {
            cached
                .iter()
                .find(|(name, _)| name.as_ref() == resource_group)
                .map(|(_, opener)| Arc::clone(opener))
        };
        if let Some(opener) = find(&self.group_openers.load()) {
            return opener;
        }
        let name = Arc::<str>::from(resource_group);
        let opener = Arc::new(
            self.opener
                .as_ref()
                .clone()
                .with_resource_group_name(Arc::clone(&name)),
        );
        let mut published = Arc::clone(&opener);
        self.group_openers.rcu(|cached| {
            // A racing statement may have published this group first: every
            // statement of the group then shares that opener.
            if let Some(existing) = find(cached) {
                published = existing;
                return Arc::clone(cached);
            }
            published = Arc::clone(&opener);
            let mut next = Vec::with_capacity(cached.len() + 1);
            next.extend(cached.iter().cloned());
            next.push((Arc::clone(&name), Arc::clone(&opener)));
            Arc::new(next)
        });
        published
    }
}

/// [`PendingClusterTransaction`] over one real opener: the timestamp future
/// dispatched at statement start, opened as an optimistic or pessimistic
/// session transaction when first needed.
struct PendingSessionTransaction<S>
where
    S: StoreClient,
{
    opener: Arc<TikvStorage<S>>,
    start_ts: StartTsFuture,
    pessimistic: bool,
    fair_locking: bool,
    /// A stale read's transaction opens read-only.
    read_only: bool,
    /// Go `txnFuture.pipelined` with its `PipelinedDMLConfig`.
    pipelined: Option<tikv_client::PipelinedTxnOptions>,
    options: SessionTransactionOptions,
}

/// The future a pending transaction's start timestamp comes from: the
/// oracle's, or Go `sessiontxn.ConstantFuture` (a stale read's as-of
/// timestamp).
enum StartTsFuture {
    Oracle(tidb_kv::driver::tikv_store::StoreTimestampFuture),
    Constant(u64),
}

impl StartTsFuture {
    fn wait(self) -> Result<u64, String> {
        match self {
            Self::Oracle(future) => future.wait(),
            Self::Constant(ts) => Ok(ts),
        }
    }
}

impl<S> PendingClusterTransaction for PendingSessionTransaction<S>
where
    S: StoreClient + Send + Sync + 'static,
{
    fn wait(self: Box<Self>) -> Result<Box<dyn OpenClusterTransaction>, String> {
        let options = self.options;
        let start_ts = match self.start_ts.wait() {
            Ok(start_ts) => start_ts,
            Err(error) => {
                // Go `txnFuture.wait` (`pkg/session/txn.go:702-713`): a
                // failed timestamp future is logged and the transaction is
                // opened on a fresh synchronous timestamp instead of failing
                // the statement (only unistore propagates the error).
                tidb_logutil::bg_logger().warn(
                    "wait tso failed",
                    &[tidb_log::Field::new(
                        "error",
                        tidb_log::Value::Str(error.to_string()),
                    )],
                );
                return if self.pessimistic {
                    SessionTransaction::begin_pessimistic(self.opener, options)
                        .map(|transaction| {
                            transaction.set_fair_locking(self.fair_locking);
                            Box::new(transaction) as Box<dyn OpenClusterTransaction>
                        })
                        .map_err(|error| error.to_string())
                } else {
                    SessionTransaction::begin(self.opener, options)
                        .map(|transaction| Box::new(transaction) as Box<dyn OpenClusterTransaction>)
                        .map_err(|error| error.to_string())
                };
            }
        };
        if self.pessimistic {
            // Go `decideTxnMode`: the retry of a conflicted autocommit DML is
            // pessimistic, so it waits on the row instead of failing again.
            SessionTransaction::begin_pessimistic_at(self.opener, start_ts, options)
                .map(|transaction| {
                    // Go `OnPessimisticStmtStart` -> `StartFairLocking`, gated on
                    // the session's `@@tidb_pessimistic_txn_fair_locking`.
                    transaction.set_fair_locking(self.fair_locking);
                    Box::new(transaction) as Box<dyn OpenClusterTransaction>
                })
                .map_err(|error| error.to_string())
        } else if let Some(pipelined) = self.pipelined {
            SessionTransaction::begin_pipelined_at(self.opener, start_ts, options, pipelined)
                .map(|transaction| Box::new(transaction) as Box<dyn OpenClusterTransaction>)
                .map_err(|error| error.to_string())
        } else if self.read_only {
            SessionTransaction::begin_read_only_at(self.opener, start_ts, options)
                .map(|transaction| Box::new(transaction) as Box<dyn OpenClusterTransaction>)
                .map_err(|error| error.to_string())
        } else {
            SessionTransaction::begin_at(self.opener, start_ts, options)
                .map(|transaction| Box::new(transaction) as Box<dyn OpenClusterTransaction>)
                .map_err(|error| error.to_string())
        }
    }
}

impl<S> ClusterTransactions for RealClusterTransactions<S>
where
    S: StoreClient,
{
    fn for_session(&self) -> Option<Arc<dyn ClusterTransactions>> {
        Some(Arc::new(Self {
            opener: Arc::new(TikvStorage::clone(&self.opener)),
            timeout: self.timeout,
            group_openers: Arc::new(arc_swap::ArcSwap::from_pointee(Vec::new())),
        }))
    }

    /// Go `kv.Storage.GetCodec().GetKeyspaceID` from the opened store.
    fn keyspace_id(&self) -> u32 {
        self.opener.store().store().keyspace().context_keyspace_id().unwrap_or(u32::MAX)
    }
    /// Go `kv.Storage.GetKeyspace` from the opened store.
    fn store_keyspace(&self) -> String {
        self.opener.store().get_keyspace().to_owned()
    }
    fn kv_storage(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {self.opener.clone()}
    fn fresh_timestamp(&self) -> Result<u64, String> {
        self.opener.store().get_timestamp_async().wait()
    }

    fn timestamp_future(&self) -> TimestampFuture {
        let future = self.opener.store().get_timestamp_async();
        Box::new(move || future.wait())
    }

    fn external_timestamp(&self, value: Option<u64>) -> Result<u64, String> {
        self.opener.store().external_timestamp(value)
    }

    fn ingest_parameter(&self, param: tidb_ingestor_ingestctrl::rate_limiter_param::IngestParam, value: Option<f64>) -> Result<Option<f64>, String> {
        use tidb_store_driver_txn::meta_txn::{MetaTxnStorage, MetaTxnError};
        let mut storage = MetaTxnStorage::new(&self.opener, self.timeout);
        let mut result = None;
        tidb_kv::run_in_new_txn(&tidb_kv::RunInNewTxnContext::default(), &mut storage, value.is_some(), |transaction| {
            let m = tidb_meta::transaction::Mutator::new(&mut *transaction);
            if let Some(value) = value { param.set(&m, value).map_err(MetaTxnError::from)?; }
            else { result = param.get(&m).map_err(MetaTxnError::from)?; }
            Ok(())
        }).map_err(|error| error.to_string())?;
        Ok(result)
    }

    fn initialize_ingest_parameters(&self) -> Result<(), String> {
        use tidb_store_driver_txn::meta_txn::{MetaTxnStorage, MetaTxnError};
        let mut storage = MetaTxnStorage::new(&self.opener, self.timeout);
        // Go `kv.RunInNewTxn(ctx, ...)` under `initDistTaskLoop`'s
        // `kv.WithInternalSourceType(context.Background(), kv.InternalDistTask)`.
        let context = tidb_kv::RunInNewTxnContext {
            request_source: Some(tidb_kv::RequestSource {
                internal: true,
                source_type: std::borrow::Cow::Borrowed(tidb_kv::INTERNAL_DIST_TASK),
                explicit_source_type: String::new(),
            }),
        };
        tidb_kv::run_in_new_txn(&context, &mut storage, true, |transaction| {
            tidb_ingestor_ingestctrl::rate_limiter_param::initialize_rate_limiter_param(&tidb_meta::transaction::Mutator::new(&mut *transaction)).map_err(MetaTxnError::from)
        }).map_err(|error| error.to_string())
    }

    fn min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.opener.store().get_min_safe_ts(txn_scope)
    }

    fn stale_timestamp(&self) -> Result<u64, String> {
        self.opener.store().get_stale_timestamp()
    }

    fn record_region_stats(
        &self,
        ctx: &tidb_gocontext::Context,
        table_id: i64,
    ) -> Result<Option<tidb_pdhelper::RegionCountStats>, String> {
        let store = self.opener.store();
        let Some(pd_http_client) = store.pd_http_client() else {
            return Ok(None);
        };
        store
            .block_on(tidb_pdhelper::load_record_region_stats(
                ctx,
                &pd_http_client,
                table_id,
                self.timeout,
            ))
            .map(Some)
    }

    fn get_tiflash_system_table(
        &self,
        address: &str,
        sql: &str,
        timeout: std::time::Duration,
    ) -> Result<Vec<u8>, String> {
        self.opener.store().get_tiflash_system_table(address, sql, timeout)
    }

    fn get_gc_state(&self) -> Result<tidb_kv::driver::tikv_store::GcState, String> {
        self.opener.store().get_gc_state()
    }

    fn dxf_daemon_store(&self, keyspace: &str) -> Option<Arc<dyn tidb_dxf_scheduler::DaemonStore>> {
        Some(Arc::new(RealDaemonStore { opener: Arc::clone(&self.opener), keyspace: keyspace.to_owned() }))
    }

    fn load_keyspace(&self, keyspace: &str) -> Result<(), String> {
        let store = self.opener.store();
        let pd = store.store().pd_client();
        store.block_on(async move { tikv_client::PdClient::load_keyspace(pd.as_ref(), keyspace).await })
            .map(|_| ()).map_err(|error| error.to_string())
    }


    /// Go `infoschema_reader.go`'s `DATA_LOCK_WAITS` source: the store's
    /// `GetLockWaits` plus its lock resolver's `Resolving()`.
    fn lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        let store = self.opener.store();
        let mut result = store.get_lock_waits()?;
        let skip_resolving_locks =
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/dataLockWaitsSkipResolvingLocks").is_some();
        if skip_resolving_locks {
            return Ok(result);
        }
        result.extend(store.resolving_locks().into_iter().map(|lock| {
            tidb_proto::KvrpcWaitForEntry {
                txn: lock.txn_id,
                wait_for_txn: lock.lock_txn_id,
                key: lock.key,
                ..tidb_proto::KvrpcWaitForEntry::default()
            }
        }));
        Ok(result)
    }

    fn prepare_snapshot(
        &self,
        resource_group: &str,
        low_resolution: bool,
    ) -> Result<Box<dyn PendingClusterSnapshot>, String> {
        StatementSnapshot::prepare(
            self.opener_for_resource_group(resource_group),
            low_resolution,
        )
            .map(|snapshot| {
                Box::new(RealPendingSnapshot(snapshot)) as Box<dyn PendingClusterSnapshot>
            })
            .map_err(|error| error.to_string())
    }

    fn open_snapshot_at(
        &self,
        read_ts: u64,
        resource_group: &str,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        // Validate against this store's timestamp authority before opening any history.
        // Native reads retain their ordinary GC visibility check.
        let current = self.open_snapshot(resource_group)?;
        let current_ts = current.start_ts();
        drop(current);
        if read_ts > current_ts {
            return Err(format!("cannot set read timestamp to a future time, readTS: {read_ts}, currentTS: {current_ts}"));
        }
        StatementSnapshot::open_at(
            self.opener_for_resource_group(resource_group),
            read_ts,
        )
        .map(|snapshot| Box::new(snapshot) as Box<dyn ClusterSnapshot>)
        .map_err(|error| error.to_string())
    }

    fn open_snapshot(&self, resource_group: &str) -> Result<Box<dyn ClusterSnapshot>, String> {
        StatementSnapshot::open(self.opener_for_resource_group(resource_group))
            .map(|snapshot| Box::new(snapshot) as Box<dyn ClusterSnapshot>)
            .map_err(|error| error.to_string())
    }

    fn open_max_ts_snapshot(
        &self,
        resource_group: &str,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        Ok(Box::new(MaxTsSnapshot::new(
            self.opener_for_resource_group(resource_group),
        )))
    }

    fn prepare_autocommit_txn(
        &self,
        resource_group: &str,
        pessimistic: bool,
        fair_locking: bool,
        low_resolution: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn PendingClusterTransaction>, String> {
        let opener = self.opener_for_resource_group(resource_group);
        let start_ts = opener
            .prepare_read_only_start_ts(low_resolution)
            .map_err(|error| error.to_string())?;
        Ok(Box::new(PendingSessionTransaction {
            opener,
            start_ts: StartTsFuture::Oracle(start_ts),
            pessimistic,
            fair_locking,
            read_only: false,
            pipelined,
            options,
        }))
    }

    fn prepare_stale_read(
        &self,
        ts: u64,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn PendingClusterTransaction>, String> {
        Ok(Box::new(PendingSessionTransaction {
            opener: self.opener_for_resource_group(resource_group),
            start_ts: StartTsFuture::Constant(ts),
            pessimistic: false,
            fair_locking: false,
            read_only: true,
            pipelined: None,
            options,
        }))
    }

    fn commit_optimistic_mutations(
        &self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
        read_ts: u64,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<(), SqlQueryError> {
        if mutations.is_empty() {
            return Ok(());
        }
        let mut transaction = self
            .opener_for_resource_group(resource_group)
            .begin_at(read_ts)
            .map_err(|error| SqlQueryError::unknown(error.to_string()))?;
        options.apply(&mut transaction);
        // The statement's writes go into the MemBuffer, then Go `Commit`.
        let committed = match transaction.stage_mutations(mutations) {
            Ok(()) => transaction.commit(&tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout).0),
            Err(error) => Err(error),
        };
        committed.map(|_| ()).map_err(|error| {
            sql_error(tidb_store_driver_txn::cluster_table_storage::commit_sql_error(&*error))
        })
    }

    fn begin(
        &self,
        pessimistic: bool,
        fair_locking: bool,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn OpenClusterTransaction>, String> {
        let opener = self.opener_for_resource_group(resource_group);
        let transaction = if pessimistic {
            SessionTransaction::begin_pessimistic(opener, options).map(
                |transaction| {
                    // Go `OnPessimisticStmtStart` -> `KVTxn.StartFairLocking`,
                    // gated on the session's `@@tidb_pessimistic_txn_fair_locking`.
                    transaction.set_fair_locking(fair_locking);
                    transaction
                },
            )
        } else {
            SessionTransaction::begin(opener, options)
        };
        transaction
            .map(|transaction| Box::new(transaction) as Box<dyn OpenClusterTransaction>)
            .map_err(|error| error.to_string())
    }
}

impl<S> OpenClusterTransaction for SessionTransaction<S>
where
    S: StoreClient,
{
    fn pessimistic_lock_cache(&self) -> Option<std::sync::Arc<tidb_kv::pessimistic_lock_cache::PessimisticLockCache>> {
        Some(std::sync::Arc::clone(SessionTransaction::pessimistic_lock_cache(self)))
    }

    fn bind_mutation_buffer(&self, buffer: &MutationBuffer) {
        SessionTransaction::bind_mutation_buffer(self, buffer);
    }

    fn set_request_source(&self, source: &tidb_kv::RequestSource) {
        SessionTransaction::set_request_source(self, source);
    }

    fn start_ts(&self) -> u64 {
        SessionTransaction::start_ts(self)
    }

    fn opened_at(&self) -> std::time::Instant {
        // The exec type's INHERENT method (fields take precedence in method
        // position, and the inherent method terminates the dispatch chain
        // that the trait-method path form would recurse into).
        SessionTransaction::opened_at(self)
    }

    fn statement_count(&self) -> u64 {
        SessionTransaction::statement_count(self)
    }

    fn note_statement(&self) {
        SessionTransaction::note_statement(self)
    }

    fn set_resource_group_name(&self, name: &str) -> Result<(), String> {
        SessionTransaction::set_resource_group_name(self, name).map_err(|error| error.to_string())
    }

    fn set_statement_assertion_level(
        &self,
        level: tidb_proto::KvrpcAssertionLevel,
    ) -> Result<(), String> {
        SessionTransaction::set_statement_assertion_level(self, level)
            .map_err(|error| error.to_string())
    }

    fn set_schema_lease_checker(&mut self, checker: Arc<dyn SchemaLeaseChecker>) {
        SessionTransaction::set_schema_lease_checker(self, checker);
    }

    fn set_txn_source(&mut self, source: u64) {
        SessionTransaction::set_txn_source(self, source);
    }

    fn set_prewrite_encounter_lock_policy(
        &mut self,
        policy: tidb_store_driver_txn::session_commit_protocol::PrewriteEncounterLockPolicy,
    ) {
        SessionTransaction::set_prewrite_encounter_lock_policy(self, policy);
    }

    fn set_commit_ts_upper_bound_check(
        &mut self,
        check: tidb_store_driver_txn::session_commit_protocol::CommitTsUpperBoundCheck,
    ) {
        SessionTransaction::set_commit_ts_upper_bound_check(self, check);
    }

    fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, String> {
        SessionTransaction::snapshot(self).map_err(|error| error.to_string())
    }

    fn snapshot_for(&self, locking: bool) -> Result<Box<dyn ClusterSnapshot>, String> {
        SessionTransaction::snapshot_for(self, locking).map_err(|error| error.to_string())
    }

    fn commit(self: Box<Self>, buffer: &MutationBuffer) -> Result<u64, SqlQueryError> {
        SessionTransaction::commit(*self, buffer).map_err(sql_error)
    }

    fn rollback(self: Box<Self>) -> Result<(), String> {
        SessionTransaction::rollback(*self)
    }

    fn is_pessimistic(&self) -> bool {
        SessionTransaction::is_pessimistic(self)
    }

    fn for_update_ts(&self) -> u64 {
        SessionTransaction::for_update_ts(self)
    }

    fn set_for_update_ts(&self, timestamp: u64) -> Result<(), String> {
        SessionTransaction::set_for_update_ts(self, timestamp).map_err(|error| error.to_string())
    }

    fn reset_statement_reads(&self) {
        SessionTransaction::reset_statement_reads(self);
    }

    fn retry_fair_locking(&self) -> Result<(), String> {
        SessionTransaction::retry_fair_locking(self).map_err(|error| error.to_string())
    }

    fn deferred_statement_snapshot(
        &self,
        locking: bool,
        source: ForUpdateTsSource,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        SessionTransaction::deferred_statement_snapshot(self, locking, source)
            .map_err(|error| error.to_string())
    }

    fn take_statement_lock_failure(
        &self,
    ) -> Option<tidb_store_driver_txn::cluster_table_storage::StatementLockFailure> {
        SessionTransaction::take_statement_lock_failure(self)
    }

    fn snapshot_at(&self, read_ts: u64) -> Result<Box<dyn ClusterSnapshot>, String> {
        SessionTransaction::snapshot_at(self, read_ts).map_err(|error| error.to_string())
    }

    fn snapshot_at_for(
        &self,
        read_ts: u64,
        locking: bool,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        SessionTransaction::snapshot_at_for(self, read_ts, locking).map_err(|e| e.to_string())
    }

    fn lock_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[tidb_kv::Key],
        duplicate_hints: tidb_store_driver_txn::cluster_storage::TableInfoCache,
    ) -> Result<LockKeysOutcome, String> {
        SessionTransaction::lock_keys(self, lock_ctx, keys, duplicate_hints).map_err(|error| error.to_string())
    }

    fn finish_pessimistic_statement(&self, successful: bool) -> Result<(), String> {
        SessionTransaction::finish_statement(self, successful).map_err(|error| error.to_string())
    }

    fn set_fair_locking(&self, enabled: bool) {
        SessionTransaction::set_fair_locking(self, enabled);
    }
}

#[cfg(test)]
mod write_conflict_rewrite_tests {
    use tidb_tablecodec::table_key::{
        encode_index_seek_key, encode_row_key_with_handle, hex, RecordHandle,
    };
    use tidb_store_driver_txn::txn_error::{new_write_conflict_args, pretty_write_key};
    use tidb_kv::driver::transaction_error::{RedactArg, Redaction, WriteConflict};

    use super::try_replace_write_conflict_error;
    use tidb_store_driver_error::sql_query_error::SqlQueryError;

    /// The commit error `sql_error` hands the session for one conflict.
    fn commit_error(key: &[u8], primary: &[u8], redaction: Redaction) -> SqlQueryError {
        let args = new_write_conflict_args(
            &WriteConflict {
                start_ts: 10,
                conflict_ts: 11,
                conflict_commit_ts: 12,
                key: key.to_vec(),
                primary: primary.to_vec(),
                reason: "Optimistic".to_owned(),
            },
            redaction,
        );
        SqlQueryError {
            write_conflict: Some(Box::new(args.clone())),
            ..SqlQueryError::from(tidb_terror::MysqlError::from_terror(
                &tidb_kv::kv_errors::ERR_WRITE_CONFLICT.gen_with_stack(args.message()),
            ))
        }
    }

    /// Table 28 is `acc2.t`, table 29 has lost its schema, and nothing else
    /// exists: Go's `is.TableByID` followed by `infoschema.SchemaByTable`.
    fn tables(table_id: i64) -> Option<(Option<String>, String)> {
        match table_id {
            28 => Some((Some("acc2".to_owned()), "t".to_owned())),
            29 => Some((None, "orphan".to_owned())),
            _ => None,
        }
    }

    #[test]
    fn record_and_index_keys_gain_their_table_names() {
        let record = encode_row_key_with_handle(28, &RecordHandle::Int(20));
        // An index key of table 28 whose one value is the integer 7.
        let index = encode_index_seek_key(28, 2, &[0x03, 0x80, 0, 0, 0, 0, 0, 0, 0x07]);
        let error = try_replace_write_conflict_error(
            commit_error(&index, &record, Redaction::Disabled),
            Redaction::Disabled,
            tables,
        );
        let (_, index_rest) = pretty_write_key(&index);
        assert!(
            index_rest.starts_with(", indexID=2, indexValues={"),
            "{index_rest}"
        );
        assert_eq!(error.code, 9007);
        assert_eq!(
            error.message,
            format!(
                "Write conflict, txnStartTS=10, conflictStartTS=11, conflictCommitTS=12, \
                 key={{tableID=28, tableName=acc2.t{index_rest}, originalKey={}, \
                 primary={{tableID=28, tableName=acc2.t, handle=20}}, originalPrimaryKey={}, \
                 reason=Optimistic [try again later]",
                hex(&index),
                hex(&record)
            )
        );
        let args = error
            .write_conflict
            .expect("the arguments stay with the error");
        assert_eq!(
            args.key_table_id,
            RedactArg::Str("{tableID=28, tableName=acc2.t".to_owned())
        );
    }

    #[test]
    fn tables_the_infoschema_cannot_name_use_go_s_fallbacks() {
        let missing = encode_row_key_with_handle(404, &RecordHandle::Int(1));
        let orphan = encode_row_key_with_handle(29, &RecordHandle::Int(2));
        let error = try_replace_write_conflict_error(
            commit_error(&missing, &orphan, Redaction::Disabled),
            Redaction::Disabled,
            tables,
        );
        assert!(
            error
                .message
                .contains("key={tableID=404, tableName=unknown, handle=1}, originalKey="),
            "{}",
            error.message
        );
        assert!(
            error.message.contains(
                "primary={tableID=29, tableName=unknown.orphan, handle=2}, originalPrimaryKey="
            ),
            "{}",
            error.message
        );
    }

    #[test]
    fn keys_without_a_table_id_are_left_alone() {
        let raw = b"not a table key".to_vec();
        let before = commit_error(&raw, &raw, Redaction::Disabled);
        let after = try_replace_write_conflict_error(before.clone(), Redaction::Disabled, tables);
        assert_eq!(after, before);
    }

    /// Go returns before touching the error when redaction is `ON`.
    #[test]
    fn redaction_on_skips_the_rewrite() {
        let record = encode_row_key_with_handle(28, &RecordHandle::Int(20));
        let before = commit_error(&record, &record, Redaction::Enabled);
        let after = try_replace_write_conflict_error(before.clone(), Redaction::Enabled, tables);
        assert_eq!(after, before);
        assert_eq!(
            after.message,
            "Write conflict, txnStartTS=10, conflictStartTS=11, conflictCommitTS=12, \
             key=????, reason=Optimistic [try again later]"
        );
    }

    /// Under `MARKER` the key arguments are Go `*redactFormatter`s, not
    /// strings, so no table is named, and `FastGenByArgs` marks them again.
    #[test]
    fn redaction_marker_names_no_table_and_marks_again() {
        let record = encode_row_key_with_handle(28, &RecordHandle::Int(20));
        let original = hex(&record);
        let before = commit_error(&record, &record, Redaction::Marker);
        assert_eq!(
            before.message,
            format!(
                "Write conflict, txnStartTS=10, conflictStartTS=11, conflictCommitTS=12, \
                 key=‹{{tableID=28›‹, handle=20}}, originalKey={original}, primary=›\
                 ‹{{tableID=28›‹, handle=20}}, originalPrimaryKey={original}›, \
                 reason=Optimistic [try again later]"
            )
        );
        let after = try_replace_write_conflict_error(before, Redaction::Marker, tables);
        assert_eq!(
            after.message,
            format!(
                "Write conflict, txnStartTS=10, conflictStartTS=11, conflictCommitTS=12, \
                 key=‹‹‹{{tableID=28›››‹‹‹, handle=20}}, originalKey={original}, primary=›››\
                 ‹‹‹{{tableID=28›››‹‹‹, handle=20}}, originalPrimaryKey={original}›››, \
                 reason=Optimistic [try again later]"
            )
        );
    }

    #[test]
    fn errors_without_conflict_arguments_pass_through() {
        let error = SqlQueryError::new(9007, *b"HY000", "Write conflict");
        assert_eq!(
            try_replace_write_conflict_error(error.clone(), Redaction::Disabled, tables),
            error
        );
    }
}

/// Go `kv.Storage` as `kv.RunInNewTxn` reads through it: a fresh snapshot of
/// the cluster, under an empty transaction buffer.
pub struct ClusterKvStorage(pub Arc<dyn ClusterTransactions>);

impl fmt::Debug for ClusterKvStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClusterKvStorage")
    }
}

impl tidb_kv::storage::KvStorage for ClusterKvStorage {
    fn run_in_new_txn(
        &self,
        f: &mut dyn FnMut(u64, &dyn tidb_kv::storage::TableStorage) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        // Go's internal transactions run in the default resource group.
        let snapshot = self.0.open_snapshot("default").map_err(StorageError::Backend)?;
        let start_ts = snapshot.start_ts();
        let snapshot: Arc<dyn ClusterSnapshot> = Arc::from(snapshot);
        let mut storage =
            tidb_store_driver_txn::cluster_storage::ClusterTableStorage::new(MutationBuffer::new(), snapshot);
        f(start_ts, &mut storage)
    }

    fn run_in_new_write_txn(
        &self,
        source_type: &str,
        f: &mut dyn FnMut(u64, &dyn tidb_kv::storage::TableStorage) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let context = tidb_kv::RunInNewTxnContext {
            request_source: Some(tidb_kv::RequestSource {
                internal: true,
                source_type: source_type.to_owned().into(),
                ..tidb_kv::RequestSource::default()
            }),
        };
        tidb_kv::run_in_new_txn(&context, &mut ClusterWriteTxnStorage(Arc::clone(&self.0)), true, |txn| {
            f(txn.start_ts, &mut txn.storage).map_err(ClusterWriteTxnError)
        })
        .map_err(|error| error.0)
    }
}

/// One [`tidb_kv::storage::KvStorage::run_in_new_write_txn`] attempt, Go
/// `RunInNewTxn`'s `store.Begin()`: an open transaction whose MemDB the
/// [`ClusterTableStorage`] writes into and whose snapshot it reads.
struct ClusterWriteTxn {
    transaction: Option<Box<dyn OpenClusterTransaction>>,
    start_ts: u64,
    storage: tidb_store_driver_txn::cluster_storage::ClusterTableStorage,
    request_source: tidb_kv::RequestSource,
}

/// A [`ClusterWriteTxn`] attempt's failure.
#[derive(Debug)]
struct ClusterWriteTxnError(StorageError);

impl fmt::Display for ClusterWriteTxnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for ClusterWriteTxnError {}

impl tidb_kv::NewTxnError for ClusterWriteTxnError {
    /// Go `kv.IsTxnRetryableError`.
    #[allow(non_upper_case_globals)] // Go's constant names
    fn is_retryable(&self) -> bool {
        use tidb_errno::errcode::{ErrTxnRetryable, ErrWriteConflict, ErrWriteConflictInTiDB};
        match &self.0 {
            StorageError::Sql(error) => {
                matches!(error.code, ErrTxnRetryable | ErrWriteConflict | ErrWriteConflictInTiDB)
            }
            _ => false,
        }
    }

    fn txn_retryable() -> Self {
        Self(StorageError::Sql(tidb_terror::MysqlError::from_terror(&tidb_kv::kv_errors::ERR_TXN_RETRYABLE)))
    }

    fn new_error(message: &str) -> Self {
        Self(StorageError::Backend(message.to_owned()))
    }
}

impl tidb_kv::TxnResourceGroup for ClusterWriteTxn {
    fn set_resource_group_name(&mut self, _name: &str) {}
}

impl tidb_kv::NewTxnTransaction for ClusterWriteTxn {
    type Error = ClusterWriteTxnError;

    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn set_option(&mut self, option: tidb_kv::OptionKey, value: tidb_kv::TxnOptionValue) {
        use tidb_kv::{OptionKey, TxnOptionValue};
        match (option, value) {
            (OptionKey::RequestSourceInternal, TxnOptionValue::Bool(internal)) => {
                self.request_source.internal = internal;
            }
            (OptionKey::RequestSourceType, TxnOptionValue::String(source_type)) => {
                self.request_source.source_type = source_type.into();
            }
            (OptionKey::ExplicitRequestSourceType, TxnOptionValue::String(source_type)) => {
                self.request_source.explicit_source_type = source_type;
            }
            (option, value) => unreachable!("RunInNewTxn sets no option {option:?} = {value:?}"),
        }
        if let Some(transaction) = &self.transaction {
            transaction.set_request_source(&self.request_source);
        }
    }

    fn rollback(&mut self) -> Result<(), ClusterWriteTxnError> {
        match self.transaction.take() {
            Some(transaction) => transaction
                .rollback()
                .map_err(|error| ClusterWriteTxnError(StorageError::Backend(error))),
            None => Ok(()),
        }
    }

    fn commit(&mut self) -> Result<(), ClusterWriteTxnError> {
        let transaction = self.transaction.take().ok_or_else(|| {
            ClusterWriteTxnError(StorageError::Backend("the transaction already ended".to_owned()))
        })?;
        transaction
            .commit(&self.storage.buffer())
            .map(|_| ())
            .map_err(|error| ClusterWriteTxnError(StorageError::Sql(error.into())))
    }
}

/// The attempts of [`tidb_kv::storage::KvStorage::run_in_new_write_txn`].
struct ClusterWriteTxnStorage(Arc<dyn ClusterTransactions>);

impl tidb_kv::NewTxnStorage for ClusterWriteTxnStorage {
    type Transaction = ClusterWriteTxn;

    fn keyspace_id(&self) -> u32 {
        self.0.keyspace_id()
    }
    type Error = ClusterWriteTxnError;

    fn begin(&mut self) -> Result<ClusterWriteTxn, ClusterWriteTxnError> {
        // Go's internal transactions run in the default resource group, with
        // `Storage.Begin`'s plain options.
        let transaction = self
            .0
            .begin(
                false,
                false,
                "default",
                SessionTransactionOptions::from(
                    tidb_store_driver_txn::session_commit_protocol::bootstrap_commit_protocol(),
                ),
            )
            .map_err(|error| ClusterWriteTxnError(StorageError::Backend(error)))?;
        let start_ts = transaction.start_ts();
        let buffer = MutationBuffer::new();
        transaction.bind_mutation_buffer(&buffer);
        let snapshot = transaction
            .snapshot()
            .map_err(|error| ClusterWriteTxnError(StorageError::Backend(error)))?;
        let snapshot: Arc<dyn ClusterSnapshot> = Arc::from(snapshot);
        Ok(ClusterWriteTxn {
            transaction: Some(transaction),
            start_ts,
            storage: tidb_store_driver_txn::cluster_storage::ClusterTableStorage::new(buffer, snapshot),
            request_source: tidb_kv::RequestSource::default(),
        })
    }
}

/// Go `kv.Storage` as `kv.RunInNewTxn` writes through it: each attempt is a
/// fresh snapshot whose buffered mutations commit at its timestamp, in the
/// default resource group and with Go `Storage.Begin`'s plain options.
pub struct ClusterNewTxnStorage(pub Arc<dyn ClusterTransactions>);

/// One `ClusterNewTxnStorage` attempt.
pub struct ClusterNewTxn {
    transactions: Arc<dyn ClusterTransactions>,
    start_ts: u64,
    resource_group: String,
    request_source: tidb_kv::RequestSource,
    mutations: Vec<tidb_kv::transaction::BufferMutation>,
}

impl ClusterNewTxn {
    /// Go `kv.Transaction.Delete`.
    ///
    /// # Errors
    ///
    /// The mutation's refusal of `key`.
    pub fn delete(&mut self, key: Vec<u8>) -> Result<(), ClusterNewTxnError> {
        let mutation = tidb_kv::transaction::BufferMutation::delete(key)
            .map_err(|error| ClusterNewTxnError(SqlQueryError::unknown(error.to_string())))?;
        self.mutations.push(mutation);
        Ok(())
    }
}

/// A `ClusterNewTxnStorage` attempt's failure.
#[derive(Debug)]
pub struct ClusterNewTxnError(pub SqlQueryError);

impl fmt::Display for ClusterNewTxnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.message)
    }
}

impl std::error::Error for ClusterNewTxnError {}

impl tidb_kv::NewTxnError for ClusterNewTxnError {
    /// Go `kv.IsTxnRetryableError`.
    #[allow(non_upper_case_globals)] // Go's constant names
    fn is_retryable(&self) -> bool {
        use tidb_errno::errcode::{ErrTxnRetryable, ErrWriteConflict, ErrWriteConflictInTiDB};
        matches!(self.0.code, ErrTxnRetryable | ErrWriteConflict | ErrWriteConflictInTiDB)
    }

    fn txn_retryable() -> Self {
        Self(SqlQueryError::from(tidb_terror::MysqlError::from_terror(&tidb_kv::kv_errors::ERR_TXN_RETRYABLE)))
    }

    fn new_error(message: &str) -> Self {
        Self(SqlQueryError::unknown(message))
    }
}

impl tidb_kv::TxnResourceGroup for ClusterNewTxn {
    fn set_resource_group_name(&mut self, name: &str) {
        name.clone_into(&mut self.resource_group);
    }
}

impl tidb_kv::NewTxnTransaction for ClusterNewTxn {
    type Error = ClusterNewTxnError;

    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn set_option(&mut self, option: tidb_kv::OptionKey, value: tidb_kv::TxnOptionValue) {
        use tidb_kv::{OptionKey, TxnOptionValue};
        match (option, value) {
            (OptionKey::RequestSourceInternal, TxnOptionValue::Bool(internal)) => {
                self.request_source.internal = internal;
            }
            (OptionKey::RequestSourceType, TxnOptionValue::String(source_type)) => {
                self.request_source.source_type = source_type.into();
            }
            (OptionKey::ExplicitRequestSourceType, TxnOptionValue::String(source_type)) => {
                self.request_source.explicit_source_type = source_type;
            }
            (option, value) => unreachable!("RunInNewTxn sets no option {option:?} = {value:?}"),
        }
    }

    fn rollback(&mut self) -> Result<(), ClusterNewTxnError> {
        self.mutations.clear();
        Ok(())
    }

    fn commit(&mut self) -> Result<(), ClusterNewTxnError> {
        let options = SessionTransactionOptions::from(
            tidb_store_driver_txn::session_commit_protocol::bootstrap_commit_protocol(),
        )
        .with_request_source(self.request_source.clone());
        self.transactions
            .commit_optimistic_mutations(std::mem::take(&mut self.mutations), self.start_ts, &self.resource_group, options)
            .map_err(ClusterNewTxnError)
    }
}

impl tidb_kv::NewTxnStorage for ClusterNewTxnStorage {
    type Transaction = ClusterNewTxn;

    fn keyspace_id(&self) -> u32 {
        self.0.keyspace_id()
    }
    type Error = ClusterNewTxnError;

    fn begin(&mut self) -> Result<ClusterNewTxn, ClusterNewTxnError> {
        // Go's internal transactions run in the default resource group.
        let snapshot = self
            .0
            .open_snapshot("default")
            .map_err(|error| ClusterNewTxnError(SqlQueryError::unknown(error)))?;
        Ok(ClusterNewTxn {
            transactions: Arc::clone(&self.0),
            start_ts: snapshot.start_ts(),
            resource_group: "default".to_owned(),
            request_source: tidb_kv::RequestSource::default(),
            mutations: Vec::new(),
        })
    }
}

#[cfg(test)]
mod cluster_new_txn_tests {
    use super::*;
    use tidb_kv::NewTxnError as _;

    /// Go `kv.IsTxnRetryableError`: `RunInNewTxn` retries the retryable
    /// transaction error, the write conflicts and nothing else.
    #[test]
    fn cluster_new_txn_retries_gos_retryable_errors() {
        let error = |code| ClusterNewTxnError(SqlQueryError::new(code, *b"HY000", "e"));
        assert!(error(tidb_errno::errcode::ErrTxnRetryable).is_retryable());
        assert!(error(tidb_errno::errcode::ErrWriteConflict).is_retryable());
        assert!(error(tidb_errno::errcode::ErrWriteConflictInTiDB).is_retryable());
        assert!(!error(tidb_errno::errcode::ErrLockExpire).is_retryable());
        assert!(!error(tidb_errno::errcode::ErrUnknown).is_retryable());
    }
}

/// Go `kv.Storage` (a `tikv.KVStore` with PD) as the DXF owner's daemons
/// read it.
struct RealDaemonStore<S: StoreClient> {
    opener: Arc<TikvStorage<S>>,
    keyspace: String,
}

impl<S: StoreClient> tidb_dxf_scheduler::DaemonStore for RealDaemonStore<S> {
    fn get_keyspace(&self) -> String {
        self.keyspace.clone()
    }

    fn keyspace_id(&self) -> u32 {
        self.opener.store().store().keyspace().context_keyspace_id().unwrap_or(u32::MAX)
    }

    fn pd_client(&self) -> Option<Arc<dyn tidb_dxf_scheduler::DaemonPdClient>> {
        Some(Arc::new(RealDaemonPdClient { opener: Arc::clone(&self.opener) }))
    }
}

/// Go `StorageWithPD.GetPDClient()` as the DXF owner's daemons call it.
struct RealDaemonPdClient<S: StoreClient> {
    opener: Arc<TikvStorage<S>>,
}

impl<S: StoreClient> tidb_dxf_scheduler::DaemonPdClient for RealDaemonPdClient<S> {
    fn load_keyspace_id(&self, _ctx: &tidb_gocontext::Context, name: &str) -> Result<u32, String> {
        let store = self.opener.store();
        let pd = store.store().pd_client();
        let name = name.to_owned();
        store
            .block_on(async move { tikv_client::PdClient::load_keyspace(pd.as_ref(), &name).await })
            // Go `meta.GetId()`: 0 for a meta without an ID.
            .map(|meta| match meta.keyspace {
                Some(tikv_client::proto::keyspacepb::keyspace_meta::Keyspace::Id(id)) => id,
                _ => 0,
            })
            .map_err(|error| error.to_string())
    }

    fn set_gc_barrier(
        &self,
        _ctx: &tidb_gocontext::Context,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: Duration,
    ) -> Result<(), String> {
        let store = self.opener.store();
        let pd = store.store().pd_client();
        let barrier_id = barrier_id.to_owned();
        let ttl_seconds = i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX);
        store
            .block_on(async move {
                tikv_client::PdClient::set_keyspace_gc_barrier(pd, keyspace_id, &barrier_id, barrier_ts, ttl_seconds).await
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}
