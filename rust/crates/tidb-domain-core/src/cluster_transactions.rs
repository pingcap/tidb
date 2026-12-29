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
//! repeatable read, with the rows' values. Either lock's error is the
//! statement's error, and the statement owner acts on it as
//! `handlePessimisticLockError` does: a conflict re-runs the statement
//! at the advanced `for_update_ts`. What the plan did not lock is locked by
//! the owner after the statement, as `handlePessimisticDML` does: the keys it
//! wrote and the matched rows an UPDATE left unchanged, in one request.
//! Ordinary reads keep their transaction snapshot and cannot use the
//! lock-value cache. Read-committed point reads lock only what exists.
//!
//! `LOCK IN SHARE MODE` is Go's own documented no-op and stays one.

pub use tidb_store_driver_txn::cluster_table_storage::ForUpdateTsSource;

use std::fmt;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use tidb_store_driver_txn::transaction::StoreClient;

use tidb_store_driver_txn::cluster_table_storage::{
    classify, MaxTsSnapshot,
    PreparedStatementSnapshot, SessionTransaction, StatementSnapshot,
};
use tidb_terror::MysqlError;
use tidb_store_driver_txn::open_transaction::OpenClusterTransaction;
use tidb_store_driver_txn::transaction::TikvStorage;
use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_kv::storage::StorageError;
use tidb_store_driver_txn::cluster_storage::MutationBuffer;
use tidb_kv::driver::transaction_error::{RedactArg, Redaction};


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
    mut error: MysqlError,
    redaction: Redaction,
    table_by_id: impl Fn(i64) -> Option<(Option<String>, String)>,
) -> MysqlError {
    let Some(args) = error.cause_of::<tidb_kv::driver::transaction_error::WriteConflictArgs>() else {
        return error;
    };
    if redaction == Redaction::Enabled {
        return error;
    }
    let mut args = args.clone();
    if let Some(field) = add_table_name_in_table_id_field(&args.key_table_id, &table_by_id) {
        args.key_table_id = RedactArg::Str(field);
    }
    if let Some(field) = add_table_name_in_table_id_field(&args.primary_table_id, &table_by_id) {
        args.primary_table_id = RedactArg::Str(field);
    }
    let args = args.fast_gen_by_args(redaction);
    error.message = args.message();
    error.with_cause(args)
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

    /// Go `session.store`: the same transaction authority used by this owner.
    fn store(&self) -> &dyn tidb_kv::kv_storage::Storage;
    /// [`Self::store`] for a holder of its own.
    fn kv_storage(&self) -> Arc<dyn tidb_kv::kv_storage::Storage>;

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
    /// `low_resolution` is Go `newOracleFuture`'s `UseLowResolutionTSO`;
    /// `pipelined` is Go `PrepareTSFuture`'s `usePipelinedDmlOrWarn` with the
    /// session's `PipelinedDMLConfig` (`tikv.WithPipelinedTxn`).
    fn prepare_autocommit_txn(
        &self,
        resource_group: &str,
        pessimistic: bool,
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
    ) -> Result<(), MysqlError>;

    /// Opens the one transaction an explicit `BEGIN` holds until `COMMIT` or
    /// `ROLLBACK`. `pessimistic` is the session's `tidb_txn_mode` verdict at
    /// `BEGIN` -- Go's default is pessimistic (`DefTiDBTxnMode`), and the
    /// pessimistic transaction locks per statement instead of first learning
    /// of a conflict at `COMMIT`.
    fn begin(
        &self,
        pessimistic: bool,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn OpenClusterTransaction>, StorageError>;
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
    fn wait(self: Box<Self>) -> Result<Box<dyn OpenClusterTransaction>, StorageError>;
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
}

impl MaxTsReadTransaction {
    /// The transaction, reading through `transactions` as `resource_group`.
    #[must_use]
    pub fn new(transactions: Arc<dyn ClusterTransactions>, resource_group: std::borrow::Cow<'static, str>) -> Self {
        Self {
            transactions,
            resource_group: Mutex::new(resource_group),
            opened_at: std::time::Instant::now(),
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

    fn set_resource_group_name(&self, name: &str) -> Result<(), StorageError> {
        *self.resource_group.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            tidb_kv::resource_group_name_cow(name);
        Ok(())
    }

    fn set_statement_assertion_level(&self, _level: tidb_proto::KvrpcAssertionLevel) -> Result<(), StorageError> {
        Ok(())
    }

    fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, StorageError> {
        let resource_group = self
            .resource_group
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        self.transactions.open_max_ts_snapshot(&resource_group).map_err(StorageError::Backend)
    }

    // Go commits a read-only transaction without reaching the store.
    fn is_read_only(&self) -> bool {
        true
    }

    fn commit(self: Box<Self>, _buffer: &MutationBuffer) -> Result<u64, MysqlError> {
        Ok(0)
    }

    fn rollback(self: Box<Self>) -> Result<(), StorageError> {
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
    fn wait(self: Box<Self>) -> Result<Box<dyn OpenClusterTransaction>, StorageError> {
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
                        .map(|transaction| transaction as Box<dyn OpenClusterTransaction>)
                        .map_err(classify)
                } else {
                    SessionTransaction::begin(self.opener, options)
                        .map(|transaction| transaction as Box<dyn OpenClusterTransaction>)
                        .map_err(classify)
                };
            }
        };
        if self.pessimistic {
            // Go `decideTxnMode`: the retry of a conflicted autocommit DML is
            // pessimistic, so it waits on the row instead of failing again.
            SessionTransaction::begin_pessimistic_at(self.opener, start_ts, options)
                .map(|transaction| transaction as Box<dyn OpenClusterTransaction>)
                .map_err(classify)
        } else if let Some(pipelined) = self.pipelined {
            SessionTransaction::begin_pipelined_at(self.opener, start_ts, options, pipelined)
                .map(|transaction| transaction as Box<dyn OpenClusterTransaction>)
                .map_err(classify)
        } else if self.read_only {
            SessionTransaction::begin_read_only_at(self.opener, start_ts, options)
                .map(|transaction| transaction as Box<dyn OpenClusterTransaction>)
                .map_err(classify)
        } else {
            SessionTransaction::begin_at(self.opener, start_ts, options)
                .map(|transaction| transaction as Box<dyn OpenClusterTransaction>)
                .map_err(classify)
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

    fn store(&self) -> &dyn tidb_kv::kv_storage::Storage {
        &*self.opener
    }

    fn kv_storage(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        self.opener.clone()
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
    ) -> Result<(), MysqlError> {
        if mutations.is_empty() {
            return Ok(());
        }
        let mut transaction = self
            .opener_for_resource_group(resource_group)
            .begin_at(read_ts)
            .map_err(|error| MysqlError::unknown(error.to_string()))?;
        options.apply(&mut transaction);
        // The statement's writes go into the MemBuffer, then Go `Commit`.
        let committed = match transaction.stage_mutations(mutations) {
            Ok(()) => transaction.commit(&tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout).0),
            Err(error) => Err(error),
        };
        committed.map(|_| ()).map_err(|error| {
            tidb_store_driver_txn::cluster_table_storage::commit_sql_error(&*error)
        })
    }

    fn begin(
        &self,
        pessimistic: bool,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn OpenClusterTransaction>, StorageError> {
        let opener = self.opener_for_resource_group(resource_group);
        let transaction = if pessimistic {
            SessionTransaction::begin_pessimistic(opener, options)
        } else {
            SessionTransaction::begin(opener, options)
        };
        transaction
            .map(|transaction| transaction as Box<dyn OpenClusterTransaction>)
            .map_err(classify)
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
    use tidb_terror::MysqlError;

    /// The commit error `sql_error` hands the session for one conflict.
    fn commit_error(key: &[u8], primary: &[u8], redaction: Redaction) -> MysqlError {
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
        MysqlError::from_terror(&tidb_kv::kv_errors::ERR_WRITE_CONFLICT.gen_with_stack(args.message())).with_cause(args)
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
            .cause_of::<tidb_kv::driver::transaction_error::WriteConflictArgs>()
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
        let error = MysqlError::new(9007, *b"HY000", "Write conflict");
        assert_eq!(
            try_replace_write_conflict_error(error.clone(), Redaction::Disabled, tables),
            error
        );
    }
}
