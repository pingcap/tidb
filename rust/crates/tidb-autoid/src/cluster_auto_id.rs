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

//! The cluster tier's home for one table's auto-increment counter: the meta
//! key Go keeps it in, read and written in a transaction of its OWN.
//!
//! This is the half `tidb_autoid`'s [`AutoIdStore`] leaves open. The
//! allocation rules -- which id comes next, which explicit value rebases,
//! when the domain is exhausted -- are the allocator's and are the same on
//! both tiers; what changes here is only WHERE the number lives, which is the
//! whole reason this tier can now serve a table it used to refuse.
//!
//! # Which key, and why it is not the obvious one
//!
//! Go has two auto-id meta keys and picks between them by a rule that is easy
//! to get backwards: `pkg/meta/autoid/autoid.go`'s
//! `NewAllocatorsFromTblInfo` gives an AUTO_INCREMENT column the
//! `AutoIncrementType` allocator -- the `IID:<tableID>` key -- ONLY when
//! `tblInfo.SepAutoInc()`, which is `Version >= TableInfoVersion5 &&
//! AutoIDCache == 1`. Every ordinary table has `AutoIDCache == 0`, so its
//! AUTO_INCREMENT ids come from `RowIDAllocType`: the SAME `TID:<tableID>`
//! key that hands out `_tidb_rowid`. `Allocators::Get` makes that explicit by
//! rewriting a request for `AutoIncrementType` into `RowIDAllocType` whenever
//! `SepAutoInc` is false.
//!
//! Choosing `IID:` because the name matches would put this node's counter in
//! a key no Go `tidb-server` on the same cluster reads, and the two would
//! hand out the same ids from separate counters with nothing to detect it.
//! [`auto_id_key_for`] makes the choice once, from the stored `TableInfo`, so
//! the rule lives in one place.
//!
//! # Why a transaction of its own, and why it retries
//!
//! Go reserves through `kv.RunInNewTxn` (`alloc4Signed`, `rebase4Signed`),
//! not through the statement's transaction. That is what burns an id the
//! moment it is issued: a statement that fails afterwards, or a transaction
//! that rolls back, does not give the id back, and no peer can be handed it
//! either. Staging the bump in the row's own transaction would return ids on
//! rollback and let two nodes commit the same id.
//!
//! `RunInNewTxn` retries on a write conflict, and so does this: two nodes
//! reserving at once means one of them loses the prewrite race, and that node
//! must re-read and try again rather than fail an INSERT. Losing the race is
//! the mechanism that keeps the counters disjoint, so it is a normal event,
//! not an error.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::RwLock;
use std::time::{Duration, Instant};

use crate::AutoIdCall;
use crate::{advance, calc_needed_batch_size, AllocatorRuntimeStats, AutoIdStore, AutoIdStoreError};
use tidb_meta::{key, value};
use tidb_model::table_info::TableInfo;
use tidb_kv::kv_storage::Storage;


/// How many times a reservation re-reads after losing a prewrite race.
///
/// Go's `kv.RunInNewTxn` retries `maxRetryCnt` (100) times. The number only
/// has to outlast the nodes contending for one table's counter; a reservation
/// covers [`DEFAULT_AUTO_ID_STEP`] ids, so a node reaches this key rarely
/// enough that even a handful of peers do not queue this deep.
///
/// [`DEFAULT_AUTO_ID_STEP`]: crate::DEFAULT_AUTO_ID_STEP
pub const MAX_RESERVE_RETRIES: usize = 100;

/// Go `autoid.AutoIDLeaderPath`.
pub const AUTO_ID_LEADER_PATH: &str = "tidb/autoid/leader";
const KEYSPACE_AUTO_ID_LEADER_PATH: &str = "/tidb/autoid/leader";

/// Go `autoid.GetAutoIDServiceLeaderEtcdPath`.
///
/// Nullspace uses the path as-is. A keyspace-scoped etcd client already has
/// the `/keyspaces/tidb/<id>` namespace, so its relative key starts with `/`.
#[must_use]
pub const fn get_auto_id_service_leader_etcd_path(keyspace_id: u32) -> &'static str {
    if keyspace_id == u32::MAX {
        AUTO_ID_LEADER_PATH
    } else {
        KEYSPACE_AUTO_ID_LEADER_PATH
    }
}

const AUTO_ID_BACKOFF_MIN: Duration = Duration::from_millis(5);
const AUTO_ID_BACKOFF_MAX: Duration = Duration::from_millis(100);

pub use crate::service_rpc::{
    AutoIdServiceAllocRequest, AutoIdServiceRebaseRequest, AutoIdServiceRpc, AutoIdServiceRpcError,
};

/// Terminal results of the AutoID service retry loop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AutoIdServiceError {
    /// The statement/query owner canceled the call (Go `context.Canceled`).
    Cancelled,
    /// The caller's absolute RPC deadline elapsed.
    DeadlineExceeded,
    /// `increment` or `offset` was outside Go's inclusive `[1, 65535]` range.
    InvalidIncrementAndOffset {
        /// Rejected increment.
        increment: i64,
        /// Rejected offset.
        offset: i64,
    },
    /// A non-retryable discovery, transport, or service failure.
    Rpc(AutoIdServiceRpcError),
    /// Repeated RPC failures reached the Go client's count-and-duration limit.
    RpcRetryLimit {
        /// The operation that exhausted its retry budget.
        operation: &'static str,
        /// Number of RPC failures observed for this operation.
        error_count: usize,
        /// Time since the first RPC failure.
        elapsed: Duration,
        /// The final RPC failure that triggered the limit.
        last_error: AutoIdServiceRpcError,
    },
}

impl std::fmt::Display for AutoIdServiceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => formatter.write_str("auto ID service call cancelled"),
            Self::DeadlineExceeded => formatter.write_str("auto ID service call deadline exceeded"),
            Self::InvalidIncrementAndOffset { increment, offset } => write!(
                formatter,
                "invalid auto ID increment {increment} or offset {offset}"
            ),
            // Go returns the response's Errmsg verbatim for both Alloc and Rebase.
            Self::Rpc(AutoIdServiceRpcError::Service(message)) => formatter.write_str(message),
            Self::Rpc(error) => write!(formatter, "auto ID service call failed: {error}"),
            Self::RpcRetryLimit {
                operation,
                error_count,
                elapsed,
                last_error,
            } => write!(
                formatter,
                "auto ID {operation} failed after {error_count} RPC errors over {elapsed:?}; last RPC error: {last_error}; check AutoID service availability and connectivity, then retry the statement"
            ),
        }
    }
}

impl std::error::Error for AutoIdServiceError {}

/// Go `singlePointAlloc`: an AutoID service client with generation-safe
/// reconnect and cancellation-aware retries.
pub struct SinglePointAlloc<C: ?Sized> {
    client: Arc<C>,
    binding: RwLock<AutoIdServiceBinding>,
    unsigned: bool,
    keyspace_id: u32,
    last_allocated: AtomicI64,
    rpc_retry_policy: AutoIdServiceRetryPolicy,
}

/// The database/table identity currently owned by one service allocator.
///
/// Go's `singlePointAlloc` mutates these fields only while holding its
/// `stateMu`; the Rust lock carries the same ownership boundary so an
/// allocation cannot race a cross-database table rename.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AutoIdServiceBinding {
    db_id: i64,
    table_id: i64,
}

const DEFAULT_RPC_RETRY_MIN_ERRORS: usize = 10;
const DEFAULT_RPC_RETRY_MIN_DURATION: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug)]
struct AutoIdServiceRetryPolicy {
    min_errors: usize,
    min_duration: Duration,
}

impl Default for AutoIdServiceRetryPolicy {
    fn default() -> Self {
        Self {
            min_errors: DEFAULT_RPC_RETRY_MIN_ERRORS,
            min_duration: DEFAULT_RPC_RETRY_MIN_DURATION,
        }
    }
}

#[derive(Debug, Default)]
struct AutoIdServiceRetryState {
    error_count: usize,
    first_error: Option<Instant>,
}

impl AutoIdServiceRetryState {
    fn observe(&mut self, now: Instant, policy: AutoIdServiceRetryPolicy) -> bool {
        let first_error = *self.first_error.get_or_insert(now);
        self.error_count += 1;
        policy.min_errors > 0
            && self.error_count >= policy.min_errors
            && now.duration_since(first_error) >= policy.min_duration
    }
}

impl<C: AutoIdServiceRpc + ?Sized> SinglePointAlloc<C> {
    /// Binds one table to a service transport/discovery implementation.
    #[must_use]
    pub fn new(
        client: Arc<C>,
        db_id: i64,
        table_id: i64,
        unsigned: bool,
        keyspace_id: u32,
    ) -> Self {
        Self {
            client,
            binding: RwLock::new(AutoIdServiceBinding { db_id, table_id }),
            unsigned,
            keyspace_id,
            last_allocated: AtomicI64::new(0),
            rpc_retry_policy: AutoIdServiceRetryPolicy::default(),
        }
    }

    /// Go `singlePointAlloc.Alloc`: retry an RPC generation, but let caller
    /// cancellation/deadline win before connection reset or backoff.
    pub fn alloc(
        &self,
        call: &AutoIdCall,
        n: u64,
        increment: i64,
        offset: i64,
    ) -> Result<(i64, i64), AutoIdServiceError> {
        let binding = self.binding.read().expect("auto ID binding lock poisoned");
        self.alloc_inner(call, n, increment, offset, binding.db_id, binding.table_id)
    }

    fn alloc_inner(
        &self,
        call: &AutoIdCall,
        n: u64,
        increment: i64,
        offset: i64,
        db_id: i64,
        table_id: i64,
    ) -> Result<(i64, i64), AutoIdServiceError> {
        // Go `singlePointAlloc.alloc`'s region.
        let _region = tidb_tracing::start_thread_region_ex("autoid.Alloc");
        if !(1..=65_535).contains(&increment) || !(1..=65_535).contains(&offset) {
            return Err(AutoIdServiceError::InvalidIncrementAndOffset { increment, offset });
        }
        let request = AutoIdServiceAllocRequest {
            db_id,
            table_id,
            n,
            increment,
            offset,
            unsigned: self.unsigned,
            keyspace_id: self.keyspace_id,
        };
        let mut backoff = AutoIdServiceBackoff::default();
        let mut retry_state = AutoIdServiceRetryState::default();
        loop {
            match self.client.alloc_auto_id(call, request) {
                Ok((min, max)) => {
                    backoff.reset();
                    self.update_last_allocated(max);
                    return Ok((min, max));
                }
                Err(error @ AutoIdServiceRpcError::Rpc(_)) => {
                    stopped(call)?;
                    let now = Instant::now();
                    let limit_reached = retry_state.observe(now, self.rpc_retry_policy);
                    if limit_reached {
                        stopped(call)?;
                        let elapsed = retry_state
                            .first_error
                            .map_or(Duration::ZERO, |first| now.duration_since(first));
                        return Err(AutoIdServiceError::RpcRetryLimit {
                            operation: "alloc",
                            error_count: retry_state.error_count,
                            elapsed,
                            last_error: error,
                        });
                    }
                    backoff.backoff(Some(call))?;
                }
                Err(error) => return Err(AutoIdServiceError::Rpc(error)),
            }
        }
    }

    /// Go `singlePointAlloc.rebase`, with the same terminal cancellation rule
    /// as allocation.
    pub fn rebase(
        &self,
        call: &AutoIdCall,
        new_base: i64,
        force: bool,
    ) -> Result<(), AutoIdServiceError> {
        if force {
            let binding = self.binding.write().expect("auto ID binding lock poisoned");
            self.rebase_inner(call, new_base, force, binding.db_id, binding.table_id)
        } else {
            let binding = self.binding.read().expect("auto ID binding lock poisoned");
            self.rebase_inner(call, new_base, force, binding.db_id, binding.table_id)
        }
    }

    fn rebase_inner(
        &self,
        call: &AutoIdCall,
        new_base: i64,
        force: bool,
        db_id: i64,
        table_id: i64,
    ) -> Result<(), AutoIdServiceError> {
        // Go `singlePointAlloc.rebase`'s region.
        let _region = tidb_tracing::start_thread_region_ex("autoid.Rebase");
        let mut backoff = AutoIdServiceBackoff::default();
        let mut retry_state = AutoIdServiceRetryState::default();
        let request = AutoIdServiceRebaseRequest {
            db_id,
            table_id,
            new_base,
            force,
            unsigned: self.unsigned,
            keyspace_id: self.keyspace_id,
        };
        loop {
            match self.client.rebase(call, request) {
                Ok(()) => {
                    backoff.reset();
                    if force {
                        self.last_allocated.store(new_base, Ordering::Release);
                    } else {
                        self.update_last_allocated(new_base);
                    }
                    return Ok(());
                }
                Err(error @ AutoIdServiceRpcError::Rpc(_)) => {
                    stopped(call)?;
                    let now = Instant::now();
                    let limit_reached = retry_state.observe(now, self.rpc_retry_policy);
                    if limit_reached {
                        stopped(call)?;
                        let elapsed = retry_state
                            .first_error
                            .map_or(Duration::ZERO, |first| now.duration_since(first));
                        return Err(AutoIdServiceError::RpcRetryLimit {
                            operation: "rebase",
                            error_count: retry_state.error_count,
                            elapsed,
                            last_error: error,
                        });
                    }
                    backoff.backoff(Some(call))?;
                }
                Err(error) => return Err(AutoIdServiceError::Rpc(error)),
            }
        }
    }

    /// Transfers ownership to another database/table identity without
    /// allowing the destination to reuse IDs already reserved by the source.
    ///
    /// Go's `singlePointAlloc.Transfer` first allocates with `n == 0` to
    /// refresh the authoritative source base, then changes the binding and
    /// rebases the destination to that base. The write lock makes the whole
    /// sequence exclusive with `Alloc` and `Rebase`; a failed destination
    /// rebase restores the source binding.
    pub fn transfer(
        &self,
        call: &AutoIdCall,
        db_id: i64,
        table_id: i64,
    ) -> Result<(), AutoIdServiceError> {
        let mut binding = self.binding.write().expect("auto ID binding lock poisoned");
        if binding.db_id == db_id && binding.table_id == table_id {
            return Ok(());
        }

        // Refresh the source service base before switching identities. Go's
        // Transfer uses Alloc(0, 1, 1) for this because a cold allocator may
        // not have observed IDs reserved by another TiDB node.
        self.alloc_inner(call, 0, 1, 1, binding.db_id, binding.table_id)?;
        let transfer_base = self.last_allocated();
        let source = *binding;
        binding.db_id = db_id;
        binding.table_id = table_id;
        if let Err(error) = self.rebase_inner(call, transfer_base, false, db_id, table_id) {
            *binding = source;
            return Err(error);
        }
        Ok(())
    }

    /// Greatest allocated/base value observed from the service, for Go
    /// `Transfer` parity. Concurrent responses may arrive out of order.
    #[must_use]
    pub fn last_allocated(&self) -> i64 {
        self.last_allocated.load(Ordering::Acquire)
    }

    fn update_last_allocated(&self, new_base: i64) {
        loop {
            let current = self.last_allocated.load(Ordering::Acquire);
            let advances = if self.unsigned {
                (new_base as u64) > (current as u64)
            } else {
                new_base > current
            };
            if !advances {
                return;
            }
            if self
                .last_allocated
                .compare_exchange(current, new_base, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }
}

#[derive(Debug, Default)]
struct AutoIdServiceBackoff {
    duration: Duration,
}

impl AutoIdServiceBackoff {
    fn reset(&mut self) {
        self.duration = AUTO_ID_BACKOFF_MIN;
    }

    fn backoff(&mut self, call: Option<&AutoIdCall>) -> Result<(), AutoIdServiceError> {
        if self.duration.is_zero() {
            self.duration = AUTO_ID_BACKOFF_MIN;
        }
        self.duration = self.duration.saturating_mul(2).min(AUTO_ID_BACKOFF_MAX);

        let Some(call) = call else {
            tidb_goruntime::proc::sleep(self.duration);
            return Ok(());
        };
        stopped(call)?;
        // Go `select { case <-time.After(d): case <-ctx.Done(): }`.
        if call.cancellation().sleep(self.duration) {
            return stopped(call);
        }
        Ok(())
    }
}

/// Go `ctx.Err()` as the service's error.
fn stopped(call: &AutoIdCall) -> Result<(), AutoIdServiceError> {
    match call.cancellation().err() {
        None => Ok(()),
        Some(tidb_gocontext::CtxError::Canceled) => Err(AutoIdServiceError::Cancelled),
        Some(tidb_gocontext::CtxError::DeadlineExceeded) => Err(AutoIdServiceError::DeadlineExceeded),
    }
}

impl<C: AutoIdServiceRpc + ?Sized> std::fmt::Debug for SinglePointAlloc<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinglePointAlloc")
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}
impl<C: AutoIdServiceRpc + ?Sized> crate::AutoIdService for SinglePointAlloc<C> {
    fn alloc(
        &self,
        call: &AutoIdCall,
        n: u64,
        increment: u64,
        offset: u64,
    ) -> Result<(u64, u64), AutoIdStoreError> {
        self.alloc(call, n, increment as i64, offset as i64)
            .map(|(min, max)| (min as u64, max as u64))
            .map_err(|e| AutoIdStoreError(e.to_string()))
    }
    fn rebase(
        &self,
        call: &AutoIdCall,
        base: u64,
        force: bool,
    ) -> Result<(), AutoIdStoreError> {
        self.rebase(call, base as i64, force)
            .map_err(|e| AutoIdStoreError(e.to_string()))
    }
    fn base(&self) -> u64 {
        self.last_allocated() as u64
    }
}

/// The meta key holding `table`'s auto-increment counter, as Go chooses it.
///
/// See the module doc: `IID:` only for a separate-allocator table
/// (`AUTO_ID_CACHE 1`), `TID:` -- the row-id key -- for every other one.
#[must_use]
pub fn auto_id_key_for(db_id: i64, table: &TableInfo) -> Vec<u8> {
    let db_id = auto_id_schema(db_id, table);
    if table.sep_auto_inc() {
        key::auto_increment_id_kv_key(db_id, table.id)
    } else {
        key::auto_table_id_kv_key(db_id, table.id)
    }
}

/// The meta key holding `table`'s distinct AUTO_RANDOM counter.
#[must_use]
pub fn auto_random_id_key_for(db_id: i64, table: &TableInfo) -> Vec<u8> {
    key::auto_random_table_id_kv_key(auto_id_schema(db_id, table), table.id)
}

fn auto_id_schema(db_id: i64, table: &TableInfo) -> i64 {
    if table.auto_id_schema_id == 0 {
        db_id
    } else {
        table.auto_id_schema_id
    }
}

/// One table's counter, living in the cluster's meta keys.
///
/// Held by the node and SHARED by every session on it, which is what makes a
/// reservation worth its transaction: Go caches a range per `tidb-server`,
/// not per connection, so a hundred sysbench connections inserting into one
/// table read this key as rarely as one connection does. A per-session store
/// would be correct and would burn a whole step per connection.
#[derive(Clone)]
pub struct ClusterAutoIdStore {
    opener: Arc<dyn Storage>,
    /// Go's `mDBs` hash key the counter field hangs off.
    counter_key: Vec<u8>,
    /// How long each meta read and the commit may take.
    timeout: Duration,
}

impl std::fmt::Debug for ClusterAutoIdStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClusterAutoIdStore")
            .field("counter_key", &self.counter_key)
            .finish_non_exhaustive()
    }
}

impl ClusterAutoIdStore {
    /// The counter for `table` in database `db_id`.
    #[must_use]
    pub fn new(
        opener: Arc<dyn Storage>,
        db_id: i64,
        table: &TableInfo,
        timeout: Duration,
    ) -> Self {
        Self::over_key(opener, auto_id_key_for(db_id, table), timeout)
    }

    /// The distinct AUTO_RANDOM counter for `table`.
    #[must_use]
    pub fn new_random(
        opener: Arc<dyn Storage>,
        db_id: i64,
        table: &TableInfo,
        timeout: Duration,
    ) -> Self {
        Self::over_key(opener, auto_random_id_key_for(db_id, table), timeout)
    }

    /// A store over the meta counter at `counter_key`.
    pub fn over_key(
        opener: Arc<dyn Storage>,
        counter_key: Vec<u8>,
        timeout: Duration,
    ) -> Self {
        ClusterAutoIdStore {
            opener,
            counter_key,
            timeout,
        }
    }

    /// As an [`AutoIdStore`] the table can be given.
    #[must_use]
    pub fn shared(self) -> Arc<dyn AutoIdStore> {
        Arc::new(self)
    }

    /// Go `kv.RunInNewTxn(ctx, store, true, ...)` over this counter (the
    /// AutoID service's `GetAutoIDAccessors(...).IncrementID(...)`):
    /// `decide` sees the stored value (`idAcc.Get()`) and answers the value
    /// to store (`idAcc.Inc`) -- `None` commits nothing -- and the caller's
    /// outcome. A write conflict re-reads and decides again.
    ///
    /// # Errors
    ///
    /// The read, the commit, or too many conflicts.
    pub fn run_in_new_txn<T>(&self, decide: impl Fn(i64) -> (Option<i64>, T)) -> Result<T, AutoIdStoreError> {
        self.transact(|stored| {
            let (next, outcome) = decide(stored as i64);
            (next.map(|next| next as u64), outcome)
        })
    }

    /// Runs one read-modify-write attempt against the counter key.
    ///
    /// `decide` sees the stored value as its 64-bit pattern -- Go's absent key
    /// reads as 0 (`HGetInt64`) -- and returns what the key should hold plus
    /// what the caller gets back. Returning `None` for the new value commits
    /// nothing, which is Go's "required base satisfied, we don't need to
    /// update KV".
    fn transact<T>(&self, decide: impl Fn(u64) -> (Option<u64>, T)) -> Result<T, AutoIdStoreError> {
        self.transact_in(None, None, decide)
    }

    /// [`Self::transact`] with Go's region inside `kv.RunInNewTxn`'s
    /// function (`alloc.alloc4Signed` / `alloc.alloc4Unsigned`). As in Go,
    /// the transaction begins and reads the counter without the caller's
    /// span (`store.Begin()`, the meta structure's `context.TODO()`), and
    /// commits with it.
    ///
    /// `stats` are Go's `AllocatorRuntimeStats` from the allocation's
    /// context: each attempt's snapshot collects into them
    /// (`txn.SetOption(kv.CollectRuntimeStats, ...)`), and the last commit's
    /// details merge into them once `RunInNewTxn` returns.
    fn transact_in<T>(
        &self,
        region: Option<&'static str>,
        stats: Option<&AllocatorRuntimeStats>,
        decide: impl Fn(u64) -> (Option<u64>, T),
    ) -> Result<T, AutoIdStoreError> {
        // Go `getAllocatorStatsFromCtx`'s `context.WithValue(ctx,
        // tikvutil.CommitDetailCtxKey, &commitDetail)`.
        let commit_details = stats.map(|_| tikv_client::util::SharedCommitDetails::default());
        let result = self.transact_attempts(region, stats, commit_details.as_ref(), decide);
        if let (Some(stats), Some(slot)) = (stats, commit_details) {
            let detail = slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
            stats.merge_commit_detail(detail.as_ref());
        }
        result
    }

    fn transact_attempts<T>(
        &self,
        region: Option<&'static str>,
        stats: Option<&AllocatorRuntimeStats>,
        commit_details: Option<&tikv_client::util::SharedCommitDetails>,
        decide: impl Fn(u64) -> (Option<u64>, T),
    ) -> Result<T, AutoIdStoreError> {
        let mut attempts = tidb_kv::InnerTxnAttempts::default();
        let mut conflicts = 0usize;
        loop {
            let call = AutoIdCall::with_timeout(self.timeout);
            let mut transaction = {
                let _untraced = tidb_tracing::with_thread_span(None);
                self.opener
                    .begin()
                    .map_err(|error| store_error("open", &error))?
            };
            let start_ts = transaction.start_ts();
            attempts.began(start_ts);
            // Go `autoid`'s `kv.WithInternalSourceType(ctx, kv.InternalTxnMeta)`.
            transaction.set_request_source(&tidb_kv::RequestSource {
                internal: true,
                source_type: std::borrow::Cow::Borrowed(tidb_kv::INTERNAL_TXN_META),
                explicit_source_type: String::new(),
            });
            if let Some(stats) = stats {
                transaction.set_snapshot_runtime_stats(stats.snapshot_handle());
            }
            if let Some(slot) = commit_details {
                transaction.set_commit_details(std::sync::Arc::clone(slot));
            }
            let region = region.map(tidb_tracing::start_thread_region);
            let stored = {
                let _untraced = tidb_tracing::with_thread_span(None);
                transaction
                    .get(
                        &self.counter_key,
                        &tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout).0,
                    )
                    .map_err(|error| store_error("read", &snapshot_read_error(error)))?
            };
            // Go `TxStructure.HGetInt64`: a missing field is zero, and a
            // stored value is a decimal string.
            let current = match stored {
                None => 0i64,
                Some(bytes) => {
                    value::parse_int_value(&bytes).map_err(|error| store_error("decode", &error))?
                }
            };
            let (new_value, outcome) = decide(current as u64);
            drop(region);
            let Some(new_value) = new_value else {
                transaction
                    .rollback()
                    .map_err(|error| store_error("finish", &error))?;
                return Ok(outcome);
            };
            // Go `HSet` of the counter field.
            transaction
                .set(self.counter_key.clone(), value::encode_int_value(new_value as i64))
                .map_err(|error| store_error("encode", &error))?;
            match transaction.commit(&call) {
                Ok(_) => return Ok(outcome),
                // A peer reserved from this same key first. Go's
                // `RunInNewTxn` re-reads and tries again on a retryable
                // error, which is the only answer that keeps the two ranges
                // disjoint.
                Err(error) if tidb_kv::is_txn_retryable_error(Some(&*error)) => {
                    conflicts += 1;
                    // Go `RunInNewTxn`: after `MaxRetryCnt` attempts the last
                    // error is the answer; before that, `BackOff(i)` and retry.
                    if conflicts >= MAX_RESERVE_RETRIES {
                        return Err(store_error("commit", &error));
                    }
                    attempts.retried(start_ts, &error);
                    tidb_kv::back_off((conflicts - 1) as u32);
                }
                Err(error) => return Err(store_error("commit", &error)),
            }
        }
    }
}

impl AutoIdStore for ClusterAutoIdStore {
    fn reserve(&self, step: u64, unsigned: bool) -> Result<(u64, u64), AutoIdStoreError> {
        self.transact_in(Some(alloc_region(unsigned)), None, |current| {
            let end = advance(current, step, unsigned);
            // No room left: say so by handing back an empty range instead of
            // writing the key, which is Go returning from inside the
            // reservation without ever calling `Inc`.
            if end == current {
                (None, (current, current))
            } else {
                (Some(end), (current, end))
            }
        })
    }

    fn next_global(&self) -> Result<u64, AutoIdStoreError> {
        self.transact(|current| (None, current.wrapping_add(1)))
    }

    fn reserve_batch(
        &self,
        minimum_step: u64,
        n: u64,
        increment: u64,
        offset: u64,
        unsigned: bool,
        stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(u64, u64), AutoIdStoreError> {
        self.transact_in(Some(alloc_region(unsigned)), stats, |current| {
            batch_reservation(current, minimum_step, n, increment, offset, unsigned)
        })
    }

    fn rebase(
        &self,
        required: u64,
        unsigned: bool,
        stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(), AutoIdStoreError> {
        self.transact_in(None, stats, |current| {
            if crate::exceeds(required, current, unsigned) {
                (Some(required), ())
            } else {
                (None, ())
            }
        })
    }

    /// Go `rebase4Signed`'s `allocIDs == true` transaction: read the stored
    /// end, take `max(currentEnd, requiredBase)` and RESERVE a full window of
    /// `step` ids above it -- one atomic read-modify-write (`pkg/meta/autoid/
    /// autoid.go:348`, `:408`). This is what lets a monotonic run of explicit
    /// ids pay the meta key once per window instead of once per row.
    fn rebase_alloc(
        &self,
        required: u64,
        step: u64,
        unsigned: bool,
        stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(u64, u64), AutoIdStoreError> {
        self.transact_in(None, stats, |current| {
            rebase_reservation(current, required, step, unsigned)
        })
    }

    fn force_rebase(&self, required: u64, _unsigned: bool) -> Result<(), AutoIdStoreError> {
        self.transact(|current| {
            if current == required {
                (None, ())
            } else {
                (Some(required), ())
            }
        })
    }

    fn reset(&self) -> Result<(), AutoIdStoreError> {
        self.transact(|current| {
            if current == 0 {
                (None, ())
            } else {
                (Some(0), ())
            }
        })
    }
}

/// Go's region inside an allocation's `RunInNewTxn`.
const fn alloc_region(unsigned: bool) -> &'static str {
    if unsigned {
        "alloc.alloc4Unsigned"
    } else {
        "alloc.alloc4Signed"
    }
}

/// The decision run inside the counter transaction for one batch request.
/// Computing `needed` here, after the current global base was read, is the
/// source invariant exercised by `TestAllocComputationIssue`.
fn batch_reservation(
    current: u64,
    minimum_step: u64,
    n: u64,
    increment: u64,
    offset: u64,
    unsigned: bool,
) -> (Option<u64>, (u64, u64)) {
    let needed = calc_needed_batch_size(current, n, increment, offset, unsigned);
    let end = advance(current, minimum_step.max(needed), unsigned);
    // Too little room for the batch: Go returns `ErrAutoincReadFailed`
    // without calling `Inc`.
    if crate::headroom(current, unsigned) < u128::from(needed) || end == current {
        (None, (current, current))
    } else {
        (Some(end), (current, end))
    }
}

/// The decision run inside the counter transaction for one allocating rebase:
/// Go's `rebase4{Signed,Unsigned}` `allocIDs == true` arm. The counter moves to
/// `max(currentEnd, requiredBase)` and a fresh window of `step` ids above it is
/// reserved in the same transaction; an empty window means the domain is full.
fn rebase_reservation(
    current: u64,
    required: u64,
    step: u64,
    unsigned: bool,
) -> (Option<u64>, (u64, u64)) {
    let base = if crate::exceeds(required, current, unsigned) {
        required
    } else {
        current
    };
    let end = advance(base, step.max(1), unsigned);
    if end == current {
        (None, (base, end))
    } else {
        (Some(end), (base, end))
    }
}

/// A failed meta read as the meta reader renders it: a storage failure Go's
/// `ToTiDBErr` gives a SQL identity reads as that error's message, anything
/// else as a snapshot failure.
pub fn snapshot_read_error(error: tidb_kv::Error) -> String {
    match tidb_terror::root_cause(&*error).downcast_ref::<tidb_terror::TerrorError>() {
        Some(terror) => terror.message().to_owned(),
        None => format!("catalog snapshot read failed: {error}"),
    }
}

/// One phrase for every way the counter's home can be out of reach, so the
/// statement that surfaces it says which step failed.
fn store_error(step: &str, error: &impl std::fmt::Display) -> AutoIdStoreError {
    AutoIdStoreError(format!(
        "the table's auto-increment counter could not be {step}: {error}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go `kv.RunInNewTxn`: a commit error `kv.IsTxnRetryableError` accepts
    // re-reads and tries again; any other is returned as it is.
    #[test]
    fn run_in_new_txn_retries_only_txn_retryable_commit_errors() {
        use crate::scripted_store::{not_retryable, write_conflict, ScriptedStore};
        let store = ScriptedStore::new([write_conflict(), Ok(())]);
        let counter = ClusterAutoIdStore::over_key(store.storage(), b"counter".to_vec(), Duration::from_secs(1));
        assert_eq!(counter.run_in_new_txn(|stored| (Some(stored + 1), stored)).unwrap(), 0);
        assert_eq!(store.begun(), 2);

        let store = ScriptedStore::new([not_retryable()]);
        let counter = ClusterAutoIdStore::over_key(store.storage(), b"counter".to_vec(), Duration::from_secs(1));
        let error = counter.run_in_new_txn(|stored| (Some(stored + 1), stored)).unwrap_err();
        assert!(error.to_string().contains("scripted failure"), "{error}");
        assert_eq!(store.begun(), 1);
    }

    // Go `globalInnerTxnTsBox`: the first attempt's start timestamp stands
    // for the whole call.
    #[test]
    fn a_running_allocation_is_a_registered_inner_transaction() {
        use crate::scripted_store::{write_conflict, ScriptedStore};
        let store = ScriptedStore::new([write_conflict(), Ok(())]);
        let counter = ClusterAutoIdStore::over_key(store.storage(), b"counter".to_vec(), Duration::from_secs(1));
        let registered = || [1, 2].map(|start_ts| tidb_kv::GLOBAL_INNER_TXN_START_TS.contains(start_ts));
        counter
            .run_in_new_txn(|stored| {
                assert_eq!(registered(), [true, false]);
                (Some(stored + 1), stored)
            })
            .unwrap();
        assert_eq!(store.begun(), 2);
        assert_eq!(registered(), [false, false]);
    }

    // Go `RunInNewTxn`: `MaxRetryCnt` attempts, a `BackOff` between them,
    // then the last commit error itself.
    #[test]
    fn run_in_new_txn_answers_the_last_error_after_max_retry_cnt() {
        use crate::scripted_store::{write_conflict, ScriptedStore};
        let store = ScriptedStore::new((0..MAX_RESERVE_RETRIES).map(|_| write_conflict()));
        let counter = ClusterAutoIdStore::over_key(store.storage(), b"counter".to_vec(), Duration::from_secs(1));
        let started = std::time::Instant::now();
        let error = counter.run_in_new_txn(|stored| (Some(stored + 1), stored)).unwrap_err();
        assert_eq!(store.begun(), MAX_RESERVE_RETRIES);
        assert!(!error.to_string().contains("could not be reserved"), "{error}");
        assert!(error.to_string().contains("Write conflict, scripted"), "{error}");
        // 99 sleeps drawn from [0, min(100, 2^i)) ms average about 4.6 s.
        assert!(started.elapsed() >= Duration::from_millis(500), "{:?}", started.elapsed());
    }
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicUsize;
    use tidb_goruntime::sync::Mutex;

    #[derive(Debug)]
    struct MockAutoIdServiceRpc {
        alloc_calls: AtomicUsize,
        rebase_calls: AtomicUsize,
        alloc_error: Option<AutoIdServiceRpcError>,
        rebase_error: Option<AutoIdServiceRpcError>,
    }

    impl AutoIdServiceRpc for MockAutoIdServiceRpc {
        fn alloc_auto_id(
            &self,
            _call: &AutoIdCall,
            _request: AutoIdServiceAllocRequest,
        ) -> Result<(i64, i64), AutoIdServiceRpcError> {
            self.alloc_calls.fetch_add(1, Ordering::Relaxed);
            self.alloc_error.clone().map_or(Ok((0, 1)), Err)
        }

        fn rebase(
            &self,
            _call: &AutoIdCall,
            _request: AutoIdServiceRebaseRequest,
        ) -> Result<(), AutoIdServiceRpcError> {
            self.rebase_calls.fetch_add(1, Ordering::Relaxed);
            self.rebase_error.clone().map_or(Ok(()), Err)
        }
    }

    #[derive(Debug)]
    struct ScriptedAutoIdServiceRpc {
        alloc_responses: Mutex<VecDeque<Result<(i64, i64), AutoIdServiceRpcError>>>,
        alloc_calls: AtomicUsize,
    }

    impl AutoIdServiceRpc for ScriptedAutoIdServiceRpc {
        fn alloc_auto_id(
            &self,
            _call: &AutoIdCall,
            _request: AutoIdServiceAllocRequest,
        ) -> Result<(i64, i64), AutoIdServiceRpcError> {
            self.alloc_calls.fetch_add(1, Ordering::Relaxed);
            self.alloc_responses
                .lock()
                .expect("scripted responses lock")
                .pop_front()
                .expect("scripted allocation response")
        }

        fn rebase(
            &self,
            _call: &AutoIdCall,
            _request: AutoIdServiceRebaseRequest,
        ) -> Result<(), AutoIdServiceRpcError> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct TransferRecordingRpc {
        alloc_requests: Mutex<Vec<AutoIdServiceAllocRequest>>,
        rebase_requests: Mutex<Vec<AutoIdServiceRebaseRequest>>,
        alloc_responses: Mutex<VecDeque<Result<(i64, i64), AutoIdServiceRpcError>>>,
        rebase_responses: Mutex<VecDeque<Result<(), AutoIdServiceRpcError>>>,
    }

    impl AutoIdServiceRpc for TransferRecordingRpc {
        fn alloc_auto_id(
            &self,
            _call: &AutoIdCall,
            request: AutoIdServiceAllocRequest,
        ) -> Result<(i64, i64), AutoIdServiceRpcError> {
            self.alloc_requests
                .lock()
                .expect("allocation request lock")
                .push(request);
            self.alloc_responses
                .lock()
                .expect("allocation responses lock")
                .pop_front()
                .expect("scripted allocation response")
        }

        fn rebase(
            &self,
            _call: &AutoIdCall,
            request: AutoIdServiceRebaseRequest,
        ) -> Result<(), AutoIdServiceRpcError> {
            self.rebase_requests
                .lock()
                .expect("rebase request lock")
                .push(request);
            self.rebase_responses
                .lock()
                .expect("rebase responses lock")
                .pop_front()
                .expect("scripted rebase response")
        }
    }

    fn canceled_call() -> AutoIdCall {
        let call = AutoIdCall::new(Duration::from_secs(1), &tidb_gocontext::Context::background());
        call.cancel();
        call
    }

    /// Source: `pkg/meta/autoid/autoid_test.go::TestAllocComputationIssue`.
    #[test]
    fn test_alloc_computation_issue() {
        // The stale allocator-local bases in the Go regression are 9 and 4.
        // Its transaction reads the actual shared bases 10 and 7, and the
        // next two values on an increment-3 ladder therefore need six slots.
        assert_eq!(
            batch_reservation(10, 3, 2, 3, 1, true),
            (Some(16), (10, 16))
        );
        assert_eq!(batch_reservation(7, 3, 2, 3, 1, false), (Some(13), (7, 13)));

        // The configured reservation step may be larger, but never smaller
        // than the batch recomputed from the transaction's own base.
        assert_eq!(
            batch_reservation(10, 30, 2, 3, 1, false),
            (Some(40), (10, 40))
        );
    }

    /// The `allocIDs == true` rebase arm (`pkg/meta/autoid/autoid.go:408`):
    /// one transaction moves the counter past the required base AND reserves a
    /// full window of `step` ids above it. This is what lets Go amortize an
    /// ascending run of explicit ids to one counter transaction per window.
    #[test]
    fn test_rebase_reservation_reserves_a_window_past_the_required_base() {
        // Fresh counter, first explicit id: write end = base + step.
        assert_eq!(
            rebase_reservation(0, 5, 30_000, false),
            (Some(30_005), (5, 30_005))
        );
        // A peer moved the counter past our value meanwhile: the window sits
        // above THAT mark, and the base says so -- ids up to it are already
        // handed out.
        assert_eq!(rebase_reservation(50, 5, 10, true), (Some(60), (50, 60)));
        // The monotonic run continues INSIDE the caller's cached window; the
        // next crossing pays for the following whole window in one write. The
        // base follows the STORED end (`rebase4Signed`: `newBase = max(
        // currentEnd, requiredBase)`): everything up to it is already handed
        // out or reserved.
        assert_eq!(
            rebase_reservation(30_005, 6, 30_000, false),
            (Some(60_005), (30_005, 60_005))
        );
    }

    /// Source:
    /// `pkg/meta/autoid/autoid_test.go::TestGetAutoIDServiceLeaderEtcdPath`.
    #[test]
    fn test_get_auto_id_service_leader_etcd_path() {
        assert_eq!(
            get_auto_id_service_leader_etcd_path(u32::MAX),
            AUTO_ID_LEADER_PATH
        );
        assert_eq!(get_auto_id_service_leader_etcd_path(1), "/tidb/autoid/leader");
    }

    /// Source:
    /// `pkg/meta/autoid/autoid_service_test.go::TestAllocCanceledRPCReturnsQuickly`.
    #[test]
    fn test_alloc_canceled_rpc_returns_quickly() {
        let client = Arc::new(MockAutoIdServiceRpc {
            alloc_calls: AtomicUsize::new(0),
            rebase_calls: AtomicUsize::new(0),
            alloc_error: Some(AutoIdServiceRpcError::Rpc(
                "rpc error: code = Canceled desc = context canceled".to_owned(),
            )),
            rebase_error: None,
        });
        let allocator = SinglePointAlloc::new(Arc::clone(&client), 1, 1, false, 0);
        let start = Instant::now();

        assert_eq!(
            allocator.alloc(&canceled_call(), 1, 1, 1),
            Err(AutoIdServiceError::Cancelled)
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(client.alloc_calls.load(Ordering::Relaxed), 1);
    }

    /// Source:
    /// `pkg/meta/autoid/autoid_service_test.go::TestRebaseCanceledRPCReturnsQuickly`.
    #[test]
    fn test_rebase_canceled_rpc_returns_quickly() {
        let client = Arc::new(MockAutoIdServiceRpc {
            alloc_calls: AtomicUsize::new(0),
            rebase_calls: AtomicUsize::new(0),
            alloc_error: None,
            rebase_error: Some(AutoIdServiceRpcError::Rpc(
                "rpc error: code = Canceled desc = context canceled".to_owned(),
            )),
        });
        let allocator = SinglePointAlloc::new(Arc::clone(&client), 1, 1, false, 0);
        let start = Instant::now();

        assert_eq!(
            allocator.rebase(&canceled_call(), 100, false),
            Err(AutoIdServiceError::Cancelled)
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(client.rebase_calls.load(Ordering::Relaxed), 1);
    }

    /// Source: `pkg/meta/autoid/autoid_service_test.go` transfer cases.
    ///
    /// A transfer must refresh the source service base with `Alloc(0, 1, 1)`
    /// before rebasing the destination. The destination request must carry the
    /// new database identity, and transferring to the same identity is a no-op.
    #[test]
    fn transfer_refreshes_source_base_and_rebases_destination() {
        let client = Arc::new(TransferRecordingRpc {
            alloc_requests: Mutex::new(Vec::new()),
            rebase_requests: Mutex::new(Vec::new()),
            alloc_responses: Mutex::new(VecDeque::from([Ok((40, 42))])),
            rebase_responses: Mutex::new(VecDeque::from([Ok(()), Ok(())])),
        });
        let allocator = SinglePointAlloc::new(Arc::clone(&client), 1, 9, false, 0);
        let call = AutoIdCall::new(Duration::from_secs(1), &tidb_gocontext::Context::background());

        allocator
            .transfer(&call, 2, 9)
            .expect("destination transfer succeeds");
        assert_eq!(allocator.last_allocated(), 42);

        let alloc_requests = client
            .alloc_requests
            .lock()
            .expect("allocation requests lock");
        assert_eq!(
            alloc_requests.as_slice(),
            &[AutoIdServiceAllocRequest {
                db_id: 1,
                table_id: 9,
                n: 0,
                increment: 1,
                offset: 1,
                unsigned: false,
                keyspace_id: 0,
            }]
        );
        drop(alloc_requests);
        let rebase_requests = client.rebase_requests.lock().expect("rebase requests lock");
        assert_eq!(
            rebase_requests.as_slice(),
            &[AutoIdServiceRebaseRequest {
                db_id: 2,
                table_id: 9,
                new_base: 42,
                force: false,
                unsigned: false,
                keyspace_id: 0,
            }]
        );
        drop(rebase_requests);

        allocator
            .transfer(&call, 2, 9)
            .expect("same binding transfer is a no-op");
        assert_eq!(
            client
                .alloc_requests
                .lock()
                .expect("allocation requests lock")
                .len(),
            1
        );
    }

    /// Source: `pkg/meta/autoid/autoid_service_test.go` transfer rollback.
    /// A failed destination rebase restores the source binding so a later
    /// operation cannot accidentally address the new database.
    #[test]
    fn transfer_restores_source_binding_when_destination_rebase_fails() {
        let client = Arc::new(TransferRecordingRpc {
            alloc_requests: Mutex::new(Vec::new()),
            rebase_requests: Mutex::new(Vec::new()),
            alloc_responses: Mutex::new(VecDeque::from([Ok((0, 17))])),
            rebase_responses: Mutex::new(VecDeque::from([
                Err(AutoIdServiceRpcError::Other(
                    "destination unavailable".to_owned(),
                )),
                Err(AutoIdServiceRpcError::Other(
                    "source unavailable".to_owned(),
                )),
            ])),
        });
        let allocator = SinglePointAlloc::new(Arc::clone(&client), 1, 9, false, 0);
        let call = AutoIdCall::new(Duration::from_secs(1), &tidb_gocontext::Context::background());

        assert_eq!(
            allocator.transfer(&call, 2, 9),
            Err(AutoIdServiceError::Rpc(AutoIdServiceRpcError::Other(
                "destination unavailable".to_owned()
            )))
        );
        assert_eq!(
            allocator.rebase(&call, 18, false),
            Err(AutoIdServiceError::Rpc(AutoIdServiceRpcError::Other(
                "source unavailable".to_owned()
            )))
        );

        let rebase_requests = client.rebase_requests.lock().expect("rebase requests lock");
        assert_eq!(rebase_requests[0].db_id, 2);
        assert_eq!(rebase_requests[0].new_base, 17);
        assert_eq!(rebase_requests[1].db_id, 1);
        assert_eq!(rebase_requests[1].new_base, 18);
    }

    /// Source: `pkg/meta/autoid/autoid_service_test.go`'s
    /// `keeps the greatest out-of-order allocation response` and
    /// `TestAutoIDRPCRetry/reaches the common limit` cases.
    #[test]
    fn allocation_tracks_maximum_and_rpc_retry_limit_is_bounded() {
        let successful = Arc::new(ScriptedAutoIdServiceRpc {
            alloc_responses: Mutex::new(VecDeque::from([Ok((0, 7)), Ok((1, 3))])),
            alloc_calls: AtomicUsize::new(0),
        });
        let allocator = SinglePointAlloc::new(Arc::clone(&successful), 1, 1, false, 0);
        let call = AutoIdCall::new(Duration::from_secs(5), &tidb_gocontext::Context::background());

        assert_eq!(allocator.alloc(&call, 1, 1, 1), Ok((0, 7)));
        assert_eq!(allocator.alloc(&call, 1, 1, 1), Ok((1, 3)));
        assert_eq!(allocator.last_allocated(), 7);
        assert_eq!(allocator.rebase(&call, 2, false), Ok(()));
        assert_eq!(allocator.last_allocated(), 7);
        assert_eq!(allocator.rebase(&call, 2, true), Ok(()));
        assert_eq!(allocator.last_allocated(), 2);

        let unsigned = Arc::new(ScriptedAutoIdServiceRpc {
            alloc_responses: Mutex::new(VecDeque::from([Ok((0, 2)), Ok((1, -2))])),
            alloc_calls: AtomicUsize::new(0),
        });
        let unsigned_allocator = SinglePointAlloc::new(Arc::clone(&unsigned), 1, 1, true, 0);
        assert_eq!(unsigned_allocator.alloc(&call, 1, 1, 1), Ok((0, 2)));
        assert_eq!(unsigned_allocator.alloc(&call, 1, 1, 1), Ok((1, -2)));
        assert_eq!(unsigned_allocator.last_allocated(), -2);
        assert_eq!(unsigned_allocator.rebase(&call, 3, false), Ok(()));
        assert_eq!(unsigned_allocator.last_allocated(), -2);
        assert_eq!(unsigned_allocator.rebase(&call, 3, true), Ok(()));
        assert_eq!(unsigned_allocator.last_allocated(), 3);

        let failing = Arc::new(ScriptedAutoIdServiceRpc {
            alloc_responses: Mutex::new(VecDeque::from([
                Err(AutoIdServiceRpcError::Rpc("first RPC failure".to_owned())),
                Err(AutoIdServiceRpcError::Rpc("final RPC failure".to_owned())),
                Err(AutoIdServiceRpcError::Rpc(
                    "unexpected third call".to_owned(),
                )),
            ])),
            alloc_calls: AtomicUsize::new(0),
        });
        let mut allocator = SinglePointAlloc::new(Arc::clone(&failing), 1, 1, false, 0);
        allocator.rpc_retry_policy = AutoIdServiceRetryPolicy {
            min_errors: 2,
            min_duration: Duration::ZERO,
        };
        let err = allocator
            .alloc(&call, 1, 1, 1)
            .expect_err("two RPC errors reach the configured retry limit");
        assert!(matches!(
            err,
            AutoIdServiceError::RpcRetryLimit {
                operation: "alloc",
                error_count: 2,
                last_error: AutoIdServiceRpcError::Rpc(ref message),
                ..
            } if message == "final RPC failure"
        ));
        assert_eq!(failing.alloc_calls.load(Ordering::Relaxed), 2);
    }

    /// Source: `pkg/meta/autoid/autoid_service_test.go::TestAutoIDRPCRetryPolicy`.
    #[test]
    fn retry_policy_uses_go_defaults_and_and_semantics() {
        let default = AutoIdServiceRetryPolicy::default();
        assert_eq!(default.min_errors, 10);
        assert_eq!(default.min_duration, Duration::from_secs(15));

        let policy = AutoIdServiceRetryPolicy {
            min_errors: 3,
            min_duration: Duration::from_secs(2),
        };
        let start = Instant::now();
        let mut state = AutoIdServiceRetryState::default();
        assert!(!state.observe(start, policy));
        assert!(!state.observe(start + Duration::from_secs(1), policy));
        assert!(state.observe(start + Duration::from_secs(2), policy));

        let mut count_only = AutoIdServiceRetryState::default();
        assert!(!count_only.observe(start, policy));
        assert!(!count_only.observe(start, policy));
        assert!(!count_only.observe(start, policy));

        let mut duration_only = AutoIdServiceRetryState::default();
        assert!(!duration_only.observe(start, policy));
        assert!(!duration_only.observe(start + Duration::from_secs(3), policy));
    }

    /// Source: `pkg/meta/autoid/autoid_service_test.go::TestBackoffCtxAware`.
    #[test]
    fn test_backoff_ctx_aware() {
        let mut backoff = AutoIdServiceBackoff::default();

        let start = Instant::now();
        backoff.backoff(None).unwrap();
        let elapsed = start.elapsed();
        assert!(elapsed >= AUTO_ID_BACKOFF_MIN);
        assert!(elapsed <= AUTO_ID_BACKOFF_MIN + Duration::from_millis(50));

        backoff.reset();
        let start = Instant::now();
        assert_eq!(
            backoff.backoff(Some(&canceled_call())),
            Err(AutoIdServiceError::Cancelled)
        );
        assert!(start.elapsed() < Duration::from_millis(10));

        backoff.reset();
        let (scope, cancel_from_thread) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        let worker = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            cancel_from_thread.cancel();
        });
        let call = AutoIdCall::new(Duration::from_secs(1), &scope);
        let start = Instant::now();
        let _ = backoff.backoff(Some(&call));
        assert!(start.elapsed() < Duration::from_millis(50));
        worker.join().unwrap();
    }
}
