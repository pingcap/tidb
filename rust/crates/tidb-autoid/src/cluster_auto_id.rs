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

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::RwLock;
use std::time::{Duration, Instant};

use crate::autoid_errors::{ERR_AUTOINC_READ_FAILED, ERR_INVALID_INCREMENT_AND_OFFSET};
use crate::counter_txn::run_counter_txn;
use crate::AutoIdCall;
use crate::{advance, calc_needed_batch_size, AllocatorRuntimeStats, AutoIdStore, AutoIdStoreError};
use tidb_gocontext::CtxError;
use tidb_log::{Field, Value};
use tidb_meta::key;
use tidb_metrics::meta::{observe_operation, AUTOID_OPERATION_DURATION, GLOBAL_AUTO_ID, TABLE_AUTO_ID_ALLOC, TABLE_AUTO_ID_REBASE};
use tidb_metrics::session::AUTO_ID_REQ_DURATION;
use tidb_model::table_info::TableInfo;
use tidb_terror::MysqlError;
use tidb_kv::kv_storage::Storage;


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
    /// Go `ctx.Err()`: the caller cancelled the call or its deadline passed.
    Context(CtxError),
    /// Go `errInvalidIncrementAndOffset`: `increment` or `offset` was outside
    /// the inclusive `[1, 65535]` range.
    InvalidIncrementAndOffset {
        /// Rejected increment.
        increment: i64,
        /// Rejected offset.
        offset: i64,
    },
    /// A non-retryable discovery, transport, or service failure.
    Rpc(AutoIdServiceRpcError),
    /// Go `rpcRetryLimitError`: repeated RPC failures reached the client's
    /// count-and-duration limit.
    RpcRetryLimit(MysqlError),
}

/// Go `err.Error()`.
impl std::fmt::Display for AutoIdServiceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        AutoIdStoreError::from(self.clone()).fmt(formatter)
    }
}

impl std::error::Error for AutoIdServiceError {}

impl From<AutoIdServiceError> for AutoIdStoreError {
    fn from(error: AutoIdServiceError) -> Self {
        match error {
            AutoIdServiceError::Context(error) => Self::new(error.to_string()),
            AutoIdServiceError::InvalidIncrementAndOffset { increment, offset } => MysqlError::from_owned_terror(
                ERR_INVALID_INCREMENT_AND_OFFSET.gen_with_stack_by_args(&[increment.into(), offset.into()]),
            )
            .into(),
            AutoIdServiceError::Rpc(error) => Self::new(error.to_string()),
            AutoIdServiceError::RpcRetryLimit(error) => Self::rpc_retry_limit(error),
        }
    }
}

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
        self.error_count += 1;
        let elapsed = self.elapsed(now);
        policy.min_errors > 0 && self.error_count >= policy.min_errors && elapsed >= policy.min_duration
    }

    /// Go `now.Sub(state.firstError)`.
    fn elapsed(&mut self, now: Instant) -> Duration {
        now.duration_since(*self.first_error.get_or_insert(now))
    }
}

/// Go `rpcRetryRequestSequence`.
static RPC_RETRY_REQUEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);
/// Go `rpcRetryAction`.
const RPC_RETRY_ACTION: &str = "check AutoID service availability and connectivity, then retry the statement";

/// Go `rpcRetryLogState`: what one request logs about its RPC retries.
struct RpcRetryLogState {
    operation: &'static str,
    keyspace_id: u32,
    db_id: i64,
    table_id: i64,
    request_started: Instant,
    request_id: u64,
    rpc_error_count: usize,
    active: bool,
    terminal_emitted: bool,
}

impl RpcRetryLogState {
    /// Go `newRPCRetryLogState`.
    fn new(operation: &'static str, keyspace_id: u32, db_id: i64, table_id: i64) -> Self {
        Self {
            operation,
            keyspace_id,
            db_id,
            table_id,
            request_started: Instant::now(),
            request_id: 0,
            rpc_error_count: 0,
            active: false,
            terminal_emitted: false,
        }
    }

    /// The fields every line of the request starts with.
    fn fields(&self) -> Vec<Field> {
        vec![
            Field::new("category", Value::Str("autoid client".to_owned())),
            Field::new("autoid-request-id", Value::U64(self.request_id)),
            Field::new("operation", Value::Str(self.operation.to_owned())),
            Field::new("keyspace-id", Value::U64(u64::from(self.keyspace_id))),
            Field::new("db-id", Value::I64(self.db_id)),
            Field::new("table-id", Value::I64(self.table_id)),
            Field::duration("request-elapsed", self.request_started.elapsed()),
        ]
    }

    fn observe_rpc_retry(&mut self) {
        self.rpc_error_count += 1;
        if self.active {
            return;
        }
        self.active = true;
        self.request_id = RPC_RETRY_REQUEST_SEQUENCE.fetch_add(1, Ordering::Relaxed) + 1;
        let mut fields = self.fields();
        fields.push(Field::new("rpc-error-count", Value::I64(self.rpc_error_count as i64)));
        tidb_logutil::bg_logger().info("autoid request entered RPC retry", &fields);
    }

    fn complete<T>(&self, result: &Result<T, AutoIdServiceError>) {
        if !self.active || self.terminal_emitted {
            return;
        }
        let outcome = match result {
            Ok(_) => "recovered",
            Err(AutoIdServiceError::Context(_)) => "context-canceled",
            Err(_) => "failed",
        };
        let mut fields = self.fields();
        fields.push(Field::new("rpc-error-count", Value::I64(self.rpc_error_count as i64)));
        fields.push(Field::new("outcome", Value::Str(outcome.to_owned())));
        if let Err(error) = result {
            fields.push(tidb_logutil::zap_error(error));
        }
        tidb_logutil::bg_logger().info("autoid request completed after RPC retry", &fields);
    }

    fn fast_fail(&mut self, error_count: usize, elapsed: Duration, error: &AutoIdServiceError) {
        self.terminal_emitted = true;
        let mut fields = self.fields();
        fields.extend([
            Field::duration("rpc-retry-elapsed", elapsed),
            Field::new("rpc-error-count", Value::I64(error_count as i64)),
            Field::new("outcome", Value::Str("fast-failed".to_owned())),
            Field::new("action", Value::Str(RPC_RETRY_ACTION.to_owned())),
            tidb_logutil::zap_error(error),
        ]);
        tidb_logutil::bg_logger().warn("autoid request stopped after reaching RPC retry limit", &fields);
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
        tidb_logutil::bg_logger().info("alloc autoid", &[Field::new("dbID", Value::I64(db_id))]);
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
        let start = Instant::now();
        let (min, max) = self.retry_rpc("alloc", call, db_id, table_id, || {
            let client_start = Instant::now();
            let response = self.client.alloc_auto_id(call, request);
            match &response {
                // No request was sent.
                Err(AutoIdServiceRpcError::Other(_)) => {}
                Err(AutoIdServiceRpcError::Rpc(_)) => {
                    observe_operation(&AUTOID_OPERATION_DURATION, TABLE_AUTO_ID_ALLOC, &Err::<(), ()>(()), client_start);
                }
                Ok(_) | Err(AutoIdServiceRpcError::Service(_)) => {
                    observe_operation(&AUTOID_OPERATION_DURATION, TABLE_AUTO_ID_ALLOC, &Ok::<(), ()>(()), client_start);
                }
            }
            response
        })?;
        AUTO_ID_REQ_DURATION.observe(start.elapsed().as_secs_f64());
        self.update_last_allocated(max);
        Ok((min, max))
    }

    /// The retry loop of Go `singlePointAlloc.alloc` and `rebaseRPC`.
    fn retry_rpc<T>(
        &self,
        operation: &'static str,
        call: &AutoIdCall,
        db_id: i64,
        table_id: i64,
        mut request: impl FnMut() -> Result<T, AutoIdServiceRpcError>,
    ) -> Result<T, AutoIdServiceError> {
        let mut backoff = AutoIdServiceBackoff::default();
        let mut request_log = RpcRetryLogState::new(operation, self.keyspace_id, db_id, table_id);
        let mut retry_state = AutoIdServiceRetryState::default();
        let result = loop {
            match request() {
                Ok(response) => break Ok(response),
                Err(AutoIdServiceRpcError::Rpc(error)) => {
                    let retried = self
                        .handle_rpc_retry_error(call, &error, &mut retry_state, &mut request_log)
                        .and_then(|()| backoff.backoff(Some(call)));
                    if let Err(error) = retried {
                        break Err(error);
                    }
                }
                Err(error) => break Err(AutoIdServiceError::Rpc(error)),
            }
        };
        request_log.complete(&result);
        result
    }

    /// Go `handleRPCRetryError`; the transport has reset the connection.
    fn handle_rpc_retry_error(
        &self,
        call: &AutoIdCall,
        rpc_error: &str,
        state: &mut AutoIdServiceRetryState,
        request_log: &mut RpcRetryLogState,
    ) -> Result<(), AutoIdServiceError> {
        stopped(call)?;
        let now = Instant::now();
        request_log.observe_rpc_retry();
        if !state.observe(now, self.rpc_retry_policy) {
            return Ok(());
        }
        stopped(call)?;
        let elapsed = state.elapsed(now);
        let error = new_rpc_retry_limit_error(request_log, state.error_count, elapsed, rpc_error);
        request_log.fast_fail(state.error_count, elapsed, &error);
        Err(error)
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
        let request = AutoIdServiceRebaseRequest {
            db_id,
            table_id,
            new_base,
            force,
            unsigned: self.unsigned,
            keyspace_id: self.keyspace_id,
        };
        let start = Instant::now();
        let result = self.retry_rpc("rebase", call, db_id, table_id, || self.client.rebase(call, request));
        if result.is_ok() {
            if force {
                self.last_allocated.store(new_base, Ordering::Release);
            } else {
                self.update_last_allocated(new_base);
            }
        }
        observe_operation(&AUTOID_OPERATION_DURATION, TABLE_AUTO_ID_REBASE, &result, start);
        result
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

/// Go `newRPCRetryLimitError`.
fn new_rpc_retry_limit_error(
    request: &RpcRetryLogState,
    error_count: usize,
    elapsed: Duration,
    rpc_error: &str,
) -> AutoIdServiceError {
    // Go `elapsed.Round(time.Millisecond)`.
    let elapsed_ms = (elapsed + Duration::from_micros(500)).as_millis() as i64;
    AutoIdServiceError::RpcRetryLimit(MysqlError::from_owned_terror(ERR_AUTOINC_READ_FAILED.generate(format!(
        "autoid {} failed after {error_count} RPC errors over {}; keyspace_id={}, db_id={}, table_id={}; last RPC error: {rpc_error}; {RPC_RETRY_ACTION}",
        request.operation,
        tidb_goruntime::go_duration::format_go_duration_ms(elapsed_ms),
        request.keyspace_id,
        request.db_id,
        request.table_id,
    ))))
}

#[derive(Debug, Default)]
struct AutoIdServiceBackoff {
    duration: Duration,
}

impl AutoIdServiceBackoff {
    #[cfg(test)]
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
    call.cancellation().err().map_or(Ok(()), |error| Err(AutoIdServiceError::Context(error)))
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
            .map_err(Into::into)
    }
    fn rebase(
        &self,
        call: &AutoIdCall,
        base: u64,
        force: bool,
    ) -> Result<(), AutoIdStoreError> {
        self.rebase(call, base as i64, force)
            .map_err(Into::into)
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

/// The database whose meta keys hold `table`'s counters: a table or sequence
/// renamed into another database keeps them where they were (Go
/// `NewSequenceAllocator` / `NewAllocatorsFromTblInfo`).
#[must_use]
pub fn auto_id_schema(db_id: i64, table: &TableInfo) -> i64 {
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
    /// `decide`'s, the read's, or the commit's.
    pub fn run_counter_txn<T>(
        &self,
        mut decide: impl FnMut(i64) -> Result<(Option<i64>, T), MysqlError>,
    ) -> Result<T, MysqlError> {
        self.transact(None, None, |stored| decide(stored as i64).map(|(next, outcome)| (next.map(|next| next as u64), outcome)))
    }

    /// One read-modify-write of the counter key in `kv.RunInNewTxn`.
    ///
    /// `decide` sees the stored value as its 64-bit pattern -- Go's absent key
    /// reads as 0 (`HGetInt64`) -- and returns what the key should hold plus
    /// what the caller gets back. Returning `None` for the new value commits
    /// nothing, which is Go's "required base satisfied, we don't need to
    /// update KV". `region` is Go's inside the transaction's function
    /// (`alloc.alloc4Signed` / `alloc.alloc4Unsigned`).
    fn transact<T>(
        &self,
        region: Option<&'static str>,
        stats: Option<&AllocatorRuntimeStats>,
        mut decide: impl FnMut(u64) -> Result<(Option<u64>, T), MysqlError>,
    ) -> Result<T, MysqlError> {
        run_counter_txn(&*self.opener, self.timeout, stats, |txn| {
            let _region = region.map(tidb_tracing::start_thread_region);
            let (next, outcome) = decide(txn.get_counter(&self.counter_key)? as u64)?;
            if let Some(next) = next {
                txn.set_counter(&self.counter_key, next as i64)?;
            }
            Ok(outcome)
        })
    }

    /// [`Self::transact`] whose time and result Go's `AutoIDHistogram` records
    /// as `operation`.
    fn observed<T>(
        &self,
        operation: &str,
        region: Option<&'static str>,
        stats: Option<&AllocatorRuntimeStats>,
        decide: impl Fn(u64) -> (Option<u64>, T),
    ) -> Result<T, AutoIdStoreError> {
        let start_time = Instant::now();
        let result = self.transact(region, stats, |current| Ok(decide(current)));
        observe_operation(&AUTOID_OPERATION_DURATION, operation, &result, start_time);
        Ok(result?)
    }

    /// An allocation, which Go's transaction fails with `ErrAutoincReadFailed`
    /// when no room is left; the empty range says so to the caller.
    fn observed_alloc(
        &self,
        unsigned: bool,
        stats: Option<&AllocatorRuntimeStats>,
        decide: impl Fn(u64) -> (Option<u64>, (u64, u64)),
    ) -> Result<(u64, u64), AutoIdStoreError> {
        let start_time = Instant::now();
        let result = self.transact(Some(alloc_region(unsigned)), stats, |current| Ok(decide(current)));
        let exhausted = if matches!(result, Ok((base, end)) if base == end) { Err(()) } else { result.as_ref().map(drop).map_err(drop) };
        observe_operation(&AUTOID_OPERATION_DURATION, TABLE_AUTO_ID_ALLOC, &exhausted, start_time);
        Ok(result?)
    }
}

impl AutoIdStore for ClusterAutoIdStore {
    fn reserve(&self, step: u64, unsigned: bool) -> Result<(u64, u64), AutoIdStoreError> {
        self.observed_alloc(unsigned, None, |current| {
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
        self.observed(GLOBAL_AUTO_ID, None, None, |current| (None, current.wrapping_add(1)))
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
        self.observed_alloc(unsigned, stats, |current| {
            batch_reservation(current, minimum_step, n, increment, offset, unsigned)
        })
    }

    fn rebase(
        &self,
        required: u64,
        unsigned: bool,
        stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(), AutoIdStoreError> {
        self.observed(TABLE_AUTO_ID_REBASE, None, stats, |current| {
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
        self.observed(TABLE_AUTO_ID_REBASE, None, stats, |current| {
            rebase_reservation(current, required, step, unsigned)
        })
    }

    fn force_rebase(&self, required: u64, _unsigned: bool) -> Result<(), AutoIdStoreError> {
        self.observed(TABLE_AUTO_ID_REBASE, None, None, |current| {
            if current == required {
                (None, ())
            } else {
                (Some(required), ())
            }
        })
    }

    fn reset(&self) -> Result<(), AutoIdStoreError> {
        self.observed(TABLE_AUTO_ID_REBASE, None, None, |current| {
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
        assert_eq!(counter.run_counter_txn(|stored| Ok((Some(stored + 1), stored))).unwrap(), 0);
        assert_eq!(store.begun(), 2);

        let store = ScriptedStore::new([not_retryable()]);
        let counter = ClusterAutoIdStore::over_key(store.storage(), b"counter".to_vec(), Duration::from_secs(1));
        let error = counter.run_counter_txn(|stored| Ok((Some(stored + 1), stored))).unwrap_err();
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
            .run_counter_txn(|stored| {
                assert_eq!(registered(), [true, false]);
                Ok((Some(stored + 1), stored))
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
        let store = ScriptedStore::new((0..tidb_kv::MAX_RETRY_COUNT).map(|_| write_conflict()));
        let counter = ClusterAutoIdStore::over_key(store.storage(), b"counter".to_vec(), Duration::from_secs(1));
        let started = std::time::Instant::now();
        let error = counter.run_counter_txn(|stored| Ok((Some(stored + 1), stored))).unwrap_err();
        assert_eq!(store.begun(), tidb_kv::MAX_RETRY_COUNT as usize);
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
            Err(AutoIdServiceError::Context(CtxError::Canceled))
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
            Err(AutoIdServiceError::Context(CtxError::Canceled))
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
        let err = AutoIdStoreError::from(err);
        assert!(err.is_rpc_retry_limit_error());
        let err = MysqlError::from(err);
        assert!(err.equal(&ERR_AUTOINC_READ_FAILED));
        assert_eq!(err.code, 1467);
        assert!(
            err.message.starts_with("autoid alloc failed after 2 RPC errors over ")
                && err.message.ends_with(
                    "; keyspace_id=0, db_id=1, table_id=1; last RPC error: final RPC failure; check AutoID service \
                     availability and connectivity, then retry the statement"
                ),
            "{}",
            err.message
        );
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
            Err(AutoIdServiceError::Context(CtxError::Canceled))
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

    fn rpc(message: &str) -> AutoIdServiceRpcError {
        AutoIdServiceRpcError::Rpc(message.to_owned())
    }

    /// A service answering `errors` and then successes to both operations.
    fn scripted(errors: &[AutoIdServiceRpcError]) -> Arc<TransferRecordingRpc> {
        Arc::new(TransferRecordingRpc {
            alloc_requests: Mutex::default(),
            rebase_requests: Mutex::default(),
            alloc_responses: Mutex::new(errors.iter().cloned().map(Err).chain([Ok((1, 2))]).collect()),
            rebase_responses: Mutex::new(errors.iter().cloned().map(Err).chain([Ok(())]).collect()),
        })
    }

    /// Go `newRPCRetryTestAllocator` and `runOperation`: the answer of
    /// `operation` and how many requests it sent.
    fn run_operation(
        client: &Arc<TransferRecordingRpc>,
        call: &AutoIdCall,
        operation: &str,
    ) -> (Result<(), AutoIdServiceError>, usize) {
        let mut allocator = SinglePointAlloc::new(Arc::clone(client), 11, 22, false, 33);
        allocator.rpc_retry_policy = AutoIdServiceRetryPolicy { min_errors: 3, min_duration: Duration::ZERO };
        if operation == "alloc" {
            let result = allocator.alloc(call, 1, 1, 1).map(drop);
            (result, client.alloc_requests.lock().unwrap().len())
        } else {
            (allocator.rebase(call, 100, false), client.rebase_requests.lock().unwrap().len())
        }
    }

    /// Go `pkg/meta/autoid/autoid_service_test.go::TestAutoIDRPCRetry`.
    #[test]
    fn test_auto_id_rpc_retry() {
        const ENTERED: &str = "autoid request entered RPC retry";
        const COMPLETED: &str = "autoid request completed after RPC retry";
        const STOPPED: &str = "autoid request stopped after reaching RPC retry limit";
        const UNAVAILABLE: &str = "rpc error: code = Unavailable desc = temporary connection failure";
        let call = || AutoIdCall::new(Duration::from_secs(5), &tidb_gocontext::Context::background());
        // Go `observeRetryLogs`.
        let observe = || {
            let (logger, logs) = tidb_logutil::observer::new(tidb_log::Level::Info);
            (tidb_log::replace_globals(logger), logs)
        };

        // reaches the common limit
        let not_leader = rpc("rpc error: code = Unknown desc = not leader");
        let last = rpc("rpc error: code = Internal desc = final retry failure at 100%");
        for (operation, errors) in [
            ("alloc", [not_leader.clone(), not_leader.clone(), not_leader.clone()]),
            ("rebase", [not_leader, rpc(UNAVAILABLE), last]),
        ] {
            let (restore, logs) = observe();
            let (result, calls) = run_operation(&scripted(&errors), &call(), operation);
            restore.restore();
            let error = AutoIdStoreError::from(result.unwrap_err());
            assert!(error.is_rpc_retry_limit_error(), "{error}");
            let text = error.to_string();
            assert!(text.starts_with("[autoid:1467]"), "{text}");
            assert!(text.contains("3 RPC errors"), "{text}");
            assert!(text.contains(&errors[2].to_string()), "{text}");
            assert!(text.contains(RPC_RETRY_ACTION), "{text}");
            assert_eq!(calls, 3);

            let (starts, terminals) = (logs.filter_message(ENTERED), logs.filter_message(STOPPED));
            assert_eq!((starts.len(), terminals.len()), (1, 1));
            let (start, terminal) = (starts[0].context_map(), terminals[0].context_map());
            assert_eq!(start["autoid-request-id"], terminal["autoid-request-id"]);
            assert_eq!(terminal["operation"], operation);
            assert_eq!(terminal["rpc-error-count"], "3");
            assert_eq!(terminal["outcome"], "fast-failed");
            assert!(logs.filter_message(COMPLETED).is_empty());
        }

        // recovers before the limit
        for operation in ["alloc", "rebase"] {
            let (restore, logs) = observe();
            let (result, calls) = run_operation(&scripted(&[rpc(UNAVAILABLE), rpc(UNAVAILABLE)]), &call(), operation);
            restore.restore();
            result.unwrap();
            assert_eq!(calls, 3);
            let (starts, completions) = (logs.filter_message(ENTERED), logs.filter_message(COMPLETED));
            assert_eq!((starts.len(), completions.len()), (1, 1));
            let (start, completion) = (starts[0].context_map(), completions[0].context_map());
            assert_eq!(start["autoid-request-id"], completion["autoid-request-id"]);
            assert_eq!(completion["rpc-error-count"], "2");
            assert_eq!(completion["outcome"], "recovered");
            assert!(logs.filter_message(STOPPED).is_empty());
        }

        // non RPC errors are not retried; normal success adds no retry logs
        let (restore, logs) = observe();
        let other = AutoIdServiceRpcError::Other("local validation failed".to_owned());
        for operation in ["alloc", "rebase"] {
            for call in [call(), canceled_call()] {
                let (result, calls) = run_operation(&scripted(&[other.clone()]), &call, operation);
                let error = result.unwrap_err();
                assert_eq!(error, AutoIdServiceError::Rpc(other.clone()));
                assert!(!AutoIdStoreError::from(error).is_rpc_retry_limit_error());
                assert_eq!(calls, 1);
            }
            run_operation(&scripted(&[]), &call(), operation).0.unwrap();
        }
        restore.restore();
        for message in [ENTERED, COMPLETED, STOPPED] {
            assert!(logs.filter_message(message).is_empty(), "{message}");
        }
    }
}
