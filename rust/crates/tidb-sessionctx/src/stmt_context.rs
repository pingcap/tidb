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

//! The per-statement evaluation context, which is Go's `StatementContext`.

use tidb_stmtctx::ProcessPlanInfo;
use tidb_kv::keys_read::KeysReadBudget;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use tidb_goruntime::sync::Mutex;

use tidb_datatype::Datum;
use tidb_context::WarningLevel;
use tidb_context::WarningCollector;
use tidb_kv::ReplicaReadType;
use tidb_context::SqlWarn;
use tidb_exprctx::Columns;
use tidb_exprctx::CurrentTso;
use tidb_exprctx::ErrorLevel;
use tidb_mathutil::MysqlRng;

const MAX_WARNING_COUNT: usize = u16::MAX as usize;
/// Go `vardef.DefDistSQLScanConcurrency`, the value a context built without
/// a session behind it sends.
const DEFAULT_DIST_SQL_SCAN_CONCURRENCY: u64 =
    tidb_vardef::defaults::DEF_DIST_SQL_SCAN_CONCURRENCY as u64;

use tidb_variable::mem_quota::StatementMemory;
use tidb_vardef::OomAction;
use crate::statement_pushdown::{push_down_flags, PushDownFlagsInput, StatementKind};
use tidb_errctx::{ErrGroup, Level, LevelMap};
use tidb_spill_storage::SpillStorage;

static NEXT_STATEMENT_CONTEXT_ID: AtomicU64 = AtomicU64::new(1);

use tidb_variable::session_vars::DdlReorgVars;

/// Go `privilege.Manager.RequestVerificationWithUser`, as the planner asks it
/// for a `SQL SECURITY DEFINER` view's definer: may this definer hold this
/// privilege on this object, `(user, host, database, table, column,
/// privilege)`.
pub type ViewDefinerPrivilegeCheck = Arc<
    dyn Fn(&str, &str, &str, &str, &str, tidb_mysql::PrivilegeType) -> bool + Send + Sync,
>;

/// Go `privilege.Manager.RequestVerification(activeRoles, ...)`: does this
/// session hold this privilege, `(database, table, column, privilege)` for
/// its own account with its active roles.
pub type SessionPrivilegeCheck =
    Arc<dyn Fn(&str, &str, &str, tidb_mysql::PrivilegeType) -> bool + Send + Sync>;

use tidb_variable::MdlRelatedTableRecorder;

/// Which of Go's mutually exclusive `StatementContext` statement-kind
/// booleans this statement sets (`InInsertStmt`, `InUpdateStmt`/
/// `InDeleteStmt`, `InSelectStmt`, `InLoadDataStmt`).
///
/// Go keeps four independent flags and `PushDownFlags` reads them in a fixed
/// precedence; `ResetContextOfStmt` only ever sets one, so one value says the
/// same thing without the unreachable combinations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StatementClass {
    /// A statement whose `ResetContextOfStmt` arm sets no kind flag -- `SHOW`,
    /// `SET`, DDL, and the `default` arm.
    #[default]
    Other,
    /// `*ast.InsertStmt`, including `INSERT ... SELECT` and `REPLACE`.
    Insert,
    /// `*ast.UpdateStmt`.
    Update,
    /// `*ast.DeleteStmt`: shares UPDATE's TiKV bit, but not all type flags.
    Delete,
    /// `*ast.SelectStmt` and `*ast.SetOprStmt`.
    Select,
    /// `*ast.LoadDataStmt`.
    LoadData,
}

/// Go `variable.RetryInfo`'s `autoIncrementIDs`
/// (`pkg/sessionctx/variable/session.go:110-117`): the AUTO_INCREMENT ids a
/// statement assigned, kept so that a statement RUN AGAIN after a write
/// conflict writes the ids it already picked instead of fresh ones.
///
/// The gap a fresh allocation would leave is not the problem -- TiDB leaves
/// auto-increment gaps of its own and they are legal. `LAST_INSERT_ID()` is:
/// a client that inserts a row and then reads `LAST_INSERT_ID()` to key a
/// child row would be handed a value naming a row that was never written,
/// silently, and only under contention.
///
/// Go carries ONE list plus a cursor it rewinds per attempt
/// (`pkg/session/session.go:1197`), consuming from the front and appending
/// whatever it had to allocate beyond the end
/// (`pkg/executor/insert_common.go:968-1021`). Two lists say the same thing
/// without the flag Go needs to tell "record" from "replay" apart -- and
/// without Go's one incoherent case, where a replay that assigns FEWER ids
/// than the attempt before leaves a stale id stranded mid-list and shifts
/// every later row's id on the attempt after that.
///
/// # Which ids go in, and which come back out
///
/// Every id a row is given is RECORDED, including one the row supplied
/// itself; but only a row that needs an id CONSUMES from the cursor. The two
/// rules are not symmetric and it is tempting to make them so -- both
/// symmetric readings are wrong, and each is wrong by exactly one id per
/// explicit id in the batch. Go's `INSERT ... VALUES` arm is
/// `lazyAdjustAutoIncrementDatum` (`insertRows` sets `lazyFillAutoID`
/// unconditionally, `insert_common.go:237`); it records in the explicit arm at
/// `:902` and in the allocating arm at `:946`, but `continue`s past the
/// explicit arm at `:894-903` without ever reaching the consume loop at
/// `:909-921`.
///
/// Measured on TiDB over `mockstore`, with `mockCommitRetryForAutoIncID`
/// failing the first commit of an autocommit statement:
///
/// ```text
/// create table t (id int primary key auto_increment, v int)
///
/// -- mixed batch: the explicit id is recorded but not consumed, so the
/// -- NULL row's cursor read returns the EXPLICIT id, not the allocated one
/// insert into t (v) values (10)                  -> rows=[[1 10]] last_insert_id=1
/// insert into t (id, v) values (1,11),(NULL,20)
///   on duplicate key update v = 11               -> rows=[[1 11]] last_insert_id=2
///
/// -- control, no explicit id in the batch: exact reuse, no drift
/// insert into t2 values (NULL,11),(NULL,20)      -> rows=[[1 11] [2 20]] last_insert_id=1
/// ```
///
/// The control is what keeps the rule honest: a port that consumed the cursor
/// for explicit ids too passes it and still drifts on the mixed batch, and a
/// port that recorded only allocated ids passes it as well.
#[derive(Debug, Default)]
struct RetryIdQueue {
    previous: Vec<u64>,
    taken: usize,
    current: Vec<u64>,
}

impl RetryIdQueue {
    fn begin_attempt(&mut self) {
        self.previous = std::mem::take(&mut self.current);
        self.taken = 0;
    }

    fn clean(&mut self) {
        self.previous.clear();
        self.current.clear();
        self.taken = 0;
    }

    fn reuse(&mut self) -> Option<u64> {
        let id = self.previous.get(self.taken).copied()?;
        self.taken += 1;
        Some(id)
    }

    fn pending(&self) -> bool {
        self.taken < self.previous.len()
    }

    fn record(&mut self, id: u64) {
        self.current.push(id);
    }
}

#[derive(Debug, Default)]
/// Session retry state for AUTO_INCREMENT and AUTO_RANDOM assignments.
pub struct RetryAutoIds {
    increment: RetryIdQueue,
    random: RetryIdQueue,
}

impl RetryAutoIds {
    /// Go's `RetryInfo.ResetOffset` (`pkg/session/session.go:1197`), called
    /// once per replay pass: the attempt that is starting inherits the ids the
    /// attempt that just failed assigned.
    pub fn begin_attempt(&mut self) {
        self.increment.begin_attempt();
        self.random.begin_attempt();
    }

    /// Go's `RetryInfo.Clean`, called when the statement is over however it
    /// ended. Ids must never outlive their statement: the next statement's
    /// rows are not these rows.
    pub fn clean(&mut self) {
        self.increment.clean();
        self.random.clean();
    }

    /// Go's `GetCurrAutoIncrementID`: the id the previous attempt gave the
    /// next row, if it got that far. `None` means allocate -- which covers
    /// both the first attempt and a replay that needs MORE ids than the
    /// attempt before it did.
    pub fn reuse(&mut self) -> Option<u64> {
        self.increment.reuse()
    }

    /// Whether the previous attempt still has an id for the next row (Go
    /// `RetryInfo.Retrying` with `GetCurrAutoIncrementID` answering).
    #[must_use]
    pub fn pending(&self) -> bool {
        self.increment.pending()
    }

    /// Go's `AddAutoIncrementID`: records the id a row was actually given.
    pub fn record(&mut self, id: u64) {
        self.increment.record(id);
    }

    /// Go `GetCurrAutoRandomID` for the next auto-random row.
    pub fn get_curr_auto_random_id(&mut self) -> Option<u64> {
        self.random.reuse()
    }

    /// Go `AddAutoRandomID` for one completed row assignment.
    pub fn add_auto_random_id(&mut self, id: u64) {
        self.random.record(id);
    }
}

/// Session-lived shard selection for row IDs. The random source is
/// intentionally Rust-native; the observable contract is that one shard is
/// retained for `@@tidb_shard_allocate_step` IDs and then replaced.
#[derive(Debug, Default)]
pub struct RowIdShardGenerator {
    step: u64,
    remaining: u64,
    current: u64,
}

impl RowIdShardGenerator {
    /// Ends the current run, so the next id picks a fresh shard.
    ///
    /// Go's generator belongs to the TRANSACTION -- `GetRowIDShardGenerator`
    /// builds one seeded from `TxnCtx.StartTS` and the session drops it when
    /// the transaction ends -- so a run of ids never spans two of them. The
    /// corpus reads that directly: three separate `INSERT`s land three
    /// distinct shards no matter how large `tidb_shard_allocate_step` is,
    /// while the same rows inside one `BEGIN`/`COMMIT` share a run.
    pub fn end_run(&mut self) {
        self.remaining = 0;
    }

    fn next(&mut self, step: u64, count: u64) -> u64 {
        let step = step.max(1);
        if self.step != step {
            self.step = step;
            self.remaining = 0;
        }
        if self.remaining == 0 {
            self.current = u64::from(tidb_fastrand::uint32());
            self.remaining = step;
        }
        self.remaining = self.remaining.saturating_sub(count);
        self.current
    }
}

use tidb_variable::GlobalSysvarAccessor;

/// The statement's snapshot of Go `SessionVars.IndexLookUpPushDownPolicy`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum IndexLookUpPushDownPolicy {
    /// Go `IndexLookUpPushDownPolicyHintOnly`.
    #[default]
    HintOnly,
    /// Go `IndexLookUpPushDownPolicyAffinityForce`.
    AffinityForce,
    /// Go `IndexLookUpPushDownPolicyForce`.
    Force,
}

/// The session/transaction facts read by pinned
/// `checkIndexLookUpPushDownSupported`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexLookupPushDownSession {
    /// Whether the transaction isolation is `REPEATABLE-READ`.
    pub repeatable_read: bool,
    /// Whether replica read is exactly leader-only.
    pub leader_read: bool,
    /// Go `TxnCtx.IsStaleness`.
    pub staleness: bool,
    /// Whether `SnapshotTS != 0`.
    pub historical_read: bool,
    /// Go `SessionVars.MaxKeysRead`.
    pub max_keys_read: u64,
    /// Go `IndexLookUpPushDownPolicy`.
    pub policy: IndexLookUpPushDownPolicy,
}

impl Default for IndexLookupPushDownSession {
    fn default() -> Self {
        Self {
            repeatable_read: true,
            leader_read: true,
            staleness: false,
            historical_read: false,
            max_keys_read: 0,
            policy: IndexLookUpPushDownPolicy::HintOnly,
        }
    }
}

/// The cost environment's session values the statement context reads itself
/// (Go `SessionVars`' index-lookup, projection and join sizes and the MPP
/// enforcement), copied from the planner's cost environment when it is
/// attached. The defaults are the cost environment's.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CostSessionValues {
    /// Go `IndexLookupConcurrency()` before the executor-concurrency fallback.
    pub index_lookup_concurrency: f64,
    /// Go `IndexLookupJoinConcurrency()` before the fallback.
    pub index_lookup_join_concurrency: f64,
    /// Go `IndexJoinBatchSize`.
    pub index_join_batch_size: f64,
    /// Go `IndexLookupSize`.
    pub index_lookup_size: f64,
    /// Go `ProjectionConcurrency()` before the fallback.
    pub projection_concurrency: f64,
    /// Go `SessionVars.IsMPPEnforced()`.
    pub mpp_enforced: bool,
    /// Go `SessionVars.IsMPPAllowed()` (`tidb_allow_mpp`).
    pub mpp_allowed: bool,
}

impl Default for CostSessionValues {
    fn default() -> Self {
        Self {
            index_lookup_concurrency: 5.0,
            index_lookup_join_concurrency: 5.0,
            index_join_batch_size: 25000.0,
            index_lookup_size: 20000.0,
            projection_concurrency: 5.0,
            mpp_enforced: false,
            mpp_allowed: true,
        }
    }
}

/// The session's observation of one statement, as its executors reach it:
/// Go `ExecStmt`'s phase boundaries and `executorStats`' Top SQL
/// registration. One object per statement.
pub trait StatementHooks: Send + Sync {
    /// The statement reached `phase`.
    fn phase(&self, phase: StatementPhase);
    /// Go `RegisterSQLAndPlanInExecForTopProfiling`: registers the
    /// statement's SQL and plan with Top SQL once, when Top profiling is on
    /// as an executor runs.
    fn register_top_profiling(&self);
}

/// Boundaries shared by statement summaries and execution counters.
#[derive(Clone, Copy)]
pub enum StatementPhase {
    /// Physical planning is complete; executor construction has not begun.
    PlanReady,
    /// Executor construction succeeded; Open is about to run.
    ExecutorReady,
}

struct StatementRangeFallback {
    tracker: Arc<tidb_context::PlanCacheTracker>,
    handler: tidb_context::RangeFallbackHandler,
    cache_started: AtomicBool,
}

struct PlannerWarningAppender {
    warnings: Arc<Mutex<Vec<SqlWarn>>>,
}

impl tidb_context::WarnAppender for PlannerWarningAppender {
    fn append_warning(&self, err: tidb_context::WarnErr) {
        self.append(WarningLevel::Warning, err);
    }

    fn append_note(&self, err: tidb_context::WarnErr) {
        self.append(WarningLevel::Note, err);
    }
}

impl PlannerWarningAppender {
    fn append(&self, level: WarningLevel, err: tidb_context::WarnErr) {
        self.warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(SqlWarn::new(level, err));
    }
}

/// Go `TxnAdvisable.AdviseOptimizeWithPlan` as the statement's transaction
/// provider answers it for the executor builder (Go passes the plan as
/// `any`). The provider records its advice itself (repeatable read's
/// `optimizeForNotFetchingLatestTS`, read committed's constant statement
/// timestamp); the answer is read committed's `checkTSInWriteStmt`, which
/// the statement's snapshot reads under as `RCCheckTS`.
pub trait TxnPlanAdvisor: Send + Sync + std::fmt::Debug {
    /// The advice for `plan` (a `PhysicalPlan`).
    fn advise_optimize_with_plan(
        &self,
        plan: &dyn std::any::Any,
        insert_replace_or_on_duplicate: bool,
    ) -> bool;

    /// Go `OptimisticTxnContextProvider.optimizeWithMaxTS`: the plan made
    /// the statement read at `math.MaxUint64`.
    fn optimize_with_max_ts(&self) -> bool {
        false
    }

    /// Go `AdviseWarmup`, which `AdviseOptimizeWithPlanAndThenWarmUp` runs
    /// after the advice: the transaction requests its timestamp now.
    fn advise_warmup(&self) {}

    /// Go `ActivateTxn`'s `prepareTxn` -> `sctx.PrepareTSFuture`: a
    /// transaction not yet prepared requests its timestamp, its future
    /// pipelined as `pipelined` answers (asked only then).
    fn prepare_txn_pipelined(&self, pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>) {
        let _ = pipelined;
    }
}

/// Go `ExecStmt.getMaxExecutionTime`'s DML exemptions, decided from the
/// session when the statement context is built.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DmlTimeoutExempt {
    /// Non-transactional DML, or `tidb_batch_commit`.
    pub all: bool,
    /// Deprecated batch INSERT outside a transaction.
    pub batch_insert: bool,
    /// Deprecated batch DELETE outside a transaction.
    pub batch_delete: bool,
}

/// Go `session.PrepareTSFuture`'s session half, which a transaction's
/// preparation runs, and `txnManager.AdviseWarmup`'s gate on it.
pub trait SessionTxnFuture: Send + Sync + std::fmt::Debug {
    /// Go `SessionVars.BulkDMLEnabled`: `txnManager.AdviseWarmup` warms
    /// nothing up under it, so the transaction prepares at its activation,
    /// after the statement planned (and named its tables).
    fn bulk_dml_enabled(&self) -> bool;

    /// Go `usePipelinedDmlOrWarn` with the session's `PipelinedDMLConfig`
    /// over the latest schema `is` (the session's
    /// `SessionExtendedInfoSchema`, which this crate cannot name): the
    /// options of a pipelined transaction, or `None` after appending the
    /// fallback's warning to `ctx`.
    fn use_pipelined_dml_or_warn(
        &self,
        ctx: &StmtContext,
        is: &dyn std::any::Any,
    ) -> Option<tikv_client::PipelinedTxnOptions>;
}

/// Go `SessionVars`' inputs to `handleFineGrainedShuffle` and
/// `PhysicalHashJoin.CanTiFlashUseHashJoinV2`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TiFlashFineGrainedShuffleSession {
    /// `TiFlashFineGrainedShuffleStreamCount`.
    pub stream_count: i64,
    /// `TiFlashMaxThreads`.
    pub max_threads: i64,
    /// The session half of `CanTiFlashUseHashJoinV2`: an optimized
    /// `TiFlashHashJoinVersion` with no TiFlash spill configured.
    pub hash_join_v2: bool,
}

/// One TiFlash server, as Go's `infoschema.ServerInfo` names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TiFlashServer {
    /// `Address`.
    pub address: String,
    /// `StatusAddr`.
    pub status_address: String,
    /// `StartTimestamp`.
    pub start_timestamp: i64,
}

/// The TiFlash cluster as Go's fine-grained shuffle pass asks it.
pub trait TiFlashClusterInfo: Send + Sync {
    /// Go `infoschema.GetTiFlashServerInfo`.
    fn tiflash_server_info(&self) -> Result<Vec<TiFlashServer>, String>;

    /// Go `getTiFlashServerMinLogicalCores`: the fewest logical cores among
    /// `servers` (from `GlobalMPPServerInfoManager`, refreshing servers it
    /// does not know through their hardware info), or `None` when no
    /// server's count is known.
    fn min_logical_cores(&self, servers: &[TiFlashServer]) -> Option<u64>;
}

/// Go `stmtctx.StatementContext`, in the part evaluation actually reads: the
/// warning buffer and the error levels that decide whether a tolerable
/// condition warns or fails the statement.
///
/// Go hands one `sctx` to every expression, and the buffer is mutated through
/// a shared reference; the handle here is cheap to clone for the same reason,
/// so every executor in a plan writes into the one buffer the statement
/// reports at the end.
///
/// Configuration is shared by reference, like Go's session expression
/// context. Changing a cloned context detaches only its configuration;
/// statement effects (warnings, memory, locks and counters) retain their
/// existing shared owners.
/// Go `stmtctx.ReferenceCountIsFrozen`: indicates the current `StmtCtx` is
/// resetting and refuses concurrent observer access.
pub const REFERENCE_COUNT_IS_FROZEN: i32 = -1;
/// Go `stmtctx.ReferenceCountNoReference`: indicates the current `StmtCtx` has
/// no active external observers.
pub const REFERENCE_COUNT_NO_REFERENCE: i32 = 0;

/// Go `stmtctx.ReferenceCount` (`pkg/sessionctx/stmtctx/stmtctx.go:95-127`):
/// coordinates `SessionVars.InitStatementContext`'s reuse freeze with external
/// readers such as `SHOW PROCESSLIST` or `EXPLAIN FOR CONNECTION`.
#[derive(Debug, Default)]
pub struct ReferenceCount(AtomicI32);

impl ReferenceCount {
    /// Increments the active reader count unless frozen (Go `ReferenceCount.TryIncrease`): increments the observer reference count
    /// unless the statement context is currently frozen for reset.
    pub fn try_increase(&self) -> bool {
        let mut ref_cnt = self.0.load(Ordering::Acquire);
        while ref_cnt != REFERENCE_COUNT_IS_FROZEN {
            match self.0.compare_exchange_weak(
                ref_cnt,
                ref_cnt + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => ref_cnt = actual,
            }
        }
        false
    }

    /// Decrements the active reader count (Go `ReferenceCount.Decrease`): releases one observer reference.
    pub fn decrease(&self) {
        let mut ref_cnt = self.0.load(Ordering::Acquire);
        loop {
            match self.0.compare_exchange_weak(
                ref_cnt,
                ref_cnt - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => ref_cnt = actual,
            }
        }
    }

    /// Go `ReferenceCount.TryFreeze`: transitions `0 -> -1` before resetting a
    /// cached statement context slot.
    pub fn try_freeze(&self) -> bool {
        self.0.load(Ordering::Acquire) == REFERENCE_COUNT_NO_REFERENCE
            && self
                .0
                .compare_exchange(
                    REFERENCE_COUNT_NO_REFERENCE,
                    REFERENCE_COUNT_IS_FROZEN,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
    }

    /// Go `ReferenceCount.UnFreeze`: clears the freeze after reset completes.
    pub fn unfreeze(&self) {
        self.0.store(REFERENCE_COUNT_NO_REFERENCE, Ordering::Release);
    }
}

struct FreezeGuard<'a>(&'a ReferenceCount);

impl Drop for FreezeGuard<'_> {
    fn drop(&mut self) {
        self.0.unfreeze();
    }
}

struct CachedStmtCtxSlots {
    entries: [Option<Arc<StmtContextData>>; 2],
    /// Go `StatementContext.cache.{MemTracker, DiskTracker}` for each of the
    /// two `cachedStmtCtx[2]` slots (`pkg/sessionctx/stmtctx/stmtctx.go:428-434, 1078-1088`).
    trackers: [Option<(Arc<tidb_memory::Tracker>, Arc<tidb_memory::Tracker>)>; 2],
    created: [bool; 2],
    last_slot: usize,
    last_tracker_slot: usize,
}

impl Default for CachedStmtCtxSlots {
    fn default() -> Self {
        Self {
            entries: [None, None],
            trackers: [None, None],
            created: [false, false],
            // Start at 1 so the first statement acquires slot 0, then 1, then 0...
            last_slot: 1,
            last_tracker_slot: 1,
        }
    }
}

#[derive(Default)]
struct CachedStmtCtxPool {
    ref_count: ReferenceCount,
    slots: Mutex<CachedStmtCtxSlots>,
    /// Go `StmtCtx.RuntimeStatsColl`: the collection the current (or last)
    /// statement took.
    runtime_stats: Mutex<Option<Arc<tidb_execdetails::runtime_stats::RuntimeStatsColl>>>,
    /// Cached `StmtIndexUsageCollector` reused across statements when uniquely
    /// owned (or reset at each statement boundary).
    index_usage: Mutex<Option<Arc<tidb_stats_handle_usage_indexusage::StmtIndexUsageCollector>>>,
    /// A statement boundary opened ([`CachedStmtCtx::begin_statement`]) and
    /// the statement has not taken its collection yet.
    new_statement: std::sync::atomic::AtomicBool,
    /// Set alongside `new_statement` so the first `index_usage_collector` call
    /// of a statement resets the reused collector.
    new_index_usage_statement: std::sync::atomic::AtomicBool,
}

impl CachedStmtCtxPool {
    fn return_slot(&self, slot_idx: u8, data: Arc<StmtContextData>) {
        let idx = slot_idx as usize;
        if idx >= 2 {
            return;
        }
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slots.entries[idx].is_none() {
            slots.entries[idx] = Some(data);
        }
    }
}

/// Per-session 2-slot `StmtContext` cache mirroring Go's
/// `SessionVars.cachedStmtCtx[2]` and `SessionVars.RefCountOfStmtCtx`
/// (`pkg/sessionctx/variable/session.go:2076-2091`).
///
/// Each statement checks out one uniquely-owned slot (`Arc::strong_count == 1`)
/// so builder `.with_*` mutations stay in-place without copy-on-write clones;
/// when the statement's last `StmtContext` drops, external statement handles
/// are released immediately and the cleaned allocation returns to its slot.
#[derive(Default)]
pub struct CachedStmtCtx {
    pool: Arc<CachedStmtCtxPool>,
}

impl CachedStmtCtx {
    /// Creates an empty per-session 2-slot statement-context cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `ResetContextOfStmt`'s boundary: the statement's first
    /// [`Self::runtime_stats_coll`] starts its collection.
    pub fn begin_statement(&self) {
        self.pool.new_statement.store(true, std::sync::atomic::Ordering::Relaxed);
        self.pool.new_index_usage_statement.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Returns a pooled [`StmtIndexUsageCollector`] for `session`, resetting it
    /// once per statement boundary when uniquely owned (or reusing the current
    /// statement's collector across rebuilds within the same statement).
    #[must_use]
    pub fn index_usage_collector(
        &self,
        session: &Arc<Mutex<tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector>>,
    ) -> Arc<tidb_stats_handle_usage_indexusage::StmtIndexUsageCollector> {
        let mut kept = self
            .pool
            .index_usage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let new_statement = self
            .pool
            .new_index_usage_statement
            .swap(false, std::sync::atomic::Ordering::Relaxed);
        let collector = match kept.take() {
            Some(existing) if existing.shares_session(session) => {
                if new_statement {
                    if Arc::strong_count(&existing) == 1 && Arc::weak_count(&existing) == 0 {
                        existing.reset();
                        existing
                    } else {
                        Arc::new(
                            tidb_stats_handle_usage_indexusage::StmtIndexUsageCollector::new(
                                Arc::clone(session),
                            ),
                        )
                    }
                } else {
                    existing
                }
            }
            _ => Arc::new(
                tidb_stats_handle_usage_indexusage::StmtIndexUsageCollector::new(Arc::clone(
                    session,
                )),
            ),
        };
        *kept = Some(Arc::clone(&collector));
        collector
    }

    /// The statement's `StmtCtx.RuntimeStatsColl`. Its first request after a
    /// boundary is Go's `execdetails.NewRuntimeStatsColl(reuseObj)`: the
    /// previous statement's collection, cleared (Go clears it even while the
    /// process-list row still shows it), or a new one when `reuse` is off
    /// (`EXPLAIN FOR CONNECTION`, which shows the last statement's). The
    /// statement's later contexts share it, as Go's one `StmtCtx` does. A
    /// caller that opens no boundary gets the previous collection, cleared,
    /// once nothing else holds it, else a new one.
    #[must_use]
    pub fn runtime_stats_coll(&self, reuse: bool) -> Arc<tidb_execdetails::runtime_stats::RuntimeStatsColl> {
        let mut kept = self.pool.runtime_stats.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let new_statement = self.pool.new_statement.swap(false, std::sync::atomic::Ordering::Relaxed);
        let coll = match kept.take() {
            Some(previous) if new_statement && reuse => {
                previous.reset();
                previous
            }
            Some(current) if !new_statement && Arc::strong_count(&current) > 1 => current,
            Some(previous) if !new_statement && Arc::weak_count(&previous) == 0 => {
                previous.reset();
                previous
            }
            _ => Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None)),
        };
        *kept = Some(Arc::clone(&coll));
        coll
    }

    /// Go `SessionVars.RefCountOfStmtCtx`, allowing observers to block reuse
    /// reset while inspecting the active statement context.
    #[must_use]
    pub fn ref_count(&self) -> &ReferenceCount {
        &self.pool.ref_count
    }

    /// Initializes the statement memory and disk trackers backed by the two
    /// `cachedStmtCtx[2]` slots (Go `StatementContext.InitMemTracker` and
    /// `InitDiskTracker`, `pkg/sessionctx/stmtctx/stmtctx.go:428-434, 1078-1088`).
    ///
    /// Alternates across the two session slots so `ProcessInfo` can keep
    /// observing the preceding statement's tracker while the next statement
    /// re-initializes the other slot in place via [`tidb_memory::Tracker::init_in_place`].
    /// Falls back to fresh [`tidb_memory::Tracker::new`] allocations whenever
    /// `RefCountOfStmtCtx.TryFreeze()` fails or any observer/cursor/child still
    /// holds a reference to that slot's tracker.
    #[must_use]
    pub fn init_statement_trackers(
        &self,
        label: i64,
        bytes_limit: i64,
    ) -> (Arc<tidb_memory::Tracker>, Arc<tidb_memory::Tracker>) {
        if !self.pool.ref_count.try_freeze() {
            return (
                tidb_memory::Tracker::new(label, bytes_limit),
                tidb_memory::Tracker::new(label, bytes_limit),
            );
        }
        let _freeze = FreezeGuard(&self.pool.ref_count);

        let mut slots = self
            .pool
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let next_idx = 1 - slots.last_tracker_slot;
        slots.last_tracker_slot = next_idx;
        match &mut slots.trackers[next_idx] {
            Some((mem, disk)) => {
                if !tidb_memory::Tracker::init_in_place(mem, label, bytes_limit) {
                    *mem = tidb_memory::Tracker::new(label, bytes_limit);
                }
                if !tidb_memory::Tracker::init_in_place(disk, label, bytes_limit) {
                    *disk = tidb_memory::Tracker::new(label, bytes_limit);
                }
                (Arc::clone(mem), Arc::clone(disk))
            }
            slot @ None => {
                let mem = tidb_memory::Tracker::new(label, bytes_limit);
                let disk = tidb_memory::Tracker::new(label, bytes_limit);
                *slot = Some((Arc::clone(&mem), Arc::clone(&disk)));
                (mem, disk)
            }
        }
    }

    /// Acquires a query `StmtContext` from the session's 2-slot cache
    /// (Go `SessionVars.InitStatementContext`), falling back to a fresh
    /// allocation when `RefCountOfStmtCtx.TryFreeze()` fails or the target slot
    /// is still held by an earlier statement.
    #[must_use]
    pub fn acquire_for_query(
        &self,
        memory: StatementMemory,
        session: StmtContextSessionState,
    ) -> StmtContext {
        self.acquire_for_query_with_stamp(memory, session, None).0
    }

    /// Acquires a query `StmtContext` and reports whether the pooled slot's
    /// read-only session-variable snapshot already matches `expected_var_stamp`.
    /// When the returned `bool` is `true`, the caller may skip re-populating
    /// unchanged variable-snapshot fields.
    #[must_use]
    pub fn acquire_for_query_with_stamp(
        &self,
        memory: StatementMemory,
        session: StmtContextSessionState,
        expected_var_stamp: Option<u64>,
    ) -> (StmtContext, bool) {
        self.acquire(
            ErrorLevel::Warn,
            ErrorLevel::Warn,
            true,
            false,
            true,
            StatementClass::Select,
            memory,
            session,
            expected_var_stamp,
        )
    }

    /// Acquires a DML `StmtContext` from the session's 2-slot cache
    /// (Go `SessionVars.InitStatementContext`), preserving the exact DML error
    /// policy of [`StmtContext::for_dml_with_session`].
    #[must_use]
    pub fn acquire_for_dml(
        &self,
        error_for_division_by_zero: bool,
        strict: bool,
        ignore_err: bool,
        memory: StatementMemory,
        session: StmtContextSessionState,
    ) -> StmtContext {
        let strict_sql_mode = strict;
        let strict = strict_sql_mode && !ignore_err;
        let level = if !error_for_division_by_zero {
            ErrorLevel::Ignore
        } else if strict {
            ErrorLevel::Error
        } else {
            ErrorLevel::Warn
        };
        let truncate = if strict {
            ErrorLevel::Error
        } else {
            ErrorLevel::Warn
        };
        self.acquire(
            level,
            truncate,
            strict,
            ignore_err,
            strict_sql_mode,
            StatementClass::Other,
            memory,
            session,
            None,
        )
        .0
    }

    #[allow(clippy::too_many_arguments)]
    fn acquire(
        &self,
        division_by_zero: ErrorLevel,
        truncate: ErrorLevel,
        strict: bool,
        ignore_err: bool,
        strict_sql_mode: bool,
        statement_class: StatementClass,
        memory: StatementMemory,
        session: StmtContextSessionState,
        expected_var_stamp: Option<u64>,
    ) -> (StmtContext, bool) {
        if !self.pool.ref_count.try_freeze() {
            return (
                Self::build_fresh(
                    division_by_zero,
                    truncate,
                    strict,
                    ignore_err,
                    strict_sql_mode,
                    statement_class,
                    memory,
                    session,
                    RecycleTarget(None),
                ),
                false,
            );
        }
        let _freeze = FreezeGuard(&self.pool.ref_count);

        let (recycled, bind_slot) = {
            let mut slots = self
                .pool
                .slots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let next_idx = 1 - slots.last_slot;
            if let Some(existing) = slots.entries[next_idx].take() {
                slots.last_slot = next_idx;
                (Some(existing), Some(next_idx as u8))
            } else if !slots.created[next_idx] {
                slots.created[next_idx] = true;
                slots.last_slot = next_idx;
                (None, Some(next_idx as u8))
            } else {
                // Slot is still in use (e.g. held by an open cursor or worker);
                // fall back to a fresh unpooled StmtContext like Go's NewStmtCtx.
                (None, None)
            }
        };

        let target = match bind_slot {
            Some(slot_idx) => RecycleTarget(Some((Arc::downgrade(&self.pool), slot_idx))),
            None => RecycleTarget(None),
        };
        if let Some(mut arc_data) = recycled {
            if let Some(data) = Arc::get_mut(&mut arc_data) {
                let var_matched = data.reset_for_reuse(
                    division_by_zero,
                    truncate,
                    strict,
                    ignore_err,
                    strict_sql_mode,
                    statement_class,
                    memory,
                    session,
                    expected_var_stamp,
                );
                return (StmtContext(arc_data, target, None), var_matched);
            }
        }

        (
            Self::build_fresh(
                division_by_zero,
                truncate,
                strict,
                ignore_err,
                strict_sql_mode,
                statement_class,
                memory,
                session,
                target,
            ),
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_fresh(
        division_by_zero: ErrorLevel,
        truncate: ErrorLevel,
        strict: bool,
        ignore_err: bool,
        strict_sql_mode: bool,
        statement_class: StatementClass,
        memory: StatementMemory,
        session: StmtContextSessionState,
        recycle_target: RecycleTarget,
    ) -> StmtContext {
        let mut data = StmtContext::build_data(
            ReusableStmtCells::new(),
            division_by_zero,
            truncate,
            strict,
            ignore_err,
            memory,
            session,
        );
        data.statement_class = statement_class;
        if !matches!(statement_class, StatementClass::Select) {
            data.set_strict_sql_mode(strict_sql_mode);
        }
        StmtContext(Arc::new(data), recycle_target, None)
    }
}

#[derive(Clone, Default)]
struct RecycleTarget(Option<(Weak<CachedStmtCtxPool>, u8)>);

#[derive(Clone)]
struct StatementMemorySlot(Option<StatementMemory>);

impl Default for StatementMemorySlot {
    fn default() -> Self {
        Self(Some(StatementMemory::default()))
    }
}

impl StatementMemorySlot {
    #[inline]
    fn get(&self) -> &StatementMemory {
        self.0
            .as_ref()
            .expect("live StmtContext always carries a StatementMemory")
    }

    #[inline]
    fn get_mut(&mut self) -> &mut StatementMemory {
        self.0
            .as_mut()
            .expect("live StmtContext always carries a StatementMemory")
    }
}

fn empty_string_set() -> Arc<std::collections::HashSet<String>> {
    static EMPTY: OnceLock<Arc<std::collections::HashSet<String>>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(Arc::default))
}

/// An `Arc<T>` held by a live `StmtContextData` that can be cleared to `None`
/// while parked in `CachedStmtCtxPool`, avoiding global static `Arc` refcount
/// contention across CPU cores.
struct PooledArc<T>(Option<Arc<T>>);

impl<T> Clone for PooledArc<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Default> Default for PooledArc<T> {
    fn default() -> Self {
        Self(Some(Arc::default()))
    }
}

impl<T> PooledArc<T> {
    #[inline]
    fn new(arc: Arc<T>) -> Self {
        Self(Some(arc))
    }

    #[inline]
    fn set(&mut self, arc: Arc<T>) {
        self.0 = Some(arc);
    }

    #[inline]
    fn clear(&mut self) {
        self.0 = None;
    }

    #[inline]
    fn as_arc(&self) -> &Arc<T> {
        self.0
            .as_ref()
            .expect("pooled StmtContextData slot accessed while cleared")
    }
}

impl<T> std::ops::Deref for PooledArc<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        self.as_arc()
    }
}

fn empty_pushdown_blacklist() -> Arc<std::collections::HashMap<String, u32>> {
    static EMPTY: OnceLock<Arc<std::collections::HashMap<String, u32>>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(Arc::default))
}

#[inline]
fn reset_arc_in_place<T: Default>(slot: &mut Arc<T>, reset: impl FnOnce(&mut T)) {
    if let Some(inner) = Arc::get_mut(slot) {
        reset(inner);
    } else {
        *slot = Arc::default();
    }
}

#[inline]
fn reset_atomic_bool_in_place(slot: &mut Arc<AtomicBool>) {
    reset_arc_in_place(slot, |b| *b.get_mut() = false);
}

#[inline]
fn reset_atomic_u64_in_place(slot: &mut Arc<AtomicU64>) {
    reset_arc_in_place(slot, |v| *v.get_mut() = 0);
}

#[inline]
fn reset_mutex_vec_in_place<T>(slot: &mut Arc<Mutex<Vec<T>>>) {
    reset_arc_in_place(slot, |m| {
        m.get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    });
}

#[inline]
fn reset_mutex_option_in_place<T>(slot: &mut Arc<Mutex<Option<T>>>) {
    reset_arc_in_place(slot, |m| {
        *m.get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    });
}

struct ReusableStmtCells {
    warnings: Arc<Mutex<Vec<SqlWarn>>>,
    extra_warnings: Arc<Mutex<Vec<SqlWarn>>>,
    message: Arc<Mutex<String>>,
    block_as_names: Arc<Mutex<Vec<(String, String)>>>,
    has_block_as_names: Arc<AtomicBool>,
    mem_table_retrieval: Arc<std::sync::OnceLock<Arc<dyn std::any::Any + Send + Sync>>>,
    show_retrieval: Arc<crate::show_retrieval::ShowRetrieval>,
    cop_batch_warnings: Arc<Mutex<Vec<SqlWarn>>>,
    cop_eval_depth: Arc<AtomicU32>,
    used_stats_info: Arc<Mutex<BTreeMap<i64, tidb_stmtctx::used_stats::SharedUsedStatsInfo>>>,
    index_force: Arc<AtomicBool>,
    statement_priority: Arc<std::sync::atomic::AtomicU8>,
    stmt_safe_ts: Arc<std::sync::OnceLock<u64>>,
    current_insert_values: Arc<Mutex<Option<Vec<Datum>>>>,
    rand_seeded: Arc<Mutex<HashMap<usize, MysqlRng>>>,
    given_insert_id: Arc<AtomicU64>,
    reserved_row_id_alloc: Arc<Mutex<tidb_stmtctx::ReservedRowIdAlloc>>,
    fk_cascades: Arc<AtomicBool>,
    in_handle_foreign_key_trigger: Arc<AtomicBool>,
    updated_rows: Arc<AtomicU64>,
    plans_fk_cascade: Arc<AtomicBool>,
    affected_rows: Arc<AtomicU64>,
    is_tiflash: Arc<AtomicBool>,
    fts_function_is_used: Arc<AtomicBool>,
    dynamic_prune_disabled: Arc<AtomicBool>,
    ddl_query_rewrite: Arc<Mutex<Option<(String, String)>>>,
    hypo_tiflash_replica_writes: Arc<Mutex<Vec<(String, String, bool)>>>,
    hypo_index_writes: Arc<Mutex<Option<tidb_variable::hypo_index::HypoIndexes>>>,
    allocator_runtime_stats: Arc<Mutex<Option<Arc<tidb_autoid::AllocatorRuntimeStats>>>>,
    alternative_logical_plan_signals: Arc<tidb_exprctx::context::AlternativeLogicalPlanSignals>,
    sync_stats_failed: Arc<AtomicBool>,
    operator_num: Arc<AtomicU64>,
    table_runtime_statistics: Arc<Mutex<HashMap<i64, Option<RuntimeTableStats>>>>,
    skip_plan_cache_reason: Arc<Mutex<Option<String>>>,
    range_fallback: Arc<OnceLock<StatementRangeFallback>>,
    pending_statistics_load: Arc<Mutex<Option<PendingStatisticsLoad>>>,
    has_physical_table_reader: Arc<AtomicBool>,
    chunk_alloc_valid: Arc<AtomicBool>,
    cop_warnings: WarningCollector,
    cop_lite_worker: Arc<AtomicBool>,
}

impl ReusableStmtCells {
    fn new() -> Self {
        Self {
            warnings: Arc::default(),
            extra_warnings: Arc::default(),
            message: Arc::default(),
            block_as_names: Arc::default(),
            has_block_as_names: Arc::default(),
            mem_table_retrieval: Arc::default(),
            show_retrieval: Arc::default(),
            cop_batch_warnings: Arc::default(),
            cop_eval_depth: Arc::new(AtomicU32::new(0)),
            used_stats_info: Arc::default(),
            index_force: Arc::default(),
            statement_priority: Arc::new(std::sync::atomic::AtomicU8::new(priority_code(
                tidb_ast::StatementPriority::None,
            ))),
            stmt_safe_ts: Arc::default(),
            current_insert_values: Arc::default(),
            rand_seeded: Arc::default(),
            given_insert_id: Arc::default(),
            reserved_row_id_alloc: Arc::default(),
            fk_cascades: Arc::default(),
            in_handle_foreign_key_trigger: Arc::default(),
            updated_rows: Arc::default(),
            plans_fk_cascade: Arc::default(),
            affected_rows: Arc::default(),
            is_tiflash: Arc::default(),
            fts_function_is_used: Arc::default(),
            dynamic_prune_disabled: Arc::new(AtomicBool::new(false)),
            ddl_query_rewrite: Arc::default(),
            hypo_tiflash_replica_writes: Arc::default(),
            hypo_index_writes: Arc::default(),
            allocator_runtime_stats: Arc::default(),
            alternative_logical_plan_signals: Arc::default(),
            sync_stats_failed: Arc::default(),
            operator_num: Arc::default(),
            table_runtime_statistics: Arc::default(),
            skip_plan_cache_reason: Arc::default(),
            range_fallback: Arc::default(),
            pending_statistics_load: Arc::default(),
            has_physical_table_reader: Arc::default(),
            chunk_alloc_valid: Arc::default(),
            cop_warnings: WarningCollector::new(),
            cop_lite_worker: Arc::default(),
        }
    }
}

/// The statement's shared data, where it returns to the session's pool, and
/// the session-owned publication cell for the plan-derived fields Go stores
/// on `ProcessInfo`. The cell is the handle's, not the data's: the lazy plan
/// sources the cell keeps hold a handle without it, so neither owns the other
/// and leaving it out copies nothing.
#[derive(Clone, Default)]
pub struct StmtContext(Arc<StmtContextData>, RecycleTarget, Option<Arc<Mutex<ProcessPlanInfo>>>);

impl Drop for StmtContext {
    fn drop(&mut self) {
        if Arc::strong_count(&self.0) != 1 || Arc::weak_count(&self.0) != 0 {
            return;
        }
        let Some((pool, slot_idx)) = self
            .1
             .0
            .take()
            .and_then(|(weak, idx)| weak.upgrade().map(|pool| (pool, idx)))
        else {
            return;
        };
        if let Some(data) = Arc::get_mut(&mut self.0) {
            data.clear_for_pool();
            pool.return_slot(slot_idx, Arc::clone(&self.0));
        }
    }
}

/// Go `LogicalPlanBuildState`: what [`StmtContext::save_logical_plan_build_ctx`]
/// keeps of the statement for the rounds that build its plan again.
#[derive(Clone, Debug)]
pub struct LogicalPlanBuildState {
    warnings: usize,
    extra_warnings: usize,
    tracker: Option<(bool, tidb_context::PlanCacheType, String, bool, bool)>,
    skip_plan_cache_reason: Option<String>,
    plan_cache_unqualified: Option<String>,
    /// Go `ignoreCalcFoundRows`: a view expanded by one round can fall
    /// back to the noop, which the next round must not inherit.
    ignore_calc_found_rows: bool,
}

impl std::ops::Deref for StmtContext {
    type Target = StmtContextData;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for StmtContext {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.0)
    }
}

/// Go `rm.DeriveChecker(resourceGroupName, originalSQL, sqlDigest,
/// planDigest, startTime)`'s manager and the inputs the session binds when
/// the statement starts; the group and the plan digest come once it is
/// planned.
pub struct RunawayDeriver {
    pub manager: Arc<dyn tidb_kv::RunawayCheckerDeriver>,
    /// Go `ExecStmt.OriginText()`.
    pub original_sql: String,
    /// Go `SessionVars.StartTime`.
    pub start_time: std::time::SystemTime,
}

/// One statement's Go `StmtCtx.RunawayChecker` and the digests it is derived
/// from, shared by every context of the statement and by its process-list
/// row.
#[derive(Default)]
pub struct StatementRunaway {
    /// Go `StatementContext.SQLDigest`'s digest.
    sql_digest: Arc<str>,
    /// Go `StatementContext.SQLDigest`'s normalized SQL.
    normalized_sql: Arc<str>,
    /// Go `StmtCtx.planDigest` as `ExecStmt.Exec` sets it: `GetPlanDigest`
    /// runs there only for the checker.
    plan_digest: std::sync::OnceLock<String>,
    /// `None` when resource control is off or the node has no runaway
    /// manager (Go's `EnableResourceControl && rm != nil`).
    deriver: Option<RunawayDeriver>,
    checker: std::sync::OnceLock<Option<Arc<dyn tidb_kv::RunawayChecker>>>,
    switch_group: std::sync::OnceLock<String>,
}

impl StatementRunaway {
    /// The statement of `normalized_sql` and its `sql_digest` (Go
    /// `StatementContext.SQLDigest`), whose checker `deriver` derives.
    #[must_use]
    pub fn new(normalized_sql: Arc<str>, sql_digest: Arc<str>, deriver: Option<RunawayDeriver>) -> Self {
        Self { sql_digest, normalized_sql, deriver, ..Self::default() }
    }

    /// The derived checker, if any.
    #[must_use]
    pub fn checker(&self) -> Option<Arc<dyn tidb_kv::RunawayChecker>> {
        self.checker.get().cloned().flatten()
    }
}

/// Go `StatementContext`'s mutable per-statement part (`stmtCtxMu` and the
/// atomics): created fresh where Go's `ResetContextOfStmt` makes a new
/// `StmtCtx`, and shared by every context the statement builds (each
/// planning round, the executor's, a cached plan's rebind).
#[derive(Debug, Default)]
pub struct StmtCtxShared {
    /// Go `StmtCtx.IgnoreCalcFoundRows`.
    ignore_calc_found_rows: AtomicBool,
    /// Go `StmtCtx.mu.foundRows`, `None` before `SetFoundRows`.
    found_rows: Mutex<Option<u64>>,
    /// Go `StmtCtx.ReadFromTableCache`: a read of this statement was served
    /// by a cached table's in-memory copy.
    read_from_table_cache: AtomicBool,
    /// The statement ran the short point-get path (Go's `ExecStmt.PointGet`).
    short_point_get: AtomicBool,
    /// Go `StmtCtx.PreserveFoundRows`: result consumption does not replace
    /// the preceding `FOUND_ROWS()` value.
    preserve_found_rows: AtomicBool,
    /// Go `statementRUOwner.rootEOF`: the statement's no-delay executor
    /// completed, or its result set returned the empty chunk ending it. A
    /// successful statement does not imply this (a client can close a
    /// result set early).
    statement_ru_root_eof: AtomicBool,
    /// Go `StmtCtx.SetPlanDigest`'s value for a cached plan: the cache
    /// entry's normalized plan and digest cell, so a hit does not normalize
    /// the plan again.
    plan_digest: OnceLock<Arc<OnceLock<(String, String)>>>,
    /// Go `StmtCtx.ReadsMaskedColumn`: the statement reads a column a
    /// masking policy masks for the session.
    reads_masked_column: AtomicBool,
    /// Go `StmtCtx.RedactDiagnostics`: the data values of the statement's
    /// warnings and execution errors are redacted.
    redact_diagnostics: AtomicBool,
    /// Go `TxnCtx.RedactDiagnostics` of the statement's transaction: a
    /// statement that reads a masked column marks it, and every later
    /// statement of the transaction redacts its diagnostics.
    txn_redact_diagnostics: OnceLock<Arc<AtomicBool>>,
    /// Go `StmtCtx.MaskingPolicyChecks`.
    masking_policy_checks: Mutex<Vec<tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck>>,
}

impl StmtCtxShared {
    /// Go `SetRedactDiagnostics()` on the statement's shared part, for a
    /// statement whose plan was looked up before its context was reset.
    pub fn set_redact_diagnostics(&self) {
        self.reads_masked_column.store(true, Ordering::Release);
        self.redact_diagnostics.store(true, Ordering::Release);
        if let Some(txn) = self.txn_redact_diagnostics.get() {
            txn.store(true, Ordering::Release);
        }
    }

    /// Go `GetPlanFromPlanCache`'s `stmtCtx.SetPlanDigest(stmt.NormalizedPlan,
    /// stmt.PlanDigest)`: the statement runs this cached plan.
    pub fn set_plan_digest(&self, digest: Arc<OnceLock<(String, String)>>) {
        let _ = self.plan_digest.set(digest);
    }

    /// The cached plan's digest cell [`Self::set_plan_digest`] recorded
    /// (Go `StmtCtx.GetPlanDigest` reads it).
    #[must_use]
    pub fn plan_digest(&self) -> Option<&Arc<OnceLock<(String, String)>>> {
        self.plan_digest.get()
    }

    /// Go `StmtCtx.IgnoreCalcFoundRows`.
    #[must_use]
    pub fn ignore_calc_found_rows(&self) -> bool {
        self.ignore_calc_found_rows.load(Ordering::Acquire)
    }

    /// Go `StmtCtx.IgnoreCalcFoundRows = value`.
    pub fn set_ignore_calc_found_rows(&self, value: bool) {
        self.ignore_calc_found_rows.store(value, Ordering::Release);
    }

    /// Go `StmtCtx.SetFoundRows`.
    pub fn set_found_rows(&self, rows: u64) {
        *self.found_rows.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(rows);
    }

    /// Go `StmtCtx.FoundRows()`, `None` before `SetFoundRows`.
    #[must_use]
    pub fn found_rows(&self) -> Option<u64> {
        *self.found_rows.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `StmtCtx.ReadFromTableCache`.
    #[must_use]
    pub fn read_from_table_cache(&self) -> bool {
        self.read_from_table_cache.load(Ordering::Acquire)
    }

    /// Go `StmtCtx.ReadFromTableCache = value`.
    pub fn set_read_from_table_cache(&self, value: bool) {
        self.read_from_table_cache.store(value, Ordering::Release);
    }

    /// Whether the statement ran the short point-get path (Go's
    /// `ExecStmt.PointGet` in place of `runStmt`).
    #[must_use]
    pub fn short_point_get(&self) -> bool {
        self.short_point_get.load(Ordering::Acquire)
    }

    /// Records whether the statement ran the short point-get path.
    pub fn set_short_point_get(&self, value: bool) {
        self.short_point_get.store(value, Ordering::Release);
    }

    /// Go `StmtCtx.PreserveFoundRows`.
    #[must_use]
    pub fn preserve_found_rows(&self) -> bool {
        self.preserve_found_rows.load(Ordering::Acquire)
    }

    /// Go `StmtCtx.PreserveFoundRows = value`.
    pub fn set_preserve_found_rows(&self, value: bool) {
        self.preserve_found_rows.store(value, Ordering::Release);
    }

    /// Go `ExecStmt.recordStatementRURootEOF`.
    pub fn record_statement_ru_root_eof(&self) {
        self.statement_ru_root_eof.store(true, Ordering::Release);
    }

    /// Go `statementRUOwner.rootEOF.Load()`.
    #[must_use]
    pub fn statement_ru_root_eof(&self) -> bool {
        self.statement_ru_root_eof.load(Ordering::Acquire)
    }

    /// Resets every field in place when the session is the sole owner
    /// (`Arc::get_mut`), avoiding a per-statement heap allocation.
    pub fn reset_in_place(&mut self) {
        let Self {
            ignore_calc_found_rows,
            found_rows,
            read_from_table_cache,
            short_point_get,
            preserve_found_rows,
            statement_ru_root_eof,
            plan_digest,
            reads_masked_column,
            redact_diagnostics,
            txn_redact_diagnostics,
            masking_policy_checks,
        } = self;
        masking_policy_checks
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        *reads_masked_column.get_mut() = false;
        *redact_diagnostics.get_mut() = false;
        txn_redact_diagnostics.take();
        *ignore_calc_found_rows.get_mut() = false;
        *found_rows
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        *read_from_table_cache.get_mut() = false;
        *short_point_get.get_mut() = false;
        *preserve_found_rows.get_mut() = false;
        *statement_ru_root_eof.get_mut() = false;
        plan_digest.take();
    }
}

/// Existing session inputs and statement owners supplied to a new context.
///
/// Passing owners directly avoids constructing and discarding defaults. State
/// such as MPP identity is shared across contexts for the same statement;
/// effects not supplied here are initialized by the context constructor.
pub struct StmtContextSessionState {
    /// The session-lifetime cells and callbacks every statement context of
    /// the session shares ([`StmtSessionHandles`]).
    pub handles: Arc<StmtSessionHandles>,
    /// The current statement's MPP owner, also retained across execution retries.
    pub mpp_query_info: Arc<tidb_kv::mpp_query::MppQueryInfo>,
    /// Current domain/server-info identity used when building MPP executors.
    pub mpp_server_id: u64,
    /// Go session TiFlashComputeDispatchPolicy, snapshotted per statement.
    pub tiflash_compute_dispatch_policy: Arc<str>,
    /// Whether TiFlash errors may fall back to TiKV, disabling MPP recovery.
    pub allow_tiflash_fallback: bool,
    /// Go `StmtCtx.RunawayChecker`, derived once the statement is planned.
    pub runaway: Arc<StatementRunaway>,
    /// Session's executor breakpoint callback.
    pub breakpoint_notify_func: Option<Arc<dyn Fn(String) + Send + Sync + 'static>>,
    /// Live transaction timestamp authority.
    pub current_tso: CurrentTso,
    /// The current transaction's (or, in autocommit, current statement's)
    /// staged-write tracker. See [`StmtContextData::staged_writes`].
    pub staged_writes: Arc<tidb_kv::staged_writes::StagedWrites>,
    /// Go `TxnCtx.TemporaryTables` of the current transaction.
    pub txn_temporary_tables: tidb_tblctx::temporary_table::TemporaryTables,
    /// Go `TxnCtx.CachedTables`.
    pub txn_cached_tables: tidb_tblctx::temporary_table::CachedTables,
    /// Go `SessionVars.TemporaryTableData`.
    pub temporary_table_data: Option<tidb_variable::temporary_table_data::SessionData>,
    /// Go `sctx.Txn()`: the store every table of the session reads and
    /// writes through. `None` for a statement no session runs.
    pub txn_store: Option<Box<dyn tidb_kv::storage::TableStorage>>,
    /// The statement's [`StmtCtxShared`].
    pub shared: Arc<StmtCtxShared>,
    /// Current catalog sequence snapshot; `None` reaches no sequence.
    pub sequences: Option<Arc<dyn SequenceSchema>>,
    /// Resolved statement resource group.
    pub resource_group_name: std::borrow::Cow<'static, str>,
    /// Captured storage-engine policy.
    pub isolation_read_engines: Arc<str>,
    /// Go `SessionVars.SelectLimit`, used to suppress the fast point-plan path.
    pub select_limit: u64,
    /// Go `sctx.Value(plannercore.PointPlanKey)`: the point plan a
    /// multi-statement query's prefetch built for this statement, which the
    /// planner's `TryFastPlan` step takes instead of trying again.
    pub point_plan_val: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// Captured connection character set.
    pub connection_charset: Arc<str>,
    /// Captured connection collation.
    pub connection_collation: Arc<str>,
    /// Captured `@@default_collation_for_utf8mb4`.
    pub default_collation_for_utf8mb4: Arc<str>,
    /// The session's dynamic-privilege answer (Go's `PrivilegeChecker`
    /// property); `None` is an unrestricted session.
    pub dynamic_privilege: Option<DynamicPrivilegeCheck>,
    /// Go `privilege.HasExplicitReplicaWriterAdmin` (`None` asked) and
    /// `privilege.CanWriteReadOnlySchema` (`Some(database)`) for this
    /// session (bf712cf67f6); `None` answers false to both.
    pub schema_read_only_write: Option<SchemaReadOnlyWriteCheck>,
    /// Go `sequenceOperator.checkReadOnly`'s refusal (bf712cf67f6): the
    /// latest schema's read-only flag for a sequence's database, unless the
    /// session may write it.
    pub sequence_read_only_check: Option<SequenceReadOnlyCheck>,
    /// Go `RequestVerificationWithUser`, which the planner asks for a
    /// `SQL SECURITY DEFINER` view's definer; `None` is a session that
    /// enforces no privileges.
    pub view_definer_privilege: Option<ViewDefinerPrivilegeCheck>,
    /// Go `RequestVerification(activeRoles, ...)`, which the planner asks for
    /// the session's own account while it expands a view under EXPLAIN;
    /// `None` is a session that enforces no privileges.
    pub session_privilege: Option<SessionPrivilegeCheck>,
    /// Go `SessionVars.GetRelatedTableForMDL()` as the planner fills it for
    /// this statement (`tryLockMDLAndUpdateSchemaIfNecessary`); `None` when the
    /// statement locks nothing (no metadata-lock gate, or Go's autocommit
    /// read-only exemption).
    pub mdl_related_table: Option<MdlRelatedTableRecorder>,
    /// Go `session.PrepareTSFuture`'s session half; `None` is a context with
    /// no session transaction.
    pub session_txn_future: Option<Arc<dyn SessionTxnFuture>>,
    /// Go `TableLockReadContext`: the table locks this session holds, which
    /// a foreign-key cascade's `CheckTableLock` reads; `None` with table
    /// locks disabled (`enable-table-lock`).
    pub locked_tables: Option<LockedTables>,
    /// Complete typed SQL mode used by DDL.
    pub ddl_sql_mode: i64,
}

impl Default for StmtContextSessionState {
    fn default() -> Self {
        Self {
            handles: Arc::default(),
            mpp_query_info: Arc::default(),
            mpp_server_id: 0,
            tiflash_compute_dispatch_policy: "consistent_hash".into(),
            allow_tiflash_fallback: false,
            runaway: Arc::default(),
            breakpoint_notify_func: None,
            current_tso: CurrentTso::default(),
            staged_writes: Arc::default(),
            txn_temporary_tables: Arc::default(),
            txn_cached_tables: Arc::default(),
            temporary_table_data: None,
            txn_store: None,
            shared: Arc::default(),
            sequences: None,
            resource_group_name: std::borrow::Cow::Borrowed("default"),
            isolation_read_engines: "tikv,tiflash,tidb".to_owned().into(),
            select_limit: u64::MAX,
            point_plan_val: None,
            connection_charset: "utf8mb4".to_owned().into(),
            connection_collation: "utf8mb4_bin".to_owned().into(),
            default_collation_for_utf8mb4: "utf8mb4_bin".to_owned().into(),
            dynamic_privilege: None,
            schema_read_only_write: None,
            sequence_read_only_check: None,
            view_definer_privilege: None,
            session_privilege: None,
            mdl_related_table: None,
            session_txn_future: None,
            locked_tables: None,
            ddl_sql_mode: tidb_mysql::get_sql_mode(tidb_mysql::DefaultSQLMode)
                .map_or(0, |mode| mode.0),
        }
    }
}

/// The session-lifetime cells and callbacks a statement context reaches:
/// Go's `StmtCtx` reaches them through its session, so the session builds
/// this once and every statement context shares it -- one reference per
/// statement instead of one per handle. The session rebuilds it when it
/// replaces one of the handles; it never changes one in place.
#[derive(Clone)]
pub struct StmtSessionHandles {
    /// Go `sessionexpr`'s SQL-executor property (`SQLExecutorPropProvider`):
    /// the session's restricted SQL executor, which `TIDB_DECODE_SQL_DIGESTS`
    /// runs its summary queries through; `None` is a context with no session
    /// to run them.
    pub sql_executor: Option<Arc<dyn tidb_expropt::SqlExecutor>>,
    /// Go `sessionexpr`'s DDL-owner property (`DDLOwnerInfoProvider`):
    /// whether this node is the DDL owner; `None` is a context with no node.
    pub ddl_owner_info: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// Go `kv.Storage.GetMinSafeTS`, which `GetStmtMinSafeTime` asks of the
    /// session's store; `None` is a context with no store.
    pub min_safe_ts_provider: Option<MinSafeTsProvider>,
    /// Shared by every rebuilt executor of one statement attempt. Go emits
    /// `beforeExecutorFirstRun` only for the initial executor; pessimistic
    /// lock retries use their separate after-retry breakpoint.
    pub before_executor_first_run: Arc<AtomicBool>,
    /// Go `ExecStmt.Ti`, which the executor builder writes.
    pub telemetry_info: Arc<Mutex<crate::telemetry_info::TelemetryInfo>>,
    /// Go `SessionVars.GlobalVarsAccessor`, consulted by the expression
    /// builtins that need live GLOBAL state.
    pub global_sysvars: Option<Arc<dyn GlobalSysvarAccessor>>,
    /// Go session advisory-lock map and its shared physical lock authority.
    pub advisory_locks: crate::advisory_lock_state::AdvisoryLockSession,
    /// Go `StmtCtx.RelatedTableIDs` as the planner fills it: every table,
    /// view and sequence it resolves (`tryLockMDLAndUpdateSchemaIfNecessary`'s
    /// deferred record); `None` records nothing.
    pub related_table_ids: Option<MdlRelatedTableRecorder>,
    /// Go `SessionVars.Rng`: the SESSION-scoped generator unseeded `RAND()`
    /// advances, shared across every statement of one session. `None` is a
    /// context with no session behind it (a test, a DEFAULT expression
    /// folded at DDL time), where `RAND()` is unsupported rather than wrong.
    pub rand_session: Option<Arc<MysqlRng>>,
    /// Go `session.BuiltinFunctionUsageInc`, lent by the session that owns
    /// the counts. `None` is a context with no session behind it.
    pub builtin_function_usage_inc: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    /// Go `StatementContext.LastInsertID`/`LastInsertIDSet`: the id this
    /// statement publishes as `LAST_INSERT_ID()`.
    ///
    /// It rides the context rather than the statement's return value because
    /// Go publishes it the moment a row is ACCEPTED for insertion -- long
    /// before a deferred unique-key check can fail the statement -- so a
    /// statement that ends in an error still publishes. Returning it would
    /// make the failing case unreachable and force a second, error-shaped
    /// channel for exactly that case.
    pub last_insert_id: Arc<Mutex<Option<u64>>>,
    /// The ids a previous attempt at this same statement already assigned; see
    /// [`RetryAutoIds`]. It is a session-lived handle rather than statement
    /// state because the retry loop that rewinds it sits ABOVE the statement:
    /// each attempt builds its own context, and the ids are the one thing that
    /// must cross between them. Timestamps must not -- a replay re-reads at a
    /// new one, which is what keeps the lost update closed.
    pub retry_auto_ids: Arc<Mutex<RetryAutoIds>>,
    pub row_id_shards: Arc<Mutex<RowIdShardGenerator>>,
    /// Whether planning this statement built an Apply -- Go
    /// `isPhysicalPlanCacheable`'s `*physicalop.PhysicalApply` arm, which
    /// refuses to cache any plan containing one. A channel because the
    /// prepared-statement layer that reads it is outside the driver that
    /// knows.
    pub planned_apply: Arc<AtomicBool>,
    /// Go `SessionVars.RewritePhaseInfo` / `DurationOptimizer`: the
    /// session's planning-phase clocks, which this statement's planner sets.
    pub phase_durations: tidb_variable::phase_durations::SessionPhaseDurations,
    /// Go `SessionVars.SQLCPUUsages`, which point readers charge their TiKV
    /// process time to.
    pub sql_cpu_usages: Option<Arc<tidb_ppcpuusage::SqlCpuUsages>>,
    /// Go `PlanCacheTracker.planCacheUnqualified` as the statement's summary
    /// reads it (`StmtCtx.PlanCacheUnqualified()`): the reason the first
    /// plan-cache refusal of the statement recorded, shared by every context
    /// the statement plans with.
    pub plan_cache_unqualified: Option<Arc<Mutex<String>>>,
    /// Go's statement ctx `RUDetails` and `StmtCtx.GetResourceGroupTagger`,
    /// as the session publishes them for the statement that runs.
    pub statement_kv_context: Option<tidb_kv::StatementKvContextCell>,
    /// Go `domain.GetDomain(sctx).StatsHandle()`: the domain's statistics
    /// handle this statement plans from, held as Go holds the domain on the
    /// session (an `any` value); the executor's `StatsStmtCtx` reads it.
    pub stats_handle: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// Go `SessionVars.SequenceState`: the session's per-sequence `LASTVAL`.
    pub sequence_state: SequenceState,
    /// The session's store's regions (Go `sctx.GetStore()` as
    /// `kv.SplittableStore` and `helper.Storage`'s region cache).
    pub regions: tidb_kv::region_map::StoreRegions,
}

impl Default for StmtSessionHandles {
    fn default() -> Self {
        Self {
            sql_executor: None,
            ddl_owner_info: None,
            min_safe_ts_provider: None,
            before_executor_first_run: Arc::default(),
            telemetry_info: Arc::default(),
            global_sysvars: None,
            advisory_locks: Default::default(),
            related_table_ids: None,
            rand_session: None,
            builtin_function_usage_inc: None,
            last_insert_id: Arc::default(),
            retry_auto_ids: Arc::default(),
            row_id_shards: Arc::default(),
            planned_apply: Arc::default(),
            phase_durations: Default::default(),
            sql_cpu_usages: None,
            plan_cache_unqualified: None,
            statement_kv_context: None,
            stats_handle: None,
            sequence_state: Arc::default(),
            regions: tidb_kv::region_map::StoreRegions(Arc::new(tidb_kv::region_map::LocalRegionStore::default())),
        }
    }
}

/// Go `PrivilegeChecker.RequestDynamicVerification(privName, grantable)` as
/// an extension function asks it while building and evaluating.
pub type DynamicPrivilegeCheck = Arc<dyn Fn(&str, bool) -> bool + Send + Sync>;

/// See [`StmtContextSessionState::schema_read_only_write`].
pub type SchemaReadOnlyWriteCheck = Arc<dyn Fn(Option<&str>) -> bool + Send + Sync>;

/// See [`StmtContextSessionState::sequence_read_only_check`].
pub type SequenceReadOnlyCheck = Arc<dyn Fn(&str) -> Result<(), tidb_terror::TerrorError> + Send + Sync>;

/// Go `kv.Storage` as `sessionexpr` hands it to expressions: the session's
/// store, a `helper.Storage` over its regions.
struct SessionKvStorage(Arc<dyn tidb_kv::region_map::RegionStore>, Option<MinSafeTsProvider>);

impl tidb_expropt::KvStorage for SessionKvStorage {
    fn as_helper_storage(&self) -> Option<&dyn tidb_kv::region_map::RegionStore> {
        Some(&*self.0)
    }

    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.1.as_ref().map_or(0, |provider| provider(txn_scope))
    }
}

/// Go `privilege.GetPrivilegeManager(sctx)` with the session's active roles.
/// A session without a privilege manager (Go's internal sessions) is
/// unrestricted.
struct SessionPrivilegeChecker {
    session: Option<SessionPrivilegeCheck>,
    dynamic: Option<DynamicPrivilegeCheck>,
}

/// The session's checks are bound to its active roles, which are the
/// `activeRoles` Go's `sessionexpr` hands the manager.
impl tidb_sessionexpr::PrivilegeManager for SessionPrivilegeChecker {
    fn request_verification(
        &self,
        _active_roles: &[Arc<tidb_parser::auth::RoleIdentity>],
        db: &str,
        table: &str,
        column: &str,
        privilege: tidb_mysql::PrivilegeType,
    ) -> bool {
        self.session.as_ref().is_none_or(|check| check(db, table, column, privilege))
    }

    fn request_dynamic_verification(
        &self,
        _active_roles: &[Arc<tidb_parser::auth::RoleIdentity>],
        priv_name: &str,
        grantable: bool,
    ) -> bool {
        self.dynamic.as_ref().is_none_or(|check| check(priv_name, grantable))
    }
}


/// Go `variable.SessionVars` as a statement's builtins read it through
/// `SessionVarsPropReader` and `CurrentUserPropReader`: the fields Go's
/// builtins read, taken from the statement context when a builtin asks (Go's
/// providers call `sctx.GetSessionVars()` then), and the statement's
/// last-insert-id cell, which `LAST_INSERT_ID(expr)` writes.
#[derive(Clone)]
struct StmtSessionVars {
    user: Option<Arc<tidb_parser::auth::UserIdentity>>,
    active_roles: Vec<Arc<tidb_parser::auth::RoleIdentity>>,
    connection_id: u64,
    last_found_rows: u64,
    prev_affected_rows: i64,
    prev_last_insert_id: u64,
    last_insert_id: Arc<Mutex<Option<u64>>>,
    resource_group_name: std::borrow::Cow<'static, str>,
    user_vars: Option<tidb_variable::user_vars::UserVars>,
    sql_killer: Arc<tidb_sqlkiller::SqlKiller>,
    stmt_mem_tracker: Arc<tidb_memory::Tracker>,
    has_table_ids: bool,
    in_insert_update_or_delete: bool,
    current_tso: CurrentTso,
    current_insert_values: Arc<Mutex<Option<Vec<Datum>>>>,
    sequence_state: SequenceState,
    stmt_safe_ts: Arc<std::sync::OnceLock<u64>>,
    fts_function_is_used: Arc<AtomicBool>,
    connection_info: Option<Arc<tidb_variable::connection_info::ConnectionInfo>>,
    global_sysvars: Option<Arc<dyn GlobalSysvarAccessor>>,
}

/// Go `SessionVars.User` of a session that matched the account
/// `current_user` from the login `login_user` (each `user@host`; the login
/// defaults to the account, and an unmatched login has empty
/// `AuthUsername` / `AuthHostname`); `None` when neither is known.
fn session_user(
    current_user: Option<&str>,
    login_user: Option<&str>,
    auth_plugin: &str,
) -> Option<Arc<tidb_parser::auth::UserIdentity>> {
    let split = |identity: &str| {
        let (user, host) = identity.rsplit_once('@').unwrap_or((identity, ""));
        (user.to_owned(), host.to_owned())
    };
    login_user.or(current_user).map(|login| {
        let (auth_username, auth_hostname) = current_user.map(split).unwrap_or_default();
        let (username, hostname) = split(login);
        Arc::new(tidb_parser::auth::UserIdentity {
            username,
            hostname,
            current_user: false,
            auth_username,
            auth_hostname,
            auth_plugin: auth_plugin.to_owned(),
        })
    })
}

impl tidb_expropt::SessionVars for StmtSessionVars {
    fn user(&self) -> Option<Arc<tidb_parser::auth::UserIdentity>> {
        self.user.clone()
    }

    fn active_roles(&self) -> Vec<Arc<tidb_parser::auth::RoleIdentity>> {
        self.active_roles.clone()
    }

    fn connection_id(&self) -> u64 {
        self.connection_id
    }

    fn last_found_rows(&self) -> u64 {
        self.last_found_rows
    }

    fn prev_affected_rows(&self) -> i64 {
        self.prev_affected_rows
    }

    fn prev_last_insert_id(&self) -> u64 {
        self.prev_last_insert_id
    }

    /// Writes the same `StmtCtx.LastInsertID` an allocating INSERT writes,
    /// unconditionally: the last such call of a statement wins, unlike the
    /// INSERT's first-wins publication.
    fn set_last_insert_id(&self, id: u64) {
        *self.last_insert_id.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(id);
    }

    fn hint_resource_group_name(&self) -> String {
        self.resource_group_name.to_string()
    }

    fn set_user_var_val(&self, name: &str, value: Datum) {
        if let Some(vars) = self.user_vars.as_ref() {
            vars.set_user_var_val(name, value);
        }
    }

    fn sql_killer(&self) -> Option<Arc<tidb_sqlkiller::SqlKiller>> {
        Some(Arc::clone(&self.sql_killer))
    }

    fn stmt_mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        Some(Arc::clone(&self.stmt_mem_tracker))
    }

    fn stmt_has_table_ids(&self) -> bool {
        self.has_table_ids
    }

    fn stmt_in_insert_update_or_delete(&self) -> bool {
        self.in_insert_update_or_delete
    }

    fn current_ts(&self) -> i64 {
        self.current_tso.value()
    }

    fn curr_insert_values_at(&self, offset: usize) -> Option<(usize, Option<Datum>)> {
        let values = self.current_insert_values.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let values = values.as_ref().filter(|values| !values.is_empty())?;
        Some((values.len(), values.get(offset).cloned()))
    }

    fn update_sequence_state(&self, sequence_id: i64, value: i64) {
        self.sequence_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(sequence_id, value);
    }

    fn sequence_last_value(&self, sequence_id: i64) -> Option<i64> {
        self.sequence_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&sequence_id).copied()
    }

    fn get_or_store_stmt_safe_ts(&self, min_safe_ts: u64) -> u64 {
        *self.stmt_safe_ts.get_or_init(|| min_safe_ts)
    }

    fn set_stmt_fts_function_is_used(&self) {
        self.fts_function_is_used.store(true, Ordering::Relaxed);
    }

    fn connection_info(&self) -> Option<Arc<tidb_variable::connection_info::ConnectionInfo>> {
        self.connection_info.clone()
    }

    fn get_global_sys_var(&self, name: &str) -> Result<String, tidb_expropt::ExprOptError> {
        self.global_sysvars.as_ref().and_then(|accessor| accessor.get_global_sysvar(name)).ok_or_else(|| {
            tidb_expropt::ExprOptError::from_eval(tidb_exprctx::EvalError::Unsupported(
                "validate_password globals require a session",
            ))
        })
    }
}

/// Go `util.GetSequenceByName(sctx.GetInfoSchema(), db, name)`'s table: the
/// sequence `database`.`name` of the statement's infoschema, looked up on
/// each call as the statement holds it.
struct StmtSequenceTable {
    ctx: StmtContext,
    path: [tidb_ast::Name; 2],
}

impl std::fmt::Debug for StmtSequenceTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StmtSequenceTable").field("path", &self.path).finish_non_exhaustive()
    }
}

impl StmtSequenceTable {
    fn table(&self) -> Result<&dyn SequenceTable, tidb_terror::TerrorError> {
        self.ctx.resolve_sequence(&self.path).map_err(|error| match error {
            tidb_exprctx::EvalError::Sequence(tidb_exprctx::SequenceEvalError::Raised(error)) => error,
            other => tidb_util::misc::syntax_error(format!("{other:?}")),
        })
    }
}

impl SequenceTable for StmtSequenceTable {
    fn get_sequence_id(&self) -> i64 {
        self.table().map_or(0, |sequence| sequence.get_sequence_id())
    }

    fn get_sequence_next_val(
        &self,
        ctx: &dyn std::any::Any,
        db_name: &str,
        seq_name: &str,
    ) -> Result<i64, tidb_terror::TerrorError> {
        self.table()?.get_sequence_next_val(ctx, db_name, seq_name)
    }

    fn set_sequence_val(
        &self,
        ctx: &dyn std::any::Any,
        new_val: i64,
        db_name: &str,
        seq_name: &str,
    ) -> Result<(i64, bool), tidb_terror::TerrorError> {
        self.table()?.set_sequence_val(ctx, new_val, db_name, seq_name)
    }
}

/// The live session's statement context as Go `sessionexpr` reads a
/// `sessionctx.Context`: its optional properties answer the statement's
/// state when a builtin reads them (Go's call `sctx.GetSessionVars()` then).
impl tidb_sessionexpr::PropSessionContext for StmtContext {
    fn get_trace_ctx(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        None
    }

    fn get_prop_session_vars(&self) -> Arc<dyn tidb_expropt::SessionVars> {
        Arc::new(self.session_vars())
    }

    fn get_domain(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        None
    }

    fn get_store(&self) -> Arc<dyn tidb_expropt::KvStorage> {
        Arc::new(SessionKvStorage(Arc::clone(&self.handles.regions.0), self.handles.min_safe_ts_provider.clone()))
    }

    fn is_ddl_owner(&self) -> bool {
        self.handles.ddl_owner_info.as_ref().is_some_and(|is_owner| is_owner())
    }

    fn get_info_schema(&self) -> Arc<dyn tidb_infoschema_context::MetaOnlyInfoSchema + Send + Sync> {
        self.get_latest_info_schema()
    }

    fn get_latest_info_schema(&self) -> Arc<dyn tidb_infoschema_context::MetaOnlyInfoSchema + Send + Sync> {
        self.latest_info_schema.as_ref().expect("has_optional_prop checked the infoschema").meta_only()
    }

    fn get_restricted_sql_executor(&self) -> Arc<dyn tidb_expropt::SqlExecutor> {
        Arc::clone(self.handles.sql_executor.as_ref().expect("has_optional_prop checked the SQL executor"))
    }

    fn get_advisory_lock_context(&self) -> Arc<dyn tidb_expropt::AdvisoryLockContext> {
        Arc::new(StmtAdvisoryLocks(self.handles.advisory_locks.clone()))
    }

    fn get_privilege_manager(&self) -> Option<Arc<dyn tidb_sessionexpr::PrivilegeManager>> {
        if self.session_privilege.is_none() && self.dynamic_privilege.is_none() {
            return None;
        }
        Some(Arc::new(SessionPrivilegeChecker {
            session: self.session_privilege.clone(),
            dynamic: self.dynamic_privilege.clone(),
        }))
    }

    fn get_sequence_by_name(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Arc<dyn SequenceTable>, tidb_expropt::ExprOptError> {
        let path: [tidb_ast::Name; 2] = [db.into(), name.into()];
        // Go `GetSequenceByName`: a missing sequence, or another kind of
        // object, fails here.
        self.resolve_sequence(&path).map_err(tidb_expropt::ExprOptError::from_eval)?;
        Ok(Arc::new(StmtSequenceTable { ctx: self.clone(), path }))
    }

    fn check_sequence_read_only(&self, db: &str) -> Result<(), tidb_terror::TerrorError> {
        StmtContext::check_sequence_read_only(self, db)
    }

    fn has_optional_prop(&self, key: tidb_exprctx::OptionalEvalPropKey) -> bool {
        match key {
            tidb_exprctx::OptionalEvalPropKey::InfoSchema => self.latest_info_schema.is_some(),
            tidb_exprctx::OptionalEvalPropKey::SqlExecutor => self.handles.sql_executor.is_some(),
            tidb_exprctx::OptionalEvalPropKey::DdlOwnerInfo => self.handles.ddl_owner_info.is_some(),
            _ => true,
        }
    }
}

impl tidb_expropt::SessionVarsProvider for StmtSessionVars {
    fn get_session_vars(&self) -> Arc<dyn tidb_expropt::SessionVars> {
        Arc::new(self.clone())
    }
}

/// Go `sessionexpr`'s advisory-lock property over the session's locks.
struct StmtAdvisoryLocks(crate::advisory_lock_state::AdvisoryLockSession);

impl tidb_expropt::AdvisoryLockContext for StmtAdvisoryLocks {
    fn get_advisory_lock(&self, name: &str, timeout: i64) -> Result<(), tidb_expropt::GetAdvisoryLockError> {
        use crate::advisory_lock_state::AdvisoryLockError;
        let timeout = std::time::Duration::from_secs(u64::try_from(timeout).unwrap_or(0));
        self.0.acquire(name, timeout).map_err(|error| match error {
            AdvisoryLockError::Timeout => tidb_expropt::GetAdvisoryLockError::LockWaitTimeout,
            AdvisoryLockError::Deadlock => tidb_expropt::GetAdvisoryLockError::LockDeadlock,
            AdvisoryLockError::Internal(message) => {
                tidb_expropt::GetAdvisoryLockError::Other(tidb_expropt::ExprOptError::new(message))
            }
        })
    }

    fn is_used_advisory_lock(&self, name: &str) -> u64 {
        self.0.owner(name).unwrap_or(0)
    }

    fn release_advisory_lock(&self, name: &str) -> bool {
        self.0.release(name)
    }

    fn release_all_advisory_locks(&self) -> i64 {
        i64::try_from(self.0.release_all()).unwrap_or(i64::MAX)
    }
}

/// Go `kv.Storage.GetMinSafeTS(txnScope)`.
pub type MinSafeTsProvider = Arc<dyn Fn(&str) -> u64 + Send + Sync>;

/// Go `sctx.GetLatestInfoSchema()`: the latest domain infoschema as
/// statement code reads it (`infoschema/context.MetaOnlyInfoSchema`), with
/// the schema behind it for the readers that type-assert it, as Go's
/// `GetLatestInfoSchema().(infoschema.InfoSchema)` does.
#[derive(Clone)]
pub struct LatestInfoSchema {
    meta_only: Arc<dyn tidb_infoschema_context::MetaOnlyInfoSchema + Send + Sync>,
    schema: Arc<dyn std::any::Any + Send + Sync>,
}

impl LatestInfoSchema {
    pub fn new<T>(schema: Arc<T>) -> Self
    where
        T: tidb_infoschema_context::MetaOnlyInfoSchema + Send + Sync + 'static,
    {
        Self {
            meta_only: Arc::clone(&schema) as _,
            schema,
        }
    }

    /// The schema as `infoschema/context.MetaOnlyInfoSchema`.
    pub fn meta_only(&self) -> Arc<dyn tidb_infoschema_context::MetaOnlyInfoSchema + Send + Sync> {
        Arc::clone(&self.meta_only)
    }

    /// The schema as `T`, when it is one.
    pub fn downcast<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        Arc::clone(&self.schema).downcast().ok()
    }
}

/// Go `sessionctx.Context.UpdateColStatsUsage`: records the predicate
/// columns one planning pass used on the session's collector, all at one
/// timestamp.
pub type ColStatsUsageUpdater =
    Arc<dyn Fn(&mut dyn Iterator<Item = tidb_model::TableItemID>) + Send + Sync>;

/// One entry of Go `StmtCtx.TableStats` (`map[int64]any`): a visited table's
/// runtime statistics, read back by the plan replayer.
pub type RuntimeTableStats = Arc<dyn std::any::Any + Send + Sync>;

/// Go `TableLockReadContext.GetTableLocks`: the session's held table locks,
/// keyed by table id.
pub type LockedTables = Arc<BTreeMap<i64, tidb_model::TableLockTpInfo>>;

/// Go `tablelock.TableLockContext`: a session's held table locks, the one
/// set the session reads and the DDL executor changes (Go's executor calls
/// `ctx.AddTableLock` / `ctx.ReleaseTableLocks` on the session itself).
/// Clones share the set.
#[derive(Clone, Debug, Default)]
pub struct SessionTableLocks(Arc<Mutex<BTreeMap<i64, tidb_model::TableLockTpInfo>>>);

impl SessionTableLocks {
    fn locks(&self) -> tidb_goruntime::sync::MutexGuard<'_, BTreeMap<i64, tidb_model::TableLockTpInfo>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `session.AddTableLock`: a READ ONLY lock is session-unrelated.
    pub fn add_table_lock(&self, locks: &[tidb_model::TableLockTpInfo]) {
        let mut held = self.locks();
        for lock in locks {
            if lock.tp != tidb_ast::TableLockType::READ_ONLY {
                held.insert(lock.table_id, *lock);
            }
        }
    }

    /// Go `session.ReleaseTableLocks`.
    pub fn release_table_locks(&self, locks: &[tidb_model::TableLockTpInfo]) {
        let mut held = self.locks();
        for lock in locks {
            held.remove(&lock.table_id);
        }
    }

    /// Go `session.ReleaseTableLockByTableIDs`.
    pub fn release_table_lock_by_table_ids(&self, table_ids: &[i64]) {
        let mut held = self.locks();
        for table_id in table_ids {
            held.remove(table_id);
        }
    }

    /// Go `session.ReleaseAllTableLocks`.
    pub fn release_all_table_locks(&self) {
        self.locks().clear();
    }

    /// Go `session.CheckTableLocked`.
    pub fn check_table_locked(&self, table_id: i64) -> (bool, tidb_ast::TableLockType) {
        match self.locks().get(&table_id) {
            Some(lock) => (true, lock.tp),
            None => (false, tidb_ast::TableLockType::NONE),
        }
    }

    /// Go `session.GetAllTableLocks`.
    pub fn get_all_table_locks(&self) -> Vec<tidb_model::TableLockTpInfo> {
        self.locks().values().copied().collect()
    }

    /// Go `session.HasLockedTables`.
    pub fn has_locked_tables(&self) -> bool {
        !self.locks().is_empty()
    }

    /// The held locks as one statement reads them (Go `TableLockReadContext`).
    pub fn snapshot(&self) -> BTreeMap<i64, tidb_model::TableLockTpInfo> {
        self.locks().clone()
    }
}

/// Private configuration payload exposed only as the context's dereference
/// target. Access and mutation remain on [`StmtContext`].
#[doc(hidden)]
#[derive(Clone, Default)]
pub struct StmtContextData {
    /// The session-lifetime cells and callbacks, shared with the session
    /// ([`StmtSessionHandles`]).
    handles: Arc<StmtSessionHandles>,
    /// Go `session.PrepareTSFuture`'s session half; `None` is a context with
    /// no session transaction.
    session_txn_future: Option<Arc<dyn SessionTxnFuture>>,
    mpp_query_info: PooledArc<tidb_kv::mpp_query::MppQueryInfo>,
    mpp_server_id: u64,
    tiflash_compute_dispatch_policy: Arc<str>,
    allow_tiflash_fallback: bool,
    /// Go `StatementContext.CtxID`, unique for each newly created statement.
    context_id: u64,
    /// Go's `StaticWarnHandler` entries: a LEVEL, a code and a message.
    ///
    /// The level is not decoration. Go reaches this one buffer through three
    /// doors -- `AppendWarning`, `AppendError` and `AppendNote` -- and an
    /// `IF EXISTS` that swallowed an error files it as a `Note`, which
    /// `SHOW WARNINGS` prints in its `Level` column. Without the level here
    /// every executor-tier note would arrive at the session as a `Warning`.
    warnings: Arc<Mutex<Vec<SqlWarn>>>,
    /// Go `StmtCtx.ExtraWarnHandler`: diagnostics retained for slow-log
    /// output, but deliberately excluded from SHOW WARNINGS and OK counts.
    extra_warnings: Arc<Mutex<Vec<SqlWarn>>>,
    /// Go's `StatementContext.LastMessage`, which UPDATE publishes for the
    /// OK packet's length-encoded info field.
    message: Arc<Mutex<String>>,
    /// Go `StmtCtx.InExplainStmt`, which decides whether an enforced-MPP
    /// refusal is an ordinary warning or an extra warning.
    in_explain_stmt: bool,
    /// Go `StmtCtx.InExplainAnalyzeStmt`.
    in_explain_analyze_stmt: bool,
    /// Go `StmtCtx.ExplainFormat`: `plan_tree` renders columns without their
    /// unique ids ([`Columns::remove_column_numbers`]).
    explain_format: Option<crate::explain_format::ExplainFormat>,
    /// Go `ExtractTableHintsFromStmtNode(e.ExecStmt)` of an EXPLAIN's target,
    /// which `EXPLAIN FORMAT='hint'` appends to the generated hints.
    explain_table_hints: Vec<tidb_ast::Hint>,
    /// Go `SessionVars.PlannerSelectBlockAsName`, set by the plan builder.
    block_as_names: Arc<Mutex<Vec<(String, String)>>>,
    has_block_as_names: Arc<AtomicBool>,
    /// The memory-table rows this statement's scans read and the requests
    /// still waiting for the session to retrieve them: the executor's
    /// `mem_table_retrieval::MemTableRetrieval` (Go `memTableRetriever` is
    /// the executor's), created on first use.
    mem_table_retrieval: Arc<std::sync::OnceLock<Arc<dyn std::any::Any + Send + Sync>>>,
    /// The rows the session fetched for this statement's `PhysicalShow`s.
    show_retrieval: Arc<crate::show_retrieval::ShowRetrieval>,
    /// Warnings raised while a coprocessor-equivalent evaluation ran
    /// ([`StmtContext::enter_cop_eval`]).
    ///
    /// Go's pushed-down predicates evaluate inside TiKV, whose response
    /// reports each DISTINCT warning once (`EvalWarnings::append_warning`
    /// keeps the first of every equal `(code, message)` pair), and
    /// `SelectResult` appends those to the session per response. This tier's
    /// equivalent boundary is a scan source applying its accepted filter, so
    /// the same reporting contract lives here: while the cop depth is open,
    /// warnings accumulate deduplicated in this buffer instead of the row
    /// buffer, and [`StmtContext::take_warnings`] appends them once.
    cop_batch_warnings: Arc<Mutex<Vec<SqlWarn>>>,
    /// How many coprocessor-equivalent evaluations are open on this thread.
    /// An atomic so parallel agg workers sharing the context stay `Sync`.
    cop_eval_depth: Arc<AtomicU32>,
    /// Go `StatementContext.UsedStatsInfo`, keyed by physical table ID.
    used_stats_info: Arc<Mutex<BTreeMap<i64, tidb_stmtctx::used_stats::SharedUsedStatsInfo>>>,
    /// Go `StmtCtx.RunawayChecker` and the group its `BeforeExecutor`
    /// switched the statement to.
    runaway: PooledArc<StatementRunaway>,
    /// Go `StatementContext.indexForce` (`stmtctx.go:1010`): a USE/FORCE
    /// INDEX hint matched a path somewhere in the statement, so
    /// `getTableScanPenalty` surcharges EVERY risky full table scan, hinted
    /// or not. An atomic because parallel stats/agg workers share the ctx.
    index_force: Arc<AtomicBool>,
    /// Go `StatementContext`'s mutable per-statement part.
    shared: PooledArc<StmtCtxShared>,
    /// The exact Go `func(string)` value copied from the session context.
    breakpoint_notify_func: Option<Arc<dyn Fn(String) + Send + Sync + 'static>>,
    division_by_zero: ErrorLevel,
    /// Go `ErrGroupBadNull`, used by SLEEP's NULL/negative argument alias and
    /// by the same statement-level policy as column NOT NULL failures.
    bad_null: ErrorLevel,
    /// Go `SessionVars.EnableStrictNotNullCheck`
    /// (`tidb_enable_strict_not_null_check`), which an INSERT's bad-NULL level
    /// also requires.
    strict_not_null_check: bool,
    /// Go's truncation flags (`IgnoreTruncateErr` / `TruncateAsWarning`)
    /// collapsed to the level `types.Context.HandleTruncate` acts on. It is
    /// NOT derivable from `strict`: a SELECT warns in every mode, while a
    /// strict write fails, and both statement classes build this struct.
    truncate: ErrorLevel,
    strict: bool,
    /// Go `ast.InsertStmt/UpdateStmt/DeleteStmt.IgnoreErr`, the statement's
    /// own `IGNORE` modifier.
    ///
    /// Go folds it into every value-level decision as `!strictSQLMode ||
    /// ignoreErr` (`util.GetTypeFlagsForInsert`, `ResetContextOfStmt`'s
    /// `*ast.InsertStmt` arm), so [`StmtContext::for_dml`] resolves it INTO `strict`
    /// and no reader of `strict` has to know about it. It is kept beside the
    /// result for the one rule that is not a plain `||`: `ErrGroupBadNull`
    /// promotes a SINGLE-ROW insert to an error even without a strict mode,
    /// and `IGNORE` overrides that promotion too.
    ignore_err: bool,
    /// Session charset-validation bits, captured once for this statement.
    string_type_flags: tidb_datatype::ConversionFlags,
    /// DDL workers use reorganization flags independently of statement class.
    reorg: bool,
    current_db: Option<Arc<str>>,
    current_user: Option<Arc<str>>,
    auth_plugin: std::borrow::Cow<'static, str>,
    connection_info: Option<Arc<tidb_variable::connection_info::ConnectionInfo>>,
    login_user: Option<Arc<str>>,
    /// Go `tablelock.TableLockContext` of the session running the statement.
    table_lock_context: Option<SessionTableLocks>,
    /// Go `SessionVars.ActiveRoles`; `CURRENT_ROLE()` renders this only when
    /// the builtin is evaluated.
    active_roles: Option<Arc<Vec<(String, String)>>>,
    connection_id: Option<u64>,
    selected_lock_keys: Option<crate::select_lock::SelectedLockKeys>,
    /// Go `StmtCtx.StmtNowTsCacheKey`: inactive when `has_statement_clock` is
    /// false, otherwise initialized once when an expression first reads `NOW()`.
    /// Kept as a reusable `Arc<OnceLock<_>>` across pooled statements to avoid
    /// allocating a fresh `Arc` per query.
    statement_clock: Arc<OnceLock<(i64, u32, i32)>>,
    has_statement_clock: bool,
    /// Non-zero `@@timestamp`, parsed with the statement-variable image and
    /// consumed only if the lazy statement clock is initialized.
    statement_timestamp: Option<f64>,
    sysdate_is_now: bool,
    time_zone: Option<tidb_datatype::SessionTimeZone>,
    /// Go `StmtCtx.ResourceGroupName`: the statement hint's group when one
    /// is present, otherwise the connection's selected resource group.
    resource_group_name: std::borrow::Cow<'static, str>,
    /// Go `StatementContext.distSQLCtxCache`, for the part of the cached
    /// DistSQL context this port derives per statement: `PagingSizeBytes`,
    /// captured once per statement.
    paging_size_bytes: Arc<OnceLock<u64>>,
    /// Go `DistSQLContext`'s `InRestrictedSQL` / `RequestSourceType` /
    /// `ExplicitRequestSourceType`, from the session vars.
    request_source: tidb_kv::RequestSource,
    /// Go `SessionVars.GetReplicaRead()` for this statement.
    replica_read: ReplicaReadType,
    read_replica_scope: Option<std::borrow::Cow<'static, str>>,
    is_staleness: bool,
    coprocessor_read_policy: tidb_distsql::remote_scan::CoprocessorReadPolicy,
    /// Go `StmtCtx.Priority` (`mysql.PriorityEnum`): the statement's own
    /// `LOW_PRIORITY`/`HIGH_PRIORITY`/`DELAYED` modifier, which
    /// `ResetContextOfStmt` copies off the AST and
    /// `RequestBuilder.getKVPriority` turns into the KV request priority.
    /// `NoPriority` and `Delayed` both send `kv.PriorityNormal`.
    statement_priority: Arc<std::sync::atomic::AtomicU8>,
    /// Go `StmtCtx.NotFillCache`: a SELECT's `SQL_NO_CACHE` modifier, which
    /// `ResetContextOfStmt` sets as `!SelectStmtOpts.SQLCache` and
    /// `SetFromSessionVars` copies to every KV request.
    not_fill_cache: bool,
    /// Go `SessionVars.DistSQLScanConcurrency()`: the session's
    /// `tidb_distsql_scan_concurrency`, which `SetFromSessionVars` copies to
    /// every coprocessor request as its concurrency and upper bound.
    dist_sql_scan_concurrency: u64,
    /// Go `SessionVars.EnabledRateLimitAction` (`tidb_enable_rate_limit_action`),
    /// which `distsql.Select` passes the coprocessor client.
    enabled_rate_limit_action: bool,
    /// Go `SessionVars.StoreBatchSize`: the session's `tidb_store_batch_size`,
    /// which `SetFromSessionVars` copies to every coprocessor request.
    store_batch_size: u64,
    /// Go `SessionVars.TiFlashReplicaRead`: the session's
    /// `tiflash_replica_read`, which places MPP tasks.
    tiflash_replica_read: tidb_tiflash::ReplicaRead,
    /// Go `SessionVars.IsolationReadEngines`, in the session variable's
    /// canonical comma-separated spelling.
    isolation_read_engines: Arc<str>,
    /// Go `StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode`.
    tiflash_engine_removed_due_to_strict_sql_mode: bool,
    /// Go `SessionVars.SelectLimit`; `u64::MAX` is the unlimited sentinel.
    select_limit: u64,
    /// Go `sctx.Value(plannercore.PointPlanKey)`: the point plan a
    /// multi-statement query's prefetch built for this statement, which the
    /// planner's `TryFastPlan` step takes instead of trying again.
    point_plan_val: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// Go `BuildContext.GetCharsetInfo`: the statement snapshot of
    /// `@@character_set_connection` and `@@collation_connection`.
    connection_charset: Arc<str>,
    connection_collation: Arc<str>,
    /// Go `SessionVars.DefaultCollationForUTF8MB4`: the collation a
    /// `_utf8mb4'...'` literal takes (`adjustUTF8MB4Collation`).
    default_collation_for_utf8mb4: Arc<str>,
    /// The session's dynamic-privilege answer (Go's `PrivilegeChecker`
    /// property); `None` is an unrestricted session.
    dynamic_privilege: Option<DynamicPrivilegeCheck>,
    /// Go `privilege.HasExplicitReplicaWriterAdmin` (`None` asked) and
    /// `privilege.CanWriteReadOnlySchema` (`Some(database)`) for this
    /// session (bf712cf67f6); `None` answers false to both.
    schema_read_only_write: Option<SchemaReadOnlyWriteCheck>,
    /// Go `sequenceOperator.checkReadOnly`'s refusal (bf712cf67f6): the
    /// latest schema's read-only flag for a sequence's database, unless the
    /// session may write it.
    sequence_read_only_check: Option<SequenceReadOnlyCheck>,
    /// Go `RequestVerificationWithUser`, which the planner asks for a
    /// `SQL SECURITY DEFINER` view's definer; `None` is a session that
    /// enforces no privileges.
    view_definer_privilege: Option<ViewDefinerPrivilegeCheck>,
    /// Go `RequestVerification(activeRoles, ...)`, which the planner asks for
    /// the session's own account while it expands a view under EXPLAIN;
    /// `None` is a session that enforces no privileges.
    session_privilege: Option<SessionPrivilegeCheck>,
    /// Go `privilege.GetPrivilegeManager(sctx)` as `planner.optimize`'s
    /// `CheckPrivilege` reaches it after `PlanBuilder.Build`: the executor's
    /// `table_privilege::PlanPrivilegeCheck`, behind `Any` because its
    /// requests are the executor's type. The session installs it on a user
    /// statement's context ([`Self::with_plan_privilege_check_any`]); `None`
    /// is a statement whose plan checks nothing (internal SQL, a cached
    /// plan's statement, which checks what PREPARE kept).
    plan_privilege_check: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// Go `SessionVars.GetRelatedTableForMDL()` as the planner fills it for
    /// this statement (`tryLockMDLAndUpdateSchemaIfNecessary`); `None` when the
    /// statement locks nothing (no metadata-lock gate, or Go's autocommit
    /// read-only exemption).
    mdl_related_table: Option<MdlRelatedTableRecorder>,
    /// Go `StatementContext.GetOrStoreStmtCache(StmtSafeTSCacheKey, ...)`: the min
    /// SafeTS the statement's first `GetStmtMinSafeTime` read.
    stmt_safe_ts: Arc<std::sync::OnceLock<u64>>,
    /// Go `TableLockReadContext`: the table locks this session holds, which
    /// a foreign-key cascade's `CheckTableLock` reads; `None` with table
    /// locks disabled (`enable-table-lock`).
    locked_tables: Option<LockedTables>,
    /// What Go's `core.CheckTableMode` finds for the statement this context
    /// plans: the first table its resolve context names that is not in
    /// `TableModeNormal`, with that mode. `planner.optimize` raises it after
    /// `CheckPrivilege` and `CheckTableLock`, so the session installs it
    /// beside the plan privilege check
    /// ([`Self::with_protected_table_mode`]).
    protected_table_mode: Option<(String, tidb_model::TableMode)>,
    /// Go expression BuildContext.NewCollationEnabled, captured for this task.
    new_collation_enabled: bool,
    /// Go `SessionVars.userVars`: the session's user variables, keyed
    /// lowercased. The SESSION owns the map and lends it here, because `@x :=
    /// expr` writes it MID-STATEMENT, once per row, and a later select-list
    /// item of the same row must read what the earlier one wrote -- so it
    /// cannot be a value copied in and out at the statement boundary. `None`
    /// is a context with no session behind it, where a user variable reads as
    /// NULL (Go's own answer for an unset one) and an assignment is dropped.
    user_vars: Option<tidb_variable::user_vars::UserVars>,
    /// Typed execute-time values. Clones within one execution share this
    /// immutable snapshot; later executions install a different snapshot.
    prepared_params: Option<Arc<[Datum]>>,
    /// Go `ExecStmt.PsStmt != nil`: the parameters are a prepared
    /// statement's, not a non-prepared plan cache's.
    prepared_execution: bool,
    /// Go `PlanCtxExtended.readonlyUserVars`: the user variables the
    /// preprocessor found the statement only reads.
    readonly_user_vars: Arc<std::collections::HashSet<String>>,
    /// Go `SessionVars.CurrInsertValues`, the candidate row visible to a
    /// `VALUES(col)` expression while an INSERT/ON DUPLICATE assignment is
    /// evaluated. The DML path currently substitutes these references before
    /// evaluation; keeping the session slot here also gives the expression
    /// layer the same runtime carrier as Go's builtin signature.
    current_insert_values: Arc<Mutex<Option<Vec<Datum>>>>,
    /// Go `builtinRandSig`'s per-call `*mathutil.MysqlRng`: one generator per
    /// constant `RAND(N)` occurrence, created fresh for each STATEMENT (Go
    /// builds a new `builtinFunc` per plan) and advanced once per row by the
    /// evaluator, keyed by the call site's stable identity.
    rand_seeded: Arc<Mutex<HashMap<usize, MysqlRng>>>,
    /// Go `StmtCtx.PrevLastInsertID`: what the PRECEDING statement published,
    /// which is the value `LAST_INSERT_ID()` and `@@last_insert_id` report.
    /// It is a plain copy rather than a handle because a statement cannot
    /// change its own predecessor's publication.
    prev_last_insert_id: u64,
    /// Go `StmtCtx.PrevAffectedRows`: what `ROW_COUNT()` reports -- the
    /// preceding statement's affected rows, `-1` after a SELECT, `0`
    /// otherwise. The session derives it from that statement's class exactly
    /// as `ResetContextOfStmt` does.
    prev_row_count: i64,
    /// Go `SessionVars.LastFoundRows`, the count published when the previous
    /// result set reached EOF.
    last_found_rows: Option<u64>,
    /// Go `SessionVars.ClientCapability & mysql.ClientFoundRows`: UPDATE and
    /// duplicate-key UPDATE count successfully matched unchanged rows.
    client_found_rows: bool,
    /// The session transaction timestamp. Unlike ordinary statement
    /// snapshots, this handle may be published after the context is built
    /// when an autocommit statement performs its first storage read.
    current_tso: CurrentTso,
    /// Go `txn.GetMemBuffer()`, narrowed to this tier's staged-write tracking
    /// (see [`tidb_kv::staged_writes::StagedWrites`]). Shared by every statement of
    /// the CURRENT transaction (or, in autocommit, just this one statement),
    /// so every write and every dirty-content read sees the same answer
    /// without a catalog-wide walk to reset it: a fresh transaction gets a
    /// fresh, empty handle here, exactly as Go's fresh membuffer is empty.
    staged_writes: Arc<tidb_kv::staged_writes::StagedWrites>,
    /// Go `TxnCtx.TemporaryTables`: what this transaction wrote to each
    /// temporary table.
    txn_temporary_tables: tidb_tblctx::temporary_table::TemporaryTables,
    /// Go `TxnCtx.CachedTables`: the cached tables this transaction wrote.
    txn_cached_tables: tidb_tblctx::temporary_table::CachedTables,
    /// Go `SessionVars.TemporaryTableData`.
    temporary_table_data: Option<tidb_variable::temporary_table_data::SessionData>,
    /// Go `sctx.Txn()`, see [`StmtContextSessionState::txn_store`].
    txn_store: Option<Box<dyn tidb_kv::storage::TableStorage>>,
    /// The statement's for-update store while [`Self::txn_store`] is its
    /// read-timestamp view ([`StmtContext::statement_read_view`]).
    for_update_store: Option<Box<dyn tidb_kv::storage::TableStorage>>,
    /// Go `StmtCtx.InsertID`: the explicit value a row gave the
    /// `AUTO_INCREMENT` column, which the OK packet falls back to.
    given_insert_id: Arc<AtomicU64>,
    /// Go `StmtCtx.ReservedRowIDAlloc`: this statement's reserved row ids.
    reserved_row_id_alloc: Arc<Mutex<tidb_stmtctx::ReservedRowIdAlloc>>,
    /// Go `table.getIncrementAndOffset`'s inputs: `@@auto_increment_increment`
    /// and `@@auto_increment_offset`, which put the allocated ids on an
    /// arithmetic progression. See [`StmtContext::auto_increment_step`].
    auto_increment_step: (u64, u64),
    allow_auto_random_explicit_insert: bool,
    shard_allocate_step: u64,
    auto_increment_in_generated: bool,
    /// Go `!SessionVars.InRestrictedSQL && SessionVars.PrimaryKeyRequired`
    /// (`@@sql_require_primary_key`), which `NewMetaBuildContextWithSctx`
    /// hands to DDL as `WithPrimaryKeyRequired`.
    primary_key_required: bool,
    /// Go `SessionVars.TMPTableSize` (`@@tidb_tmp_table_max_size`).
    tmp_table_max_size: i64,
    /// Go `SessionVars.OptimizerEnableNewOnlyFullGroupByCheck`
    /// (`@@tidb_enable_new_only_full_group_by_check`, default OFF): the
    /// functional-dependency `ONLY_FULL_GROUP_BY` checker, gating the checks
    /// Go runs only under it.
    new_only_full_group_by_check: bool,
    /// Go `SessionVars.RemoveOrderbyInSubquery`
    /// (`@@tidb_remove_orderby_in_subquery`, default ON): a derived table's
    /// `ORDER BY` is dropped unless the query is top level or has a `LIMIT`.
    remove_orderby_in_subquery: bool,
    /// Go `SessionVars`'s `default_week_format` and `div_precision_increment`,
    /// which `EvalContext::GetDefaultWeekFormatMode` and
    /// `GetDivPrecisionIncrement` hand to `WEEK()` and to the `/` operator's
    /// result scale. The defaults here are the registry's own (`0` and `4`),
    /// so a context with no session behind it behaves like a stock one.
    default_week_format: i64,
    div_precision_increment: u32,
    windowing_use_high_precision: bool,
    enable_pipelined_window_exec: bool,
    /// Go `SessionVars.ForeignKeyChecks` (`@@foreign_key_checks`, ON by
    /// default): whether referential integrity is enforced at all. A context
    /// with no session behind it enforces, as a stock session does.
    foreign_key_checks: bool,
    /// Go's process-wide `vardef.EnableCheckConstraint`, updated by the
    /// GLOBAL-only `@@tidb_enable_check_constraint` variable. DDL builders
    /// read this value when deciding whether CHECK declarations are discarded
    /// with a warning or persisted and enforced.
    enable_check_constraint: bool,
    /// Go master `SessionVars.EnableMView` (`tidb_mview_enable`), which the
    /// materialized view DDL checks.
    enable_mview: bool,
    /// Go `SessionVars.PlacementMode == PlacementModeIgnore`
    /// (`@@tidb_placement_mode = 'IGNORE'`): placement options and placement
    /// DDL are dropped with a note.
    placement_mode_ignore: bool,
    /// Go `SessionVars.LockUnchangedKeys` (`@@tidb_lock_unchanged_keys`):
    /// an unchanged row's unique keys are locked too.
    lock_unchanged_keys: bool,
    /// Go `SessionVars.HashExchangeWithNewCollation`
    /// (`@@tidb_hash_exchange_with_new_collation`).
    hash_exchange_with_new_collation: bool,
    /// Go `StmtCtx.RCCheckTS`: this read-only statement of a pessimistic
    /// READ-COMMITTED transaction reads at the transaction's latest
    /// timestamp and fails with a write conflict on newer data.
    rc_check_ts: bool,
    /// The Go pessimistic transaction-context provider that takes this
    /// statement's `AdviseOptimizeWithPlan`, if any.
    txn_plan_advisor: Option<Arc<dyn TxnPlanAdvisor>>,
    /// The session inputs of Go's `handleFineGrainedShuffle`.
    tiflash_fine_grained_shuffle: TiFlashFineGrainedShuffleSession,
    /// The compression an enforced MPP exchange takes (Go
    /// `ChooseMppExchangeCompressionMode` under `ChooseMppVersion() >= V1`).
    mpp_exchange_compression_mode: tidb_vardef::modes::ExchangeCompressionMode,
    /// Go `SessionVars.ChooseMppVersion()`: `mpp_version`, the newest when
    /// unspecified.
    mpp_version: tidb_kv::MppVersion,
    /// Go `SessionVars.TiFlashFastScan` (`tiflash_fastscan`).
    tiflash_fast_scan: bool,
    /// The TiFlash servers Go's `handleFineGrainedShuffle` sizes streams
    /// from; `None` where the statement has no cluster to ask.
    tiflash_cluster_info: Option<Arc<dyn TiFlashClusterInfo>>,
    /// Go `StmtCtx.WeakConsistency` (`isWeakConsistencyRead`): an autocommit
    /// read-only statement under `tidb_read_consistency = 'weak'` reads at
    /// RC isolation.
    weak_consistency: bool,
    /// Go `MutateContext.GetRowEncodingConfig` over the session's
    /// `IsRowLevelChecksumEnabled` and `RowEncoder`.
    row_encoding_config: tidb_tblctx::RowEncodingConfig,
    /// Go's query-scoped `kv.QueryCopStoreLimiter`, created once per
    /// statement when `tidb_query_cop_store_limit` is positive and shared by
    /// all coprocessor scans in that statement.
    query_cop_store_limiter: Option<Arc<tidb_kv::QueryCopStoreLimiter>>,
    /// Go `txn.IsPessimistic()` half of `optimizeDupKeyCheckForNormalInsert`
    /// (`pkg/executor/insert.go:331-337`), resolved for the current or
    /// implicit statement transaction. On a user connection this transaction
    /// mode signal is carried separately from the constraint variable below;
    /// together they decide whether a normal INSERT can defer duplicate-key
    /// checking to prewrite.
    pessimistic_lazy_dup_check: bool,
    /// Go TxnCtx.IsPessimistic for the active or implicit statement transaction.
    pessimistic_transaction: bool,
    /// Go `SessionVars.InTxn()`: an explicit or `autocommit = 0` transaction,
    /// as opposed to an autocommit statement's implicit one.
    in_transaction: bool,
    /// Go `SessionVars.TxnCtx.IsExplicit`.
    txn_is_explicit: bool,
    /// Go `SessionVars.EnableRedactLog`.
    enable_redact_log: std::borrow::Cow<'static, str>,
    /// Go `StmtCtx.ForeignKeyTriggerCtx.HasFKCascades`: the statement's root
    /// executor cascades foreign keys.
    fk_cascades: Arc<std::sync::atomic::AtomicBool>,
    /// Go `StmtCtx.InHandleForeignKeyTrigger`: a foreign-key cascade
    /// statement is running.
    in_handle_foreign_key_trigger: Arc<std::sync::atomic::AtomicBool>,
    /// Go `StatementContext.UpdatedRows`: the rows the statement's updates changed,
    /// the foreign-key cascade statements it ran included.
    updated_rows: Arc<std::sync::atomic::AtomicU64>,
    /// Whether a foreign-key cascade statement is being planned, after the
    /// statement's own writes (see [`Self::plans_fk_cascade`]).
    plans_fk_cascade: Arc<std::sync::atomic::AtomicBool>,
    /// Go `StatementContext.AddAffectedRows` for a write whose statement answers rows
    /// (`EXPLAIN ANALYZE` of an INSERT/UPDATE/DELETE), which the result
    /// set's terminal OK packet reports.
    affected_rows: Arc<std::sync::atomic::AtomicU64>,
    /// The statement continues (or lazily opens) an optimistic transaction,
    /// whose membuffer outlives it: the in-process store keeps its staged
    /// keys in [`Self::staged_writes`] (see
    /// [`tidb_kv::storage::TableStorage::attach_txn_staging`]).
    optimistic_transaction: bool,
    /// Go DupKeyCheckInPrewrite for an explicit, unrestricted user transaction.
    pessimistic_check_in_prewrite: bool,
    /// Go `SessionVars.EnableMutationChecker` (`@@tidb_enable_mutation_checker`).
    enable_mutation_checker: bool,
    /// Go `SessionVars.EnableAdaptiveLimitScan` (`@@tidb_enable_adaptive_limit_scan`).
    enable_adaptive_limit_scan: bool,
    /// Go `SessionVars.ConstraintCheckInPlace` (`@@tidb_constraint_check_in_place`).
    /// `optimizeDupKeyCheckForNormalInsert` (`pkg/executor/insert.go:331-337`)
    /// combines this with the transaction mode to select lazy checking.
    constraint_check_in_place: bool,

    /// Go `SessionVars.AllowRemoveAutoInc` (`@@tidb_allow_remove_auto_inc`,
    /// OFF by default), read by `ALTER TABLE ... MODIFY COLUMN`.
    allow_remove_auto_inc: bool,
    /// Go `metabuild.WithClusteredIndexDefMode`: the session's
    /// `@@tidb_enable_clustered_index`, which decides whether CREATE TABLE
    /// clusters a primary key declared without CLUSTERED / NONCLUSTERED.
    clustered_index_def_mode: tidb_vardef::modes::ClusteredIndexDefMode,
    /// Go `metabuild.WithShardRowIDBits`: the session's
    /// `@@tidb_shard_row_id_bits`, which a heap CREATE TABLE takes before
    /// its own options.
    shard_row_id_bits: u64,
    /// Go `metabuild.WithPreSplitRegions`: the session's
    /// `@@tidb_pre_split_regions`.
    pre_split_regions: u64,
    /// Go `SessionVars.CTEMaxRecursionDepth` (`@@cte_max_recursion_depth`,
    /// default `1000`): how many rounds a `WITH RECURSIVE` fixpoint may run
    /// before `ErrCTEMaxRecursionDepth`. Go's variable is signed and a
    /// non-positive value simply means "no round may run", which is what
    /// clamping to `0` here expresses.
    cte_max_recursion_depth: u64,
    /// Go `SessionVars.TiDBOptJoinReorderThreshold`
    /// (`@@tidb_opt_join_reorder_threshold`, default `0`): the largest join
    /// group the DP join-reorder solver is allowed to enumerate. At the
    /// default no group qualifies for DP, so a stock session uses greedy
    /// reorder in the shared logical planner.
    join_reorder_threshold: i32,
    /// Go `SessionVars.AllowAggPushDown`
    /// (`@@tidb_opt_agg_push_down`, default `OFF`): gates the
    /// aggregation-push-down rule's join and union arms.
    allow_agg_push_down: bool,
    /// Go `SessionVars.Enable3StageDistinctAgg`.
    enable_3_stage_distinct_agg: bool,
    /// Go `SessionVars.Enable3StageMultiDistinctAgg`.
    enable_3_stage_multi_distinct_agg: bool,
    /// Go `SessionVars.TiFlashPreAggMode`.
    tiflash_pre_agg_mode: std::borrow::Cow<'static, str>,
    /// Go `SessionVars.IsPartialOrderedIndexForTopNEnabled`, resolved from
    /// `tidb_opt_partial_ordered_index_for_topn = COST` at statement start.
    partial_ordered_index_for_topn: bool,
    /// Go `SessionVars.TiDBOptEnableAdvancedJoinReorder`
    /// (`@@tidb_opt_enable_advanced_join_reorder`, default `ON`): whether
    /// join reorder uses the advanced framework. Its greedy solver compares
    /// the two cheapest starting leaves; the legacy framework uses only one.
    advanced_join_reorder: bool,
    /// Go `SessionVars.CartesianJoinOrderThreshold`.
    cartesian_join_order_threshold: f64,
    /// Go `SessionVars.EnableAdvancedJoinHint`.
    advanced_join_hint: bool,
    /// Go `SessionVars.OptOrderingIdxSelRatio`
    /// (`@@tidb_opt_ordering_index_selectivity_ratio`, default `0.01`): the
    /// fraction of an order-preserving access range expected to be scanned
    /// before the first LIMIT row is found.
    ordering_index_selectivity_ratio: f64,
    /// Go `SessionVars.IndexJoinMaxScanRowsRatio`
    /// (`@@tidb_opt_index_join_max_scan_rows_ratio`, default 0: off).
    index_join_max_scan_rows_ratio: f64,
    /// Go `SessionVars.OptOrderingIdxSelThresh`: when a datasource has any
    /// sufficiently selective access path, index scans keep their original
    /// row estimate instead of applying `ExpectedCnt`.
    ordering_index_selectivity_threshold: f64,
    /// Go `SessionVars.AllowProjectionPushDown`
    /// (`@@tidb_opt_projection_push_down`, default `ON`).
    allow_projection_push_down: bool,
    /// Go `SessionVars.AllowDistinctAggPushDown`
    /// (`@@tidb_opt_distinct_agg_push_down`, default `OFF`).
    allow_distinct_agg_push_down: bool,
    /// Go `SessionVars.EnableCascadesPlanner`
    /// (`@@tidb_enable_cascades_planner`, default `OFF`).
    enable_cascades_planner: bool,
    /// Go master `SessionVars.EnableFullOuterJoin`
    /// (`@@tidb_enable_full_outer_join`, default `OFF`).
    enable_full_outer_join: bool,
    /// Go master `SessionVars.InMViewMaintenance` and `InRestrictedSQL`, as
    /// the materialized view guards read them.
    in_mview_maintenance: bool,
    in_restricted_sql: bool,
    /// Go master `PlanCtxExtended.mlogCommitTSEstimation`.
    mlog_commit_ts_estimation: Option<tidb_exprctx::MLogCommitTSEstimation>,
    /// Go `SessionVars.EnableINLJoinInnerMultiPattern`
    /// (`@@tidb_enable_inl_join_inner_multi_pattern`, default `ON`).
    enable_inl_join_inner_multi_pattern: bool,
    /// Go `!SessionVars.DisableHashJoin` (`@@tidb_opt_enable_hash_join`,
    /// default `ON`).
    enable_hash_join: bool,
    /// Go `SessionVars.OptimizerEnableNAAJ`
    /// (`@@tidb_enable_null_aware_anti_join`, default `ON`).
    enable_null_aware_anti_join: bool,
    /// Go `SessionVars.LimitPushDownThreshold`
    /// (`@@tidb_opt_limit_push_down_threshold`, default `5000`).
    limit_push_down_threshold: u64,
    /// The statement snapshot of Go `SessionVars.OptimizerFixControl`.
    ///
    /// Keeping the parsed map on the context makes planner decisions consume
    /// the same value that the session writer validated, including a
    /// statement-local `SET_VAR(tidb_opt_fix_control=...)` overlay.
    optimizer_fix_control: tidb_fixcontrol::OptimizerFixControl,
    /// The statement snapshot consumed by Go's
    /// `checkIndexLookUpPushDownSupported` and system-variable policy.
    index_lookup_push_down_session: IndexLookupPushDownSession,
    /// Go `sctx.GetLatestInfoSchema()`, which `metabuild` and
    /// `planner/util/domainmisc.GetLatestIndexInfo` read.
    latest_info_schema: Option<LatestInfoSchema>,
    /// Go `SessionVars.HypoIndexes`, which `EXPLAIN` planning and `SHOW
    /// CREATE TABLE` read.
    hypo_indexes: Option<Arc<tidb_variable::hypo_index::HypoIndexes>>,
    /// Go `SessionVars.HypoTiFlashReplicas`, which `EXPLAIN` planning reads.
    hypo_tiflash_replicas: Option<Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>>,
    /// The statement snapshot of every session value read by cost model v2.
    /// The planner's cost-model-v2 environment (`CostEnv`), which only the
    /// planner reads; the values this context reads itself are
    /// [`Self::cost_session`].
    optimizer_cost_env: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// The cost environment's session values the statement context reads.
    cost_session: CostSessionValues,
    /// Go `SessionVars.ExecutorConcurrency` and the hash aggregation
    /// concurrencies resolved from it.
    concurrency: ExecutorConcurrency,
    /// Go `SessionVars.TiDBOptJoinReorderThroughProj`
    /// (`@@tidb_opt_join_reorder_through_proj`, default `OFF`): whether
    /// `extractJoinGroup` may look THROUGH a `Projection` sitting on a join
    /// and take that join's own leaves into the group.
    join_reorder_through_proj: bool,
    /// Go `SessionVars.TiDBOptJoinReorderThroughSel`
    /// (`@@tidb_opt_join_reorder_through_sel`, default `OFF`): whether
    /// `extractJoinGroupImpl` may look THROUGH a `Selection` sitting on a
    /// join.
    join_reorder_through_sel: bool,
    /// Go `SessionVars.EnableOuterJoinReorder`
    /// (`@@tidb_enable_outer_join_reorder`, default `ON`): whether an outer
    /// join carrying equal conditions may join the reorder group at all.
    outer_join_reorder: bool,
    /// Go `SessionVars.EnableIndexMerge`: whether automatic IndexMerge paths
    /// participate in this statement's costed access-path selection.
    index_merge: bool,
    /// Go `StmtCtx.NoIndexMergeHint`: `NO_INDEX_MERGE()` forbids IndexMerge
    /// paths even when a `USE_INDEX_MERGE` hint names them.
    no_index_merge_hint: bool,
    /// Whether the published process info renders `BriefBinaryPlan`. Go
    /// drops the plan detail for a binary-protocol EXECUTE (`executeStmtImpl`,
    /// `pkg/session/session.go`: "for exec-stmt on bin-protocol, ignore the
    /// plan detail in `show process` to gain performance benefits") while
    /// keeping `TableIDs`/`IndexNames`/stats.
    publish_brief_binary_plan: bool,
    in_execute: bool,
    /// Go `PlanCacheStmt.NormalizedPlan` / `PlanDigest`: a cached plan's
    /// normalized form and digest, computed once for the cache entry and
    /// copied onto each hit (`stmtCtx.SetPlanDigest`).
    cached_plan_digest: Option<Arc<std::sync::OnceLock<(String, String)>>>,
    /// The session's observation of this statement ([`StatementHooks`]).
    statement_hooks: Option<Arc<dyn StatementHooks>>,
    /// Go `StmtCtx.IsTiFlash` as `buildDataSource` sets it: MPP is allowed
    /// and a table the statement reads has an available TiFlash replica.
    is_tiflash: Arc<AtomicBool>,
    /// Go `StmtCtx.FTSFunctionIsUsed`: `FTS_MATCH_WORD()` appears in the
    /// statement, set where the function is built.
    fts_function_is_used: Arc<AtomicBool>,
    kv_exec_counter: tidb_topsql_stmtstats::KvExecCounterHandle,
    /// Go `KvExecCounter.RPCInterceptor()`, built once per statement so every
    /// request the statement configures runs the same interceptor.
    rpc_interceptor: tidb_kv::RpcInterceptorOption,
    keys_read: KeysReadBudget,
    /// Go `StmtCtx.ExecDetails`/`RuntimeStatsColl` as the consumer of every
    /// coprocessor response this statement reads; `None` unless the
    /// statement collects execution info.
    cop_response_sink: Option<Arc<dyn tidb_distsql::select_response::CopResponseSink>>,
    /// Go `SessionVars.AllowWriteRowID` (`tidb_opt_write_row_id`): whether an
    /// `INSERT`/`REPLACE`/`UPDATE` may name `_tidb_rowid` and write it.
    allow_write_row_id: bool,
    /// Go `expression.DefaultExprPushDownBlacklist`, the map
    /// `IsPushDownEnabled` reads. Empty until an `ADMIN RELOAD
    /// EXPR_PUSHDOWN_BLACKLIST` publishes one, and every decision that
    /// consults it short-circuits on empty, so the ordinary path pays
    /// nothing.
    expr_pushdown_blacklist: std::sync::Arc<std::collections::HashMap<String, u32>>,
    /// Go `plannercore.DefaultDisabledLogicalRulesList`, published by `ADMIN
    /// RELOAD OPT_RULE_BLACKLIST` and read by `isLogicalRuleDisabled`.
    disabled_logical_rules: std::sync::Arc<std::collections::HashSet<String>>,
    /// Go `SessionVars.PartitionPruneMode == Static`: see
    /// [`StmtContext::static_partition_prune`].
    static_partition_prune: bool,
    /// Go `StmtCtx.UseDynamicPruneMode = false`, set while building a data
    /// source when a partitioned table has no global statistics: the rest of
    /// this statement prunes statically.
    dynamic_prune_disabled: Arc<AtomicBool>,
    /// Go `SessionVars.SkipMissingPartitionStats`
    /// (`tidb_skip_missing_partition_stats`).
    skip_missing_partition_stats: bool,
    /// Go `SessionVars.NoopFuncsMode` (`tidb_enable_noop_functions`).
    noop_funcs_mode: tidb_variable::set_hooks::NoopFuncsMode,
    /// The sequences reachable from this statement, keyed by lowercase
    /// `db.name`.
    ///
    /// Go reaches a sequence through the info schema at evaluation time. Here
    /// the session hands over a snapshot instead, because every allocator is
    /// `Arc`-shared: cloning the map costs one reference bump per sequence and
    /// consuming a value through the snapshot moves the SAME counter the
    /// catalog holds. That is what keeps a `NEXTVAL` from being undone by a
    /// rollback or by a staged catalog swap.
    sequences: Option<Arc<dyn SequenceSchema>>,
    /// Go `SessionVars.MemTracker` + `StmtCtx.MemTracker`: this statement's
    /// memory budget, which `tidb_mem_quota_query` is the limit of.
    ///
    /// Every statement has one BY CONSTRUCTION -- [`StmtContext::new`] builds
    /// it, so an operator can always account and the quota can never be
    /// missing because a call site forgot it. A context with no session behind
    /// it gets the shipped defaults (1GiB, `CANCEL`); see
    /// [`StatementMemory::default`].
    memory: StatementMemorySlot,
    executor_chunk_sizes: ExecutorChunkSizes,
    /// Go `SessionVars.EnableVectorizedExpression`, captured for executor workers.
    enable_vectorized_expression: bool,
    /// The scanner's client and connection encodings (Go `GetParseParams`)
    /// for a re-parse of the CLIENT's statement text, which arrives in the
    /// client's character set. The default (utf8mb4) is right for text this
    /// tier wrote itself, which Go parses without the client's settings.
    parser_config: tidb_parser::ParserConfig,
    /// Go `SessionVars.SQLMode`, the one source of every mode bit this
    /// statement reads: the zero-date and invalid-date modes, strictness,
    /// `ONLY_FULL_GROUP_BY`, `NO_UNSIGNED_SUBTRACTION`,
    /// `NO_AUTO_VALUE_ON_ZERO`, the scanner's flags, and the bitset a DDL job
    /// persists (`model.Job.SQLMode`).
    ddl_sql_mode: i64,
    /// Original DDL text persisted in Go `model.Job.Query` before submission.
    ddl_query: String,
    /// Go's `sessionctx.QueryString` rewrite for partition syntactic sugar
    /// (INTERVAL, FIRST / LAST PARTITION): the clause's source text and its
    /// replacement. Shared by every copy of this statement's context, so a
    /// production DDL plan reads what its shared helpers recorded.
    ddl_query_rewrite: Arc<tidb_goruntime::sync::Mutex<Option<(String, String)>>>,
    /// Go `setHypoTiFlashReplica`'s writes to `SessionVars.HypoTiFlashReplicas`
    /// in statement order (schema, table, add), which the session applies
    /// whether or not the statement then fails.
    hypo_tiflash_replica_writes: Arc<tidb_goruntime::sync::Mutex<Vec<(String, String, bool)>>>,
    /// `SessionVars.HypoIndexes` as this statement's DDL left it (Go's
    /// `addHypoIndexIntoCtx` / `dropHypoIndexFromCtx` write the session's
    /// map directly): `None` until the statement touches it, then the
    /// session's map with every write applied, which the session takes back
    /// whether or not the statement then fails.
    hypo_index_writes: Arc<tidb_goruntime::sync::Mutex<Option<tidb_variable::hypo_index::HypoIndexes>>>,
    /// Go `ctx.Value(autoid.AllocatorRuntimeStatsCtxKey)`, which a write
    /// executor whose runtime stats are collected sets around its writes.
    allocator_runtime_stats: Arc<tidb_goruntime::sync::Mutex<Option<Arc<tidb_autoid::AllocatorRuntimeStats>>>>,
    /// Go `SessionVars.CDCWriteSource`, persisted in every user DDL job.
    ddl_cdc_write_source: u64,
    /// Go `SessionVars.EnableRowLevelChecksum`, captured for DDL admission.
    ddl_enable_row_level_checksum: bool,
    /// Go `SessionVars.DDLReorgPriority`, used by ADD CHECK validation reads.
    ddl_reorg_priority: i64,
    /// Go `TraceInfo.SessionAlias`, captured when the DDL job is submitted.
    ddl_session_alias: String,
    /// Go `TraceInfo.TraceID`, captured when the DDL job is submitted.
    ddl_trace_id: Vec<u8>,
    /// `None` reads as the defaults: only a DDL statement captures them.
    ddl_reorg_vars: Option<Box<DdlReorgVars>>,
    /// The implicit escape byte `LIKE` receives when the syntax omitted an
    /// `ESCAPE` clause. Go derives this from both `sql_mode` and
    /// `tidb_enable_no_backslash_escapes_in_like` while building expressions.
    like_default_escape: u8,
    /// Raw `tidb_default_string_match_selectivity`. Zero enables Go's
    /// TopN-assisted string-match estimation; any non-zero value disables it
    /// and becomes the fallback estimate.
    default_string_match_selectivity: f64,
    /// Go `SessionVars.SelectivityFactor`, the fallback estimate for
    /// predicates that have no usable statistics.
    selectivity_factor: f64,
    /// Go `SessionVars.EnablePseudoForOutdatedStats`: whether this statement
    /// may replace stale analyzed distributions with pseudo statistics.
    enable_pseudo_for_outdated_stats: bool,
    /// Go `SessionVars.StatsLoadSyncWait`, in milliseconds.
    stats_load_sync_wait_ms: u64,
    /// Go `vardef.StatsLoadPseudoTimeout`.
    stats_load_pseudo_timeout: bool,
    /// Go `SessionVars.OptIndexPruneThreshold`.
    opt_index_prune_threshold: i32,
    range_max_size: i64,
    /// Go `SessionVars.RangeMaxCount` (master #70768).
    range_max_count: i64,
    /// Go `RangerContext.OptPrefixIndexSingleScan`.
    opt_prefix_index_single_scan: bool,
    /// Go `SessionVars.preferRangeScan` (`tidb_opt_prefer_range_scan`).
    prefer_range_scan: bool,
    /// Go `SessionVars.OptimizerUseInvisibleIndexes`
    /// (`tidb_opt_use_invisible_indexes`).
    optimizer_use_invisible_indexes: bool,
    /// Go `SessionVars.AlwaysKeepJoinKey`.
    always_keep_join_key: bool,
    /// Go `SessionVars.EnableUnsafeSubstitute`.
    enable_unsafe_substitute: bool,
    /// Go `SessionVars.EnableForceInlineCTE` (`tidb_opt_force_inline_cte`).
    enable_force_inline_cte: bool,
    /// Go `SessionVars.EnableMPPSharedCTEExecution`
    /// (`tidb_opt_enable_mpp_shared_cte_execution`).
    enable_mpp_shared_cte_execution: bool,
    /// The statement skipped Go's preprocessor, so no CTE counted a consumer
    /// (the Index Advisor optimizes parsed statements directly).
    skip_cte_consumer_counts: bool,
    /// Go `SessionVars.EnableSemiJoinRewrite`.
    enable_semi_join_rewrite: bool,
    enable_alternative_logical_plans: bool,
    enable_correlate_subquery: bool,
    alternative_logical_plan_signals: Arc<tidb_exprctx::context::AlternativeLogicalPlanSignals>,
    /// Go `SessionVars.ExplainNonEvaledSubQuery`
    /// (`tidb_opt_enable_non_eval_scalar_subquery`).
    explain_non_evaled_sub_query: bool,
    /// Go `SessionVars.GetAllowInSubqToJoinAndAgg()`.
    allow_in_subq_to_join_and_agg: bool,
    /// Go `SessionVars.EnableNoDecorrelateInSelect`.
    enable_no_decorrelate_in_select: bool,
    /// Go `SessionVars.EnableSkewDistinctAgg`.
    enable_skew_distinct_agg: bool,
    /// Go `SessionVars.GetMaxExecutionTime()`, in milliseconds.
    max_execution_time_ms: u64,
    /// Go `SessionVars.DMLMaxExecutionTime` for this statement; zero
    /// disables it.
    dml_max_execution_time_ms: u64,
    /// Go `ExecStmt.getMaxExecutionTime`'s exemptions, which can commit
    /// incrementally: non-transactional or batch DML (`all`), batch INSERT
    /// and batch DELETE.
    dml_timeout_exempt: DmlTimeoutExempt,
    /// Go `StmtCtx.IsSyncStatsFailed`.
    sync_stats_failed: Arc<AtomicBool>,
    /// Go `StmtCtx.OperatorNum`, populated by
    /// `CollectPredicateColumnsPoint` before later optimizer phases.
    operator_num: Arc<AtomicU64>,
    /// Go `sessionctx.Context.UpdateColStatsUsage` over the session's
    /// `SessionStatsItem`, shared by every statement context built for this
    /// session.
    column_stats_usage: Option<ColStatsUsageUpdater>,
    /// Go `StmtCtx.IndexUsageCollector`, allocated for one statement from
    /// the session-local collector when execution-info collection is on.
    index_usage_collector: Option<Arc<tidb_stats_handle_usage_indexusage::StmtIndexUsageCollector>>,
    /// Go `StmtCtx.RuntimeStatsColl`, present only when instance-level
    /// execution-info collection is enabled.
    executor_runtime_stats_source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
    /// Go `getRuntimeInfo`'s `p.SCtx().GetSessionVars().StmtCtx.MemTracker` /
    /// `DiskTracker` when the plan explained is another statement's (`EXPLAIN
    /// FOR CONNECTION`): that statement's memory, not this one's.
    explain_target_memory: Option<StatementMemory>,
    /// Go `execdetails.RUV2MetricsFromContext(ctx)`: the statement's RU v2
    /// metrics (`SessionVars.RUV2Metrics`), which `exec.Next` records into.
    ruv2_metrics: Option<Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>>,
    /// Go `SessionVars.TxnCtx.TableDeltaMap` for the open transaction.
    table_delta: Option<Arc<tidb_variable::table_delta::TableDeltaMap>>,
    /// Go `SessionVars.IsPlanReplayerCaptureEnabled()`.
    plan_replayer_capture_enabled: bool,
    /// Go `StmtCtx.TableStats`, populated while predicate columns are
    /// collected so a plan-replayer dump uses the same runtime snapshot.
    table_runtime_statistics: Arc<Mutex<HashMap<i64, Option<RuntimeTableStats>>>>,
    /// Go `StmtCtx.SetSkipPlanCache`'s first reason.
    skip_plan_cache_reason: Arc<Mutex<Option<String>>>,
    /// Go `PlanCacheTracker.cacheType`: whether a cached plan for this
    /// statement comes from the non-prepared cache rather than a PREPARE.
    non_prepared_plan_cache: bool,
    /// Go `PlanCacheTracker.alwaysWarnSkipCache`: EXPLAIN FORMAT =
    /// 'plan_cache' reports why the non-prepared cache was skipped.
    always_warn_skip_plan_cache: bool,

    range_fallback: Arc<OnceLock<StatementRangeFallback>>,
    /// Go `StmtCtx.StatsLoad`: requests are started by
    /// `CollectPredicateColumnsPoint` and consumed later by
    /// `SyncWaitStatsLoadPoint`.
    pending_statistics_load: Arc<Mutex<Option<PendingStatisticsLoad>>>,
    /// The validated statement snapshot of `@@block_encryption_mode`.
    block_encryption_mode: tidb_exprctx::BlockEncryptionMode,
    /// `@@max_allowed_packet`, which the result-sizing string builtins read.
    max_allowed_packet: u64,
    /// `@@group_concat_max_len`, the BYTE budget `GROUP_CONCAT` truncates its
    /// joined buffer to (Go `baseGroupConcat4String.maxLen`).
    group_concat_max_len: u64,
    /// Go `SessionVars.MetricSchemaStep` and `MetricSchemaRangeDuration`
    /// (`@@tidb_metric_query_step`, `@@tidb_metric_query_range_duration`),
    /// which a `metrics_schema` scan's PromQL and its retriever read.
    metric_schema_step: i64,
    metric_schema_range_duration: i64,
    /// go `SysErrorCount`/`SysWarningCount`: the PREVIOUS statement's counts,
    /// copied by `ResetContextOfStmt` and read back by `@@error_count` /
    /// `@@warning_count` (captured: after a failed `SET bogus_var=1` both
    /// read 1).
    client_error_count: usize,
    client_warning_count: usize,
    /// `@@tidb_mem_quota_apply_cache`, captured once for this statement so
    /// every Apply operator uses the same session-visible cache budget.
    apply_cache_capacity: i64,
    enable_parallel_apply: bool,
    allow_derive_topn: bool,
    /// Go `SessionVars.EnableChunkRPC` (`tidb_enable_chunk_rpc`).
    enable_chunk_rpc: bool,
    /// Go `SessionVars.TiFlashFineGrainedShuffleBatchSize`.
    tiflash_fine_grained_shuffle_batch_size: u64,
    /// Go `SessionVars.EnableParallelHashaggSpill`.
    enable_parallel_hashagg_spill: bool,
    /// Go `SessionVars.TrackAggregateMemoryUsage`.
    track_aggregate_memory_usage: bool,
    /// Go `SessionVars.SlowQueryFile` (`tidb_slow_query_file`).
    slow_query_file: Arc<str>,
    /// Which `ResetContextOfStmt` arm built this context; see
    /// [`StatementClass`]. It is an INPUT to [`StmtContext::push_down_flags`],
    /// which is why it rides the context rather than being re-derived at the
    /// request builder: a coprocessor request built for the read half of
    /// `INSERT ... SELECT` must say `InInsertStmt`, and only the statement
    /// knows that.
    statement_class: StatementClass,
    /// Go `SessionVars.EnableStableResultMode`
    /// (`tidb_enable_ordered_result_mode`); see
    /// [`StmtContext::stable_result_mode`].
    enable_stable_result_mode: bool,
    /// `tidb_ignore_inlist_plan_digest`: selections and projections collapse
    /// their IN lists in the normalized plan text (Go
    /// `vardef.IgnoreInlistPlanDigest`).
    ignore_inlist_plan_digest: bool,
    /// Go master `EnableTiKVShortCircuitExpression` (bb80c86a127): the
    /// session's `tidb_enable_tikv_short_circuit_expression` at
    /// `ResetContextOfStmt`, pushed down as
    /// `FlagEnableTiKVShortCircuitExpression`.
    enable_tikv_short_circuit_expression: bool,
    /// Whether executor construction installed a physical table reader for
    /// this statement. Go records the corresponding table IDs while building
    /// those readers; `SLEEP` needs only the empty/non-empty distinction when
    /// deciding whether a handled kill may reset the statement killer.
    has_physical_table_reader: Arc<AtomicBool>,
    /// Go `SessionVars.IsAllocValid()` for this statement: the session
    /// installed its reusable chunk allocator (`SetAlloc`, under
    /// `tidb_enable_reuse_chunk`) and the planner has not cleared it
    /// (`disableReuseChunkIfNeeded`).
    chunk_alloc_valid: Arc<AtomicBool>,
    /// Go `SessionVars.GetChunkAllocator()`: the session's reusable chunk
    /// allocator installed for this statement (`SetAlloc`), which executors
    /// take as their `AllocPool` while [`Self::is_alloc_valid`].
    chunk_allocator: Option<Arc<dyn tidb_chunk::alloc::Allocator>>,
    /// The session's slot for the chunk its connection writes this
    /// statement's result through, when an executor takes it from the
    /// allocator itself (Go `ExplainExec`: `writeChunks`' `rs.NewChunk`
    /// runs after `Open` and before `Next` executes the analyzed plan).
    result_write_chunk: Option<Arc<Mutex<Option<tidb_chunk::chunk::Chunk>>>>,
    /// The warnings TiKV reported for THIS statement's coprocessor requests.
    ///
    /// It is an `Arc` sink rather than the `Rc` buffer beside it because a
    /// coprocessor response is decoded on a scan thread, and it is the
    /// SESSION'S sink rather than a fresh one because a warning nobody can
    /// read is not a warning: `SHOW WARNINGS` and the OK packet's count both
    /// read what [`StmtContext::take_warnings`] hands back. Go reaches the
    /// same place through `DistSQLContext.WarnHandler`, which is the session's
    /// `StatementContext` itself.
    cop_warnings: WarningCollector,
    cop_lite_worker: Arc<AtomicBool>,
    /// Stamp of the session-variable snapshot currently stored in the read-only
    /// variable-configuration fields of a pooled `StmtContextData`.
    var_stamp: Option<u64>,
    /// Set by `clear_for_pool` so `reset_for_reuse` skips re-clearing cells
    /// that `clear_for_pool` already emptied.
    cleared_for_pool: bool,
}

// Define owned and borrowed configuration setters together. Session setup
// borrows the configuration once; standalone with_* calls retain copy-on-write.
impl StmtContextData {
    /// Resets every field of a pooled `StmtContextData` in place, reusing all
    /// uniquely-owned internal `Arc` cells (including `paging_size_bytes`) with
    /// zero `Arc::clone`/`Arc::drop` churn and zero 2.5 KB struct rebuild/drop.
    /// Exhaustively destructures `self` so adding a new field is a compile-time
    /// reminder to reset it here.
    #[allow(clippy::too_many_arguments)]
    fn reset_for_reuse(
        &mut self,
        division_by_zero_val: ErrorLevel,
        truncate_val: ErrorLevel,
        strict_val: bool,
        ignore_err_val: bool,
        strict_sql_mode_val: bool,
        statement_class_val: StatementClass,
        memory_val: StatementMemory,
        session: StmtContextSessionState,
        expected_var_stamp: Option<u64>,
    ) -> bool {
        let StmtContextData {
            handles,
            session_txn_future,
            mpp_query_info,
            mpp_server_id,
            tiflash_compute_dispatch_policy,
            allow_tiflash_fallback,
            client_error_count,
            client_warning_count,
            context_id,
            warnings,
            extra_warnings,
            message,
            in_explain_stmt,
            in_explain_analyze_stmt,
            explain_format,
            explain_table_hints,
            block_as_names,
            has_block_as_names,
            mem_table_retrieval,
            show_retrieval,
            cop_batch_warnings,
            cop_eval_depth,
            used_stats_info,
            runaway,
            index_force,
            shared,
            breakpoint_notify_func,
            division_by_zero,
            bad_null,
            strict_not_null_check,
            truncate,
            strict,
            ignore_err,
            string_type_flags,
            reorg,
            current_db,
            current_user,
            auth_plugin,
            connection_info,
            active_roles,
            login_user,
            table_lock_context,
            connection_id,
            selected_lock_keys,
            statement_clock,
            has_statement_clock,
            statement_timestamp,
            sysdate_is_now,
            time_zone,
            resource_group_name,
            paging_size_bytes,
            request_source,
            replica_read,
            read_replica_scope,
            is_staleness,
            coprocessor_read_policy,
            statement_priority,
            not_fill_cache,
            dist_sql_scan_concurrency,
            enabled_rate_limit_action,
            store_batch_size,
            tiflash_replica_read,
            isolation_read_engines,
            tiflash_engine_removed_due_to_strict_sql_mode,
            select_limit,
            point_plan_val,
            connection_charset,
            connection_collation,
            default_collation_for_utf8mb4,
            dynamic_privilege,
            schema_read_only_write,
            sequence_read_only_check,
            view_definer_privilege,
            session_privilege,
            plan_privilege_check,
            mdl_related_table,
            stmt_safe_ts,
            locked_tables,
            protected_table_mode,
            new_collation_enabled,
            user_vars,
            prepared_params,
            prepared_execution,
            readonly_user_vars,
            current_insert_values,
            rand_seeded,
            prev_last_insert_id,
            prev_row_count,
            last_found_rows,
            client_found_rows,
            current_tso,
            staged_writes,
            txn_temporary_tables,
            txn_cached_tables,
            temporary_table_data,
            txn_store,
            for_update_store,
            given_insert_id,
            reserved_row_id_alloc,
            auto_increment_step,
            allow_auto_random_explicit_insert,
            shard_allocate_step,
            auto_increment_in_generated,
            primary_key_required,
            tmp_table_max_size,
            new_only_full_group_by_check,
            remove_orderby_in_subquery,
            default_week_format,
            foreign_key_checks,
            enable_check_constraint,
            enable_mview,
            placement_mode_ignore,
            lock_unchanged_keys,
            hash_exchange_with_new_collation,
            rc_check_ts,
            txn_plan_advisor,
            tiflash_fine_grained_shuffle,
            mpp_exchange_compression_mode,
            mpp_version,
            tiflash_fast_scan,
            tiflash_cluster_info,
            weak_consistency,
            row_encoding_config,
            query_cop_store_limiter,
            pessimistic_lazy_dup_check,
            pessimistic_transaction,
            in_transaction,
            txn_is_explicit,
            enable_redact_log,
            fk_cascades,
            in_handle_foreign_key_trigger,
            updated_rows,
            plans_fk_cascade,
            affected_rows,
            optimistic_transaction,
            pessimistic_check_in_prewrite,
            enable_mutation_checker,
            enable_adaptive_limit_scan,
            constraint_check_in_place,
            allow_remove_auto_inc,
            clustered_index_def_mode,
            shard_row_id_bits,
            pre_split_regions,
            div_precision_increment,
            windowing_use_high_precision,
            enable_pipelined_window_exec,
            cte_max_recursion_depth,
            join_reorder_threshold,
            allow_agg_push_down,
            enable_3_stage_distinct_agg,
            enable_3_stage_multi_distinct_agg,
            tiflash_pre_agg_mode,
            partial_ordered_index_for_topn,
            advanced_join_reorder,
            cartesian_join_order_threshold,
            advanced_join_hint,
            ordering_index_selectivity_ratio,
            index_join_max_scan_rows_ratio,
            ordering_index_selectivity_threshold,
            allow_projection_push_down,
            allow_distinct_agg_push_down,
            enable_cascades_planner,
            enable_full_outer_join,
            in_mview_maintenance,
            in_restricted_sql,
            mlog_commit_ts_estimation,
            enable_inl_join_inner_multi_pattern,
            enable_hash_join,
            enable_null_aware_anti_join,
            limit_push_down_threshold,
            optimizer_fix_control,
            index_lookup_push_down_session,
            latest_info_schema,
            hypo_indexes,
            hypo_tiflash_replicas,
            optimizer_cost_env,
            cost_session,
            concurrency,
            join_reorder_through_proj,
            join_reorder_through_sel,
            outer_join_reorder,
            index_merge,
            no_index_merge_hint,
            publish_brief_binary_plan,
            in_execute,
            cached_plan_digest,
            statement_hooks,
            is_tiflash,
            fts_function_is_used,
            kv_exec_counter,
            rpc_interceptor,
            keys_read,
            cop_response_sink,
            allow_write_row_id,
            expr_pushdown_blacklist,
            disabled_logical_rules,
            static_partition_prune,
            dynamic_prune_disabled,
            skip_missing_partition_stats,
            noop_funcs_mode,
            sequences,
            memory,
            executor_chunk_sizes,
            enable_vectorized_expression,
            parser_config,
            ddl_sql_mode,
            ddl_query,
            ddl_query_rewrite,
            hypo_tiflash_replica_writes,
            hypo_index_writes,
            allocator_runtime_stats,
            ddl_cdc_write_source,
            ddl_enable_row_level_checksum,
            ddl_reorg_priority,
            ddl_session_alias,
            ddl_trace_id,
            ddl_reorg_vars,
            like_default_escape,
            default_string_match_selectivity,
            selectivity_factor,
            enable_pseudo_for_outdated_stats,
            stats_load_sync_wait_ms,
            stats_load_pseudo_timeout,
            opt_index_prune_threshold,
            range_max_size,
            range_max_count,
            opt_prefix_index_single_scan,
            prefer_range_scan,
            optimizer_use_invisible_indexes,
            always_keep_join_key,
            enable_unsafe_substitute,
            enable_force_inline_cte,
            enable_mpp_shared_cte_execution,
            skip_cte_consumer_counts,
            enable_semi_join_rewrite,
            enable_alternative_logical_plans,
            enable_correlate_subquery,
            alternative_logical_plan_signals,
            explain_non_evaled_sub_query,
            allow_in_subq_to_join_and_agg,
            enable_no_decorrelate_in_select,
            enable_skew_distinct_agg,
            max_execution_time_ms,
            dml_max_execution_time_ms,
            dml_timeout_exempt,
            sync_stats_failed,
            operator_num,
            column_stats_usage,
            index_usage_collector,
            executor_runtime_stats_source,
            explain_target_memory,
            ruv2_metrics,
            table_delta,
            plan_replayer_capture_enabled,
            table_runtime_statistics,
            skip_plan_cache_reason,
            non_prepared_plan_cache,
            always_warn_skip_plan_cache,
            range_fallback,
            pending_statistics_load,
            block_encryption_mode,
            max_allowed_packet,
            group_concat_max_len,
            metric_schema_step,
            metric_schema_range_duration,
            apply_cache_capacity,
            enable_parallel_apply,
            allow_derive_topn,
            enable_chunk_rpc,
            tiflash_fine_grained_shuffle_batch_size,
            enable_parallel_hashagg_spill,
            track_aggregate_memory_usage,
            slow_query_file,
            statement_class,
            enable_stable_result_mode,
            ignore_inlist_plan_digest,
            enable_tikv_short_circuit_expression,
            has_physical_table_reader,
            chunk_alloc_valid,
            chunk_allocator,
            result_write_chunk,
            cop_warnings,
            cop_lite_worker,
            var_stamp,
            cleared_for_pool,
        } = self;

        let was_cleared = std::mem::replace(cleared_for_pool, false);
        let var_matched = expected_var_stamp.is_some() && *var_stamp == expected_var_stamp;
        if !var_matched {
            *var_stamp = None;
        }

        *handles = session.handles;
        *session_txn_future = session.session_txn_future;
        mpp_query_info.set(session.mpp_query_info);
        *mpp_server_id = session.mpp_server_id;
        *tiflash_compute_dispatch_policy = session.tiflash_compute_dispatch_policy;
        *allow_tiflash_fallback = session.allow_tiflash_fallback;
        *client_error_count = 0;
        *client_warning_count = 0;
        *context_id = NEXT_STATEMENT_CONTEXT_ID.fetch_add(1, Ordering::Relaxed);
        reset_mutex_vec_in_place(warnings);
        reset_mutex_vec_in_place(extra_warnings);
        reset_arc_in_place(message, |m| {
            m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        });
        *in_explain_stmt = false;
        *in_explain_analyze_stmt = false;
        *explain_format = None;
        if !was_cleared {
            explain_table_hints.clear();
        }
        if has_block_as_names.load(Ordering::Relaxed) {
            reset_mutex_vec_in_place(block_as_names);
            reset_atomic_bool_in_place(has_block_as_names);
        }
        if !was_cleared {
            reset_arc_in_place(mem_table_retrieval, |lock| {
                let _ = lock.take();
            });
            reset_arc_in_place(show_retrieval, |s| s.clear());
        }
        reset_mutex_vec_in_place(cop_batch_warnings);
        reset_arc_in_place(cop_eval_depth, |d| *d.get_mut() = 0);
        if !was_cleared {
            reset_arc_in_place(used_stats_info, |m| {
                m.get_mut()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clear();
            });
        }
        runaway.set(session.runaway);
        reset_atomic_bool_in_place(index_force);
        shared.set(session.shared);
        *breakpoint_notify_func = session.breakpoint_notify_func;
        *division_by_zero = division_by_zero_val;
        *bad_null = if strict_val { ErrorLevel::Error } else { ErrorLevel::Warn };
        *strict_not_null_check = true;
        *truncate = truncate_val;
        *strict = strict_val;
        *ignore_err = ignore_err_val;
        *reorg = false;
        if !var_matched {
            *current_db = None;
            *current_user = None;
            *auth_plugin = std::borrow::Cow::Borrowed("");
            *connection_info = None;
            *active_roles = None;
            *login_user = None;
            *time_zone = None;
        }
        *table_lock_context = None;
        *connection_id = None;
        *selected_lock_keys = None;
        if !was_cleared || statement_clock.get().is_some() {
            reset_arc_in_place(statement_clock, |lock| {
                let _ = lock.take();
            });
        }
        *has_statement_clock = false;
        *statement_timestamp = None;
        *resource_group_name = session.resource_group_name;
        reset_arc_in_place(paging_size_bytes, |lock| {
            let _ = lock.take();
        });
        *request_source = tidb_kv::RequestSource::default();
        *replica_read = ReplicaReadType::Leader;
        *read_replica_scope = None;
        *is_staleness = false;
        reset_arc_in_place(statement_priority, |p| {
            *p.get_mut() = priority_code(tidb_ast::StatementPriority::None);
        });
        *not_fill_cache = false;
        *isolation_read_engines = session.isolation_read_engines;
        *tiflash_engine_removed_due_to_strict_sql_mode = false;
        *select_limit = session.select_limit;
        *point_plan_val = session.point_plan_val;
        *connection_charset = session.connection_charset;
        *connection_collation = session.connection_collation;
        *default_collation_for_utf8mb4 = session.default_collation_for_utf8mb4;
        *dynamic_privilege = session.dynamic_privilege;
        *schema_read_only_write = session.schema_read_only_write;
        *sequence_read_only_check = session.sequence_read_only_check;
        *view_definer_privilege = session.view_definer_privilege;
        *session_privilege = session.session_privilege;
        *plan_privilege_check = None;
        *mdl_related_table = session.mdl_related_table;
        reset_arc_in_place(stmt_safe_ts, |lock| {
            let _ = lock.take();
        });
        *locked_tables = session.locked_tables;
        *protected_table_mode = None;
        *user_vars = None;
        *prepared_params = None;
        *prepared_execution = false;
        if !readonly_user_vars.is_empty() {
            *readonly_user_vars = empty_string_set();
        }
        if !was_cleared {
            reset_mutex_option_in_place(current_insert_values);
        }
        reset_arc_in_place(rand_seeded, |m| {
            m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        });
        *prev_last_insert_id = 0;
        *prev_row_count = 0;
        *last_found_rows = None;
        *current_tso = session.current_tso;
        *staged_writes = session.staged_writes;
        *txn_temporary_tables = session.txn_temporary_tables;
        *txn_cached_tables = session.txn_cached_tables;
        *temporary_table_data = session.temporary_table_data;
        *txn_store = session.txn_store;
        *for_update_store = None;
        reset_atomic_u64_in_place(given_insert_id);
        reset_arc_in_place(reserved_row_id_alloc, |m| {
            m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .reset(0, 0);
        });
        *auto_increment_step = (1, 1);
        *foreign_key_checks = true;
        *rc_check_ts = false;
        *txn_plan_advisor = None;
        *tiflash_cluster_info = None;
        *weak_consistency = false;
        *query_cop_store_limiter = None;
        *pessimistic_lazy_dup_check = false;
        *pessimistic_transaction = false;
        *in_transaction = false;
        *txn_is_explicit = false;
        reset_atomic_bool_in_place(fk_cascades);
        reset_atomic_bool_in_place(in_handle_foreign_key_trigger);
        reset_atomic_u64_in_place(updated_rows);
        reset_atomic_bool_in_place(plans_fk_cascade);
        reset_atomic_u64_in_place(affected_rows);
        *optimistic_transaction = false;
        *pessimistic_check_in_prewrite = false;
        *enable_mutation_checker = false;
        *constraint_check_in_place = false;
        *clustered_index_def_mode = tidb_vardef::modes::ClusteredIndexDefMode(
            tidb_vardef::defaults::DEF_TIDB_ENABLE_CLUSTERED_INDEX,
        );
        *shard_row_id_bits = 0;
        *pre_split_regions = 0;
        *cartesian_join_order_threshold =
            tidb_vardef::defaults::DEF_OPT_CARTESIAN_JOIN_ORDER_THRESHOLD;
        *mlog_commit_ts_estimation = None;
        *index_lookup_push_down_session = IndexLookupPushDownSession::default();
        *latest_info_schema = None;
        *hypo_indexes = None;
        *hypo_tiflash_replicas = None;
        *cost_session = CostSessionValues::default();
        *publish_brief_binary_plan = true;
        *in_execute = false;
        *cached_plan_digest = None;
        *statement_hooks = None;
        reset_atomic_bool_in_place(is_tiflash);
        reset_atomic_bool_in_place(fts_function_is_used);
        *kv_exec_counter = Default::default();
        *rpc_interceptor = Default::default();
        *keys_read = KeysReadBudget::default();
        *cop_response_sink = None;
        reset_atomic_bool_in_place(dynamic_prune_disabled);
        *sequences = session.sequences;
        *memory = StatementMemorySlot(Some(memory_val));
        *ddl_sql_mode = session.ddl_sql_mode;
        if !ddl_query.is_empty() {
            ddl_query.clear();
        }
        reset_mutex_option_in_place(ddl_query_rewrite);
        reset_mutex_vec_in_place(hypo_tiflash_replica_writes);
        if !was_cleared {
            reset_mutex_option_in_place(hypo_index_writes);
            reset_mutex_option_in_place(allocator_runtime_stats);
            ddl_trace_id.clear();
        }
        *ddl_enable_row_level_checksum = false;
        *ddl_reorg_vars = None;
        *skip_cte_consumer_counts = false;
        *enable_correlate_subquery = false;
        reset_arc_in_place(alternative_logical_plan_signals, |signals| {
            *signals = tidb_exprctx::context::AlternativeLogicalPlanSignals::default();
        });
        *dml_max_execution_time_ms = 0;
        *dml_timeout_exempt = DmlTimeoutExempt::default();
        reset_atomic_bool_in_place(sync_stats_failed);
        reset_atomic_u64_in_place(operator_num);
        *column_stats_usage = None;
        *index_usage_collector = None;
        *executor_runtime_stats_source = None;
        *explain_target_memory = None;
        *ruv2_metrics = None;
        *table_delta = None;
        if !was_cleared {
            reset_arc_in_place(table_runtime_statistics, |m| {
                m.get_mut()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clear();
            });
        }
        reset_mutex_option_in_place(skip_plan_cache_reason);
        *non_prepared_plan_cache = false;
        *always_warn_skip_plan_cache = false;
        if !was_cleared {
            reset_arc_in_place(range_fallback, |lock| {
                let _ = lock.take();
            });
            reset_mutex_option_in_place(pending_statistics_load);
        }
        *statement_class = statement_class_val;
        reset_atomic_bool_in_place(has_physical_table_reader);
        reset_atomic_bool_in_place(chunk_alloc_valid);
        *chunk_allocator = None;
        *result_write_chunk = None;
        if !was_cleared && !cop_warnings.try_reset_in_place() {
            *cop_warnings = cop_warnings.reuse_or_new();
        }
        reset_atomic_bool_in_place(cop_lite_worker);

        if !var_matched {
            *string_type_flags = tidb_datatype::ConversionFlags::default();
            *sysdate_is_now = false;
            *coprocessor_read_policy = Default::default();
            *dist_sql_scan_concurrency = DEFAULT_DIST_SQL_SCAN_CONCURRENCY;
            *enabled_rate_limit_action = false;
            *store_batch_size = tidb_vardef::defaults::DEF_TIDB_STORE_BATCH_SIZE as u64;
            *tiflash_replica_read = tidb_tiflash::get_tiflash_replica_read_by_str(
                tidb_vardef::defaults::DEF_TIFLASH_REPLICA_READ,
            );
            *new_collation_enabled = tidb_datatype::new_collation_enabled();
            *client_found_rows = false;
            *allow_auto_random_explicit_insert = false;
            *shard_allocate_step = i64::MAX as u64;
            *auto_increment_in_generated = false;
            *primary_key_required = false;
            *tmp_table_max_size = 64 << 20;
            *new_only_full_group_by_check = false;
            *remove_orderby_in_subquery = true;
            *default_week_format = 0;
            *enable_check_constraint = false;
            *enable_mview = false;
            *placement_mode_ignore = false;
            *lock_unchanged_keys = tidb_vardef::defaults::DEF_TIDB_LOCK_UNCHANGED_KEYS;
            *hash_exchange_with_new_collation =
                tidb_vardef::defaults::DEF_TIDB_HASH_EXCHANGE_WITH_NEW_COLLATION;
            *tiflash_fine_grained_shuffle = TiFlashFineGrainedShuffleSession::default();
            *mpp_exchange_compression_mode = tidb_vardef::modes::ExchangeCompressionMode::RECOMMENDED;
            *mpp_version = tidb_kv::MppVersion::NEWEST;
            *tiflash_fast_scan = false;
            *row_encoding_config = tidb_tblctx::RowEncodingConfig::default();
            *enable_redact_log =
                std::borrow::Cow::Borrowed(tidb_vardef::defaults::DEF_TIDB_REDACT_LOG);
            *enable_adaptive_limit_scan = false;
            *allow_remove_auto_inc = false;
            *div_precision_increment = 4;
            *windowing_use_high_precision = true;
            *enable_pipelined_window_exec = true;
            *cte_max_recursion_depth = 1000;
            *join_reorder_threshold = tidb_vardef::defaults::DEF_TIDB_OPT_JOIN_REORDER_THRESHOLD as i32;
            *allow_agg_push_down = tidb_vardef::defaults::DEF_OPT_AGG_PUSH_DOWN;
            *enable_3_stage_distinct_agg = tidb_vardef::defaults::DEF_TIDB3_STAGE_DISTINCT_AGG;
            *enable_3_stage_multi_distinct_agg =
                tidb_vardef::defaults::DEF_TIDB3_STAGE_MULTI_DISTINCT_AGG;
            *tiflash_pre_agg_mode =
                std::borrow::Cow::Borrowed(tidb_vardef::defaults::DEF_TIFLASH_PRE_AGG_MODE);
            *partial_ordered_index_for_topn = false;
            *advanced_join_reorder = tidb_vardef::defaults::DEF_TIDB_OPT_ENABLE_ADVANCED_JOIN_REORDER;
            *advanced_join_hint = tidb_vardef::defaults::DEF_TIDB_OPT_ADVANCED_JOIN_HINT;
            *ordering_index_selectivity_ratio = 0.01;
            *index_join_max_scan_rows_ratio = 0.0;
            *ordering_index_selectivity_threshold =
                tidb_vardef::defaults::DEF_TIDB_OPT_ORDERING_IDX_SEL_THRESH;
            *allow_projection_push_down = true;
            *allow_distinct_agg_push_down = false;
            *enable_cascades_planner = false;
            *enable_full_outer_join = false;
            *in_mview_maintenance = false;
            *in_restricted_sql = false;
            *enable_inl_join_inner_multi_pattern = true;
            *enable_hash_join = true;
            *enable_null_aware_anti_join = true;
            *limit_push_down_threshold =
                tidb_vardef::defaults::DEF_OPT_LIMIT_PUSH_DOWN_THRESHOLD as u64;
            if !optimizer_fix_control.as_map().is_empty() {
                *optimizer_fix_control = tidb_fixcontrol::OptimizerFixControl::default();
            }
            *optimizer_cost_env = None;
            *concurrency = ExecutorConcurrency::default();
            *join_reorder_through_proj = false;
            *join_reorder_through_sel = false;
            *outer_join_reorder = true;
            *index_merge = true;
            *no_index_merge_hint = false;
            *allow_write_row_id = false;
            if !expr_pushdown_blacklist.is_empty() {
                *expr_pushdown_blacklist = empty_pushdown_blacklist();
            }
            if !disabled_logical_rules.is_empty() {
                *disabled_logical_rules = empty_string_set();
            }
            *static_partition_prune = false;
            *skip_missing_partition_stats =
                tidb_vardef::defaults::DEF_TIDB_SKIP_MISSING_PARTITION_STATS;
            *noop_funcs_mode = tidb_variable::set_hooks::NoopFuncsMode::Off;
            *executor_chunk_sizes = ExecutorChunkSizes::default();
            *enable_vectorized_expression = true;
            *parser_config = tidb_parser::ParserConfig::default();
            *ddl_cdc_write_source = 0;
            *ddl_reorg_priority = 1;
            if !ddl_session_alias.is_empty() {
                ddl_session_alias.clear();
            }
            *like_default_escape = b'\\';
            *default_string_match_selectivity = 0.0;
            *selectivity_factor = tidb_vardef::defaults::DEF_OPT_SELECTIVITY_FACTOR;
            *enable_pseudo_for_outdated_stats = false;
            *stats_load_sync_wait_ms = tidb_vardef::defaults::DEF_TIDB_STATS_LOAD_SYNC_WAIT as u64;
            *stats_load_pseudo_timeout = tidb_vardef::defaults::DEF_TIDB_STATS_LOAD_PSEUDO_TIMEOUT;
            *opt_index_prune_threshold = 20;
            *range_max_size = tidb_vardef::defaults::DEF_TIDB_OPT_RANGE_MAX_SIZE;
            *range_max_count = tidb_vardef::defaults::DEF_TIDB_OPT_RANGE_MAX_COUNT;
            *opt_prefix_index_single_scan = true;
            *prefer_range_scan = tidb_vardef::defaults::DEF_OPT_PREFER_RANGE_SCAN;
            *optimizer_use_invisible_indexes = false;
            *always_keep_join_key = tidb_vardef::defaults::DEF_OPT_ALWAYS_KEEP_JOIN_KEY;
            *enable_unsafe_substitute = false;
            *enable_force_inline_cte = false;
            *enable_mpp_shared_cte_execution = false;
            *enable_semi_join_rewrite = tidb_vardef::defaults::DEF_OPT_ENABLE_SEMI_JOIN_REWRITE;
            *enable_alternative_logical_plans =
                tidb_vardef::defaults::DEF_OPT_ENABLE_ALTERNATIVE_LOGICAL_PLANS;
            *explain_non_evaled_sub_query = tidb_vardef::defaults::DEF_TIDB_OPT_EXPLAIN_EVALED_SUBQUERY;
            *allow_in_subq_to_join_and_agg = true;
            *enable_no_decorrelate_in_select =
                tidb_vardef::defaults::DEF_OPT_ENABLE_NO_DECORRELATE_IN_SELECT;
            *enable_skew_distinct_agg = tidb_vardef::defaults::DEF_TIDB_SKEW_DISTINCT_AGG;
            *max_execution_time_ms = 0;
            *plan_replayer_capture_enabled = false;
            *block_encryption_mode = tidb_exprctx::BlockEncryptionMode::default();
            *max_allowed_packet = 64 << 20;
            *group_concat_max_len = 1024;
            *metric_schema_step = tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_STEP;
            *metric_schema_range_duration =
                tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_RANGE_DURATION;
            *apply_cache_capacity = tidb_vardef::defaults::DEF_TIDB_MEM_QUOTA_APPLY_CACHE;
            *enable_parallel_apply = false;
            *allow_derive_topn = false;
            *enable_chunk_rpc = true;
            *tiflash_fine_grained_shuffle_batch_size =
                tidb_vardef::defaults::DEF_TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE as u64;
            *enable_parallel_hashagg_spill =
                tidb_vardef::defaults::DEF_TIDB_ENABLE_PARALLEL_HASHAGG_SPILL;
            *track_aggregate_memory_usage =
                tidb_vardef::defaults::DEF_TIDB_TRACK_AGGREGATE_MEMORY_USAGE;
            if !slow_query_file.is_empty() {
                *slow_query_file = empty_arc_str();
            }
            *enable_stable_result_mode = false;
            *ignore_inlist_plan_digest = tidb_vardef::defaults::DEF_TIDB_IGNORE_INLIST_PLAN_DIGEST;
            *enable_tikv_short_circuit_expression =
                tidb_vardef::defaults::DEF_TIDB_ENABLE_TIKV_SHORT_CIRCUIT_EXPRESSION;
        }
        if !matches!(statement_class_val, StatementClass::Select) {
            self.set_strict_sql_mode(strict_sql_mode_val);
        }
        var_matched
    }

    /// Releases every external statement-scoped resource immediately when a
    /// pooled `StmtContext` drops back into `CachedStmtCtx`, before the next
    /// statement starts.
    fn clear_for_pool(&mut self) {
        self.memory = StatementMemorySlot(None);
        self.shared.clear();
        self.runaway.clear();
        self.mpp_query_info.clear();
        self.session_txn_future = None;
        self.breakpoint_notify_func = None;
        if self.var_stamp.is_none() {
            self.connection_info = None;
            self.active_roles = None;
        }
        self.table_lock_context = None;
        self.selected_lock_keys = None;
        self.has_statement_clock = false;
        self.point_plan_val = None;
        self.dynamic_privilege = None;
        self.schema_read_only_write = None;
        self.sequence_read_only_check = None;
        self.view_definer_privilege = None;
        self.session_privilege = None;
        self.plan_privilege_check = None;
        self.mdl_related_table = None;
        self.locked_tables = None;
        self.protected_table_mode = None;
        self.user_vars = None;
        self.prepared_params = None;
        self.temporary_table_data = None;
        self.txn_store = None;
        self.for_update_store = None;
        self.txn_plan_advisor = None;
        self.tiflash_cluster_info = None;
        self.query_cop_store_limiter = None;
        self.latest_info_schema = None;
        self.hypo_indexes = None;
        self.hypo_tiflash_replicas = None;
        if self.var_stamp.is_none() {
            self.optimizer_cost_env = None;
        }
        self.cached_plan_digest = None;
        self.statement_hooks = None;
        self.cop_response_sink = None;
        self.sequences = None;
        self.column_stats_usage = None;
        self.index_usage_collector = None;
        self.executor_runtime_stats_source = None;
        self.explain_target_memory = None;
        self.ruv2_metrics = None;
        self.table_delta = None;
        self.chunk_allocator = None;
        self.result_write_chunk = None;
        self.kv_exec_counter = Default::default();
        self.rpc_interceptor = Default::default();
        if !self.explain_table_hints.is_empty() {
            self.explain_table_hints.clear();
        }
        if !self.ddl_trace_id.is_empty() {
            self.ddl_trace_id.clear();
        }
        let mut all_cleared = true;
        if let Some(lock) = Arc::get_mut(&mut self.mem_table_retrieval) {
            let _ = lock.take();
        } else {
            all_cleared = false;
        }
        if let Some(show) = Arc::get_mut(&mut self.show_retrieval) {
            show.clear();
        } else {
            all_cleared = false;
        }
        if let Some(m) = Arc::get_mut(&mut self.used_stats_info) {
            m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        } else {
            all_cleared = false;
        }
        if let Some(m) = Arc::get_mut(&mut self.current_insert_values) {
            *m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        } else {
            all_cleared = false;
        }
        if let Some(m) = Arc::get_mut(&mut self.table_runtime_statistics) {
            m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        } else {
            all_cleared = false;
        }
        if let Some(m) = Arc::get_mut(&mut self.pending_statistics_load) {
            *m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        } else {
            all_cleared = false;
        }
        if let Some(m) = Arc::get_mut(&mut self.allocator_runtime_stats) {
            *m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        } else {
            all_cleared = false;
        }
        if let Some(m) = Arc::get_mut(&mut self.hypo_index_writes) {
            *m.get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        } else {
            all_cleared = false;
        }
        if let Some(lock) = Arc::get_mut(&mut self.range_fallback) {
            let _ = lock.take();
        } else {
            all_cleared = false;
        }
        if let Some(lock) = Arc::get_mut(&mut self.statement_clock) {
            let _ = lock.take();
        } else {
            all_cleared = false;
        }
        if !self.cop_warnings.try_reset_in_place() {
            all_cleared = false;
        }
        self.cleared_for_pool = all_cleared;
    }

    /// Updates `current_db` only when the underlying `Arc<str>` pointer differs
    /// (avoiding per-query refcount inc/dec when the database is unchanged).
    #[inline]
    pub fn with_current_db_ref(&mut self, current_db: Option<&Arc<str>>) -> &mut Self {
        let same = match (&self.current_db, current_db) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same {
            self.current_db = current_db.cloned();
        }
        self
    }

    /// Updates `current_user` and `login_user` only when their `Arc<str>`
    /// pointers differ.
    #[inline]
    pub fn with_user_ref(
        &mut self,
        current_user: Option<&Arc<str>>,
        login_user: Option<&Arc<str>>,
    ) -> &mut Self {
        let same_cur = match (&self.current_user, current_user) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same_cur {
            self.current_user = current_user.cloned();
        }
        let same_login = match (&self.login_user, login_user) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same_login {
            self.login_user = login_user.cloned();
        }
        self
    }

    /// Updates `connection_info` and `auth_plugin` without cloning when
    /// unchanged.
    #[inline]
    pub fn with_connection_info_ref(
        &mut self,
        info: Option<&Arc<tidb_variable::connection_info::ConnectionInfo>>,
        plugin: &str,
    ) -> &mut Self {
        let same = match (&self.connection_info, info) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same {
            self.connection_info = info.cloned();
        }
        if self.auth_plugin.as_ref() != plugin {
            self.auth_plugin = static_or_owned(
                plugin,
                &[
                    "mysql_native_password",
                    "caching_sha2_password",
                    "tidb_sm3_password",
                    "auth_socket",
                    "tidb_auth_token",
                    "authentication_ldap_sasl",
                    "authentication_ldap_simple",
                    "",
                ],
            );
        }
        self
    }

    /// Updates `active_roles` without cloning when unchanged.
    #[inline]
    pub fn with_active_roles_ref(
        &mut self,
        active_roles: Option<&Arc<Vec<(String, String)>>>,
    ) -> &mut Self {
        let same = match (&self.active_roles, active_roles) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same {
            self.active_roles = active_roles.cloned();
        }
        self
    }

    /// Activates the reusable lazy statement clock, preserving `self.time_zone`
    /// when already populated (e.g. `var_matched` pooled reuse) and otherwise
    /// installing `time_zone()`.
    #[inline]
    pub fn with_lazy_clock_or_keep_tz(
        &mut self,
        timestamp: Option<f64>,
        time_zone: impl FnOnce() -> tidb_datatype::SessionTimeZone,
    ) -> &mut Self {
        if self.has_statement_clock || self.statement_clock.get().is_some() {
            reset_arc_in_place(&mut self.statement_clock, |lock| {
                let _ = lock.take();
            });
        }
        self.has_statement_clock = true;
        self.statement_timestamp = timestamp;
        if self.time_zone.is_none() {
            self.time_zone = Some(time_zone());
        }
        self
    }

    /// Stamps the pooled read-only session-variable snapshot stored in this
    /// context so the next query with the same stamp can skip re-populating it.
    pub fn with_var_stamp(&mut self, stamp: Option<u64>) -> &mut Self {
        self.var_stamp = stamp;
        self
    }

    /// Go `TxnCtx.TemporaryTables`.
    #[must_use]
    pub fn txn_temporary_tables(&self) -> &tidb_tblctx::temporary_table::TemporaryTables {
        &self.txn_temporary_tables
    }

    /// The planner's cost-model-v2 snapshot, when one is attached.
    #[must_use]
    pub fn optimizer_cost_env_any(&self) -> Option<&Arc<dyn std::any::Any + Send + Sync>> {
        self.optimizer_cost_env.as_ref()
    }

    /// The session's `SQLMode` this statement runs under.
    #[must_use]
    pub fn session_sql_mode(&self) -> tidb_mysql::SqlMode {
        tidb_mysql::SqlMode(self.ddl_sql_mode)
    }

    /// Turns `bits` of the session `SQLMode` on or off.
    fn set_sql_mode_bits(&mut self, bits: tidb_mysql::SqlMode, on: bool) {
        let mode = self.session_sql_mode();
        self.ddl_sql_mode = if on { (mode | bits).0 } else { (mode & !bits).0 };
    }

    /// Makes `SQLMode.HasStrictMode()` answer `strict`, keeping whichever
    /// strict bit is already set.
    fn set_strict_sql_mode(&mut self, strict: bool) {
        use tidb_mysql::consts as m;
        if strict != self.session_sql_mode().has_strict_mode() {
            if strict {
                self.set_sql_mode_bits(m::ModeStrictTransTables, true);
            } else {
                self.set_sql_mode_bits(m::ModeStrictTransTables | m::ModeStrictAllTables, false);
            }
        }
    }
}

macro_rules! context_configuration {
    ($(
        $(#[$attr:meta])*
        pub fn $name:ident(mut $this:ident $(, $arg:ident: $ty:ty)* $(,)?) -> Self $body:block
    )*) => {
        impl StmtContext {
            $(
                $(#[$attr])*
                pub fn $name(mut $this $(, $arg: $ty)*) -> Self {
                    let _ = Arc::make_mut(&mut $this.0).$name($($arg),*);
                    $this
                }
            )*
        }

        impl StmtContextData {
            $(
                $(#[$attr])*
                pub fn $name(&mut $this $(, $arg: $ty)*) -> &mut Self $body
            )*
        }
    };
}

context_configuration! {
    /// Captures the task's collation mode without changing process globals.
    #[must_use]
    pub fn with_new_collation_enabled(mut self, enabled: bool) -> Self {
        self.new_collation_enabled = enabled;
        self
    }

    /// Binds the transaction owner's selected-row channel for this attempt.
    #[must_use]
    pub fn with_selected_lock_keys(
        mut self,
        keys: Option<crate::select_lock::SelectedLockKeys>,
    ) -> Self {
        self.selected_lock_keys = keys;
        self
    }

    /// Captures Go's session InitChunkSize/MaxChunkSize for executor construction.
    #[must_use]
    pub fn with_executor_chunk_sizes(mut self, init: usize, max: usize) -> Self {
        self.executor_chunk_sizes = ExecutorChunkSizes { init, max };
        self
    }

    /// Captures the session's expression execution setting for this statement.
    pub fn with_enable_vectorized_expression(mut self, enabled: bool) -> Self {
        self.enable_vectorized_expression = enabled;
        self
    }

    /// Attaches the session's scanner `sql_mode` flags, which every re-parse
    /// this statement performs must lex under.
    #[must_use]
    pub fn with_sql_mode(mut self, sql_mode: tidb_lexer::SqlMode) -> Self {
        use tidb_mysql::consts as m;
        self.set_sql_mode_bits(m::ModeRealAsFloat, sql_mode.real_as_float);
        self.set_sql_mode_bits(m::ModeNoBackslashEscapes, sql_mode.no_backslash_escapes);
        self.set_sql_mode_bits(m::ModeANSIQuotes, sql_mode.ansi_quotes);
        self.set_sql_mode_bits(m::ModeHighNotPrecedence, sql_mode.high_not_precedence);
        self.set_sql_mode_bits(m::ModeIgnoreSpace, sql_mode.ignore_space);
        self.set_sql_mode_bits(m::ModePipesAsConcat, sql_mode.pipes_as_concat);
        self.set_strict_sql_mode(sql_mode.strict_mode);
        self
    }


    /// Attaches the session's parser configuration, for a statement whose
    /// re-parse reads the client's own text.
    #[must_use]
    pub fn with_parser_config(mut self, config: tidb_parser::ParserConfig) -> Self {
        self.parser_config = config;
        self
    }

    /// Captures the remaining session fields Go persists with a DDL job.
    #[must_use]
    pub fn with_ddl_job_context(
        mut self,
        cdc_write_source: u64,
        reorg_priority: i64,
        session_alias: impl Into<String>,
        trace_id: Vec<u8>,
    ) -> Self {
        self.ddl_cdc_write_source = cdc_write_source;
        self.ddl_reorg_priority = reorg_priority;
        self.ddl_session_alias = session_alias.into();
        self.ddl_trace_id = trace_id;
        self
    }

    /// Attaches `NO_UNSIGNED_SUBTRACTION` for expression build and runtime.
    #[must_use]
    pub fn with_no_unsigned_subtraction(mut self, enabled: bool) -> Self {
        self.set_sql_mode_bits(tidb_mysql::consts::ModeNoUnsignedSubtraction, enabled);
        self
    }

    /// Attaches the statement-time implicit `LIKE` escape selected by the
    /// session's SQL mode and `tidb_enable_no_backslash_escapes_in_like`.
    #[must_use]
    pub fn with_like_default_escape(mut self, escape: u8) -> Self {
        self.like_default_escape = escape;
        self
    }

    /// Attaches the session's raw string-match selectivity setting.
    #[must_use]
    pub fn with_default_string_match_selectivity(mut self, value: f64) -> Self {
        self.default_string_match_selectivity = value;
        self
    }

    /// Attaches the session's general predicate selectivity factor.
    #[must_use]
    pub fn with_selectivity_factor(mut self, value: f64) -> Self {
        self.selectivity_factor = value;
        self
    }

    /// Sets `@@tidb_enable_pseudo_for_outdated_stats` for this statement.
    #[must_use]
    pub fn with_pseudo_for_outdated_stats(mut self, enabled: bool) -> Self {
        self.enable_pseudo_for_outdated_stats = enabled;
        self
    }

    /// Attaches Go's synchronous statistics-load policy.
    #[must_use]
    pub fn with_stats_load_policy(
        mut self,
        wait_ms: u64,
        pseudo_timeout: bool,
        max_execution_time_ms: u64,
    ) -> Self {
        self.stats_load_sync_wait_ms = wait_ms;
        self.stats_load_pseudo_timeout = pseudo_timeout;
        self.max_execution_time_ms = max_execution_time_ms;
        self
    }

    /// Sets the range-building memory quota; zero means unlimited.
    #[must_use]
    pub fn with_range_max_size(mut self, bytes: i64) -> Self {
        self.range_max_size = bytes;
        self
    }

    /// Sets skyline pruning's equality/IN range-count threshold; zero
    /// disables it.
    #[must_use]
    pub fn with_range_max_count(mut self, count: i64) -> Self {
        self.range_max_count = count;
        self
    }

    /// Sets `@@tidb_opt_index_prune_threshold` for this statement.
    #[must_use]
    pub fn with_opt_index_prune_threshold(mut self, threshold: i32) -> Self {
        self.opt_index_prune_threshold = threshold;
        self
    }

    /// Sets `@@tidb_opt_prefix_index_single_scan` for this statement.
    #[must_use]
    pub fn with_opt_prefix_index_single_scan(mut self, enabled: bool) -> Self {
        self.opt_prefix_index_single_scan = enabled;
        self
    }

    /// Sets `@@tidb_opt_prefer_range_scan` for this statement.
    #[must_use]
    pub fn with_prefer_range_scan(mut self, enabled: bool) -> Self {
        self.prefer_range_scan = enabled;
        self
    }

    /// Sets `@@tidb_opt_use_invisible_indexes` for this statement.
    #[must_use]
    pub fn with_optimizer_use_invisible_indexes(mut self, enabled: bool) -> Self {
        self.optimizer_use_invisible_indexes = enabled;
        self
    }

    /// Sets `@@tidb_opt_always_keep_join_key` for this statement.
    #[must_use]
    pub fn with_always_keep_join_key(mut self, always_keep: bool) -> Self {
        self.always_keep_join_key = always_keep;
        self
    }

    /// Sets `@@tidb_enable_unsafe_substitute` for this statement.
    #[must_use]
    pub fn with_enable_unsafe_substitute(mut self, enable: bool) -> Self {
        self.enable_unsafe_substitute = enable;
        self
    }

    /// Sets `@@tidb_opt_force_inline_cte` for this statement.
    #[must_use]
    pub fn with_enable_force_inline_cte(mut self, enable: bool) -> Self {
        self.enable_force_inline_cte = enable;
        self
    }

    /// Sets `@@tidb_opt_enable_mpp_shared_cte_execution` for this statement.
    #[must_use]
    pub fn with_enable_mpp_shared_cte_execution(mut self, enable: bool) -> Self {
        self.enable_mpp_shared_cte_execution = enable;
        self
    }

    /// Plans without Go's preprocessor pass, which is what counts each CTE's
    /// consumers: every CTE keeps consumer count 0 and is not inlined by
    /// default (the Index Advisor plans this way).
    #[must_use]
    pub fn with_skip_cte_consumer_counts(mut self, skip: bool) -> Self {
        self.skip_cte_consumer_counts = skip;
        self
    }

    /// Sets `@@tidb_opt_advanced_join_hint` for this statement.
    #[must_use]
    pub fn with_advanced_join_hint(mut self, enabled: bool) -> Self {
        self.advanced_join_hint = enabled;
        self
    }

    /// Sets `@@tidb_opt_enable_semi_join_rewrite` for this statement.
    #[must_use]
    pub fn with_enable_semi_join_rewrite(mut self, enable: bool) -> Self {
        self.enable_semi_join_rewrite = enable;
        self
    }

    /// Go `SessionVars.EnableCorrelateSubquery`: the internal flag the
    /// correlate alternative round turns on.
    #[must_use]
    pub fn with_enable_correlate_subquery(mut self, enable: bool) -> Self {
        self.enable_correlate_subquery = enable;
        self
    }

    /// Sets `@@tidb_opt_enable_alternative_logical_plans` for this statement.
    #[must_use]
    pub fn with_enable_alternative_logical_plans(mut self, enable: bool) -> Self {
        self.enable_alternative_logical_plans = enable;
        self
    }

    /// Sets `@@tidb_opt_enable_non_eval_scalar_subquery` for this statement.
    #[must_use]
    pub fn with_explain_non_evaled_sub_query(mut self, enable: bool) -> Self {
        self.explain_non_evaled_sub_query = enable;
        self
    }

    /// Sets Go `SessionVars.GetAllowInSubqToJoinAndAgg()` for this statement.
    #[must_use]
    pub fn with_allow_in_subq_to_join_and_agg(mut self, allow: bool) -> Self {
        self.allow_in_subq_to_join_and_agg = allow;
        self
    }

    /// Sets `@@tidb_opt_enable_no_decorrelate_in_select` for this statement.
    #[must_use]
    pub fn with_enable_no_decorrelate_in_select(mut self, enable: bool) -> Self {
        self.enable_no_decorrelate_in_select = enable;
        self
    }

    /// Sets `@@tidb_opt_skew_distinct_agg` for this statement.
    #[must_use]
    pub fn with_enable_skew_distinct_agg(mut self, enable: bool) -> Self {
        self.enable_skew_distinct_agg = enable;
        self
    }

    /// Attaches the AES mode selected by this session for the statement.
    #[must_use]
    pub fn with_block_encryption_mode(mut self, mode: tidb_exprctx::BlockEncryptionMode) -> Self {
        self.block_encryption_mode = mode;
        self
    }

    /// Attaches Go's per-session predicate-column usage collector.
    #[must_use]
    pub fn with_column_stats_usage(mut self, usage: Option<ColStatsUsageUpdater>) -> Self {
        self.column_stats_usage = usage;
        self
    }

    /// Installs Go `StmtCtx.IndexUsageCollector`.
    #[must_use]
    pub fn with_index_usage_collector(
        mut self,
        collector: Option<Arc<tidb_stats_handle_usage_indexusage::StmtIndexUsageCollector>>,
    ) -> Self {
        self.index_usage_collector = collector;
        self
    }

    /// Installs Go `StmtCtx.RuntimeStatsColl`'s executor-stat source.
    #[must_use]
    /// Renders runtime memory and disk from `memory`, the explained plan's
    /// own statement (see [`Self::explain_statement_memory`]).
    #[must_use]
    pub fn with_explain_target_memory(mut self, memory: Option<StatementMemory>) -> Self {
        self.explain_target_memory = memory;
        self
    }

    pub fn with_executor_runtime_stats_source(
        mut self,
        source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
    ) -> Self {
        self.executor_runtime_stats_source = source;
        self
    }

    /// Installs the statement's RU v2 metrics (Go's statement context value).
    #[must_use]
    pub fn with_ruv2_metrics(
        mut self,
        metrics: Option<Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>>,
    ) -> Self {
        self.ruv2_metrics = metrics;
        self
    }

    /// Installs Go `SessionVars.TxnCtx.TableDeltaMap`.
    #[must_use]
    pub fn with_table_delta(mut self, delta: Arc<tidb_variable::table_delta::TableDeltaMap>) -> Self {
        self.table_delta = Some(delta);
        self
    }

    /// Sets Go `SessionVars.IsPlanReplayerCaptureEnabled()` for this statement.
    #[must_use]
    pub fn with_plan_replayer_capture(mut self, enabled: bool) -> Self {
        self.plan_replayer_capture_enabled = enabled;
        self
    }

    /// Sets whether this statement runs under a strict SQL mode.
    ///
    /// [`Self::for_dml`] derives this from the mode already, because a DML
    /// statement's error LEVELS are derived from it in the same breath.
    /// [`Self::for_query`] cannot: its levels are the literals Go writes for a
    /// read, so it had to pass SOMETHING for `strict` and passed `true`.
    ///
    /// That placeholder is only sound while nothing reads it. DDL takes this
    /// same non-DML context, and Go's DDL checks do read the session's mode --
    /// `checkColumnDefaultValue` calls `SQLMode.HasStrictMode()` to decide
    /// whether an empty BLOB/TEXT/JSON default is 1101 or a warning. Reading
    /// the placeholder made `SET sql_mode=''` inoperative for DDL, so the
    /// session sets the real value here instead of DDL growing a second,
    /// parallel channel for the same fact.
    #[must_use]
    pub fn with_strict(mut self, strict: bool) -> Self {
        self.strict = strict;
        self.set_strict_sql_mode(strict);
        self
    }

    /// Sets the session's `max_allowed_packet`.
    ///
    /// Go `EvalContext.GetMaxAllowedPacket` is what every result-sizing string
    /// builtin captures at build time (`builtinSpaceSig.maxAllowedPacket` and
    /// friends). Without this the trait default -- `DefMaxAllowedPacket`, 64
    /// MiB -- stood for every statement, so `SET GLOBAL max_allowed_packet`
    /// moved the wire limit and left `SPACE`/`REPEAT`/`RPAD` sizing results
    /// against the shipped default.
    #[must_use]
    pub fn with_max_allowed_packet(mut self, max_allowed_packet: u64) -> Self {
        self.max_allowed_packet = max_allowed_packet;
        self
    }

    /// Sets the session's `group_concat_max_len`.
    ///
    /// Go `SessionVars.GroupConcatMaxLen`, which the aggregate builder copies
    /// into every `GROUP_CONCAT` it builds. The default is Go's
    /// `DefGroupConcatMaxLen`, 1024.
    /// Copies the session's previous-statement warning/error counts for the
    /// `@@error_count` / `@@warning_count` reads.
    #[must_use]
    pub fn with_client_warning_counts(
        mut self,
        error_count: usize,
        warning_count: usize,
    ) -> Self {
        self.client_error_count = error_count;
        self.client_warning_count = warning_count;
        self
    }

    #[must_use]
    pub fn with_group_concat_max_len(mut self, group_concat_max_len: u64) -> Self {
        self.group_concat_max_len = group_concat_max_len;
        self
    }

    #[must_use]
    pub fn with_metric_schema(mut self, step: i64, range_duration: i64) -> Self {
        self.metric_schema_step = step;
        self.metric_schema_range_duration = range_duration;
        self
    }

    /// Sets the statement snapshot of `@@tidb_mem_quota_apply_cache`.
    #[must_use]
    /// Go EnableParallelApply, captured at statement start.
    /// Go ParallelApply's independently cancellable child request context.
    pub fn with_coprocessor_worker_scope(mut self) -> Self { self.memory = StatementMemorySlot(Some(self.memory.get().clone().with_coprocessor_worker_scope())); self }
    pub fn with_parallel_apply(mut self, enabled: bool) -> Self { self.enable_parallel_apply = enabled; self }
    /// Go `SessionVars.EnableChunkRPC`, captured at statement start.
    #[must_use]
    pub fn with_enable_chunk_rpc(mut self, enabled: bool) -> Self {
        self.enable_chunk_rpc = enabled;
        self
    }
    /// The session variables an executor reads through [`Columns::sysvar`],
    /// captured at statement start: Go `SessionVars.
    /// TiFlashFineGrainedShuffleBatchSize`, `EnableParallelHashaggSpill`,
    /// `TrackAggregateMemoryUsage` and `SlowQueryFile`.
    #[must_use]
    pub fn with_executor_session_vars(
        mut self,
        tiflash_fine_grained_shuffle_batch_size: u64,
        enable_parallel_hashagg_spill: bool,
        track_aggregate_memory_usage: bool,
        slow_query_file: Arc<str>,
    ) -> Self {
        self.tiflash_fine_grained_shuffle_batch_size = tiflash_fine_grained_shuffle_batch_size;
        self.enable_parallel_hashagg_spill = enable_parallel_hashagg_spill;
        self.track_aggregate_memory_usage = track_aggregate_memory_usage;
        self.slow_query_file = slow_query_file;
        self
    }
    /// Sets the statement's snapshot of Go `SessionVars.AllowDeriveTopN`, captured at statement start.
    #[must_use]
    pub fn with_allow_derive_topn(mut self, enabled: bool) -> Self { self.allow_derive_topn = enabled; self }

    pub fn with_apply_cache_capacity(mut self, capacity: i64) -> Self {
        self.apply_cache_capacity = capacity;
        self
    }

    /// Sets the session's `default_week_format` and `div_precision_increment`.
    #[must_use]
    pub fn with_week_and_division_scale(
        mut self,
        default_week_format: i64,
        div_precision_increment: u32,
    ) -> Self {
        self.default_week_format = default_week_format;
        self.div_precision_increment = div_precision_increment;
        self
    }

    /// Sets Go's floating-point window SUM/AVG precision policy.
    #[must_use]
    pub fn with_windowing_use_high_precision(mut self, enabled: bool) -> Self {
        self.windowing_use_high_precision = enabled;
        self
    }

    /// Sets Go's normal versus pipelined window execution choice.
    #[must_use]
    pub fn with_pipelined_window_exec(mut self, enabled: bool) -> Self {
        self.enable_pipelined_window_exec = enabled;
        self
    }

    /// Sets `@@cte_max_recursion_depth`; a non-positive session value clamps
    /// to `0`, which refuses the very first recursive round.
    #[must_use]
    pub fn with_cte_max_recursion_depth(mut self, depth: i64) -> Self {
        self.cte_max_recursion_depth = u64::try_from(depth).unwrap_or(0);
        self
    }

    /// Sets `@@tidb_opt_join_reorder_threshold` for this statement.
    #[must_use]
    pub fn with_join_reorder_threshold(mut self, threshold: i32) -> Self {
        self.join_reorder_threshold = threshold;
        self
    }

    /// Sets `@@tidb_opt_index_join_max_scan_rows_ratio` for this statement.
    #[must_use]
    pub fn with_index_join_max_scan_rows_ratio(mut self, ratio: f64) -> Self {
        self.index_join_max_scan_rows_ratio = ratio;
        self
    }

    /// Sets `@@tidb_opt_ordering_index_selectivity_ratio` for this statement.
    #[must_use]
    pub fn with_ordering_index_selectivity_ratio(mut self, ratio: f64) -> Self {
        self.ordering_index_selectivity_ratio = ratio;
        self
    }

    /// Sets `@@tidb_opt_ordering_index_selectivity_threshold` for this statement.
    #[must_use]
    pub fn with_ordering_index_selectivity_threshold(mut self, threshold: f64) -> Self {
        self.ordering_index_selectivity_threshold = threshold;
        self
    }

    /// Sets `@@tidb_opt_projection_push_down` for this statement.
    #[must_use]
    pub fn with_projection_push_down(mut self, allow: bool) -> Self {
        self.allow_projection_push_down = allow;
        self
    }

    /// Sets `@@tidb_opt_distinct_agg_push_down` for this statement.
    #[must_use]
    pub fn with_distinct_agg_push_down(mut self, allow: bool) -> Self {
        self.allow_distinct_agg_push_down = allow;
        self
    }

    /// Sets `@@tidb_enable_full_outer_join` for this statement.
    #[must_use]
    pub fn with_full_outer_join(mut self, enable: bool) -> Self {
        self.enable_full_outer_join = enable;
        self
    }

    /// Sets the session's `InMViewMaintenance` and `InRestrictedSQL` for
    /// this statement.
    #[must_use]
    pub fn with_mview_maintenance(mut self, in_mview_maintenance: bool, in_restricted_sql: bool) -> Self {
        self.in_mview_maintenance = in_mview_maintenance;
        self.in_restricted_sql = in_restricted_sql;
        self
    }

    /// Go master `WithMLogCommitTSEstimation`: scopes the FAST refresh's
    /// retained mlog window to the planning this context serves.
    #[must_use]
    pub fn with_mlog_commit_ts_estimation(mut self, estimation: tidb_exprctx::MLogCommitTSEstimation) -> Self {
        self.mlog_commit_ts_estimation = Some(estimation);
        self
    }

    /// Sets `@@tidb_enable_cascades_planner` for this statement.
    #[must_use]
    pub fn with_cascades_planner(mut self, enable: bool) -> Self {
        self.enable_cascades_planner = enable;
        self
    }

    /// Sets `@@tidb_enable_inl_join_inner_multi_pattern` for this statement.
    #[must_use]
    pub fn with_inl_join_inner_multi_pattern(mut self, enable: bool) -> Self {
        self.enable_inl_join_inner_multi_pattern = enable;
        self
    }

    /// Sets `@@tidb_opt_enable_hash_join` for this statement.
    #[must_use]
    pub fn with_enable_hash_join(mut self, enable: bool) -> Self {
        self.enable_hash_join = enable;
        self
    }

    /// Sets `@@tidb_enable_null_aware_anti_join` for this statement.
    #[must_use]
    pub fn with_enable_null_aware_anti_join(mut self, enable: bool) -> Self {
        self.enable_null_aware_anti_join = enable;
        self
    }

    /// Sets `@@tidb_opt_limit_push_down_threshold` for this statement.
    #[must_use]
    pub fn with_limit_push_down_threshold(mut self, threshold: u64) -> Self {
        self.limit_push_down_threshold = threshold;
        self
    }

    /// Attaches the validated statement snapshot of
    /// `@@tidb_opt_fix_control`.
    #[must_use]
    pub fn with_optimizer_fix_control(
        mut self,
        control: tidb_fixcontrol::OptimizerFixControl,
    ) -> Self {
        self.optimizer_fix_control = control;
        self
    }

    /// Attaches the session and transaction facts used by index-lookup
    /// pushdown planning.
    #[must_use]
    pub fn with_index_lookup_push_down_session(
        mut self,
        session: IndexLookupPushDownSession,
    ) -> Self {
        self.index_lookup_push_down_session = session;
        self
    }

    /// Attaches the statement's latest domain infoschema (Go
    /// `sctx.GetLatestInfoSchema()`), which Go `sessionexpr`'s infoschema
    /// property answers (`InfoSchemaPropReader`). Rust's statement holds one
    /// infoschema, the domain's as the statement starts, so the property
    /// answers it for the session's schema too.
    #[must_use]
    pub fn with_latest_info_schema(mut self, schema: LatestInfoSchema) -> Self {
        self.latest_info_schema = Some(schema);
        self
    }

    /// Attaches the session's hypothetical indexes and TiFlash replicas.
    #[must_use]
    pub fn with_hypo_state(
        mut self,
        indexes: Arc<tidb_variable::hypo_index::HypoIndexes>,
        tiflash_replicas: Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>,
    ) -> Self {
        self.hypo_indexes = (!indexes.is_empty()).then_some(indexes);
        self.hypo_tiflash_replicas = (!tiflash_replicas.is_empty()).then_some(tiflash_replicas);
        self
    }

    /// Attaches the planner's resolved cost-model-v2 snapshot, with the
    /// session values of it this context reads and the resolved
    /// `tidb_executor_concurrency` (its union concurrency).
    #[must_use]
    pub fn with_optimizer_cost_env_any(
        mut self,
        env: Arc<dyn std::any::Any + Send + Sync>,
        values: CostSessionValues,
        union_concurrency: f64,
    ) -> Self {
        self.concurrency.executor = union_concurrency.max(1.0) as usize;
        self.optimizer_cost_env = Some(env);
        self.cost_session = values;
        self
    }

    /// Replaces the planner's cost-model-v2 snapshot, leaving the values
    /// this context read from the previous one as they are.
    #[must_use]
    pub fn replace_optimizer_cost_env_any(
        mut self,
        env: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Self {
        self.optimizer_cost_env = Some(env);
        self
    }

    /// Attaches Go's two resolved HashAgg worker counts.
    ///
    /// Go's cost model reads `HashAggFinalConcurrency()` directly from the
    /// session, so the optimizer cost environment has to see the same value;
    /// otherwise a serial statement would still be costed as if five final
    /// workers were running and would pick a HashAgg over the StreamAgg Go
    /// chooses.
    ///
    /// This sets the context's own counts; the planner's
    /// `with_hashagg_concurrency` also carries the final count into its cost
    /// environment.
    #[must_use]
    pub fn with_hashagg_concurrency_values(mut self, partial: usize, final_: usize) -> Self {
        self.concurrency.hashagg_partial = partial;
        self.concurrency.hashagg_final = final_;
        self
    }

    /// Sets `@@tidb_opt_agg_push_down` for this statement.
    #[must_use]
    pub fn with_allow_agg_push_down(mut self, enabled: bool) -> Self {
        self.allow_agg_push_down = enabled;
        self
    }

    /// Sets Go `SessionVars.Enable3StageDistinctAgg` for this statement.
    #[must_use]
    pub fn with_enable_3_stage_distinct_agg(mut self, enabled: bool) -> Self {
        self.enable_3_stage_distinct_agg = enabled;
        self
    }

    /// Sets Go `SessionVars.Enable3StageMultiDistinctAgg` for this statement.
    #[must_use]
    pub fn with_enable_3_stage_multi_distinct_agg(mut self, enabled: bool) -> Self {
        self.enable_3_stage_multi_distinct_agg = enabled;
        self
    }

    /// Sets Go `SessionVars.TiFlashPreAggMode` for this statement.
    #[must_use]
    pub fn with_tiflash_pre_agg_mode(mut self, mode: impl AsRef<str>) -> Self {
        use tidb_vardef::tidb_vars::{AUTO_STR, FORCE_PRE_AGG_STR, FORCE_STREAMING_STR};
        self.tiflash_pre_agg_mode =
            static_or_owned(mode.as_ref(), &[FORCE_PRE_AGG_STR, FORCE_STREAMING_STR, AUTO_STR]);
        self
    }

    /// Sets Go's `tidb_opt_partial_ordered_index_for_topn` planning gate.
    #[must_use]
    pub fn with_partial_ordered_index_for_topn(mut self, enabled: bool) -> Self {
        self.partial_ordered_index_for_topn = enabled;
        self
    }

    /// Sets `@@tidb_opt_enable_advanced_join_reorder` for this statement.
    #[must_use]
    pub fn with_advanced_join_reorder(mut self, enabled: bool) -> Self {
        self.advanced_join_reorder = enabled;
        self
    }

    /// Sets `@@tidb_opt_join_reorder_through_proj` for this statement.
    #[must_use]
    pub fn with_join_reorder_through_proj(mut self, through: bool) -> Self {
        self.join_reorder_through_proj = through;
        self
    }

    /// Sets `@@tidb_opt_join_reorder_through_sel` for this statement.
    #[must_use]
    pub fn with_join_reorder_through_sel(mut self, through: bool) -> Self {
        self.join_reorder_through_sel = through;
        self
    }

    /// Sets `@@tidb_enable_outer_join_reorder` for this statement.
    #[must_use]
    pub fn with_outer_join_reorder(mut self, enabled: bool) -> Self {
        self.outer_join_reorder = enabled;
        self
    }

    /// Sets `@@tidb_enable_index_merge` for this statement.
    #[must_use]
    pub fn with_index_merge(mut self, enabled: bool) -> Self {
        self.index_merge = enabled;
        self
    }

    /// Records the statement's `NO_INDEX_MERGE()` hint.
    #[must_use]
    pub fn with_no_index_merge_hint(mut self, hinted: bool) -> Self {
        self.no_index_merge_hint = hinted;
        self
    }

    /// Sets `@@tidb_opt_write_row_id` for this statement.
    #[must_use]
    pub fn with_allow_write_row_id(mut self, allowed: bool) -> Self {
        self.allow_write_row_id = allowed;
        self
    }

    /// Go's binary-protocol EXECUTE keeps the plan detail out of the process
    /// list; `false` skips rendering `BriefBinaryPlan` for this statement.
    #[must_use]
    pub fn with_brief_binary_plan(mut self, publish: bool) -> Self {
        self.publish_brief_binary_plan = publish;
        self
    }

    /// The statement is a text `EXECUTE`, whose process plan Go publishes as
    /// the `Execute` plan (`session.runStmt`'s `currentPlan = stmt.Plan`).
    #[must_use]
    pub fn with_in_execute(mut self, in_execute: bool) -> Self {
        self.in_execute = in_execute;
        self
    }

    /// Retains the statement counter through every execution context clone.
    #[must_use]
    pub fn with_kv_exec_counter(mut self, counter: tidb_topsql_stmtstats::KvExecCounterHandle) -> Self {
        self.rpc_interceptor = tidb_kv::RpcInterceptorOption::new(counter.rpc_interceptor());
        self.kv_exec_counter = counter;
        self
    }

    /// Carries the session's statement ctx values (Go
    /// `ContextWithInitializedExecDetails`'s `RUDetails`, the resource-group
    /// taggers) to every read and request of this execution.
    #[must_use]
    pub fn with_statement_kv_context(
        mut self,
        context: Option<tidb_kv::StatementKvContextCell>,
    ) -> Self {
        Arc::make_mut(&mut self.handles).statement_kv_context = context;
        self
    }

    /// Shares the statement's processed-keys counter and limit with every
    /// read of this execution.
    #[must_use]
    pub fn with_keys_read(mut self, budget: KeysReadBudget) -> Self {
        self.keys_read = budget;
        self
    }

    /// Routes every coprocessor response this statement reads to `sink`
    /// (Go `selectResult.fetchResp` merging `CopRuntimeStats`).
    #[must_use]
    pub fn with_cop_response_sink(
        mut self,
        sink: Option<Arc<dyn tidb_distsql::select_response::CopResponseSink>>,
    ) -> Self {
        self.cop_response_sink = sink;
        self
    }

    /// Records `tidb_enable_ordered_result_mode`.
    #[must_use]
    pub fn with_enable_stable_result_mode(mut self, enabled: bool) -> Self {
        self.enable_stable_result_mode = enabled;
        self
    }

    /// Records `tidb_ignore_inlist_plan_digest`.
    #[must_use]
    pub fn with_ignore_inlist_plan_digest(mut self, enabled: bool) -> Self {
        self.ignore_inlist_plan_digest = enabled;
        self
    }

    /// Go master `ResetContextOfStmt`'s
    /// `sc.EnableTiKVShortCircuitExpression = vars.EnableTiKVShortCircuitExpression`.
    #[must_use]
    pub fn with_enable_tikv_short_circuit_expression(mut self, enabled: bool) -> Self {
        self.enable_tikv_short_circuit_expression = enabled;
        self
    }

    /// Installs the session's observation of this statement.
    pub fn with_statement_hooks(mut self, hooks: Option<Arc<dyn StatementHooks>>) -> Self {
        self.statement_hooks = hooks;
        self
    }

    /// Shares the session's planning-phase clocks (Go `SessionVars`'
    /// `RewritePhaseInfo` and `DurationOptimizer`) with this statement.
    #[must_use]
    pub fn with_phase_durations(
        mut self,
        durations: tidb_variable::phase_durations::SessionPhaseDurations,
    ) -> Self {
        Arc::make_mut(&mut self.handles).phase_durations = durations;
        self
    }

    /// Attaches the session's request source to the statement's DistSQL
    /// requests (Go `SetFromSessionVars`).
    #[must_use]
    pub fn with_request_source(mut self, source: tidb_kv::RequestSource) -> Self {
        self.request_source = source;
        self
    }


    /// Installs the domain's statistics handle, type-erased (the executor's
    /// `StatsStmtCtx::with_stats_handle`).
    #[must_use]
    pub fn with_stats_handle_any(mut self, handle: Arc<dyn std::any::Any + Send + Sync>) -> Self {
        Arc::make_mut(&mut self.handles).stats_handle = Some(handle);
        self
    }

    /// Installs the two published blacklists: `mysql.expr_pushdown_blacklist`
    /// (Go `IsPushDownEnabled`) and `mysql.opt_rule_blacklist`.
    #[must_use]
    pub fn with_pushdown_blacklists(
        mut self,
        published: (
            std::sync::Arc<std::collections::HashMap<String, u32>>,
            std::sync::Arc<std::collections::HashSet<String>>,
        ),
    ) -> Self {
        (self.expr_pushdown_blacklist, self.disabled_logical_rules) = published;
        self
    }

    /// Sets `@@tidb_partition_prune_mode` for this statement, as the one bit
    /// the planner reads off it.
    #[must_use]
    pub fn with_static_partition_prune(mut self, static_prune: bool) -> Self {
        self.static_partition_prune = static_prune;
        self
    }

    /// Sets the statement's snapshot of `tidb_enable_noop_functions`.
    #[must_use]
    pub fn with_noop_funcs_mode(mut self, mode: tidb_variable::set_hooks::NoopFuncsMode) -> Self {
        self.noop_funcs_mode = mode;
        self
    }

    /// Sets Go `SessionVars.SkipMissingPartitionStats`.
    #[must_use]
    pub fn with_skip_missing_partition_stats(mut self, skip: bool) -> Self {
        self.skip_missing_partition_stats = skip;
        self
    }

    /// Sets whether `ONLY_FULL_GROUP_BY` is in effect, which a session reads
    /// off its `sql_mode`.
    #[must_use]
    pub fn with_only_full_group_by(mut self, only_full_group_by: bool) -> Self {
        self.set_sql_mode_bits(tidb_mysql::consts::ModeOnlyFullGroupBy, only_full_group_by);
        self
    }

    /// Sets Go EnableAutoIncrementInGenerated for DDL validation.
    #[must_use]
    pub fn with_auto_increment_in_generated(mut self, enabled: bool) -> Self {
        self.auto_increment_in_generated = enabled;
        self
    }

    /// Sets whether DDL must refuse a table without a primary key: Go
    /// `!InRestrictedSQL && PrimaryKeyRequired` (`@@sql_require_primary_key`).
    #[must_use]
    pub fn with_primary_key_required(mut self, required: bool) -> Self {
        self.primary_key_required = required;
        self
    }

    /// Sets `@@tidb_tmp_table_max_size`, the bytes a temporary table may hold.
    #[must_use]
    pub fn with_tmp_table_max_size(mut self, bytes: i64) -> Self {
        self.tmp_table_max_size = bytes;
        self
    }

    /// Sets `@@tidb_enable_new_only_full_group_by_check` for this statement.
    #[must_use]
    pub fn with_new_only_full_group_by_check(mut self, enabled: bool) -> Self {
        self.new_only_full_group_by_check = enabled;
        self
    }

    /// Sets `@@tidb_remove_orderby_in_subquery` for this statement.
    #[must_use]
    pub fn with_remove_orderby_in_subquery(mut self, remove: bool) -> Self {
        self.remove_orderby_in_subquery = remove;
        self
    }

    /// Sets `@@foreign_key_checks` for this statement.
    #[must_use]
    pub fn with_foreign_key_checks(mut self, foreign_key_checks: bool) -> Self {
        self.foreign_key_checks = foreign_key_checks;
        self
    }

    /// Attaches Go's query-scoped per-store coprocessor limiter to this
    /// statement. All remote scans cloned from the context share this Arc.
    #[must_use]
    pub fn with_query_cop_store_limiter(
        mut self,
        limiter: Option<Arc<tidb_kv::QueryCopStoreLimiter>>,
    ) -> Self {
        self.query_cop_store_limiter = limiter;
        self
    }

    /// Sets Go's process-wide CHECK-constraint DDL switch for this statement.
    #[must_use]
    pub fn with_enable_check_constraint(mut self, enabled: bool) -> Self {
        self.enable_check_constraint = enabled;
        self
    }

    /// Sets the session's `tidb_mview_enable` for this statement.
    #[must_use]
    pub fn with_enable_mview(mut self, enabled: bool) -> Self {
        self.enable_mview = enabled;
        self
    }

    /// Sets `@@tidb_placement_mode = 'IGNORE'` for this statement.
    #[must_use]
    pub fn with_placement_mode_ignore(mut self, ignore: bool) -> Self {
        self.placement_mode_ignore = ignore;
        self
    }

    /// Sets the row encoding writes use (Go `GetRowEncodingConfig`).
    #[must_use]
    pub fn with_row_encoding_config(mut self, config: tidb_tblctx::RowEncodingConfig) -> Self {
        self.row_encoding_config = config;
        self
    }

    /// Sets Go `StmtCtx.WeakConsistency` for this statement.
    #[must_use]
    pub fn with_weak_consistency(mut self, weak: bool) -> Self {
        self.weak_consistency = weak;
        self
    }

    /// Sets Go `StmtCtx.RCCheckTS` for this statement.
    #[must_use]
    pub fn with_rc_check_ts(mut self, rc_check_ts: bool) -> Self {
        self.rc_check_ts = rc_check_ts;
        self
    }

    /// Sets the pessimistic provider that takes this statement's plan advice.
    #[must_use]
    pub fn with_txn_plan_advisor(mut self, advisor: Option<Arc<dyn TxnPlanAdvisor>>) -> Self {
        self.txn_plan_advisor = advisor;
        self
    }

    /// Sets Go `ChooseMppVersion()` for this statement.
    #[must_use]
    pub fn with_mpp_version(mut self, version: tidb_kv::MppVersion) -> Self {
        self.mpp_version = version;
        self
    }

    /// Sets Go `SessionVars.TiFlashFastScan` for this statement.
    #[must_use]
    pub fn with_tiflash_fast_scan(mut self, enabled: bool) -> Self {
        self.tiflash_fast_scan = enabled;
        self
    }

    /// Sets the compression an enforced MPP exchange takes.
    #[must_use]
    pub fn with_mpp_exchange_compression_mode(mut self, mode: tidb_vardef::modes::ExchangeCompressionMode) -> Self {
        self.mpp_exchange_compression_mode = mode;
        self
    }

    /// Sets the session inputs of Go's `handleFineGrainedShuffle`.
    #[must_use]
    pub fn with_tiflash_fine_grained_shuffle(
        mut self,
        session: TiFlashFineGrainedShuffleSession,
        cluster: Option<Arc<dyn TiFlashClusterInfo>>,
    ) -> Self {
        self.tiflash_fine_grained_shuffle = session;
        self.tiflash_cluster_info = cluster;
        self
    }

    /// Sets `@@tidb_hash_exchange_with_new_collation` for this statement.
    #[must_use]
    pub fn with_hash_exchange_with_new_collation(mut self, allowed: bool) -> Self {
        self.hash_exchange_with_new_collation = allowed;
        self
    }

    /// Sets `@@tidb_lock_unchanged_keys` for this statement.
    #[must_use]
    pub fn with_lock_unchanged_keys(mut self, lock: bool) -> Self {
        self.lock_unchanged_keys = lock;
        self
    }

    /// Marks this statement's INSERT a lazy duplicate check (Go
    /// `DupKeyCheckLazy` under a pessimistic transaction): the row existence
    /// read consults only the statement's own staged writes.
    #[must_use]
    pub fn with_pessimistic_lazy_dup_check(mut self, enabled: bool) -> Self {
        self.pessimistic_lazy_dup_check = enabled;
        self
    }

    /// Sets the transaction mode used by Go's single-table DML lock planner.
    #[must_use]
    pub fn with_pessimistic_transaction(mut self, enabled: bool) -> Self {
        self.pessimistic_transaction = enabled;
        self
    }

    /// Records Go `SessionVars.InTxn()` for the statement.
    #[must_use]
    pub fn with_in_transaction(mut self, in_transaction: bool) -> Self {
        self.in_transaction = in_transaction;
        self
    }

    /// Records Go `SessionVars.TxnCtx.IsExplicit` for the statement.
    #[must_use]
    pub fn with_txn_is_explicit(mut self, explicit: bool) -> Self {
        self.txn_is_explicit = explicit;
        self
    }
    /// Records Go `SessionVars.EnableRedactLog` for the statement.
    #[must_use]
    pub fn with_enable_redact_log(mut self, enable_redact_log: impl AsRef<str>) -> Self {
        self.enable_redact_log = static_or_owned(enable_redact_log.as_ref(), &["ON", "OFF", "MARKER"]);
        self
    }

    /// Marks the statement as part of an optimistic transaction.
    #[must_use]
    pub fn with_optimistic_transaction(mut self, enabled: bool) -> Self {
        self.optimistic_transaction = enabled;
        self
    }

    /// Selects Go's deferred pessimistic uniqueness policy for this statement.
    #[must_use]
    pub fn with_pessimistic_check_in_prewrite(mut self, enabled: bool) -> Self {
        self.pessimistic_check_in_prewrite = enabled;
        self
    }

    /// Sets `@@tidb_enable_mutation_checker` for this statement.
    #[must_use]
    pub fn with_enable_mutation_checker(mut self, enabled: bool) -> Self {
        self.enable_mutation_checker = enabled;
        self
    }

    /// Sets `@@tidb_enable_adaptive_limit_scan` for this statement.
    #[must_use]
    pub fn with_enable_adaptive_limit_scan(mut self, enabled: bool) -> Self {
        self.enable_adaptive_limit_scan = enabled;
        self
    }

    /// Sets `@@tidb_constraint_check_in_place` for this statement.
    #[must_use]
    pub fn with_constraint_check_in_place(mut self, enabled: bool) -> Self {
        self.constraint_check_in_place = enabled;
        self
    }

    /// Sets `@@tidb_enable_clustered_index` for this statement.
    #[must_use]
    pub fn with_clustered_index_def_mode(
        mut self,
        mode: tidb_vardef::modes::ClusteredIndexDefMode,
    ) -> Self {
        self.clustered_index_def_mode = mode;
        self
    }

    /// Sets `@@tidb_shard_row_id_bits` and `@@tidb_pre_split_regions` for
    /// this statement.
    #[must_use]
    pub fn with_shard_row_id_defaults(mut self, shard_row_id_bits: u64, pre_split_regions: u64) -> Self {
        self.shard_row_id_bits = shard_row_id_bits;
        self.pre_split_regions = pre_split_regions;
        self
    }

    /// Sets `@@tidb_allow_remove_auto_inc` for this statement.
    #[must_use]
    pub fn with_allow_remove_auto_inc(mut self, allow_remove_auto_inc: bool) -> Self {
        self.allow_remove_auto_inc = allow_remove_auto_inc;
        self
    }

    /// Attaches Go `SessionVars.CurrentDB`, which `DATABASE()` reports.
    #[must_use]
    pub fn with_current_db(mut self, current_db: Option<Arc<str>>) -> Self {
        self.current_db = current_db;
        self
    }

    /// Go `SessionVars.ConnectionInfo` and `SessionVars.User.AuthPlugin`.
    #[must_use]
    pub fn with_connection_info(mut self, info: Option<Arc<tidb_variable::connection_info::ConnectionInfo>>, plugin: impl AsRef<str>) -> Self {
        self.connection_info = info;
        self.auth_plugin = static_or_owned(
            plugin.as_ref(),
            &["mysql_native_password", "caching_sha2_password", "tidb_sm3_password", "auth_socket", "tidb_auth_token", "authentication_ldap_sasl", "authentication_ldap_simple", ""],
        );
        self
    }

    /// Go `sessionctx.Context`'s `TableLockContext`: the session's lock set.
    pub fn with_table_lock_context(mut self, locks: SessionTableLocks) -> Self {
        self.table_lock_context = Some(locks);
        self
    }

    /// Go `SessionVars.User`.
    pub fn with_user(mut self, current_user: Option<Arc<str>>, login_user: Option<Arc<str>>) -> Self {
        self.current_user = current_user;
        self.login_user = login_user;
        self
    }


    /// Attaches Go's typed `SessionVars.ActiveRoles` authority.
    #[must_use]
    pub fn with_active_roles(mut self, active_roles: Option<Arc<Vec<(String, String)>>>) -> Self {
        self.active_roles = active_roles;
        self
    }

    /// Attaches the connection identifier `CONNECTION_ID()` reports, which Go
    /// keeps on `SessionVars.ConnectionID`. `None` is a session with no
    /// connection identity, where the builtin answers NULL.
    #[must_use]
    pub fn with_connection_id(mut self, connection_id: Option<u64>) -> Self {
        self.connection_id = connection_id;
        self
    }

    /// Attaches the session-scoped generator unseeded `RAND()` reads and
    /// advances, which Go keeps on `SessionVars.Rng` for the session's whole
    /// lifetime (shared across statements, unlike constant `RAND(N)`'s
    /// per-statement generators).
    #[must_use]
    pub fn with_rand_session(mut self, rand_session: Arc<MysqlRng>) -> Self {
        Arc::make_mut(&mut self.handles).rand_session = Some(rand_session);
        self
    }

    /// Attaches the session's user-variable map, which `@x` reads and `@x :=
    /// expr` writes THROUGH -- see the field's own doc for why this is a
    /// shared handle rather than a copy.
    #[must_use]
    pub fn with_user_vars(mut self, user_vars: tidb_variable::user_vars::UserVars) -> Self {
        self.user_vars = Some(user_vars);
        self
    }

    /// Go `SetReadonlyUserVarMap`.
    #[must_use]
    pub fn with_readonly_user_vars(
        mut self,
        readonly_user_vars: Arc<std::collections::HashSet<String>>,
    ) -> Self {
        self.readonly_user_vars = readonly_user_vars;
        self
    }

    /// Supplies one execution's parameter snapshot to every ordinary
    /// expression evaluator built with this statement context.
    #[must_use]
    pub fn with_prepared_params(mut self, values: Arc<[Datum]>) -> Self {
        self.prepared_params = Some(values);
        self.prepared_execution = true;
        self
    }

    /// Go `SessionVars.PlanCacheParams` of a non-prepared plan cache
    /// execution: the literals the cached plan's markers read.
    #[must_use]
    pub fn with_plan_cache_params(mut self, values: Arc<[Datum]>) -> Self {
        self.prepared_params = Some(values);
        self
    }

    /// Attaches Go's lazy statement clock. The first time expression fixes
    /// one instant in the shared cell; cloned worker contexts read it back.
    #[must_use]
    pub fn with_lazy_clock(
        mut self,
        timestamp: Option<f64>,
        time_zone: tidb_datatype::SessionTimeZone,
    ) -> Self {
        if self.has_statement_clock || self.statement_clock.get().is_some() {
            reset_arc_in_place(&mut self.statement_clock, |lock| {
                let _ = lock.take();
            });
        }
        self.has_statement_clock = true;
        self.statement_timestamp = timestamp;
        self.time_zone = Some(time_zone);
        self
    }

    /// Selects the statement clock for `SYSDATE`, matching
    /// `@@tidb_sysdate_is_now`.
    #[must_use]
    pub fn with_sysdate_is_now(mut self, enabled: bool) -> Self {
        self.sysdate_is_now = enabled;
        self
    }

    /// Sets Go `SessionVars.GetReplicaRead()` for this statement.
    #[must_use]
    pub fn with_replica_read(mut self, replica_read: ReplicaReadType) -> Self {
        self.replica_read = replica_read;
        self
    }

    /// Go `updateStateFromStaleReadProcessor`'s `StmtCtx.IsStaleness =
    /// true`: the preprocessor found a stale read in the statement.
    #[must_use]
    pub fn with_staleness(mut self, is_staleness: bool) -> Self {
        self.is_staleness = is_staleness;
        self
    }

    /// Retains the transaction provider's scope and stale-read mode.
    #[must_use]
    pub fn with_read_consistency(
        mut self,
        scope: impl Into<std::borrow::Cow<'static, str>>,
        is_staleness: bool,
    ) -> Self {
        self.read_replica_scope = Some(scope.into());
        self.is_staleness = is_staleness;
        self
    }

    /// Retain the session's coprocessor read policy for this statement.
    #[must_use]
    pub fn with_coprocessor_read_policy(mut self, policy: tidb_distsql::remote_scan::CoprocessorReadPolicy) -> Self {
        self.coprocessor_read_policy = policy;
        self
    }

    /// Sets Go `SessionVars.StoreBatchSize` for this statement.
    #[must_use]
    pub fn with_store_batch_size(mut self, store_batch_size: u64) -> Self {
        self.store_batch_size = store_batch_size;
        self
    }

    /// Sets Go `SessionVars.TiFlashReplicaRead` for this statement.
    #[must_use]
    pub fn with_tiflash_replica_read(mut self, policy: tidb_tiflash::ReplicaRead) -> Self {
        self.tiflash_replica_read = policy;
        self
    }

    /// Sets Go `SessionVars.EnabledRateLimitAction` for this statement.
    #[must_use]
    pub fn with_enabled_rate_limit_action(mut self, enabled: bool) -> Self {
        self.enabled_rate_limit_action = enabled;
        self
    }

    /// Sets Go `SessionVars.DistSQLScanConcurrency()` for this statement.
    #[must_use]
    pub fn with_dist_sql_scan_concurrency(mut self, concurrency: u64) -> Self {
        self.dist_sql_scan_concurrency = concurrency;
        self
    }

    /// Attaches `NO_ZERO_DATE`, `NO_ZERO_IN_DATE` and `ALLOW_INVALID_DATES`.
    #[must_use]
    pub fn with_date_modes(mut self, date_modes: tidb_datatype::DateModes) -> Self {
        use tidb_mysql::consts as m;
        self.set_sql_mode_bits(m::ModeNoZeroDate, date_modes.no_zero_date);
        self.set_sql_mode_bits(m::ModeNoZeroInDate, date_modes.no_zero_in_date);
        self.set_sql_mode_bits(m::ModeAllowInvalidDates, date_modes.allow_invalid_dates);
        self
    }

    /// Carries only ResetContextOfStmt's three string-validation bits; numeric
    /// and date policy remains derived from the statement's own state.
    #[must_use]
    pub fn with_string_type_flags(mut self, flags: tidb_datatype::ConversionFlags) -> Self {
        use tidb_datatype::ConversionFlags as Flags;
        self.string_type_flags = Flags::from_bits(
            flags.bits()
                & (Flags::SKIP_ASCII_CHECK | Flags::SKIP_UTF8_CHECK | Flags::SKIP_UTF8MB4_CHECK),
        );
        self
    }

    /// Declares the two session policies used by AUTO_RANDOM insertion.
    #[must_use]
    pub fn with_auto_random_policy(mut self, explicit_allowed: bool, shard_step: u64) -> Self {
        self.allow_auto_random_explicit_insert = explicit_allowed;
        self.shard_allocate_step = shard_step.max(1);
        self
    }

    /// Attaches what the PRECEDING statement published: Go's
    /// `StmtCtx.PrevLastInsertID` and `StmtCtx.PrevAffectedRows`, which are
    /// exactly what `LAST_INSERT_ID()` and `ROW_COUNT()` read.
    #[must_use]
    pub fn with_previous_statement(
        mut self,
        prev_last_insert_id: u64,
        prev_row_count: i64,
    ) -> Self {
        self.prev_last_insert_id = prev_last_insert_id;
        self.prev_row_count = prev_row_count;
        self
    }

    /// Attaches the completed result-set count `FOUND_ROWS()` reads.
    #[must_use]
    pub fn with_last_found_rows(mut self, rows: u64) -> Self {
        self.last_found_rows = Some(rows);
        self
    }

    /// Attaches the connection's negotiated `CLIENT_FOUND_ROWS` bit.
    #[must_use]
    pub fn with_client_found_rows(mut self, enabled: bool) -> Self {
        self.client_found_rows = enabled;
        self
    }

    /// Declares `@@auto_increment_increment` and `@@auto_increment_offset`.
    #[must_use]
    pub fn with_auto_increment_step(mut self, increment: u64, offset: u64) -> Self {
        self.auto_increment_step = (increment, offset);
        self
    }

}

/// Go `SessionVars.ExecutorConcurrency`, shared by executor families that do
/// not have a more specific concurrency variable (Union, Sort), and
/// `HashAggPartialConcurrency()` / `HashAggFinalConcurrency()`, resolved from
/// their deprecated per-operator variables or it at the statement boundary.
#[derive(Clone, Copy)]
struct ExecutorConcurrency {
    executor: usize,
    hashagg_partial: usize,
    hashagg_final: usize,
}

impl Default for ExecutorConcurrency {
    fn default() -> Self {
        let concurrency = tidb_vardef::defaults::DEF_EXECUTOR_CONCURRENCY as usize;
        Self { executor: concurrency, hashagg_partial: concurrency, hashagg_final: concurrency }
    }
}

#[derive(Clone, Copy)]
struct ExecutorChunkSizes {
    init: usize,
    max: usize,
}

impl Default for ExecutorChunkSizes {
    fn default() -> Self {
        Self {
            init: tidb_vardef::defaults::DEF_INIT_CHUNK_SIZE as usize,
            max: tidb_vardef::defaults::DEF_MAX_CHUNK_SIZE as usize,
        }
    }
}

use tidb_util::misc::{SequenceSchema, SequenceTable};

/// Go `SessionVars.SequenceState`: the value each sequence's last `NEXTVAL`
/// returned in this session, which `LASTVAL` reads back.
pub type SequenceState = Arc<Mutex<HashMap<i64, i64>>>;

impl StmtContext {
    /// The same owner supplies declared types to planning and values to execution.
    pub fn user_vars(&self) -> Option<&tidb_variable::user_vars::UserVars> {
        self.user_vars.as_ref()
    }

    /// Statement-owned MPP state, retained by every reader and retry.
    #[must_use]
    pub fn mpp_query_info(&self) -> Arc<tidb_kv::mpp_query::MppQueryInfo> {
        Arc::clone(self.mpp_query_info.as_arc())
    }

    /// The statement fallback policy that disables TiFlash gather recovery.
    #[must_use]
    pub fn allow_tiflash_fallback(&self) -> bool {
        self.allow_tiflash_fallback
    }

    /// The session compute placement policy captured for this statement.
    #[must_use]
    pub fn tiflash_compute_dispatch_policy(&self) -> &str {
        &self.tiflash_compute_dispatch_policy
    }

    /// The domain/server-info ID captured by the session for this executor.
    #[must_use]
    pub fn mpp_server_id(&self) -> u64 {
        self.mpp_server_id
    }

    /// Applies one setup batch, detaching shared configuration at most once.
    /// Statement effects keep their existing shared owners, as for with_* calls.
    #[must_use]
    pub fn configure(mut self, configure: impl FnOnce(&mut StmtContextData)) -> Self {
        configure(Arc::make_mut(&mut self.0));
        self
    }

    /// Constructs a complete `StmtContextData` using an exhaustive struct
    /// literal (no `..` spread) so both fresh construction and Go-style
    /// `cachedStmtCtx[2]` reuse are guaranteed by the compiler to reset every
    /// field.
    #[allow(clippy::too_many_arguments)]
    fn build_data(
        cells: ReusableStmtCells,
        division_by_zero: ErrorLevel,
        truncate: ErrorLevel,
        strict: bool,
        ignore_err: bool,
        memory: StatementMemory,
        session: StmtContextSessionState,
    ) -> StmtContextData {
        StmtContextData {
            handles: session.handles,
            session_txn_future: session.session_txn_future,
            mpp_query_info: PooledArc::new(session.mpp_query_info),
            mpp_server_id: session.mpp_server_id,
            tiflash_compute_dispatch_policy: session.tiflash_compute_dispatch_policy,
            allow_tiflash_fallback: session.allow_tiflash_fallback,
            client_error_count: 0,
            client_warning_count: 0,
            context_id: NEXT_STATEMENT_CONTEXT_ID.fetch_add(1, Ordering::Relaxed),
            warnings: cells.warnings,
            extra_warnings: cells.extra_warnings,
            message: cells.message,
            in_explain_stmt: false,
            in_explain_analyze_stmt: false,
            explain_format: None,
            explain_table_hints: Vec::new(),
            block_as_names: cells.block_as_names,
            has_block_as_names: cells.has_block_as_names,
            mem_table_retrieval: cells.mem_table_retrieval,
            show_retrieval: cells.show_retrieval,
            cop_batch_warnings: cells.cop_batch_warnings,
            cop_eval_depth: cells.cop_eval_depth,
            used_stats_info: cells.used_stats_info,
            runaway: PooledArc::new(session.runaway),
            index_force: cells.index_force,
            shared: PooledArc::new(session.shared),
            breakpoint_notify_func: session.breakpoint_notify_func,
            division_by_zero,
            bad_null: if strict {
                ErrorLevel::Error
            } else {
                ErrorLevel::Warn
            },
            strict_not_null_check: true,
            truncate,
            strict,
            ignore_err,
            string_type_flags: tidb_datatype::ConversionFlags::default(),
            reorg: false,
            current_db: None,
            current_user: None,
            auth_plugin: std::borrow::Cow::Borrowed(""),
            connection_info: None,
            active_roles: None,
            login_user: None,
            table_lock_context: None,
            connection_id: None,
            selected_lock_keys: None,
            statement_clock: Arc::default(),
            has_statement_clock: false,
            statement_timestamp: None,
            sysdate_is_now: false,
            time_zone: None,
            resource_group_name: session.resource_group_name,
            paging_size_bytes: Arc::default(),
            request_source: tidb_kv::RequestSource::default(),
            replica_read: ReplicaReadType::Leader,
            read_replica_scope: None,
            is_staleness: false,
            coprocessor_read_policy: Default::default(),
            statement_priority: cells.statement_priority,
            not_fill_cache: false,
            dist_sql_scan_concurrency: DEFAULT_DIST_SQL_SCAN_CONCURRENCY,
            enabled_rate_limit_action: false,
            store_batch_size: tidb_vardef::defaults::DEF_TIDB_STORE_BATCH_SIZE as u64,
            tiflash_replica_read: tidb_tiflash::get_tiflash_replica_read_by_str(
                tidb_vardef::defaults::DEF_TIFLASH_REPLICA_READ,
            ),
            isolation_read_engines: session.isolation_read_engines,
            tiflash_engine_removed_due_to_strict_sql_mode: false,
            select_limit: session.select_limit,
            point_plan_val: session.point_plan_val,
            connection_charset: session.connection_charset,
            connection_collation: session.connection_collation,
            default_collation_for_utf8mb4: session.default_collation_for_utf8mb4,
            dynamic_privilege: session.dynamic_privilege,
            schema_read_only_write: session.schema_read_only_write,
            sequence_read_only_check: session.sequence_read_only_check,
            view_definer_privilege: session.view_definer_privilege,
            session_privilege: session.session_privilege,
            plan_privilege_check: None,
            mdl_related_table: session.mdl_related_table,
            stmt_safe_ts: cells.stmt_safe_ts,
            locked_tables: session.locked_tables,
            protected_table_mode: None,
            new_collation_enabled: tidb_datatype::new_collation_enabled(),
            user_vars: None,
            prepared_params: None,
            prepared_execution: false,
            readonly_user_vars: empty_string_set(),
            current_insert_values: cells.current_insert_values,
            rand_seeded: cells.rand_seeded,
            prev_last_insert_id: 0,
            prev_row_count: 0,
            last_found_rows: None,
            client_found_rows: false,
            current_tso: session.current_tso,
            staged_writes: session.staged_writes,
            txn_temporary_tables: session.txn_temporary_tables,
            txn_cached_tables: session.txn_cached_tables,
            temporary_table_data: session.temporary_table_data,
            txn_store: session.txn_store,
            for_update_store: None,
            given_insert_id: cells.given_insert_id,
            reserved_row_id_alloc: cells.reserved_row_id_alloc,
            auto_increment_step: (1, 1),
            allow_auto_random_explicit_insert: false,
            shard_allocate_step: i64::MAX as u64,
            auto_increment_in_generated: false,
            primary_key_required: false,
            // Go `DefTiDBTmpTableMaxSize`.
            tmp_table_max_size: 64 << 20,
            new_only_full_group_by_check: false,
            // Go `DefTiDBRemoveOrderbyInSubquery = true`.
            remove_orderby_in_subquery: true,
            default_week_format: 0,
            foreign_key_checks: true,
            enable_check_constraint: false,
            enable_mview: false,
            placement_mode_ignore: false,
            lock_unchanged_keys: tidb_vardef::defaults::DEF_TIDB_LOCK_UNCHANGED_KEYS,
            hash_exchange_with_new_collation:
                tidb_vardef::defaults::DEF_TIDB_HASH_EXCHANGE_WITH_NEW_COLLATION,
            rc_check_ts: false,
            txn_plan_advisor: None,
            tiflash_fine_grained_shuffle: TiFlashFineGrainedShuffleSession::default(),
            mpp_exchange_compression_mode: tidb_vardef::modes::ExchangeCompressionMode::RECOMMENDED,
            mpp_version: tidb_kv::MppVersion::NEWEST,
            tiflash_fast_scan: false,
            tiflash_cluster_info: None,
            weak_consistency: false,
            row_encoding_config: tidb_tblctx::RowEncodingConfig::default(),
            query_cop_store_limiter: None,
            pessimistic_lazy_dup_check: false,
            pessimistic_transaction: false,
            in_transaction: false,
            txn_is_explicit: false,
            // Go `vardef.DefTiDBRedactLog`.
            enable_redact_log: std::borrow::Cow::Borrowed(tidb_vardef::defaults::DEF_TIDB_REDACT_LOG),
            fk_cascades: cells.fk_cascades,
            in_handle_foreign_key_trigger: cells.in_handle_foreign_key_trigger,
            updated_rows: cells.updated_rows,
            plans_fk_cascade: cells.plans_fk_cascade,
            affected_rows: cells.affected_rows,
            optimistic_transaction: false,
            pessimistic_check_in_prewrite: false,
            enable_mutation_checker: false,
            enable_adaptive_limit_scan: false,
            constraint_check_in_place: false,
            allow_remove_auto_inc: false,
            clustered_index_def_mode: tidb_vardef::modes::ClusteredIndexDefMode(
                tidb_vardef::defaults::DEF_TIDB_ENABLE_CLUSTERED_INDEX,
            ),
            shard_row_id_bits: 0,
            pre_split_regions: 0,
            div_precision_increment: 4,
            windowing_use_high_precision: true,
            enable_pipelined_window_exec: true,
            cte_max_recursion_depth: 1000,
            join_reorder_threshold: tidb_vardef::defaults::DEF_TIDB_OPT_JOIN_REORDER_THRESHOLD
                as i32,
            allow_agg_push_down: tidb_vardef::defaults::DEF_OPT_AGG_PUSH_DOWN,
            enable_3_stage_distinct_agg: tidb_vardef::defaults::DEF_TIDB3_STAGE_DISTINCT_AGG,
            enable_3_stage_multi_distinct_agg:
                tidb_vardef::defaults::DEF_TIDB3_STAGE_MULTI_DISTINCT_AGG,
            tiflash_pre_agg_mode: std::borrow::Cow::Borrowed(tidb_vardef::defaults::DEF_TIFLASH_PRE_AGG_MODE),
            partial_ordered_index_for_topn: false,
            advanced_join_reorder: tidb_vardef::defaults::DEF_TIDB_OPT_ENABLE_ADVANCED_JOIN_REORDER,
            cartesian_join_order_threshold:
                tidb_vardef::defaults::DEF_OPT_CARTESIAN_JOIN_ORDER_THRESHOLD,
            advanced_join_hint: tidb_vardef::defaults::DEF_TIDB_OPT_ADVANCED_JOIN_HINT,
            ordering_index_selectivity_ratio: 0.01,
            index_join_max_scan_rows_ratio: 0.0,
            ordering_index_selectivity_threshold:
                tidb_vardef::defaults::DEF_TIDB_OPT_ORDERING_IDX_SEL_THRESH,
            allow_projection_push_down: true,
            allow_distinct_agg_push_down: false,
            enable_cascades_planner: false,
            enable_full_outer_join: false,
            in_mview_maintenance: false,
            in_restricted_sql: false,
            mlog_commit_ts_estimation: None,
            enable_inl_join_inner_multi_pattern: true,
            enable_hash_join: true,
            enable_null_aware_anti_join: true,
            limit_push_down_threshold: tidb_vardef::defaults::DEF_OPT_LIMIT_PUSH_DOWN_THRESHOLD
                as u64,
            optimizer_fix_control: tidb_fixcontrol::OptimizerFixControl::default(),
            index_lookup_push_down_session:
                IndexLookupPushDownSession::default(),
            latest_info_schema: None,
            hypo_indexes: None,
            hypo_tiflash_replicas: None,
            optimizer_cost_env: None,
            cost_session: CostSessionValues::default(),
            concurrency: ExecutorConcurrency::default(),
            // Go `vardef.DefTiDBOptJoinReorderThroughProj`.
            join_reorder_through_proj: false,
            // Go `vardef.DefTiDBOptJoinReorderThroughSel`.
            join_reorder_through_sel: false,
            // Go `vardef.DefTiDBEnableOuterJoinReorder = true`.
            outer_join_reorder: true,
            // Go `vardef.DefTiDBEnableIndexMerge = true`.
            index_merge: true,
            no_index_merge_hint: false,
            publish_brief_binary_plan: true,
            in_execute: false,
            cached_plan_digest: None,
            statement_hooks: None,
            is_tiflash: cells.is_tiflash,
            fts_function_is_used: cells.fts_function_is_used,
            kv_exec_counter: Default::default(),
            rpc_interceptor: Default::default(),
            keys_read: KeysReadBudget::default(),
            cop_response_sink: None,
            allow_write_row_id: false,
            expr_pushdown_blacklist: empty_pushdown_blacklist(),
            disabled_logical_rules: empty_string_set(),
            // Go's shipped `tidb_partition_prune_mode` is `dynamic`.
            static_partition_prune: false,
            dynamic_prune_disabled: cells.dynamic_prune_disabled,
            skip_missing_partition_stats:
                tidb_vardef::defaults::DEF_TIDB_SKIP_MISSING_PARTITION_STATS,
            noop_funcs_mode: tidb_variable::set_hooks::NoopFuncsMode::Off,
            sequences: session.sequences,
            memory: StatementMemorySlot(Some(memory)),
            executor_chunk_sizes: ExecutorChunkSizes::default(),
            enable_vectorized_expression: true,
            parser_config: tidb_parser::ParserConfig::default(),
            ddl_sql_mode: session.ddl_sql_mode,
            ddl_query: String::new(),
            ddl_query_rewrite: cells.ddl_query_rewrite,
            hypo_tiflash_replica_writes: cells.hypo_tiflash_replica_writes,
            hypo_index_writes: cells.hypo_index_writes,
            allocator_runtime_stats: cells.allocator_runtime_stats,
            ddl_cdc_write_source: 0,
            ddl_enable_row_level_checksum: false,
            // Go initializes `DDLReorgPriority` to `kv.PriorityLow`.
            ddl_reorg_priority: 1,
            ddl_session_alias: String::new(),
            ddl_trace_id: Vec::new(),
            ddl_reorg_vars: None,
            like_default_escape: b'\\',
            default_string_match_selectivity: 0.0,
            selectivity_factor: tidb_vardef::defaults::DEF_OPT_SELECTIVITY_FACTOR,
            enable_pseudo_for_outdated_stats: false,
            stats_load_sync_wait_ms: tidb_vardef::defaults::DEF_TIDB_STATS_LOAD_SYNC_WAIT as u64,
            stats_load_pseudo_timeout: tidb_vardef::defaults::DEF_TIDB_STATS_LOAD_PSEUDO_TIMEOUT,
            opt_index_prune_threshold: 20,
            range_max_size: tidb_vardef::defaults::DEF_TIDB_OPT_RANGE_MAX_SIZE,
            range_max_count: tidb_vardef::defaults::DEF_TIDB_OPT_RANGE_MAX_COUNT,
            opt_prefix_index_single_scan: true,
            prefer_range_scan: tidb_vardef::defaults::DEF_OPT_PREFER_RANGE_SCAN,
            optimizer_use_invisible_indexes: false,
            always_keep_join_key: tidb_vardef::defaults::DEF_OPT_ALWAYS_KEEP_JOIN_KEY,
            enable_unsafe_substitute: false,
            enable_force_inline_cte: false,
            enable_mpp_shared_cte_execution: false,
            skip_cte_consumer_counts: false,
            enable_semi_join_rewrite: tidb_vardef::defaults::DEF_OPT_ENABLE_SEMI_JOIN_REWRITE,
            enable_alternative_logical_plans:
                tidb_vardef::defaults::DEF_OPT_ENABLE_ALTERNATIVE_LOGICAL_PLANS,
            enable_correlate_subquery: false,
            alternative_logical_plan_signals: cells.alternative_logical_plan_signals,
            explain_non_evaled_sub_query: tidb_vardef::defaults::DEF_TIDB_OPT_EXPLAIN_EVALED_SUBQUERY,
            allow_in_subq_to_join_and_agg: true,
            enable_no_decorrelate_in_select:
                tidb_vardef::defaults::DEF_OPT_ENABLE_NO_DECORRELATE_IN_SELECT,
            enable_skew_distinct_agg: tidb_vardef::defaults::DEF_TIDB_SKEW_DISTINCT_AGG,
            max_execution_time_ms: 0,
            dml_max_execution_time_ms: 0,
            dml_timeout_exempt: DmlTimeoutExempt::default(),
            sync_stats_failed: cells.sync_stats_failed,
            operator_num: cells.operator_num,
            column_stats_usage: None,
            index_usage_collector: None,
            executor_runtime_stats_source: None,
            explain_target_memory: None,
            ruv2_metrics: None,
            table_delta: None,
            plan_replayer_capture_enabled: false,
            table_runtime_statistics: cells.table_runtime_statistics,
            skip_plan_cache_reason: cells.skip_plan_cache_reason,
            non_prepared_plan_cache: false,
            always_warn_skip_plan_cache: false,

            range_fallback: cells.range_fallback,
            pending_statistics_load: cells.pending_statistics_load,
            block_encryption_mode: tidb_exprctx::BlockEncryptionMode::default(),
            // Go `vardef.DefMaxAllowedPacket`, the value a default server runs
            // with and the one the `Columns` trait default already used.
            max_allowed_packet: 64 << 20,
            group_concat_max_len: 1024,
            metric_schema_step: tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_STEP,
            metric_schema_range_duration: tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_RANGE_DURATION,
            apply_cache_capacity: tidb_vardef::defaults::DEF_TIDB_MEM_QUOTA_APPLY_CACHE,
            enable_parallel_apply: false,
            allow_derive_topn: false,
            enable_chunk_rpc: true,
            tiflash_fine_grained_shuffle_batch_size: tidb_vardef::defaults::DEF_TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE as u64,
            enable_parallel_hashagg_spill: tidb_vardef::defaults::DEF_TIDB_ENABLE_PARALLEL_HASHAGG_SPILL,
            track_aggregate_memory_usage: tidb_vardef::defaults::DEF_TIDB_TRACK_AGGREGATE_MEMORY_USAGE,
            slow_query_file: empty_arc_str(),
            statement_class: StatementClass::Other,
            enable_stable_result_mode: false,
            ignore_inlist_plan_digest: tidb_vardef::defaults::DEF_TIDB_IGNORE_INLIST_PLAN_DIGEST,
            enable_tikv_short_circuit_expression: tidb_vardef::defaults::DEF_TIDB_ENABLE_TIKV_SHORT_CIRCUIT_EXPRESSION,
            has_physical_table_reader: cells.has_physical_table_reader,
            chunk_alloc_valid: cells.chunk_alloc_valid,
            chunk_allocator: None,
            result_write_chunk: None,
            cop_warnings: cells.cop_warnings,
            cop_lite_worker: cells.cop_lite_worker,
            var_stamp: None,
            cleared_for_pool: false,
        }
    }

    /// Initializes common state once. Query/DML constructors resolve error
    /// policy, and callers supply the statement's memory-lifetime owner.
    fn new(
        division_by_zero: ErrorLevel,
        truncate: ErrorLevel,
        strict: bool,
        ignore_err: bool,
        memory: StatementMemory,
        session: StmtContextSessionState,
    ) -> Self {
        Self(
            Arc::new(StmtContext::build_data(
                ReusableStmtCells::new(),
                division_by_zero,
                truncate,
                strict,
                ignore_err,
                memory,
                session,
            )),
            RecycleTarget(None),
            None,
        )
    }

    /// Records which `ResetContextOfStmt` arm this statement took; see
    /// [`StatementClass`].
    #[must_use]
    pub fn with_statement_class(mut self, class: StatementClass) -> Self {
        self.statement_class = class;
        self
    }

    /// Records whether this statement is being planned under `EXPLAIN`.
    #[must_use]
    pub fn with_in_explain_stmt(mut self, enabled: bool) -> Self {
        self.in_explain_stmt = enabled;
        self
    }

    /// Whether planner diagnostics should use the ordinary warning handler.
    #[must_use]
    pub fn in_explain_stmt(&self) -> bool {
        self.in_explain_stmt
    }

    /// Records whether this statement runs under `EXPLAIN ANALYZE` (Go
    /// `StmtCtx.InExplainAnalyzeStmt`).
    #[must_use]
    pub fn with_in_explain_analyze_stmt(mut self, enabled: bool) -> Self {
        self.in_explain_analyze_stmt = enabled;
        self
    }

    /// Go `StmtCtx.InExplainAnalyzeStmt`.
    #[must_use]
    pub fn in_explain_analyze_stmt(&self) -> bool {
        self.in_explain_analyze_stmt
    }

    /// Records the EXPLAIN statement's format (Go `StmtCtx.ExplainFormat`).
    #[must_use]
    pub fn with_explain_format(mut self, format: crate::explain_format::ExplainFormat) -> Self {
        self.explain_format = Some(format);
        self
    }

    /// Records the hints written in an EXPLAIN's target statement.
    #[must_use]
    pub fn with_explain_table_hints(mut self, hints: Vec<tidb_ast::Hint>) -> Self {
        self.explain_table_hints = hints;
        self
    }

    /// Records the statement's select-block aliases (Go
    /// `PlannerSelectBlockAsName`).
    pub fn set_block_as_names(&self, names: Vec<(String, String)>) {
        let non_empty = !names.is_empty();
        *self
            .block_as_names
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = names;
        self.has_block_as_names
            .store(non_empty, Ordering::Release);
    }

    /// The slot of the statement's memory-table retrievals (Go
    /// `MemTableReaderExec`'s retriever state, answered by the session),
    /// which the executor fills with its own type.
    #[must_use]
    pub fn mem_table_retrieval_slot(&self) -> &std::sync::OnceLock<Arc<dyn std::any::Any + Send + Sync>> {
        &self.mem_table_retrieval
    }

    /// The rows the session fetched for this statement's `PhysicalShow`s
    /// (Go `ShowExec.fetchAll`).
    #[must_use]
    pub fn show_retrieval(&self) -> &crate::show_retrieval::ShowRetrieval {
        &self.show_retrieval
    }

    /// The statement's select-block aliases.
    #[must_use]
    pub fn block_as_names(&self) -> Vec<(String, String)> {
        if !self.has_block_as_names.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.block_as_names
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The hints written in an EXPLAIN's target statement.
    #[must_use]
    pub fn explain_table_hints(&self) -> &[tidb_ast::Hint] {
        &self.explain_table_hints
    }

    /// Which `ResetContextOfStmt` arm built this context.
    #[must_use]
    pub fn statement_class(&self) -> StatementClass {
        self.statement_class
    }

    /// Go master `sc.EnableTiKVShortCircuitExpression`.
    #[must_use]
    pub fn enable_tikv_short_circuit_expression(&self) -> bool {
        self.enable_tikv_short_circuit_expression
    }

    /// Go `vardef.IgnoreInlistPlanDigest`.
    #[must_use]
    pub fn ignore_inlist_plan_digest(&self) -> bool {
        self.ignore_inlist_plan_digest
    }

    /// Go `checkStableResultMode`: the variable is on and the statement is
    /// no INSERT, UPDATE, DELETE or LOAD DATA. The optimizer then runs
    /// `ResultReorder`, and `TryFastPlan` declines because that rule has not
    /// shaped a fast plan.
    #[must_use]
    pub fn stable_result_mode(&self) -> bool {
        self.enable_stable_result_mode
            && !matches!(
                self.statement_class,
                StatementClass::Insert
                    | StatementClass::Update
                    | StatementClass::Delete
                    | StatementClass::LoadData
            )
    }

    /// Keeps evaluation inputs and statement effects shared while collecting
    /// local diagnostics independently. DDL admission publishes these in
    /// action order; statistics predicate replay discards duplicate warnings.
    #[must_use]
    pub fn with_isolated_warnings(&self) -> Self {
        let mut context = self.clone();
        context.warnings = Arc::default();
        context
    }

    /// Go `SessionVars.EnableStrictNotNullCheck`, as
    /// [`Self::with_single_insert_bad_null_policy`] recorded it.
    #[must_use]
    pub fn strict_not_null_check(&self) -> bool {
        self.strict_not_null_check
    }

    /// Applies Go's one-row INSERT bad-NULL rule after the parser has exposed
    /// the row count and the session switch.
    #[must_use]
    pub fn with_single_insert_bad_null_policy(
        mut self,
        is_single_insert: bool,
        enable_strict_not_null_check: bool,
    ) -> Self {
        let error = (self.session_sql_mode().has_strict_mode() || is_single_insert)
            && enable_strict_not_null_check
            && !self.ignore_err;
        self.bad_null = if error {
            ErrorLevel::Error
        } else {
            ErrorLevel::Warn
        };
        self.strict_not_null_check = enable_strict_not_null_check;
        self
    }

    /// Go `SessionVars.SetAlloc` / `ClearAlloc` for this statement.
    pub fn set_alloc(&self, valid: bool) {
        self.chunk_alloc_valid.store(valid, Ordering::Relaxed);
    }

    /// Go `SessionVars.IsAllocValid`.
    #[must_use]
    pub fn is_alloc_valid(&self) -> bool {
        self.chunk_alloc_valid.load(Ordering::Relaxed)
    }

    /// Go `SessionVars.SetAlloc(alloc)` at the start of a statement: this
    /// statement's own allocator state, valid when `tidb_enable_reuse_chunk`
    /// is on, so a clear by another statement's planning (an internal
    /// statement runs in a session of its own in Go) never reaches it.
    #[must_use]
    pub fn with_statement_chunk_alloc(
        mut self,
        valid: bool,
        allocator: Option<Arc<dyn tidb_chunk::alloc::Allocator>>,
    ) -> Self {
        let data = Arc::make_mut(&mut self.0);
        data.chunk_alloc_valid = Arc::new(AtomicBool::new(valid));
        data.chunk_allocator = allocator.filter(|_| valid);
        self
    }

    /// Go `SessionVars.SetAlloc` as the session installs it for a statement:
    /// `valid` is the session's own flag for the running statement, shared by
    /// every context built for it, so a clear by its planning
    /// (`disableReuseChunkIfNeeded`) holds for the statement's rest.
    #[must_use]
    pub fn with_session_chunk_alloc(
        mut self,
        valid: Arc<AtomicBool>,
        allocator: Option<Arc<dyn tidb_chunk::alloc::Allocator>>,
    ) -> Self {
        let data = Arc::make_mut(&mut self.0);
        data.chunk_alloc_valid = valid;
        data.chunk_allocator = allocator;
        self
    }

    /// This statement's reusable chunk pool and whether it is still valid
    /// (Go `SessionVars.chunkPool` beside `IsAllocValid`), for a session that
    /// draws from it outside an executor.
    #[must_use]
    pub fn statement_chunk_pool(
        &self,
    ) -> Option<(Arc<AtomicBool>, Arc<dyn tidb_chunk::alloc::Allocator>)> {
        self.chunk_allocator
            .clone()
            .map(|allocator| (Arc::clone(&self.chunk_alloc_valid), allocator))
    }

    /// Installs the session's result write chunk slot.
    #[must_use]
    pub fn with_result_write_chunk_slot(
        mut self,
        slot: Option<Arc<Mutex<Option<tidb_chunk::chunk::Chunk>>>>,
    ) -> Self {
        Arc::make_mut(&mut self.0).result_write_chunk = slot;
        self
    }

    /// Go `writeChunks`' `rs.NewChunk(sessVars.GetChunkAllocator())` taken at
    /// the point Go's record set takes it: a chunk of `fields` from the
    /// allocator, handed to the session's writer. Nothing happens without an
    /// installed allocator and slot.
    pub fn new_result_write_chunk(&self, fields: &[tidb_datatype::FieldType]) {
        let (Some(allocator), Some(slot)) = (self.chunk_allocator(), &self.result_write_chunk) else {
            return;
        };
        let (init_cap, max_chunk_size) = self.executor_chunk_sizes();
        let chunk = allocator.alloc(fields, init_cap, max_chunk_size).into_pooled_chunk();
        *slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(chunk);
    }

    /// Go `SessionVars.GetChunkAllocator()` as an executor reads it when it
    /// is built: the installed allocator while valid, else none (Go's
    /// `NewEmptyAllocator`, plain `chunk.New`).
    #[must_use]
    pub fn chunk_allocator(&self) -> Option<Arc<dyn tidb_chunk::alloc::Allocator>> {
        self.chunk_allocator
            .clone()
            .filter(|_| self.is_alloc_valid())
    }

    /// Records the same physical-reader fact Go records by appending to
    /// `StmtCtx.TableIDs` in `executorBuilder`.
    pub fn mark_physical_table_reader(&self) {
        self.has_physical_table_reader
            .store(true, Ordering::Relaxed);
    }

    /// The sink a coprocessor request must be given so the warnings TiKV
    /// reports reach `SHOW WARNINGS` and the OK packet's count.
    ///
    /// Cloning shares the handler, not the vector (see [`WarningCollector`]),
    /// so a scan thread that outlives the request still appends into this
    /// statement's buffer.
    #[must_use]
    pub fn cop_warning_sink(&self) -> WarningCollector {
        self.cop_warnings.clone()
    }

    /// Go's statement-scoped TryCopLiteWorker, shared by all reader contexts.
    #[must_use]
    pub fn cop_lite_worker(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cop_lite_worker)
    }

    /// Go `StatementContext.PushDownFlags()`: the `DAGRequest.flags` field
    /// this statement's coprocessor requests must carry.
    ///
    /// The literal `0` this replaced is TiKV's STRICTEST branch -- no
    /// truncation tolerated, no zero-in-date tolerated, division by zero an
    /// error -- so a `SELECT` that TiDB answers with a 1292 warning made the
    /// region fail the whole request instead.
    ///
    /// The INPUTS are threaded, not the output: the same code answers `482`
    /// for a plain `SELECT` (Go's `*ast.SelectStmt` arm writes
    /// `WithTruncateAsWarning(true)` and `WithIgnoreZeroInDate(true)` as
    /// literals, with no SQL-mode input, so no mode can make a read fail) and
    /// `8` for a strict `INSERT ... SELECT` under the default `sql_mode`.
    ///
    /// `INSERT IGNORE`'s `stmt.IgnoreErr` IS modelled: [`Self::for_dml`]
    /// resolves it into `strict`, so the tolerance it buys reaches the
    /// coprocessor through the same three bits a non-strict mode does.
    ///
    /// NOT MODELLED, and named rather than guessed:
    /// `StatementContext.InRestrictedSQL` (bit 11), which only internal SQL
    /// and auto-analyze set.
    #[must_use]
    pub fn push_down_flags(&self) -> u64 {
        // `push_down_flags` reads exactly three conversion bits, so a default
        // map with those three written is the whole input rather than an
        // approximation of one.
        let type_flags = tidb_datatype::ConversionFlags::default()
            .with_ignore_truncate_err(self.truncate == ErrorLevel::Ignore)
            .with_truncate_as_warning(self.truncate == ErrorLevel::Warn)
            .with_ignore_zero_in_date_err(self.ignore_zero_in_date());
        let mut err_levels = LevelMap::strict();
        err_levels[ErrGroup::DividedByZero] = match self.division_by_zero {
            ErrorLevel::Error => Level::Error,
            ErrorLevel::Warn => Level::Warn,
            ErrorLevel::Ignore => Level::Ignore,
        };
        push_down_flags(PushDownFlagsInput {
            type_flags,
            err_levels,
            statement_kind: match self.statement_class {
                StatementClass::Insert => StatementKind::Insert,
                StatementClass::Update | StatementClass::Delete => StatementKind::UpdateOrDelete,
                StatementClass::Select => StatementKind::Select,
                StatementClass::Other | StatementClass::LoadData => StatementKind::None,
            },
            in_load_data_stmt: self.statement_class == StatementClass::LoadData,
            in_restricted_sql: false,
            enable_tikv_short_circuit_expression: self.enable_tikv_short_circuit_expression,
        })
    }

    /// Go's `Flags.IgnoreZeroInDate` for this statement.
    ///
    /// A `SELECT` gets the literal `true` its `ResetContextOfStmt` arm
    /// writes; every other class gets `GetTypeFlagsForInsert`'s mode rule,
    /// which [`tidb_util::misc::get_type_flags_for_insert`] already owns.
    fn ignore_zero_in_date(&self) -> bool {
        if self.statement_class == StatementClass::Select {
            return true;
        }
        tidb_util::misc::get_type_flags_for_insert(
            tidb_datatype::ConversionFlags::default(),
            self.date_modes(),
            self.strict,
        )
        .ignore_zero_in_date_err()
    }

    /// Attaches the statement's memory budget, which the session builds from
    /// `@@tidb_mem_quota_query` and `@@tidb_mem_oom_action`.
    ///
    /// Go's `ResetContextOfStmt` does this per statement:
    /// `vars.MemTracker.SetBytesLimit(vars.MemQuotaQuery)` plus the action
    /// `vardef.OOMAction` selects.
    #[must_use]
    pub fn with_mem_quota(mut self, quota: i64, oom_action: OomAction) -> Self {
        let tmp_storage_on_oom = self.memory.get().tmp_storage_on_oom();
        let spill_storage = self.memory.get().configured_spill_storage();
        let mut memory = StatementMemory::new(quota, oom_action, self.connection_id.unwrap_or(0))
            .with_tmp_storage_on_oom(tmp_storage_on_oom);
        if let Some(storage) = spill_storage {
            memory = memory.with_spill_storage(storage);
        }
        self.memory = StatementMemorySlot(Some(memory));
        self
    }

    /// The locking-query collector, absent outside a locking-capable session.
    #[must_use]
    pub fn selected_lock_keys(&self) -> Option<crate::select_lock::SelectedLockKeys> {
        self.selected_lock_keys.clone()
    }

    /// Attaches `@@tidb_enable_tmp_storage_on_oom` (Go
    /// `vardef.EnableTmpStorageOnOOM`, default ON), which decides whether an
    /// operator that exceeds the quota spills to disk or fails with 8175.
    ///
    /// MUST be applied after [`StmtContext::with_mem_quota`], which rebuilds
    /// the budget.
    #[must_use]
    pub fn with_tmp_storage_on_oom(mut self, enabled: bool) -> Self {
        self.memory.get_mut().set_tmp_storage_on_oom(enabled);
        self
    }

    /// Installs the process-wide spill authority captured and validated at
    /// server startup. Every physical spill store built from this statement
    /// receives the same immutable path, encryption, and quota policy.
    #[must_use]
    pub fn with_spill_storage(mut self, storage: Arc<SpillStorage>) -> Self {
        self.memory.get_mut().set_spill_storage(storage);
        self
    }

    /// Initial capacity and maximum rows for this statement's ordinary executors.
    #[must_use]
    pub fn executor_chunk_sizes(&self) -> (usize, usize) {
        (
            self.executor_chunk_sizes.init,
            self.executor_chunk_sizes.max,
        )
    }

    /// This statement's memory budget; see [`StatementMemory`].
    #[must_use]
    pub fn statement_memory(&self) -> StatementMemory {
        self.memory.get().clone()
    }

    /// The statement whose trackers an EXPLAIN reads operator memory and disk
    /// from: the explained plan's statement, which is this one unless set by
    /// [`Self::with_explain_target_memory`].
    #[must_use]
    pub fn explain_statement_memory(&self) -> StatementMemory {
        self.explain_target_memory
            .clone()
            .unwrap_or_else(|| self.memory.get().clone())
    }

    /// Attaches the complete session SQL mode that Go persists in DDL jobs.
    #[must_use]
    pub fn with_ddl_sql_mode(mut self, sql_mode: i64) -> Self {
        self.ddl_sql_mode = sql_mode;
        self
    }

    /// Go `runWithSystemSession`'s context as `tryFillViewColumnType` builds a
    /// view in it: a pooled system session, whose `SessionVars.SQLMode` is the
    /// zero `mysql.ModeNone` whatever the statement's own `sql_mode` -- no
    /// strictness, no ONLY_FULL_GROUP_BY, no scanner flags, and the parser
    /// switches of a fresh session (`tidb_enable_window_function` on,
    /// utf8mb4). Captured: the Go oracle describes a view whose body is 1055
    /// or 8123 in the session, or whose window call the session's
    /// `tidb_enable_window_function = 0` refuses.
    #[must_use]
    pub fn for_system_session(&self) -> Self {
        self.clone()
            .with_ddl_sql_mode(0)
            .with_sql_mode(tidb_lexer::SqlMode::default())
            .with_strict(false)
            .with_only_full_group_by(false)
            .with_parser_config(tidb_parser::ParserConfig::default())
    }

    /// Captures the original DDL text that Go stores in `model.Job.Query`.
    #[must_use]
    pub fn with_ddl_query(mut self, query: impl Into<String>) -> Self {
        self.ddl_query = query.into();
        self
    }

    /// Rewrites the running DDL job's query (Go's INTERVAL sugar rewrite).
    pub fn rewrite_ddl_job_query(&self, original: String, replacement: String) {
        *self
            .ddl_query_rewrite
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some((original, replacement));
    }

    /// Records Go `setHypoTiFlashReplica` for the session to apply.
    pub fn set_hypo_tiflash_replica(&self, schema: &str, table: &str, add: bool) {
        self.hypo_tiflash_replica_writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((schema.to_owned(), table.to_owned(), add));
    }

    /// Go `addHypoIndexIntoCtx`.
    pub fn add_hypo_index(
        &self,
        schema: &str,
        table: &str,
        index: tidb_model::index::IndexInfo,
        hidden_columns: Vec<tidb_model::ColumnInfo>,
    ) -> Result<(), tidb_terror::MysqlError> {
        self.with_hypo_index_writes(|indexes| indexes.add(schema, table, index, hidden_columns))
    }

    /// Go `dropHypoIndexFromCtx`.
    pub fn drop_hypo_index_from_ctx(
        &self,
        schema: &str,
        table: &str,
        index: &str,
        if_exists: bool,
    ) -> Result<(), tidb_terror::MysqlError> {
        self.with_hypo_index_writes(|indexes| indexes.remove(schema, table, index, if_exists))
    }

    fn with_hypo_index_writes<T>(
        &self,
        write: impl FnOnce(&mut tidb_variable::hypo_index::HypoIndexes) -> T,
    ) -> T {
        let mut writes = self
            .hypo_index_writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let indexes = writes.get_or_insert_with(|| {
            self.hypo_indexes
                .as_deref()
                .cloned()
                .unwrap_or_default()
        });
        write(indexes)
    }

    /// `SessionVars.HypoIndexes` as this statement's DDL left it, when the
    /// statement wrote it.
    pub fn take_hypo_indexes(&self) -> Option<tidb_variable::hypo_index::HypoIndexes> {
        self.hypo_index_writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// The hypothetical TiFlash replica changes this statement's DDL made.
    pub fn take_hypo_tiflash_replicas(&self) -> Vec<(String, String, bool)> {
        std::mem::take(
            &mut *self
                .hypo_tiflash_replica_writes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Go `context.WithValue(ctx, autoid.AllocatorRuntimeStatsCtxKey, stats)`
    /// for the writes that follow; `None` ends it.
    pub fn set_allocator_runtime_stats(&self, stats: Option<Arc<tidb_autoid::AllocatorRuntimeStats>>) {
        *self
            .allocator_runtime_stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = stats;
    }

    /// The query rewrite this statement's DDL recorded, if any.
    #[must_use]
    pub fn ddl_query_rewrite(&self) -> Option<(String, String)> {
        self.ddl_query_rewrite
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The statement's snapshot of Go `SessionVars.RangeMaxSize`.
    #[must_use]
    pub fn range_max_size(&self) -> i64 {
        self.range_max_size
    }

    /// The statement's snapshot of Go `SessionVars.RangeMaxCount`.
    #[must_use]
    pub fn range_max_count(&self) -> i64 {
        self.range_max_count
    }

    /// The scanner `sql_mode` flags for this statement's re-parses.
    #[must_use]
    pub fn sql_mode(&self) -> tidb_lexer::SqlMode {
        scanner_sql_mode(self.session_sql_mode())
    }

    /// The parser configuration for this statement's re-parses.
    #[must_use]
    pub fn parser_config(&self) -> tidb_parser::ParserConfig {
        self.parser_config
    }

    /// Go `sctx.GetStore()`'s regions: `SPLIT`, `SHOW TABLE REGIONS` and
    /// `TABLESAMPLE` read and cut them.
    #[must_use]
    pub fn region_store(&self) -> &Arc<dyn tidb_kv::region_map::RegionStore> {
        &self.handles.regions.0
    }

    /// The complete numeric SQL mode captured for a persisted DDL job.
    #[must_use]
    pub fn ddl_sql_mode(&self) -> i64 {
        self.ddl_sql_mode
    }

    /// Original DDL text for the persisted job envelope.
    #[must_use]
    pub fn ddl_query(&self) -> &str {
        &self.ddl_query
    }

    /// Go `SessionVars.EnableRowLevelChecksum` as read by `executor.AlterTable`.
    pub fn ddl_enable_row_level_checksum(&self) -> bool { self.ddl_enable_row_level_checksum }

    /// Go `SessionVars.EnableRowLevelChecksum` carried into DDL admission.
    pub fn with_ddl_enable_row_level_checksum(mut self, enabled: bool) -> Self {
        self.ddl_enable_row_level_checksum = enabled;
        self
    }

    /// CDC write-source identifier captured for a persisted DDL job.
    #[must_use]
    pub fn ddl_cdc_write_source(&self) -> u64 {
        self.ddl_cdc_write_source
    }

    /// Reorganization priority captured for ADD CHECK.
    #[must_use]
    pub fn ddl_reorg_priority(&self) -> i64 {
        self.ddl_reorg_priority
    }

    /// Connection identifier captured in Go `TraceInfo`.
    #[must_use]
    pub fn ddl_connection_id(&self) -> u64 {
        self.connection_id.unwrap_or(0)
    }

    /// Session alias captured in Go `TraceInfo`.
    #[must_use]
    pub fn ddl_session_alias(&self) -> &str {
        &self.ddl_session_alias
    }

    /// Whether executor filters use Go's vectorized expression path.
    pub fn enable_vectorized_expression(&self) -> bool {
        self.enable_vectorized_expression
    }

    /// Trace identifier captured in Go `TraceInfo`.
    #[must_use]
    pub fn ddl_trace_id(&self) -> &[u8] {
        &self.ddl_trace_id
    }

    /// The session settings Go `initJobReorgMetaFromVariables` copies into a
    /// reorganizing job's `ReorgMeta`.
    #[must_use]
    pub fn ddl_reorg_vars(&self) -> &DdlReorgVars {
        static DEFAULT: std::sync::LazyLock<DdlReorgVars> = std::sync::LazyLock::new(DdlReorgVars::default);
        self.ddl_reorg_vars.as_deref().unwrap_or(&DEFAULT)
    }

    /// Captures [`Self::ddl_reorg_vars`].
    #[must_use]
    pub fn with_ddl_reorg_vars(mut self, vars: DdlReorgVars) -> Self {
        self.ddl_reorg_vars = Some(Box::new(vars));
        self
    }

    /// Whether subtraction must use a signed result domain.
    #[must_use]
    pub fn no_unsigned_subtraction(&self) -> bool {
        self.session_sql_mode().has_no_unsigned_subtraction_mode()
    }

    /// The statement snapshot of `div_precision_increment`.
    #[must_use]
    pub fn div_precision_increment(&self) -> u32 {
        self.div_precision_increment
    }

    /// Statement snapshot of `tidb_enable_pipelined_window_function`.
    pub fn enable_pipelined_window_exec(&self) -> bool {
        self.enable_pipelined_window_exec
    }

    /// The implicit `LIKE` escape for expressions built in this statement.
    #[must_use]
    pub fn like_default_escape(&self) -> u8 {
        self.like_default_escape
    }

    /// The raw `tidb_default_string_match_selectivity` statement snapshot.
    #[must_use]
    pub fn default_string_match_selectivity(&self) -> f64 {
        self.default_string_match_selectivity
    }

    /// Go `SessionVars.SelectivityFactor` captured for this statement.
    #[must_use]
    pub fn selectivity_factor(&self) -> f64 {
        self.selectivity_factor
    }

    /// Go `SessionVars.GetEnablePseudoForOutdatedStats`.
    #[must_use]
    pub fn enable_pseudo_for_outdated_stats(&self) -> bool {
        self.enable_pseudo_for_outdated_stats
    }

    /// The statement's snapshot of Go `SessionVars.StatsLoadSyncWait`, in milliseconds.
    #[must_use]
    pub fn stats_load_sync_wait_ms(&self) -> u64 {
        self.stats_load_sync_wait_ms
    }

    /// Go `vardef.StatsLoadPseudoTimeout`.
    #[must_use]
    pub fn stats_load_pseudo_timeout(&self) -> bool {
        self.stats_load_pseudo_timeout
    }

    /// The statement's snapshot of Go `SessionVars.OptIndexPruneThreshold`.
    #[must_use]
    pub fn opt_index_prune_threshold(&self) -> i32 {
        self.opt_index_prune_threshold
    }

    /// Returns `@@tidb_opt_prefix_index_single_scan`.
    #[must_use]
    pub fn opt_prefix_index_single_scan(&self) -> bool {
        self.opt_prefix_index_single_scan
    }

    /// Go `SessionVars.GetAllowPreferRangeScan()`.
    #[must_use]
    pub fn allow_prefer_range_scan(&self) -> bool {
        self.prefer_range_scan
    }

    /// Returns `@@tidb_opt_always_keep_join_key`.
    pub fn always_keep_join_key(&self) -> bool {
        self.always_keep_join_key
    }

    /// Returns `@@tidb_enable_unsafe_substitute`.
    pub fn enable_unsafe_substitute(&self) -> bool {
        self.enable_unsafe_substitute
    }

    /// Returns `@@tidb_opt_force_inline_cte`.
    pub fn enable_force_inline_cte(&self) -> bool {
        self.enable_force_inline_cte
    }

    /// Returns `@@tidb_opt_enable_mpp_shared_cte_execution`.
    pub fn enable_mpp_shared_cte_execution(&self) -> bool {
        self.enable_mpp_shared_cte_execution
    }

    /// Whether the statement is planned without the preprocessor's CTE
    /// consumer counts.
    #[must_use]
    pub fn skip_cte_consumer_counts(&self) -> bool {
        self.skip_cte_consumer_counts
    }

    /// Returns `@@tidb_opt_enable_semi_join_rewrite`.
    pub fn enable_semi_join_rewrite(&self) -> bool {
        self.enable_semi_join_rewrite
    }

    /// Go `SessionVars.EnableCorrelateSubquery`.
    #[must_use]
    pub fn enable_correlate_subquery(&self) -> bool {
        self.enable_correlate_subquery
    }

    /// Returns `@@tidb_opt_enable_alternative_logical_plans`
    /// (Go `SessionVars.EnableAlternativeLogicalPlans`).
    pub fn enable_alternative_logical_plans(&self) -> bool {
        self.enable_alternative_logical_plans
    }

    /// Returns Go `SessionVars.ExplainNonEvaledSubQuery`.
    pub fn explain_non_evaled_sub_query(&self) -> bool {
        self.explain_non_evaled_sub_query
    }

    /// Returns Go `SessionVars.GetAllowInSubqToJoinAndAgg()`.
    pub fn allow_in_subq_to_join_and_agg(&self) -> bool {
        self.allow_in_subq_to_join_and_agg
    }

    /// Returns `@@tidb_opt_enable_no_decorrelate_in_select`.
    pub fn enable_no_decorrelate_in_select(&self) -> bool {
        self.enable_no_decorrelate_in_select
    }

    /// The statement's snapshot of Go `SessionVars.EnableRedactLog`.
    #[must_use]
    pub fn enable_redact_log(&self) -> &str {
        &self.enable_redact_log
    }


    /// Returns `@@tidb_opt_skew_distinct_agg`.
    pub fn enable_skew_distinct_agg(&self) -> bool {
        self.enable_skew_distinct_agg
    }

    /// Go caps synchronous statistics loading by `max_execution_time` when
    /// that statement limit is non-zero.
    #[must_use]
    pub fn stats_load_wait_ms(&self) -> u64 {
        if self.max_execution_time_ms > 0
            && self.max_execution_time_ms < self.stats_load_sync_wait_ms
        {
            self.max_execution_time_ms
        } else {
            self.stats_load_sync_wait_ms
        }
    }

    /// Records Go `StmtCtx.IsSyncStatsFailed`.
    pub fn report_sync_stats_failed(&self) {
        self.sync_stats_failed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// The session's planning-phase clocks (Go `SessionVars`'
    /// `RewritePhaseInfo` and `DurationOptimizer`).
    #[must_use]
    pub fn phase_durations(&self) -> &tidb_variable::phase_durations::SessionPhaseDurations {
        &self.handles.phase_durations
    }

    /// The session's SQL CPU usages (Go `SessionVars.SQLCPUUsages`).
    #[must_use]
    pub fn sql_cpu_usages(&self) -> Option<&Arc<tidb_ppcpuusage::SqlCpuUsages>> {
        self.handles.sql_cpu_usages.as_ref()
    }

    /// Go `buildDataSource`: `StmtCtx.IsTiFlash.Store(true)`.
    pub fn mark_is_tiflash(&self) {
        self.is_tiflash.store(true, Ordering::Relaxed);
    }

    /// Go `StmtCtx.IsSyncStatsFailed`.
    #[must_use]
    pub fn sync_stats_failed(&self) -> bool {
        self.sync_stats_failed
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Records Go `StmtCtx.OperatorNum`.
    pub fn set_operator_num(&self, count: u64) {
        self.operator_num.store(count, Ordering::Relaxed);
    }

    /// Go `StmtCtx.OperatorNum`.
    #[must_use]
    pub fn operator_num(&self) -> u64 {
        self.operator_num.load(Ordering::Relaxed)
    }

    /// Returns the statement-local index-usage collector, when enabled.
    #[must_use]
    pub fn index_usage_collector(
        &self,
    ) -> Option<&Arc<tidb_stats_handle_usage_indexusage::StmtIndexUsageCollector>> {
        self.index_usage_collector.as_ref()
    }

    /// Returns Go `StmtCtx.RuntimeStatsColl`'s executor-stat source, when
    /// statement execution-info collection is enabled.
    #[must_use]
    pub fn executor_runtime_stats_source(
        &self,
    ) -> Option<&Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>> {
        self.executor_runtime_stats_source.as_ref()
    }

    /// Go `execdetails.RUV2MetricsFromContext`: the statement's RU v2
    /// metrics, when the statement records them.
    #[must_use]
    pub fn ruv2_metrics(&self) -> Option<&Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>> {
        self.ruv2_metrics.as_ref()
    }

    /// Go `initStats`' `GetUsedStatsInfo(true).RecordUsedInfo(...)`: the
    /// table statistics a data source was planned with. Like Go's
    /// `sync.Map.Store`, a later source over the same physical table replaces
    /// the entry, item statuses included.
    pub fn record_used_stats_info(
        &self,
        physical_table_id: i64,
        name: String,
        version: u64,
        realtime_count: i64,
        modify_count: i64,
    ) {
        self.used_stats_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                physical_table_id,
                Arc::new(Mutex::new(tidb_stmtctx::used_stats::UsedStatsInfoForTable {
                    name,
                    version,
                    realtime_count,
                    modify_count,
                    ..tidb_stmtctx::used_stats::UsedStatsInfoForTable::default()
                })),
            );
    }

    /// Records one non-full-load statistics item, matching Go's
    /// `recordUsedItemStatsStatus` statement-local ledger.
    pub fn record_used_stats_status(
        &self,
        physical_table_id: i64,
        table_name: &str,
        version: u64,
        realtime_count: i64,
        modify_count: i64,
        item_id: i64,
        is_index: bool,
        status: &str,
    ) {
        if physical_table_id <= 0 || item_id <= 0 {
            return;
        }
        let mut used_stats = self
            .used_stats_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = used_stats.entry(physical_table_id).or_insert_with(|| {
            Arc::new(Mutex::new(tidb_stmtctx::used_stats::UsedStatsInfoForTable {
                name: table_name.to_owned(),
                version,
                realtime_count,
                modify_count,
                ..tidb_stmtctx::used_stats::UsedStatsInfoForTable::default()
            }))
        });
        let mut entry = entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let statuses = if is_index {
            &mut entry.index_stats_load_status
        } else {
            &mut entry.column_stats_load_status
        };
        statuses.insert(item_id, status.to_owned());
    }

    /// Returns the statuses Go attaches to a physical table's scan plan.
    #[must_use]
    pub fn used_stats_info(
        &self,
        physical_table_id: i64,
    ) -> Option<tidb_stmtctx::used_stats::UsedStatsInfoForTable> {
        self.used_stats_info_shared(physical_table_id)
            .map(|entry| entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone())
    }

    /// Go `GetUsedStatsInfo(false).GetUsedInfo(physicalTableID)`: the
    /// entry itself, which a scan keeps (`UsedStatsInfo`).
    #[must_use]
    pub fn used_stats_info_shared(
        &self,
        physical_table_id: i64,
    ) -> Option<tidb_stmtctx::used_stats::SharedUsedStatsInfo> {
        self.used_stats_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&physical_table_id)
            .cloned()
    }

    /// Go `session.UpdateColStatsUsage`: all items from one planning pass get
    /// the same timestamp before the session collector is unlocked.
    pub fn update_col_stats_usage(&self, items: impl IntoIterator<Item = tidb_model::TableItemID>) {
        let Some(usage) = &self.column_stats_usage else {
            return;
        };
        usage(&mut items.into_iter());
    }

    /// Go `TransactionContext.UpdateDeltaForTable`.
    pub fn update_delta_for_table(&self, physical_table_id: i64, delta: i64, count: i64) {
        if let Some(table_delta) = &self.table_delta {
            table_delta.update(physical_table_id, delta, count);
        }
    }

    /// Whether Go's plan-replayer table-statistics capture is enabled.
    #[must_use]
    pub fn plan_replayer_capture_enabled(&self) -> bool {
        self.plan_replayer_capture_enabled
    }

    /// Go `recordTableRuntimeStats`: retain one entry for every visited
    /// logical table, including `None` when the table has no loaded stats.
    pub fn record_table_runtime_stats(
        &self,
        table_ids: impl IntoIterator<Item = i64>,
        mut get: impl FnMut(i64) -> Option<RuntimeTableStats>,
    ) {
        if !self.plan_replayer_capture_enabled {
            return;
        }
        let mut captured = self
            .table_runtime_statistics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        captured.extend(
            table_ids
                .into_iter()
                .map(|table_id| (table_id, get(table_id))),
        );
    }

    /// Snapshot of Go `StmtCtx.TableStats` for plan-replayer dumping.
    #[must_use]
    pub fn table_runtime_statistics_any(
        &self,
    ) -> HashMap<i64, Option<RuntimeTableStats>> {
        self.table_runtime_statistics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn install_pending_statistics_load_any(
        &self,
        receivers: Box<dyn std::any::Any + Send>,
        items: Vec<tidb_model::StatsLoadItem>,
        timeout: std::time::Duration,
    ) {
        *self
            .pending_statistics_load
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(PendingStatisticsLoad {
            receivers,
            items,
            timeout,
            started: std::time::Instant::now(),
        });
    }

    pub fn take_pending_statistics_load_any(&self) -> Option<PendingStatisticsLoad> {
        self.pending_statistics_load
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn statement_range_fallback(&self) -> &StatementRangeFallback {
        self.range_fallback.get_or_init(|| {
            let warnings = Arc::new(PlannerWarningAppender {
                warnings: Arc::clone(&self.warnings),
            });
            let tracker = Arc::new(tidb_context::PlanCacheTracker::new(warnings.clone()));
            let handler =
                tidb_context::RangeFallbackHandler::new(Arc::clone(&tracker), warnings);
            StatementRangeFallback {
                tracker,
                handler,
                cache_started: AtomicBool::new(false),
            }
        })
    }

    /// Marks a statement planned for the non-prepared plan cache, Go's
    /// `SetCacheType(SessionNonPrepared)`: a skip reason warns only under
    /// EXPLAIN FORMAT = 'plan_cache' (see
    /// [`Self::with_always_warn_skip_plan_cache`]).
    #[must_use]
    pub fn with_non_prepared_plan_cache(mut self) -> Self {
        self.non_prepared_plan_cache = true;
        self
    }

    /// Go `SetAlwaysWarnSkipCache(true)`, which EXPLAIN FORMAT = 'plan_cache'
    /// sets so its non-prepared skip reasons warn.
    #[must_use]
    pub fn with_always_warn_skip_plan_cache(mut self) -> Self {
        self.always_warn_skip_plan_cache = true;
        self
    }

    pub fn start_prepared_range_tracking(&self) {
        let state = self.statement_range_fallback();
        if !state.cache_started.swap(true, Ordering::AcqRel) {
            state
                .tracker
                .set_cache_type(if self.non_prepared_plan_cache {
                    tidb_context::PlanCacheType::SessionNonPrepared
                } else {
                    tidb_context::PlanCacheType::SessionPrepared
                });
            state
                .tracker
                .set_always_warn_skip_cache(self.always_warn_skip_plan_cache);
            state.tracker.set_force_plan_cache(
                self.optimizer_fix_control
                    .get_bool_with_default(tidb_fixcontrol::FIX_49736, false),
            );
            state.tracker.enable_plan_cache();
        }
    }

    pub fn range_fallback_handler(&self) -> &tidb_context::RangeFallbackHandler {
        &self.statement_range_fallback().handler
    }

    /// Go `StmtCtx.SetSkipPlanCache`: the first reason is kept, and while
    /// the statement is planned for a plan cache the tracker refuses the
    /// cache and warns as Go's does ("skip prepared plan-cache: <reason>").
    pub fn set_skip_plan_cache(&self, reason: impl Into<String>) {
        let reason = reason.into();
        if let Some(state) = self.range_fallback.get() {
            if state.cache_started.load(Ordering::Acquire) {
                state.tracker.set_skip_plan_cache(&reason);
                // Go `warnSkipPlanCache` records the tracker's reason.
                let unqualified = state.tracker.plan_cache_unqualified();
                if let (Some(cell), false) = (&self.handles.plan_cache_unqualified, unqualified.is_empty()) {
                    let mut cell = cell.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    if cell.is_empty() {
                        *cell = unqualified;
                    }
                }
                // Go's `StatementContext` is its `PlanCacheTracker`: the
                // tracker's answer is the statement's, and under a forced
                // plan cache (`Fix49736`) it only warns.
                return;
            }
        }
        let mut current = self
            .skip_plan_cache_reason
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if current.is_none() {
            *current = Some(reason);
        }
    }

    /// Go `StatementContext.ResetAlternativeLogicalPlanSignals`, with the plan
    /// builder's marks a fresh round starts without.
    pub fn reset_alternative_logical_plan_signals(&self) {
        let signals = &self.alternative_logical_plan_signals;
        for signal in [
            &signals.decorrelated_apply,
            &signals.same_order_index_join,
            &signals.order_aware_join_reorder,
            &signals.fts_like_fallback,
            &signals.has_predicate_context_match,
            &signals.prefer_correlate,
            &signals.semi_join_rewrite,
            &signals.mixed_storage_engines,
            &signals.missing_tiflash_path,
            &signals.has_store_type_hint,
        ] {
            signal.store(false, Ordering::Release);
        }
        signals
            .greedy_output_rows
            .store(tidb_exprctx::context::AlternativeRoundState::NONE, Ordering::Release);
        self.reset_alternative_logical_plan_marks();
    }

    /// The statement's alternative-logical-plan signals.
    #[must_use]
    pub fn alternative_logical_plan_signals(&self) -> &tidb_exprctx::context::AlternativeLogicalPlanSignals {
        &self.alternative_logical_plan_signals
    }

    /// Go `PlanBuilder.Init` for the marks one round's build leaves.
    pub fn reset_alternative_logical_plan_marks(&self) {
        let signals = &self.alternative_logical_plan_signals;
        signals.predicate_match.store(false, Ordering::Release);
        signals.non_viable_fts_match.store(false, Ordering::Release);
    }

    /// Go `saveLogicalPlanBuildCtx`: the statement state a logical plan
    /// build writes and an alternative round builds again.
    #[must_use]
    pub fn save_logical_plan_build_ctx(&self) -> LogicalPlanBuildState {
        LogicalPlanBuildState {
            warnings: self.warning_count(),
            extra_warnings: self
                .extra_warnings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len(),
            tracker: self.range_fallback.get().map(|state| state.tracker.save()),
            skip_plan_cache_reason: self
                .skip_plan_cache_reason
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
            plan_cache_unqualified: self.handles.plan_cache_unqualified.as_ref().map(|cell| {
                cell.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            }),
            ignore_calc_found_rows: self.ignore_calc_found_rows(),
        }
    }

    /// Go `restoreLogicalPlanBuildCtx`.
    pub fn restore_logical_plan_build_ctx(&self, saved: &LogicalPlanBuildState) {
        self.truncate_warnings(saved.warnings);
        self.0.shared.set_ignore_calc_found_rows(saved.ignore_calc_found_rows);
        self.extra_warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .truncate(saved.extra_warnings);
        if let (Some(state), Some(tracker)) = (self.range_fallback.get(), &saved.tracker) {
            let (use_cache, cache_type, unqualified, force, always_warn) = tracker.clone();
            state
                .tracker
                .restore(use_cache, cache_type, unqualified, force, always_warn);
        }
        *self
            .skip_plan_cache_reason
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = saved.skip_plan_cache_reason.clone();
        if let (Some(cell), Some(unqualified)) =
            (&self.handles.plan_cache_unqualified, &saved.plan_cache_unqualified)
        {
            cell.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone_from(unqualified);
        }
    }

    /// Whether this statement must not publish a prepared-plan cache entry.
    #[must_use]
    pub fn skip_plan_cache(&self) -> bool {
        if self.range_fallback.get().is_some_and(|state| {
            state.cache_started.load(Ordering::Acquire) && !state.tracker.use_cache()
        }) {
            return true;
        }
        self.skip_plan_cache_reason
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    }

    /// Go's sequence builtins ask `RequestVerification` after resolving the
    /// sequence (`builtin_info.go:1551/1624/1691`): INSERT for `NEXTVAL` and
    /// `SETVAL`, SELECT for `LASTVAL`.
    /// Go `TableLockReadContext`: the table locks this session holds, which
    /// a foreign-key cascade's `CheckTableLock` reads; `None` with table
    /// locks disabled (`enable-table-lock`).
    pub fn locked_tables(&self) -> Option<&LockedTables> {
        self.locked_tables.as_ref()
    }

    /// The session's lock set (Go `TableLockContext`), when the statement
    /// runs in a session.
    pub fn table_lock_context(&self) -> Option<&SessionTableLocks> {
        self.table_lock_context.as_ref()
    }

    /// Go `SessionVars.User`, as `user@host`.
    pub fn login_user_name(&self) -> Option<&str> {
        self.login_user.as_deref()
    }

    /// Go `SessionVars.User.String()` (the current user).
    pub fn current_user_name(&self) -> Option<&str> {
        self.current_user.as_deref()
    }

    /// The privilege answer the planner asks for a DEFINER view's definer.
    /// Go `privilege.HasExplicitReplicaWriterAdmin` (`None`) or
    /// `privilege.CanWriteReadOnlySchema(database)` (bf712cf67f6).
    #[must_use]
    pub fn can_write_read_only_schema(&self, database: Option<&str>) -> bool {
        self.schema_read_only_write
            .as_ref()
            .is_some_and(|check| check(database))
    }

    /// The statement's answer to `sequenceOperator.checkReadOnly`'s flag
    /// check (bf712cf67f6).
    ///
    /// # Errors
    ///
    /// `ErrSchemaInReadOnlyMode` for a read-only database the session may
    /// not write.
    pub fn check_sequence_read_only(&self, database: &str) -> Result<(), tidb_terror::TerrorError> {
        self.sequence_read_only_check.as_ref().map_or(Ok(()), |check| check(database))
    }

    pub fn view_definer_privilege(&self) -> Option<&ViewDefinerPrivilegeCheck> {
        self.view_definer_privilege.as_ref()
    }

    /// The privilege answer the planner asks for the session's own account.
    pub fn session_privilege(&self) -> Option<&SessionPrivilegeCheck> {
        self.session_privilege.as_ref()
    }

    /// Go `RequestDynamicVerification` for this session (see the field);
    /// `None` without a privilege manager.
    pub fn dynamic_privilege(&self) -> Option<&DynamicPrivilegeCheck> {
        self.dynamic_privilege.as_ref()
    }

    /// The statement's plan privilege check (see the field).
    pub fn plan_privilege_check_any(&self) -> Option<&Arc<dyn std::any::Any + Send + Sync>> {
        self.plan_privilege_check.as_ref()
    }

    /// Installs the statement's plan privilege check (see the field).
    #[must_use]
    pub fn with_plan_privilege_check_any(
        mut self,
        check: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Self {
        self.plan_privilege_check = check;
        self
    }

    /// The statement's table not in `TableModeNormal` (see the field).
    pub fn protected_table_mode(&self) -> Option<&(String, tidb_model::TableMode)> {
        self.protected_table_mode.as_ref()
    }

    /// Installs the statement's table not in `TableModeNormal` (see the
    /// field).
    #[must_use]
    pub fn with_protected_table_mode(
        mut self,
        table: Option<(String, tidb_model::TableMode)>,
    ) -> Self {
        self.protected_table_mode = table;
        self
    }

    /// Where the planner records the tables this statement locks.
    pub fn mdl_related_table(&self) -> Option<&MdlRelatedTableRecorder> {
        self.mdl_related_table.as_ref()
    }

    /// Where the planner records the statement's `RelatedTableIDs`.
    pub fn related_table_ids(&self) -> Option<&MdlRelatedTableRecorder> {
        self.handles.related_table_ids.as_ref()
    }

    /// The connection charset/collation used while building expressions.
    #[must_use]
    pub fn connection_charset_info(&self) -> (&str, &str) {
        (&self.connection_charset, &self.connection_collation)
    }

    /// The statement's snapshot of Go `SessionVars.DefaultCollationForUTF8MB4`.
    #[must_use]
    pub fn default_collation_for_utf8mb4(&self) -> &str {
        &self.default_collation_for_utf8mb4
    }

    /// The authenticated account used for `CURRENT_USER()`.
    #[must_use]
    pub fn authenticated_identity(&self) -> Option<(&str, &str)> {
        self.current_user.as_deref()?.split_once('@')
    }

    /// Re-parses this statement's own text under its `sql_mode`. Every entry
    /// point that takes SQL text as a string goes through here, so a scanner
    /// flag cannot be honored by one tier and dropped by the next.
    pub fn parse(&self, sql: &str) -> Result<tidb_ast::Stmt, tidb_terror::TerrorError> {
        tidb_parser::parse_with_sql_mode_and_config(sql, self.sql_mode(), self.parser_config)
            .map_err(|e| tidb_util::misc::syntax_error(format!("{e:?}")))
    }

    /// A context for a query, where Go always warns on a zero divisor and
    /// always warns on a truncating conversion -- `ResetContextOfStmt`'s
    /// `*ast.SelectStmt` arm writes `WithTruncateAsWarning(true)` as a
    /// literal, with no SQL mode input, so no mode can make a read fail.
    #[must_use]
    pub fn for_query() -> Self {
        Self::for_query_with_memory(StatementMemory::default())
    }

    /// Uses the session's statement trackers from construction onward. Go
    /// `ResetContextOfStmt` initializes these beneath the session roots;
    /// constructing and replacing standalone roots would only discard them.
    #[must_use]
    pub fn for_query_with_memory(memory: StatementMemory) -> Self {
        Self::for_query_with_session(memory, StmtContextSessionState::default())
    }

    /// Builds query state without constructing temporary session owners.
    #[must_use]
    pub fn for_query_with_session(
        memory: StatementMemory,
        session: StmtContextSessionState,
    ) -> Self {
        Self::new(
            ErrorLevel::Warn,
            ErrorLevel::Warn,
            true,
            false,
            memory,
            session,
        )
        .with_statement_class(StatementClass::Select)
    }

    /// The sequences this statement reaches: none without an attached
    /// snapshot.
    fn sequences(&self) -> &dyn SequenceSchema {
        self.sequences
            .as_deref()
            .unwrap_or(&tidb_util::misc::NoSequences)
    }

    /// Validates a sequence name without consuming or otherwise mutating its
    /// allocator. Go resolves sequence builtins while building the expression
    /// tree, before an executor can evaluate an earlier projection item.
    pub fn validate_sequence_path(&self, path: &[tidb_ast::Name]) -> Result<(), tidb_exprctx::EvalError> {
        self.resolve_sequence(path).map(|_| ())
    }

    /// Go `infoschema.GetSequenceByName`: the sequence `path` names, or the
    /// error Go reports for a missing sequence or another kind of object.
    fn resolve_sequence(&self, path: &[tidb_ast::Name]) -> Result<&dyn SequenceTable, tidb_exprctx::EvalError> {
        let sequences = self.sequences();
        let (database, name) = sequences.key(path);
        // Only a one- or two-part name reaches the lookup; any other names
        // nothing.
        let lookup: &dyn SequenceSchema = if sequences.schema_and_name(path).is_some() {
            sequences
        } else {
            &tidb_util::misc::NoSequences
        };
        let sequence = lookup
            .get_sequence_by_name(&database, &name)
            .map_err(sequence_error)?;
        // Go `preprocess.go:handleTableName`: resolving a sequence function
        // (`nextval`/`lastval`/`setval`) registers the sequence's table ID in
        // `RelatedTableIDs` and the transaction's MDL table set so concurrent
        // `DROP SEQUENCE` / `ALTER SEQUENCE` waits for the active transaction.
        let table_id = sequence.get_sequence_id();
        if let Some(recorder) = self.mdl_related_table() {
            recorder(table_id);
        }
        if let Some(recorder) = self.related_table_ids() {
            recorder(table_id);
        }
        Ok(sequence)
    }

    /// See [`StmtContext::with_cte_max_recursion_depth`].
    #[must_use]
    pub fn cte_max_recursion_depth(&self) -> u64 {
        self.cte_max_recursion_depth
    }

    /// The statement's snapshot of Go `SessionVars.IndexJoinMaxScanRowsRatio`.
    #[must_use]
    pub fn index_join_max_scan_rows_ratio(&self) -> f64 {
        self.index_join_max_scan_rows_ratio
    }

    /// The statement's snapshot of Go `SessionVars.OptOrderingIdxSelRatio`.
    #[must_use]
    pub fn opt_ordering_idx_sel_ratio(&self) -> f64 {
        self.ordering_index_selectivity_ratio
    }

    /// The statement's snapshot of Go `SessionVars.OptOrderingIdxSelThresh`.
    #[must_use]
    pub fn opt_ordering_idx_sel_thresh(&self) -> f64 {
        self.ordering_index_selectivity_threshold
    }

    /// The statement's snapshot of Go `SessionVars.AllowProjectionPushDown`.
    #[must_use]
    pub fn allow_projection_push_down(&self) -> bool {
        self.allow_projection_push_down
    }

    /// The statement's snapshot of Go `SessionVars.AllowDistinctAggPushDown`.
    #[must_use]
    pub fn allow_distinct_agg_push_down(&self) -> bool {
        self.allow_distinct_agg_push_down
    }

    /// Go master `SessionVars.EnableFullOuterJoin`.
    #[must_use]
    pub fn enable_full_outer_join(&self) -> bool {
        self.enable_full_outer_join
    }

    /// Go `SessionVars.EnableCascadesPlanner`.
    #[must_use]
    pub fn enable_cascades_planner(&self) -> bool {
        self.enable_cascades_planner
    }

    /// Go `SessionVars.IsPartialOrderedIndexForTopNEnabled`.
    #[must_use]
    pub fn is_partial_ordered_index_for_top_n_enabled(&self) -> bool {
        self.partial_ordered_index_for_topn
    }

    /// The statement's snapshot of Go `SessionVars.EnableINLJoinInnerMultiPattern`.
    #[must_use]
    pub fn enable_inl_join_inner_multi_pattern(&self) -> bool {
        self.enable_inl_join_inner_multi_pattern
    }

    /// Go `!SessionVars.DisableHashJoin` (`@@tidb_opt_enable_hash_join`).
    #[must_use]
    pub fn enable_hash_join(&self) -> bool {
        self.enable_hash_join
    }

    /// The statement's snapshot of Go `SessionVars.OptimizerEnableNAAJ`.
    #[must_use]
    pub fn optimizer_enable_naaj(&self) -> bool {
        self.enable_null_aware_anti_join
    }

    /// The statement's snapshot of Go `SessionVars.LimitPushDownThreshold`.
    #[must_use]
    pub fn limit_push_down_threshold(&self) -> u64 {
        self.limit_push_down_threshold
    }

    /// The statement's parsed optimizer-fix controls.
    #[must_use]
    pub fn optimizer_fix_control(&self) -> &tidb_fixcontrol::OptimizerFixControl {
        &self.optimizer_fix_control
    }

    /// The statement snapshot used by index-lookup pushdown planning.
    #[must_use]
    pub fn index_lookup_push_down_session(
        &self,
    ) -> IndexLookupPushDownSession {
        self.index_lookup_push_down_session
    }

    /// The statement's snapshot of Go `SessionVars.HypoIndexes`, when the session defined any.
    #[must_use]
    pub fn hypo_indexes(&self) -> Option<&tidb_variable::hypo_index::HypoIndexes> {
        self.hypo_indexes.as_deref()
    }

    /// The statement's snapshot of Go `SessionVars.HypoTiFlashReplicas`, when the session defined any.
    #[must_use]
    pub fn hypo_tiflash_replicas(&self) -> Option<&tidb_variable::hypo_index::HypoTiFlashReplicas> {
        self.hypo_tiflash_replicas.as_deref()
    }

    pub fn hypo_indexes_shared(&self) -> Option<Arc<tidb_variable::hypo_index::HypoIndexes>> {
        self.hypo_indexes.clone()
    }

    pub fn hypo_tiflash_replicas_shared(
        &self,
    ) -> Option<Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>> {
        self.hypo_tiflash_replicas.clone()
    }

    /// Returns the latest-domain index metadata captured for this statement.
    #[must_use]
    pub fn latest_info_schema(&self) -> Option<&LatestInfoSchema> {
        self.latest_info_schema.as_ref()
    }

    /// Resolved `tidb_executor_concurrency` for this statement.
    #[must_use]
    pub fn executor_concurrency(&self) -> usize {
        self.concurrency.executor
    }

    /// Go `SessionVars.IndexLookupConcurrency()`: the deprecated per-operator
    /// value resolved to `tidb_executor_concurrency` when unset.
    #[must_use]
    pub fn index_lookup_concurrency(&self) -> usize {
        let resolved = self.cost_session.index_lookup_concurrency;
        if resolved > 0.0 {
            resolved as usize
        } else {
            self.concurrency.executor
        }
    }

    /// Go `SessionVars.IndexLookupJoinConcurrency()`: the deprecated
    /// per-operator value resolved to `tidb_executor_concurrency` when unset.
    #[must_use]
    pub fn index_lookup_join_concurrency(&self) -> usize {
        let resolved = self.cost_session.index_lookup_join_concurrency;
        if resolved > 0.0 {
            resolved as usize
        } else {
            self.concurrency.executor
        }
    }

    /// Go `SessionVars.IndexJoinBatchSize`, the maximum outer batch size used
    /// by an index-lookup join.
    #[must_use]
    pub fn index_join_batch_size(&self) -> usize {
        self.cost_session.index_join_batch_size.max(1.0) as usize
    }

    /// Go `SessionVars.IndexLookupSize`, the maximum number of handles in one
    /// regular index double-read task.
    #[must_use]
    pub fn index_lookup_size(&self) -> usize {
        self.cost_session.index_lookup_size.max(1.0) as usize
    }

    /// Go `SessionVars.EnableAdaptiveLimitScan`.
    #[must_use]
    pub fn enable_adaptive_limit_scan(&self) -> bool {
        self.enable_adaptive_limit_scan
    }

    /// Go `SessionVars.ProjectionConcurrency()`: `tidb_projection_concurrency`
    /// when set, else `tidb_executor_concurrency` (the session resolves that
    /// fallback into the cost environment).
    #[must_use]
    pub fn projection_concurrency(&self) -> usize {
        let resolved = self.cost_session.projection_concurrency;
        if resolved > 0.0 {
            resolved as usize
        } else {
            self.concurrency.executor
        }
    }

    /// Go `SessionVars.HashAggPartialConcurrency()` and
    /// `HashAggFinalConcurrency()` for this statement.
    #[must_use]
    pub fn hashagg_concurrency(&self) -> (usize, usize) {
        (
            self.concurrency.hashagg_partial,
            self.concurrency.hashagg_final,
        )
    }

    /// The statement's snapshot of Go `SessionVars.TiDBOptJoinReorderThreshold`. Non-positive -- and `0`
    /// is the shipped default -- means the DP join-reorder solver never runs.
    #[must_use]
    pub fn tidb_opt_join_reorder_threshold(&self) -> i32 {
        self.join_reorder_threshold
    }

    /// The statement's snapshot of Go `SessionVars.AllowAggPushDown`.
    #[must_use]
    pub fn allow_agg_push_down(&self) -> bool {
        self.allow_agg_push_down
    }

    /// Returns Go `SessionVars.Enable3StageDistinctAgg`.
    #[must_use]
    pub fn enable_3_stage_distinct_agg(&self) -> bool {
        self.enable_3_stage_distinct_agg
    }

    /// Returns Go `SessionVars.Enable3StageMultiDistinctAgg`.
    #[must_use]
    pub fn enable_3_stage_multi_distinct_agg(&self) -> bool {
        self.enable_3_stage_multi_distinct_agg
    }

    /// Returns Go `SessionVars.TiFlashPreAggMode`.
    #[must_use]
    pub fn tiflash_pre_agg_mode(&self) -> &str {
        &self.tiflash_pre_agg_mode
    }

    /// Go `SessionVars.TiDBOptEnableAdvancedJoinReorder`. The advanced
    /// framework is enabled by default.
    #[must_use]
    pub fn tidb_opt_enable_advanced_join_reorder(&self) -> bool {
        self.advanced_join_reorder
    }

    /// Go `SessionVars.CartesianJoinOrderThreshold`.
    #[must_use]
    pub fn cartesian_join_order_threshold(&self) -> f64 {
        self.cartesian_join_order_threshold
    }

    /// The statement's snapshot of Go `SessionVars.EnableAdvancedJoinHint`.
    #[must_use]
    pub fn enable_advanced_join_hint(&self) -> bool {
        self.advanced_join_hint
    }

    /// The statement's snapshot of Go `SessionVars.TiDBOptJoinReorderThroughProj`. `OFF` is the shipped
    /// default, under which a `Projection` over a join is an atomic group
    /// leaf and the relations below it never join the group.
    #[must_use]
    pub fn tidb_opt_join_reorder_through_proj(&self) -> bool {
        self.join_reorder_through_proj
    }

    /// The statement's snapshot of Go `SessionVars.TiDBOptJoinReorderThroughSel`. `OFF` is the shipped
    /// default, under which a `LogicalSelection` between two joins is a
    /// barrier `extractJoinGroupImpl` stops at
    /// (`rule_join_reorder.go:67-80`), so the relations below it form their
    /// own group.
    #[must_use]
    pub fn tidb_opt_join_reorder_through_sel(&self) -> bool {
        self.join_reorder_through_sel
    }

    /// The statement's snapshot of Go `SessionVars.EnableOuterJoinReorder`, whose shipped default is ON
    /// (`vardef.DefTiDBEnableOuterJoinReorder = true`). OFF puts back the
    /// stop `extractJoinGroupImpl` spells right after its own list: "If the
    /// session var is set to off, we will still reject the outer joins."
    #[must_use]
    pub fn enable_outer_join_reorder(&self) -> bool {
        self.outer_join_reorder
    }

    /// The statement's snapshot of Go `SessionVars.AllowWriteRowID`.
    #[must_use]
    pub fn allow_write_row_id(&self) -> bool {
        self.allow_write_row_id
    }

    /// Go `StatementContext.ReadsMaskedColumn`.
    #[must_use]
    pub fn reads_masked_column(&self) -> bool {
        self.0.shared.reads_masked_column.load(Ordering::Acquire)
    }

    /// Go `StatementContext.RedactDiagnostics`.
    #[must_use]
    pub fn redact_diagnostics(&self) -> bool {
        self.0.shared.redact_diagnostics.load(Ordering::Acquire)
    }

    /// Go `SetRedactDiagnostics` (`masking_diagnostics.go`): the statement
    /// reads a column that a masking policy masks for the current session. It
    /// evaluates predicates and other internal expressions on the original
    /// values, so from now on the data values in its warnings and execution
    /// errors are redacted, and so are those in its plan.
    pub fn set_redact_diagnostics(&self) {
        self.0.shared.reads_masked_column.store(true, Ordering::Release);
        self.set_redact_txn_diagnostics();
        // Go `ExecuteStmt`: "Mark the transaction before the statement may
        // end it" (`TxnCtx.RedactDiagnostics = true` once compiled; the flag
        // is only set while the statement is planned).
        if let Some(txn) = self.0.shared.txn_redact_diagnostics.get() {
            txn.store(true, Ordering::Release);
        }
    }

    /// Go `StmtCtx.MaskingPolicyChecks = append(...)` of a check not yet
    /// recorded.
    pub fn record_masking_policy_check(&self, check: tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck) {
        let mut checks = self
            .0
            .shared
            .masking_policy_checks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !checks.contains(&check) {
            checks.push(check);
        }
    }

    /// Go `StmtCtx.MaskingPolicyChecks`, which a cached plan keeps.
    #[must_use]
    pub fn masking_policy_checks(&self) -> Vec<tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck> {
        self.0
            .shared
            .masking_policy_checks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The statement's transaction's `TxnCtx.RedactDiagnostics`; Go's
    /// `ExecuteStmt` starts a statement of a transaction that read a masked
    /// column with `SetRedactTxnDiagnostics()`.
    pub fn attach_txn_redact_diagnostics(&self, txn: Arc<AtomicBool>) {
        if txn.load(Ordering::Acquire) {
            self.set_redact_txn_diagnostics();
        }
        if self.reads_masked_column() {
            txn.store(true, Ordering::Release);
        }
        let _ = self.0.shared.txn_redact_diagnostics.set(txn);
    }

    /// Go `SetRedactTxnDiagnostics`: an earlier statement of the transaction
    /// reads a masked column, so the data values in this statement's warnings
    /// and execution errors are redacted (its plan holds none of them). Go
    /// installs the warning handler's redactor here; the handler of this
    /// context is [`Self::push_warning`], which reads the flag.
    pub fn set_redact_txn_diagnostics(&self) {
        self.0.shared.redact_diagnostics.store(true, Ordering::Release);
    }

    /// Go `RedactExecError`: the error to report for one the statement's
    /// execution raised, given its terror `code` (`None` for another error)
    /// and `message`. Unless the statement reads a masked column, it is kept.
    #[must_use]
    pub fn redact_exec_error(&self, code: Option<u16>, message: &str) -> tidb_stmtctx::masking_diagnostics::Redacted {
        if !self.redact_diagnostics() {
            return tidb_stmtctx::masking_diagnostics::Redacted::Keep;
        }
        tidb_stmtctx::masking_diagnostics::redact_masking_diagnostic(code, message, true)
    }

    /// Go `StatementContext.EvalWarnAppender()`'s `AppendWarning` /
    /// `AppendNote`: a warning raised by evaluating or converting values,
    /// redacted like an execution error when the statement reads a masked
    /// column.
    pub fn append_eval_warning(&self, warning: SqlWarn) {
        let warning = if self.redact_diagnostics() { redact_masking_warning(warning, true) } else { warning };
        self.push_warning(warning);
    }

    /// Go `StatementContext.SetIndexForce` (`stmtctx.go:1034`): the statement
    /// carries a hint-forced access path somewhere.
    pub fn set_index_force(&self) {
        self.0.index_force.store(true, Ordering::Release);
    }

    /// Go `StmtCtx.ReadFromTableCache = true`.
    pub fn set_read_from_table_cache(&self) {
        self.0.shared.set_read_from_table_cache(true);
    }

    /// Go `ExecStmt.PointGet` in place of `runStmt`: the statement took the
    /// short point-get path.
    pub fn set_short_point_get(&self) {
        self.0.shared.set_short_point_get(true);
    }

    /// Go `StmtCtx.IgnoreCalcFoundRows`.
    #[must_use]
    pub fn ignore_calc_found_rows(&self) -> bool {
        self.0.shared.ignore_calc_found_rows()
    }

    /// Go `StmtCtx.SetFoundRows`: the final row count after successful
    /// result consumption.
    pub fn set_found_rows(&self, rows: u64) {
        self.0.shared.set_found_rows(rows);
    }

    /// Go `StmtCtx.FoundRows()`, `None` before `SetFoundRows`.
    #[must_use]
    pub fn found_rows(&self) -> Option<u64> {
        self.0.shared.found_rows()
    }

    /// Go `ExecStmt.recordStatementRURootEOF`.
    pub fn record_statement_ru_root_eof(&self) {
        self.0.shared.record_statement_ru_root_eof();
    }

    /// Go `StmtCtx.IgnoreCalcFoundRows = true`.
    pub fn set_ignore_calc_found_rows(&self) {
        self.0.shared.set_ignore_calc_found_rows(true);
    }

    /// Go `StmtCtx.ReadFromTableCache`.
    #[must_use]
    pub fn read_from_table_cache(&self) -> bool {
        self.0.shared.read_from_table_cache()
    }

    /// Go `b.Ti` under `withStmtCtxLock`: the statement's telemetry, which
    /// its executor build writes.
    pub fn telemetry_info(&self) -> tidb_goruntime::sync::MutexGuard<'_, crate::telemetry_info::TelemetryInfo> {
        self.0
            .handles.telemetry_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `StatementContext.GetIndexForce` (`stmtctx.go:1011`).
    #[must_use]
    pub fn get_index_force(&self) -> bool {
        self.0.index_force.load(Ordering::Acquire)
    }

    /// The statement side of Go `ExecStmt.Exec` between `buildExecutor` and
    /// `openExecutor`: reports `ExecutorReady` and claims the once-only
    /// `beforeExecutorFirstRun` latch, which rebuilt pessimistic executors
    /// share. True when this call claimed it, so the caller fires the
    /// breakpoint (Go's `breakpoint.Inject` in `executor/adapter.go`).
    pub fn claim_before_executor_first_run(&self) -> bool {
        // A cluster pre-lock may have consumed the breakpoint latch already;
        // statement counters have their own once-only lifecycle.
        if let Some(hooks) = &self.statement_hooks {
            hooks.phase(StatementPhase::ExecutorReady);
        }
        !self.handles.before_executor_first_run.swap(true, Ordering::AcqRel)
    }

    /// The session's breakpoint hook (Go's `sctx.Value(breakpoint.NotifyBreakPointFuncKey)`).
    pub fn breakpoint_notify(&self) -> Option<&(dyn std::any::Any + Send + Sync)> {
        self.breakpoint_notify_func
            .as_ref()
            .map(|notify| notify as &(dyn std::any::Any + Send + Sync))
    }

    /// Go `StmtCtx.IsDDLJobInQueue.Store(in_queue)`, which the process list
    /// shows the min-start-TS reporter.
    pub fn set_ddl_job_in_queue(&self, in_queue: bool) {
        if let Some(sink) = &self.2 {
            sink.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_ddl_job_in_queue = in_queue;
        }
    }

    /// Publishes the fields derived from the retained physical tree before
    /// executor construction.
    /// The plan and collector statement RU reads at the finish (Go's
    /// `a.Plan` and `StmtCtx.RuntimeStatsColl`) of a statement that publishes
    /// no physical plan, such as ANALYZE.
    pub fn record_statement_ru_plan(&self, plan: tidb_stmtctx::StoredPlan, runtime_stats_coll: Option<tidb_stmtctx::StoredPlan>) {
        if let Some(sink) = &self.2 {
            let mut cell = sink.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            cell.stmt_plan = Some(plan);
            cell.stmt_runtime_stats_coll = runtime_stats_coll;
        }
    }

    pub fn publish_process_plan_info(&self, mut plan: ProcessPlanInfo) {
        if let Some(sink) = &self.2 {
            let mut cell = sink
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Go `SetProcessInfo`: a statement without a plan (a binary
            // protocol EXECUTE's `currentPlan` is nil) keeps the last valid
            // plan, its brief binary plan and its `RuntimeStatsColl`, so
            // `EXPLAIN FOR CONNECTION` can still query it.
            if plan.plan.is_none()
                && cell.previous_plan.is_some()
                && !cell.previous_brief_binary_plan.is_empty()
            {
                plan.plan = cell.previous_plan.clone();
                plan.brief_binary_plan = cell.previous_brief_binary_plan.clone();
                plan.runtime_stats_coll = cell.previous_runtime_stats_coll.clone();
                plan.in_execute = cell.previous_in_execute;
                plan.plan_retained = true;
            }
            *cell = plan;
        }
    }

    /// The first half of publishing a statement's process info (Go `optimize`
    /// returning its plan): closes the optimizer duration, and when this
    /// statement publishes process info at all, notifies the phase observer and
    /// returns the instant execution is timed from. `None` when nothing is
    /// published.
    pub fn begin_physical_process_info(
        &self,
    ) -> Option<(std::time::Instant, chrono::DateTime<chrono::Utc>)> {
        // Go `optimize` returns its plan here: `DurationOptimizer.Total`.
        self.handles.phase_durations.finish_optimize();
        if self.2.is_none() {
            return None;
        }
        if let Some(hooks) = &self.statement_hooks {
            hooks.phase(StatementPhase::PlanReady);
        }
        // Go records the start before `buildExecutor`, so the timeout covers
        // executor construction and TSO waits but not planning.
        Some((std::time::Instant::now(), chrono::Utc::now()))
    }

    /// The cache entry's normalized plan and digest, filled by the first
    /// execution that publishes them.
    #[must_use]
    pub fn with_cached_plan_digest(
        mut self,
        digest: Arc<std::sync::OnceLock<(String, String)>>,
    ) -> Self {
        self.cached_plan_digest = Some(digest);
        self
    }

    /// This context without its process-info sink: what a value the
    /// process info itself keeps (its lazy plan source) plans under, so the
    /// two do not own each other.
    #[must_use]
    pub fn without_process_plan_info(mut self) -> Self {
        self.2 = None;
        self
    }

    /// Installs the current session's process-plan publication cell.
    #[must_use]
    pub fn with_process_plan_info_sink(mut self, sink: Arc<Mutex<ProcessPlanInfo>>) -> Self {
        self.2 = Some(sink);
        self
    }

    /// The cached plan's normalized form and digest, when this statement
    /// runs a cached plan.
    #[must_use]
    pub fn cached_plan_digest(&self) -> Option<&std::sync::OnceLock<(String, String)>> {
        self.cached_plan_digest.as_deref().or_else(|| self.shared.plan_digest().map(|digest| &**digest))
    }

    /// The planner's cost-model-v2 snapshot, when one is attached.
    #[must_use]
    pub fn optimizer_cost_env_any(&self) -> Option<&Arc<dyn std::any::Any + Send + Sync>> {
        self.optimizer_cost_env.as_ref()
    }

    /// The cost environment's session values this context reads.
    #[must_use]
    pub fn cost_session(&self) -> CostSessionValues {
        self.cost_session
    }

    /// Whether this statement renders the brief binary plan with its process
    /// info.
    #[must_use]
    pub fn publishes_brief_binary_plan(&self) -> bool {
        self.publish_brief_binary_plan
    }

    /// Whether this statement is a text `EXECUTE` (see [`Self::with_in_execute`]).
    #[must_use]
    pub fn in_execute(&self) -> bool {
        self.in_execute
    }

    /// Go `StatementContext.GetPlan()` unwrapped to its physical plan, once the
    /// statement published it.
    #[must_use]
    pub fn stmt_plan(&self) -> Option<tidb_stmtctx::StoredPlan> {
        self.2
            .as_ref()?
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stmt_plan
            .clone()
    }

    /// The second half: stamps the rendered `plan` with the statement's own
    /// state and publishes it.
    pub fn finish_physical_process_info(
        &self,
        mut plan: ProcessPlanInfo,
        execution_started: Option<(std::time::Instant, chrono::DateTime<chrono::Utc>)>,
    ) {
        plan.max_execution_time = self.statement_max_execution_time_ms();
        plan.execution_started = execution_started;
        // Go's slow log reads `StmtCtx.GetUsedStatsInfo(false)` and
        // `StmtCtx.IsSyncStatsFailed` after execution; planning is what
        // records both, and rendering the plan above is the last step that
        // can add a used-statistics status.
        plan.used_stats = tidb_stmtctx::process_plan::UsedStatsSource::new(Arc::clone(&self.used_stats_info));
        plan.is_sync_stats_failed = self.sync_stats_failed();
        plan.is_tiflash = self.is_tiflash.load(Ordering::Relaxed);
        plan.runaway_rule_kill_action = self.runaway_rule_kill_action();
        self.publish_process_plan_info(plan);
    }

    /// The statistics handle this statement plans from.
    #[must_use]
    pub fn stats_handle_any(&self) -> Option<&Arc<dyn std::any::Any + Send + Sync>> {
        self.handles.stats_handle.as_ref()
    }

    /// The published `mysql.expr_pushdown_blacklist`.
    #[must_use]
    pub fn expr_pushdown_blacklist(&self) -> &std::collections::HashMap<String, u32> {
        &self.expr_pushdown_blacklist
    }

    /// Go `isLogicalRuleDisabled`: whether `mysql.opt_rule_blacklist` names
    /// this logical rule.
    #[must_use]
    pub fn is_logical_rule_disabled(&self, name: &str) -> bool {
        self.disabled_logical_rules.contains(name)
    }

    /// Go `SessionVars.GetEnableIndexMerge`. This controls automatic paths;
    /// an applicable `USE_INDEX_MERGE` hint remains explicit unless
    /// `NO_INDEX_MERGE` overrides it.
    #[must_use]
    pub fn get_enable_index_merge(&self) -> bool {
        self.index_merge
    }

    /// Go `StmtCtx.NoIndexMergeHint`.
    #[must_use]
    pub fn no_index_merge_hint(&self) -> bool {
        self.no_index_merge_hint
    }

    /// Go `SessionVars.IsDynamicPartitionPruneEnabled()`, inverted:
    /// `@@tidb_partition_prune_mode = 'static'`.
    ///
    /// The mode does not change WHICH rows a partitioned read returns -- both
    /// modes read the surviving partitions and nothing else. It changes the
    /// PLAN SHAPE Go builds and prints: `static` runs
    /// `rule_partition_processor` and replaces the one `DataSource` with a
    /// `PartitionUnion` over one child per surviving partition, each naming
    /// its own partition in its access object; `dynamic` keeps one
    /// `DataSource` reading all of them and names the set once, on the
    /// reader above (`partition:all`). This tier's read is the same either
    /// way, so this is consulted only where the shape is PRINTED.
    ///
    /// Go reads `StmtCtx.UseDynamicPruneMode`, which starts from the session
    /// mode and is cleared for the rest of the statement when a partitioned
    /// table has no global statistics ([`Self::disable_dynamic_prune`]).
    #[must_use]
    pub fn static_partition_prune(&self) -> bool {
        self.static_partition_prune || self.dynamic_prune_disabled.load(Ordering::Acquire)
    }
    /// The statement's snapshot of Go `SessionVars.SkipMissingPartitionStats`.
    #[must_use]
    pub fn skip_missing_partition_stats(&self) -> bool {
        self.skip_missing_partition_stats
    }

    /// The statement's snapshot of `tidb_enable_noop_functions`, which the
    /// planner reads through `b.ctx` while expanding views.
    #[must_use]
    pub fn noop_funcs_mode(&self) -> tidb_variable::set_hooks::NoopFuncsMode {
        self.noop_funcs_mode
    }

    /// Go `StmtCtx.UseDynamicPruneMode = false`: the statement falls back to
    /// static pruning (a partitioned table without global statistics).
    pub fn disable_dynamic_prune(&self) {
        self.dynamic_prune_disabled.store(true, Ordering::Release);
    }

    /// The statement's snapshot of Go `SessionVars.SelectLimit`; `u64::MAX` means no session-level cap.
    #[must_use]
    pub fn select_limit(&self) -> u64 {
        self.select_limit
    }

    /// Go `sctx.Value(plannercore.PointPlanKey)`; see
    /// [`StmtContextSessionState::point_plan_val`].
    #[must_use]
    pub fn point_plan_val(&self) -> Option<&(dyn std::any::Any + Send + Sync)> {
        self.point_plan_val.as_deref()
    }

    /// Whether `ONLY_FULL_GROUP_BY` is in effect for this statement.
    #[must_use]
    pub fn only_full_group_by(&self) -> bool {
        self.session_sql_mode().has_only_full_group_by()
    }

    /// Whether generated expressions may reference AUTO_INCREMENT columns.
    pub fn auto_increment_in_generated(&self) -> bool {
        self.auto_increment_in_generated
    }

    /// Go `!InRestrictedSQL && PrimaryKeyRequired` for this statement.
    pub fn primary_key_required(&self) -> bool {
        self.primary_key_required
    }

    /// `@@tidb_tmp_table_max_size`: the bytes a temporary table may hold.
    pub fn tmp_table_max_size(&self) -> i64 {
        self.tmp_table_max_size
    }

    /// Whether the functional-dependency `ONLY_FULL_GROUP_BY` checker is on
    /// (`@@tidb_enable_new_only_full_group_by_check`, default OFF as Go's
    /// `DefTiDBOptimizerEnableNewOFGB`). Only the checks Go runs EXCLUSIVELY
    /// under this switch consult it -- the classic checks run either way.
    #[must_use]
    pub fn new_only_full_group_by_check(&self) -> bool {
        self.new_only_full_group_by_check
    }

    /// Whether a derived table's `ORDER BY` is dropped
    /// (`@@tidb_remove_orderby_in_subquery`, default ON as Go's
    /// `DefTiDBRemoveOrderbyInSubquery`).
    #[must_use]
    pub fn remove_orderby_in_subquery(&self) -> bool {
        self.remove_orderby_in_subquery
    }

    /// Whether this statement enforces referential integrity.
    #[must_use]
    pub fn foreign_key_checks(&self) -> bool {
        self.foreign_key_checks
    }

    /// Returns the query-scoped per-store coprocessor limiter, if enabled.
    #[must_use]
    pub fn query_cop_store_limiter(&self) -> Option<Arc<tidb_kv::QueryCopStoreLimiter>> {
        self.query_cop_store_limiter.clone()
    }

    /// Whether CHECK declarations are persisted and enforced.
    #[must_use]
    pub fn enable_check_constraint(&self) -> bool {
        self.enable_check_constraint
    }

    /// Go master `SessionVars.EnableMView`.
    #[must_use]
    pub fn enable_mview(&self) -> bool {
        self.enable_mview
    }

    /// Go `SessionVars.PlacementMode == PlacementModeIgnore`.
    #[must_use]
    pub fn placement_mode_ignore(&self) -> bool {
        self.placement_mode_ignore
    }

    /// Go `StmtCtx.WeakConsistency`.
    #[must_use]
    pub fn weak_consistency(&self) -> bool {
        self.weak_consistency
    }

    /// Go `StmtCtx.RCCheckTS`.
    #[must_use]
    pub fn rc_check_ts(&self) -> bool {
        self.rc_check_ts
    }

    /// Go `session.PrepareTSFuture`'s session half (see
    /// [`SessionTxnFuture`]).
    #[must_use]
    pub fn session_txn_future(&self) -> Option<&Arc<dyn SessionTxnFuture>> {
        self.session_txn_future.as_ref()
    }

    /// The pessimistic provider that takes this statement's
    /// `AdviseOptimizeWithPlan`.
    #[must_use]
    pub fn txn_plan_advisor(&self) -> Option<&Arc<dyn TxnPlanAdvisor>> {
        self.txn_plan_advisor.as_ref()
    }

    /// Go `PlanCtxExtended.AdviseTxnWarmup` -> `txnManager.AdviseWarmup`:
    /// the provider warms the transaction up (requests its timestamps),
    /// except under `tidb_dml_type = bulk`, whose transaction prepares at its
    /// activation, where pipelined DML is decided.
    pub fn advise_txn_warmup(&self) {
        let Some(advisor) = self.txn_plan_advisor() else {
            return;
        };
        if !self.session_txn_future().is_some_and(|session| session.bulk_dml_enabled()) {
            advisor.advise_warmup();
        }
    }

    /// Go `SessionVars.ChooseMppVersion()`.
    #[must_use]
    pub fn mpp_version(&self) -> tidb_kv::MppVersion {
        self.mpp_version
    }

    /// Go `SessionVars.TiFlashFastScan`.
    #[must_use]
    pub fn tiflash_fast_scan(&self) -> bool {
        self.tiflash_fast_scan
    }

    /// The compression an enforced MPP exchange takes.
    #[must_use]
    pub fn mpp_exchange_compression_mode(&self) -> tidb_vardef::modes::ExchangeCompressionMode {
        self.mpp_exchange_compression_mode
    }

    /// The session inputs of Go's `handleFineGrainedShuffle`.
    #[must_use]
    pub fn tiflash_fine_grained_shuffle(&self) -> TiFlashFineGrainedShuffleSession {
        self.tiflash_fine_grained_shuffle
    }

    /// The TiFlash cluster Go's `handleFineGrainedShuffle` asks.
    #[must_use]
    pub fn tiflash_cluster_info(&self) -> Option<&Arc<dyn TiFlashClusterInfo>> {
        self.tiflash_cluster_info.as_ref()
    }

    /// Go `SessionVars.HashExchangeWithNewCollation`.
    #[must_use]
    pub fn hash_exchange_with_new_collation(&self) -> bool {
        self.hash_exchange_with_new_collation
    }

    /// Go `SessionVars.LockUnchangedKeys`.
    #[must_use]
    pub fn lock_unchanged_keys(&self) -> bool {
        self.lock_unchanged_keys
    }

    /// Whether this statement's INSERT defers duplicate detection to the
    /// commit's constraint check.
    #[must_use]
    pub fn pessimistic_lazy_dup_check(&self) -> bool {
        self.pessimistic_lazy_dup_check
    }

    /// Whether this statement runs a prepared statement (Go `ExecStmt`
    /// with a `PlanCacheStmt`): the parameters [`Self::with_prepared_params`]
    /// supplied.
    #[must_use]
    pub fn is_prepared_execution(&self) -> bool {
        self.prepared_execution
    }

    /// Whether this statement plans against a pessimistic transaction.
    #[must_use]
    pub fn pessimistic_transaction(&self) -> bool {
        self.pessimistic_transaction
    }

    /// Records that the statement cascades foreign keys (Go
    /// `ForeignKeyTriggerCtx.HasFKCascades`).
    pub fn mark_fk_cascades(&self) {
        self.fk_cascades
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Go `StmtCtx.InHandleForeignKeyTrigger`, set while
    /// `handleForeignKeyCascade` runs the cascade statements.
    pub fn set_in_handle_foreign_key_trigger(&self, handling: bool) {
        self.in_handle_foreign_key_trigger
            .store(handling, std::sync::atomic::Ordering::Relaxed);
    }

    /// Go `updateRecord`'s choice against `table.SkipWriteUntouchedIndices`:
    /// an UPDATE rewrites untouched index entries inside a transaction or
    /// when foreign-key cascades follow ("the later foreign cascade executor
    /// may see data-index inconsistency in txn-mem-buffer").
    #[must_use]
    pub fn writes_untouched_indices(&self) -> bool {
        self.in_transaction
            || self
                .in_handle_foreign_key_trigger
                .load(std::sync::atomic::Ordering::Relaxed)
            || self.fk_cascades.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether this statement is part of an optimistic transaction.
    #[must_use]
    pub fn optimistic_transaction(&self) -> bool {
        self.optimistic_transaction
    }

    /// Whether Go's normal INSERT duplicate check is eager for this statement.
    #[must_use]
    pub fn constraint_check_in_place(&self) -> bool {
        self.constraint_check_in_place
    }

    /// Whether an actual lazy absence check should be deferred to prewrite.
    #[must_use]
    pub fn pessimistic_check_in_prewrite(&self) -> bool {
        self.pessimistic_transaction && self.pessimistic_check_in_prewrite
    }

    /// Whether `ALTER TABLE ... MODIFY COLUMN` may drop AUTO_INCREMENT.
    ///
    /// Go's default is OFF, so a `MODIFY COLUMN` that leaves the option out
    /// of the new definition is refused (8200) rather than quietly turning
    /// the column into an ordinary one.
    #[must_use]
    pub fn allow_remove_auto_inc(&self) -> bool {
        self.allow_remove_auto_inc
    }

    /// Go `metabuild.Context.GetShardRowIDBits`.
    #[must_use]
    pub fn shard_row_id_bits(&self) -> u64 {
        self.shard_row_id_bits
    }

    /// Go `metabuild.Context.GetPreSplitRegions`.
    #[must_use]
    pub fn pre_split_regions(&self) -> u64 {
        self.pre_split_regions
    }

    /// Go `metabuild.Context.GetClusteredIndexDefMode`.
    #[must_use]
    pub fn clustered_index_def_mode(&self) -> tidb_vardef::modes::ClusteredIndexDefMode {
        self.clustered_index_def_mode
    }

    /// Attaches Go `SessionVars.IsolationReadEngines` to physical planning.
    #[must_use]
    pub fn with_isolation_read_engines(mut self, engines: String) -> Self {
        self.isolation_read_engines = (engines).into();
        self
    }

    /// Go `Optimize`: a statement that is not read-only, under a strict
    /// `sql_mode`, plans without TiFlash
    /// (`StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode`). The variable's
    /// value is unchanged; only the engines the planner may read lose
    /// TiFlash.
    #[must_use]
    pub fn with_tiflash_engine_removed_due_to_strict_sql_mode(mut self) -> Self {
        self.tiflash_engine_removed_due_to_strict_sql_mode = true;
        self
    }

    /// Go `Optimize`'s `isolationReadContainTiKV`, which gates
    /// `TryFastPlan`. An empty value is the config default, which the
    /// variable's validation never lets a session blank.
    #[must_use]
    pub fn isolation_read_contains_tikv(&self) -> bool {
        self.isolation_read_engines.is_empty()
            || self
                .isolation_read_engines
                .split(',')
                .any(|engine| engine.trim().eq_ignore_ascii_case("tikv"))
    }

    /// Go `SessionVars.TxnCtx.IsExplicit`.
    #[must_use]
    pub fn txn_is_explicit(&self) -> bool {
        self.txn_is_explicit
    }

    /// Go `StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode`.
    #[must_use]
    pub fn tiflash_engine_removed_due_to_strict_sql_mode(&self) -> bool {
        self.tiflash_engine_removed_due_to_strict_sql_mode
    }

    /// Returns the statement snapshot of `tidb_isolation_read_engines`.
    #[must_use]
    pub fn isolation_read_engines(&self) -> &str {
        &self.isolation_read_engines
    }

    /// [`Self::current_database_name`] as the session shares it.
    #[must_use]
    pub fn current_database_shared(&self) -> Option<&Arc<str>> {
        self.current_db.as_ref()
    }

    /// Length of the server identity this statement returns from
    /// `TIDB_VERSION()`.
    #[must_use]
    pub fn tidb_info_len(&self) -> usize {
        tidb_printer::get_tidb_info().len()
    }

    /// Replaces the session's current insert row for the next expression
    /// evaluation. An empty vector means the Go empty `chunk.Row`, which
    /// makes `VALUES(col)` return SQL NULL.
    pub fn set_current_insert_values(&self, values: Vec<Datum>) {
        *self
            .current_insert_values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(values);
    }

    /// Clears the current insert row after an insert candidate finishes.
    pub fn clear_current_insert_values(&self) {
        *self
            .current_insert_values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    /// Fixes the statement's clock for tests and callers that already own an
    /// exact instant.
    #[must_use]
    pub fn with_clock(
        mut self,
        now: (i64, u32, i32),
        time_zone: tidb_datatype::SessionTimeZone,
    ) -> Self {
        self.statement_clock = Arc::new(OnceLock::from(now));
        self.has_statement_clock = true;
        self.statement_timestamp = None;
        self.time_zone = Some(time_zone);
        self
    }

    /// Attaches the session's time zone without inventing a statement clock.
    ///
    /// Metadata-only statement paths such as cluster DDL need the zone for
    /// literal `TIMESTAMP` normalization but never evaluate `NOW()`. Keeping
    /// those two facts separate avoids manufacturing a clock reading merely
    /// to carry the session's real zone.
    #[must_use]
    pub fn with_time_zone(mut self, time_zone: tidb_datatype::SessionTimeZone) -> Self {
        self.time_zone = Some(time_zone);
        self
    }

    /// The session's observation of this statement, which the statement's
    /// executors register with Top SQL through
    /// ([`StatementHooks::register_top_profiling`]).
    #[must_use]
    pub fn statement_hooks(&self) -> Option<Arc<dyn StatementHooks>> {
        self.statement_hooks.clone()
    }

    /// The source the statement's DistSQL requests carry.
    #[must_use]
    pub fn request_source(&self) -> &tidb_kv::RequestSource {
        &self.request_source
    }

    /// Attaches Go `StmtCtx.ResourceGroupName` to every storage request this
    /// statement creates.
    #[must_use]
    pub fn with_resource_group_name(mut self, name: impl Into<String>) -> Self {
        let name: String = name.into();
        self.resource_group_name = if name == "default" {
            std::borrow::Cow::Borrowed("default")
        } else {
            std::borrow::Cow::Owned(name)
        };
        self
    }

    /// Sets Go `StmtCtx.Priority` from the statement's own priority modifier.
    #[must_use]
    pub fn with_statement_priority(
        mut self,
        statement_priority: tidb_ast::StatementPriority,
    ) -> Self {
        self.statement_priority = Arc::new(std::sync::atomic::AtomicU8::new(priority_code(statement_priority)));
        self
    }

    /// Sets Go `StmtCtx.NotFillCache` from a SELECT's `SQL_NO_CACHE`.
    #[must_use]
    pub fn with_not_fill_cache(mut self, not_fill_cache: bool) -> Self {
        self.not_fill_cache = not_fill_cache;
        self
    }

    /// Go `SessionVars.EnabledRateLimitAction` for this statement.
    #[must_use]
    pub fn enabled_rate_limit_action(&self) -> bool {
        self.enabled_rate_limit_action
    }

    /// Go `SessionVars.DistSQLScanConcurrency()` for this statement.
    #[must_use]
    pub fn dist_sql_scan_concurrency(&self) -> u64 {
        self.dist_sql_scan_concurrency
    }

    /// Go `SessionVars.StoreBatchSize`.
    #[must_use]
    pub fn store_batch_size(&self) -> u64 {
        self.store_batch_size
    }

    /// The statement's snapshot of Go `SessionVars.TiFlashReplicaRead`.
    #[must_use]
    pub fn tiflash_replica_read(&self) -> tidb_tiflash::ReplicaRead {
        self.tiflash_replica_read
    }

    /// Go `StmtCtx.Priority` for this statement.
    #[must_use]
    pub fn statement_priority(&self) -> tidb_ast::StatementPriority {
        match self.statement_priority.load(Ordering::Relaxed) {
            1 => tidb_ast::StatementPriority::Low,
            2 => tidb_ast::StatementPriority::High,
            3 => tidb_ast::StatementPriority::Delayed,
            _ => tidb_ast::StatementPriority::None,
        }
    }

    /// Go `AdviseOptimizeWithPlan`'s `if sessVars.StmtCtx.Priority ==
    /// mysql.NoPriority { sessVars.StmtCtx.Priority = kv.PriorityHigh }` for
    /// a statement optimized to read at `math.MaxUint64`.
    pub fn set_priority_high_if_no_priority(&self) {
        let _ = self.statement_priority.compare_exchange(
            priority_code(tidb_ast::StatementPriority::None),
            priority_code(tidb_ast::StatementPriority::High),
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    /// Go `StmtCtx.NotFillCache` for this statement.
    #[must_use]
    pub fn not_fill_cache(&self) -> bool {
        self.not_fill_cache
    }

    /// The resource group selected for this statement: Go
    /// `StmtCtx.ResourceGroupName`, which a runaway `SWITCH_GROUP` watch
    /// replaces before the executor runs.
    #[must_use]
    pub fn resource_group_name(&self) -> &str {
        self.runaway.switch_group.get().map_or(&self.resource_group_name, String::as_str)
    }

    /// Go `GetDistSQLCtx`'s `PagingSizeBytes`, computed by `compute` the
    /// first time the statement asks and kept for the statement (Go caches
    /// the statement's DistSQL context on its `StmtCtx`).
    pub fn paging_size_bytes_or_init(&self, compute: impl FnOnce() -> u64) -> u64 {
        *self.paging_size_bytes.get_or_init(compute)
    }

    /// Go `SetProcessInfo`'s `RunawayChecker: StmtCtx.RunawayChecker`, as
    /// the process list calls it.
    #[must_use]
    pub fn runaway_rule_kill_action(&self) -> Option<tidb_stmtctx::RunawayRuleKillAction> {
        self.runaway_checker().map(|checker| {
            tidb_stmtctx::RunawayRuleKillAction(Arc::new(move || {
                let (cause, kill) = checker.check_rule_kill_action();
                kill.then_some(cause)
            }))
        })
    }

    /// Go `StmtCtx.RunawayChecker`.
    #[must_use]
    pub fn runaway_checker(&self) -> Option<Arc<dyn tidb_kv::RunawayChecker>> {
        self.runaway.checker.get().cloned().flatten()
    }

    /// Go `StatementContext.SQLDigest`'s digest, in hex.
    #[must_use]
    pub fn sql_digest(&self) -> &str {
        &self.runaway.sql_digest
    }

    /// Go `StatementContext.SQLDigest`'s normalized SQL.
    #[must_use]
    pub fn normalized_sql(&self) -> &str {
        &self.runaway.normalized_sql
    }

    /// Go `StatementContext.GetPlanDigest`'s digest, in hex: empty until something
    /// set it, which before the executors run is `ExecStmt.Exec`'s runaway
    /// step or the plan cache (`SetPlanDigest` of the cached plan's).
    #[must_use]
    pub fn plan_digest(&self) -> &str {
        self.runaway
            .plan_digest
            .get()
            .or_else(|| self.cached_plan_digest()?.get().map(|(_, plan_digest)| plan_digest))
            .map_or("", String::as_str)
    }

    /// Go `ExecStmt.Exec`'s runaway step once the plan digest is known:
    /// `DeriveChecker` over the statement's group, then `BeforeExecutor`,
    /// whose switch group the statement's later requests carry.
    ///
    /// # Errors
    /// The quarantine error of a KILL watch.
    pub fn check_runaway_before_executor(&self, plan_digest: &str) -> Result<(), tidb_terror::TerrorError> {
        let Some(deriver) = &self.runaway.deriver else {
            return Ok(());
        };
        if !self
            .cached_plan_digest()
            .and_then(|cell| cell.get())
            .is_some_and(|(_, cached)| cached == plan_digest)
        {
            let _ = self.runaway.plan_digest.set(plan_digest.to_owned());
        }
        let checker = self
            .runaway
            .checker
            .get_or_init(|| {
                Arc::clone(&deriver.manager).derive_checker(
                    &self.resource_group_name,
                    &deriver.original_sql,
                    &self.runaway.sql_digest,
                    plan_digest,
                    deriver.start_time,
                )
            })
            .clone();
        let Some(checker) = checker else {
            return Ok(());
        };
        let switch_group_name = checker.before_executor()?;
        if !switch_group_name.is_empty() {
            let _ = self.runaway.switch_group.set(switch_group_name);
        }
        Ok(())
    }

    /// Settings shared by all coprocessor scans in this statement.
    #[must_use]
    pub fn coprocessor_read_policy(&self) -> &tidb_distsql::remote_scan::CoprocessorReadPolicy {
        &self.coprocessor_read_policy
    }

    /// Sets the statement's transactional DML budget (see
    /// [`Self::statement_max_execution_time_ms`]).
    #[must_use]
    pub fn with_dml_max_execution_time(mut self, ms: u64, exempt: DmlTimeoutExempt) -> Self {
        self.dml_max_execution_time_ms = ms;
        self.dml_timeout_exempt = exempt;
        self
    }

    /// Go `ExecStmt.getMaxExecutionTime`: the timeout of the current
    /// statement. `max_execution_time` keeps its MySQL-compatible
    /// SELECT-only meaning, while `tidb_dml_max_execution_time` applies to
    /// transactional DML; EXPLAIN ANALYZE DML commits before its result set
    /// is consumed and keeps none.
    #[must_use]
    pub fn statement_max_execution_time_ms(&self) -> u64 {
        if self.dml_max_execution_time_ms > 0
            && matches!(
                self.statement_class,
                StatementClass::Insert | StatementClass::Update | StatementClass::Delete
            )
        {
            let exempt = self.dml_timeout_exempt;
            let batch = match self.statement_class {
                StatementClass::Insert => exempt.batch_insert,
                StatementClass::Delete => exempt.batch_delete,
                _ => false,
            };
            return if exempt.all || batch || self.in_explain_stmt { 0 } else { self.dml_max_execution_time_ms };
        }
        self.max_execution_time_ms()
    }

    /// Go GetMaxExecutionTime: the session/hint deadline applies only to SELECT.
    /// Keep the raw value for statistics loading, which has its own policy.
    #[must_use]
    pub fn max_execution_time_ms(&self) -> u64 {
        if self.statement_class == StatementClass::Select {
            self.max_execution_time_ms
        } else {
            0
        }
    }

    /// Returns Go `SessionVars.GetReplicaRead()`.
    #[must_use]
    pub fn replica_read(&self) -> ReplicaReadType {
        self.replica_read
    }

    /// Transaction-provider scope, also used by coprocessor readers.
    #[must_use]
    pub fn read_replica_scope(&self) -> String {
        self.read_replica_scope_cow().into_owned()
    }

    /// [`Self::read_replica_scope`], borrowing the `global` scope.
    #[must_use]
    pub fn read_replica_scope_cow(&self) -> std::borrow::Cow<'static, str> {
        match &self.read_replica_scope {
            Some(scope) => scope.clone(),
            None if self.replica_read.is_closest_read() => {
                std::borrow::Cow::Owned(tidb_config::config_tree::config::get_txn_scope_from_config())
            }
            None => std::borrow::Cow::Borrowed("global"),
        }
    }

    /// Go StmtCtx.IsStaleness, distinct from a historical snapshot timestamp.
    #[must_use]
    pub fn is_staleness(&self) -> bool {
        self.is_staleness
    }

    /// Borrows the counter shared by every request in this execution.
    pub fn kv_exec_counter(&self) -> tidb_topsql_stmtstats::KvExecCounterHandle {
        self.kv_exec_counter.clone()
    }

    /// Go `KvExecCounter.RPCInterceptor()` as `txn.SetOption(kv.RPCInterceptor,
    /// ...)` and `WithSQLKvExecCounterInterceptor` bind it: the statement's one
    /// interceptor.
    #[must_use]
    pub fn rpc_interceptor(&self) -> tidb_kv::RpcInterceptorOption {
        self.rpc_interceptor.clone()
    }

    /// The session's statement ctx values, when a session runs this
    /// execution.
    #[must_use]
    pub fn statement_kv_context(&self) -> Option<tidb_kv::StatementKvContextCell> {
        self.handles.statement_kv_context.clone()
    }

    /// Go `ctx.Value(util.RUDetailsCtxKey)`: the running statement's
    /// `RUDetails`.
    #[must_use]
    pub fn ru_details(&self) -> Option<Arc<tikv_client::RuDetails>> {
        self.handles.statement_kv_context
            .as_ref()
            .and_then(|context| context.with(|context| context.ru_details.clone()))
    }

    /// The statement's processed-keys budget; see [`KeysReadBudget`].
    #[must_use]
    pub fn keys_read(&self) -> &KeysReadBudget {
        &self.keys_read
    }

    /// The statement's consumer of coprocessor response details.
    #[must_use]
    pub fn cop_response_sink(&self) -> Option<Arc<dyn tidb_distsql::select_response::CopResponseSink>> {
        self.cop_response_sink.clone()
    }

    /// Go executor InitSnapshotWithSessCtx/newReplicaReadAdjuster for point readers.
    pub fn snapshot_read_options(&self, avg_row_bytes: f64) -> tidb_kv::SnapshotReadOptions {
        tidb_kv::SnapshotReadOptions {
            rpc_interceptor: self.rpc_interceptor(),
            is_staleness: self.is_staleness,
            rc_check_ts: self.rc_check_ts,
            weak_consistency: self.weak_consistency,
            replica_read: self.replica_read,
            read_replica_scope: self.read_replica_scope_cow(),
            read_timeout_ms: self.coprocessor_read_policy.read_timeout_ms,
            resource_group_name: Some(match self.resource_group_name() {
                "default" => std::borrow::Cow::Borrowed("default"),
                name => std::borrow::Cow::Owned(name.to_owned()),
            }),
            busy_threshold_ns: self.coprocessor_read_policy.busy_threshold_ns,
            adaptive: (self.replica_read == ReplicaReadType::ClosestAdaptive).then(|| {
                (
                    avg_row_bytes,
                    self.coprocessor_read_policy.closest_read_threshold,
                    tidb_config::config_tree::config::get_txn_scope_from_config(),
                )
            }),
            kv_context: self.handles.statement_kv_context.clone(),
            runtime_stats: None,
        }
    }

    /// The collation mode captured by this expression build context.
    #[must_use]
    pub fn new_collation_enabled(&self) -> bool {
        self.new_collation_enabled
    }

    /// Attaches the connection charset/collation captured for this statement.
    #[must_use]
    pub fn with_connection_charset_info(
        mut self,
        charset: impl Into<String>,
        collation: impl Into<String>,
    ) -> Self {
        self.connection_charset = charset.into().into();
        self.connection_collation = collation.into().into();
        self
    }

    /// A context for `INSERT`/`UPDATE`/`DELETE`, where Go resolves the level
    /// from the SQL mode: without `ERROR_FOR_DIVISION_BY_ZERO` the condition
    /// is ignored entirely, a non-strict mode warns, and the default strict
    /// mode fails the statement.
    ///
    /// Truncation follows `util.GetTypeFlagsForInsert`'s
    /// `WithTruncateAsWarning(!strictSQLMode || ignoreErr)`: a strict write
    /// fails on a value that lost information, a permissive one warns. That
    /// is the one place this differs from [`Self::for_query`], and the reason
    /// the level is carried rather than decided at the conversion site.
    ///
    /// `ignore_err` is the statement's own `IGNORE` modifier, and Go writes it
    /// into EVERY value-level rule as the second disjunct of
    /// `!strictSQLMode || ignoreErr` -- `GetTypeFlagsForInsert`'s truncation
    /// and zero-in-date bits, and `ResetContextOfStmt`'s bad-NULL, no-default
    /// and division-by-zero levels alike. Resolving it into `strict` here is
    /// therefore not an approximation but the same expression written once:
    /// captured from TiDB, `INSERT IGNORE INTO t(a BIT(1)) VALUES (-1)` under
    /// the DEFAULT strict mode stores the clamped `1` with warning 1406,
    /// exactly as the same plain `INSERT` does under `sql_mode = ''`.
    #[must_use]
    pub fn for_dml(error_for_division_by_zero: bool, strict: bool, ignore_err: bool) -> Self {
        Self::for_dml_with_memory(
            error_for_division_by_zero,
            strict,
            ignore_err,
            StatementMemory::default(),
        )
    }

    /// Resolves the same DML error policy as [`Self::for_dml`] using the
    /// statement memory already created by the session lifecycle.
    #[must_use]
    pub fn for_dml_with_memory(
        error_for_division_by_zero: bool,
        strict: bool,
        ignore_err: bool,
        memory: StatementMemory,
    ) -> Self {
        Self::for_dml_with_session(
            error_for_division_by_zero,
            strict,
            ignore_err,
            memory,
            StmtContextSessionState::default(),
        )
    }

    /// Resolves DML policy without constructing temporary session owners.
    #[must_use]
    pub fn for_dml_with_session(
        error_for_division_by_zero: bool,
        strict: bool,
        ignore_err: bool,
        memory: StatementMemory,
        session: StmtContextSessionState,
    ) -> Self {
        let strict_sql_mode = strict;
        let strict = strict_sql_mode && !ignore_err;
        let level = if !error_for_division_by_zero {
            ErrorLevel::Ignore
        } else if strict {
            ErrorLevel::Error
        } else {
            ErrorLevel::Warn
        };
        let truncate = if strict {
            ErrorLevel::Error
        } else {
            ErrorLevel::Warn
        };
        let mut context = Self::new(level, truncate, strict, ignore_err, memory, session);
        Arc::make_mut(&mut context.0).set_strict_sql_mode(strict_sql_mode);
        context
    }

    /// Whether the statement runs under a strict SQL mode, which decides
    /// whether a value that does not fit its column fails the statement.
    ///
    /// An `IGNORE` statement is already resolved to `false` here; see
    /// [`Self::for_dml`].
    #[must_use]
    pub fn strict(&self) -> bool {
        self.strict
    }

    /// Go `stmt.IgnoreErr`. Read only where Go's rule is NOT the plain
    /// `!strictSQLMode || ignoreErr` that [`Self::for_dml`] already resolved:
    /// `ErrGroupBadNull`, whose `(strictSQLMode || isSingleInsert)` promotes a
    /// one-row insert to an error in every mode, and which `IGNORE` overrides.
    #[must_use]
    pub fn ignore_err(&self) -> bool {
        self.ignore_err
    }

    /// The statement's `time_zone`: Go's `SessionVars.Location()`, which
    /// `types.Context` carries and the storage codecs convert `TIMESTAMP`
    /// values with. Inherent so the storage seam can ask for it without
    /// pulling the whole [`tidb_exprctx::Columns`] trait into scope.
    #[must_use]
    pub fn session_zone(&self) -> tidb_datatype::SessionTimeZone {
        <Self as tidb_exprctx::Columns>::time_zone(self)
    }

    /// Returns the statement's Apply-cache byte budget.
    #[must_use]
    /// Whether post-optimization may parallelize eligible Apply operators.
    pub fn enable_parallel_apply(&self) -> bool {
        self.enable_parallel_apply
    }

    /// Go `SessionVars.EnableChunkRPC`: coprocessor requests may ask for the
    /// chunk encoding, and row sizes count chunk column widths.
    #[must_use]
    pub fn enable_chunk_rpc(&self) -> bool {
        self.enable_chunk_rpc
    }

    /// Whether `tidb_opt_derive_topn` lets the optimizer derive a TopN or
    /// Limit below a window from a filter on its row number.
    #[must_use]
    pub fn allow_derive_topn(&self) -> bool {
        self.allow_derive_topn
    }

    pub fn apply_cache_capacity(&self) -> i64 {
        self.apply_cache_capacity
    }

    /// Sets how a truncation is reported, Go's `errctx.ErrGroupTruncate`
    /// entry in the level map.
    #[must_use]
    pub fn with_truncate_level(mut self, truncate: ErrorLevel) -> Self {
        self.truncate = truncate;
        self
    }

    /// The SQL mode's temporal bits; see Go `pkg/table`'s zero-date checks.
    #[must_use]
    pub fn date_modes(&self) -> tidb_datatype::DateModes {
        let mode = self.session_sql_mode();
        tidb_datatype::DateModes {
            no_zero_date: mode.has_no_zero_date_mode(),
            no_zero_in_date: mode.has_no_zero_in_date_mode(),
            allow_invalid_dates: mode.has_allow_invalid_dates_mode(),
        }
    }

    /// `base` with this statement's string-validation bits: Go's
    /// `ResetContextOfStmt` writes `tidb_skip_utf8_check`,
    /// `tidb_skip_ascii_check` and `tidb_check_mb4_value_in_utf8` into the
    /// statement's one TypeFlags, which a column write casts under too.
    fn statement_string_flags(
        &self,
        base: tidb_datatype::ConversionFlags,
    ) -> tidb_datatype::ConversionFlags {
        tidb_datatype::ConversionFlags::from_bits(base.bits() | self.string_type_flags.bits())
    }

    /// Go `util.GetTypeFlagsForInsert` -- the flags a COLUMN WRITE converts
    /// under, which are NOT the ones an expression converts under.
    ///
    /// The one bit that differs from [`Self::conversion_flags`] is
    /// `FlagAllowNegativeToUnsigned`, which Go clears unconditionally for a
    /// write. It is set in `types.DefaultStmtFlags` only as a refactoring
    /// leftover (the source says so), and leaving it set on the write path
    /// made a negative value REINTERPRET as unsigned instead of overflowing:
    /// captured, `INSERT INTO t(a INT UNSIGNED) VALUES (-5)` under
    /// `sql_mode = ''` stores `0` in TiDB and stored `4294967295` here, while
    /// the strict mode's 1264 was already right -- a silently wrong VALUE
    /// with a correct-looking error path beside it.
    ///
    /// Date-mode flags and the statement's truncation level reach the datatype
    /// conversion itself, preserving its value/error precedence and warnings.
    ///
    /// The base is Go's `DefaultStmtFlags` in every SQL mode, so
    /// `FlagIgnoreZeroDateErr` stays set: a zero date written as `0` reaches
    /// `handleZeroDatetime`, which decides from `NO_ZERO_DATE` alone.
    #[must_use]
    pub fn write_conversion_flags(&self) -> tidb_datatype::ConversionFlags {
        tidb_util::misc::get_type_flags_for_insert(
            self.statement_string_flags(tidb_datatype::DEFAULT_STATEMENT_FLAGS)
                .with_allow_negative_to_unsigned(false)
                .with_ignore_truncate_err(self.truncate == ErrorLevel::Ignore)
                .with_truncate_as_warning(self.truncate == ErrorLevel::Warn),
            self.date_modes(),
            self.strict,
        )
    }

    /// Go `ResetContextOfStmt`'s CREATE/ALTER type flags after
    /// `CtxWithHandleTruncateErrLevel(LevelError)` has made every truncation
    /// fatal. DDL differs from an INSERT in both zero-date formulas, so this
    /// is intentionally not an alias for [`Self::write_conversion_flags`].
    #[must_use]
    pub fn ddl_default_conversion_flags(&self) -> tidb_datatype::ConversionFlags {
        self.statement_string_flags(tidb_datatype::DEFAULT_STATEMENT_FLAGS)
            .with_ignore_truncate_err(false)
            .with_truncate_as_warning(false)
            .with_allow_negative_to_unsigned(false)
            .with_ignore_invalid_date_err(self.date_modes().allow_invalid_dates)
            .with_ignore_zero_in_date_err(
                !self.date_modes().no_zero_in_date
                    || !self.strict
                    || self.date_modes().allow_invalid_dates,
            )
            .with_ignore_zero_date_err(!self.date_modes().no_zero_date || !self.strict)
    }

    /// Go `newReorgExprCtxWithReorgMeta`: row evaluation during index creation
    /// resolves errors from SQLMode, not SELECT/DDL admission error levels.
    #[must_use]
    pub fn for_reorg(&self) -> Self {
        let mut context = self.clone();
        context.reorg = true;
        let mode = tidb_mysql::SqlMode(self.ddl_sql_mode);
        let strict = mode.has_strict_mode();
        context.strict = strict;
        context.ignore_err = false;
        context.truncate = if strict {
            ErrorLevel::Error
        } else {
            ErrorLevel::Warn
        };
        context.bad_null = context.truncate;
        context.division_by_zero = if !mode.has_error_for_division_by_zero_mode() {
            ErrorLevel::Ignore
        } else {
            context.truncate
        };
        context
    }

    /// Go `ddl.reorgTypeFlagsWithSQLMode`: the type flags used while a DDL
    /// reorg decodes old rows and materializes their origin defaults.
    ///
    /// This is deliberately separate from [`Self::ddl_default_conversion_flags`].
    /// CREATE/ALTER default admission derives both zero-date bits from the
    /// session modes and makes truncation fatal; reorg starts from
    /// `StrictFlags`, warns on truncation only outside strict mode, ignores
    /// invalid/zero-in dates only when the reorg SQL mode says so, and uses
    /// the source time-to-YEAR concatenation rule.
    #[must_use]
    pub fn reorg_type_flags_with_sql_mode(&self) -> tidb_datatype::ConversionFlags {
        tidb_datatype::STRICT_FLAGS
            .with_truncate_as_warning(!self.strict)
            .with_ignore_invalid_date_err(self.date_modes().allow_invalid_dates)
            .with_ignore_zero_in_date_err(!self.strict || self.date_modes().allow_invalid_dates)
            .with_cast_time_to_year_through_concat(true)
    }

    /// Go `ResetContextOfStmt`'s `SELECT` flags for reading a stored default.
    #[must_use]
    pub fn query_default_conversion_flags(&self) -> tidb_datatype::ConversionFlags {
        tidb_datatype::DEFAULT_STATEMENT_FLAGS
            .with_truncate_as_warning(true)
            .with_ignore_zero_in_date_err(true)
            .with_ignore_invalid_date_err(self.date_modes().allow_invalid_dates)
    }

    /// Go `ResetContextOfStmt`'s `SHOW` flags for reading a stored default.
    #[must_use]
    pub fn show_default_conversion_flags(&self) -> tidb_datatype::ConversionFlags {
        tidb_datatype::DEFAULT_STATEMENT_FLAGS
            .with_ignore_truncate_err(true)
            .with_ignore_zero_in_date_err(true)
            .with_ignore_invalid_date_err(self.date_modes().allow_invalid_dates)
    }

    /// Records a warning the driver rendered itself.
    pub fn append_warning_parts(&self, code: u16, message: &str) {
        self.append_warning(code, message);
    }

    /// Records a driver-rendered note, Go `StatementContext.AppendNote`.
    pub fn append_note_parts(&self, code: u16, message: &str) {
        self.append_leveled(WarningLevel::Note, code, message);
    }

    /// Records a driver-rendered warning at go's ERROR warning level —
    /// `StmtCtx.AppendError` (`ErrAlterOperationNotSupported`'s 1846 lands
    /// as `Error 1846 ...` in SHOW WARNINGS, not `Warning 1846`).
    pub fn append_error_parts(&self, code: u16, message: &str) {
        self.append_leveled(WarningLevel::Error, code, message);
    }

    /// Moves the warnings the CONSTANT-FOLD evaluation stashed on this
    /// thread into this context's warning list. go appends a fold-time
    /// warning to `StmtCtx.warnings` while planning
    /// (`ADDDATE('abc', INTERVAL 1 DAY)` on an empty table warns `Incorrect
    /// datetime value: 'abc'`), and the OK packet's count and `SHOW
    /// WARNINGS` both read them.
    pub fn drain_fold_warnings(&self) {
        for warning in tidb_context::fold_warnings::take_fold_warnings() {
            self.append_sql_warn(warning);
        }
    }

    /// Records a warning in Go's extra-warning handler. Extra warnings are
    /// retained for diagnostics and slow-log consumers, not SHOW WARNINGS.
    pub fn append_extra_warning_parts(&self, code: u16, message: &str) {
        self.append_extra_leveled(WarningLevel::Warning, code, message);
    }

    /// Go `SessionVars.RaiseWarningWhenMPPEnforced`: only an actually
    /// enforced MPP statement raises, and EXPLAIN routes to ordinary warnings
    /// while every other statement uses the extra-warning handler.
    pub fn raise_warning_when_mpp_enforced(&self, message: &str) {
        if !self.cost_session.mpp_enforced {
            return;
        }
        if self.in_explain_stmt {
            self.append_warning_parts(1105, message);
        } else {
            self.append_extra_warning_parts(1105, message);
        }
    }

    /// A planner note: Go `AppendNote` when the statement is
    /// `EXPLAIN FORMAT='verbose'` (`InVerboseExplain`), else `AppendExtraNote`,
    /// which only the slow log and statement summary read.
    pub fn append_planner_note(&self, message: &str) {
        if self.in_explain_stmt
            && matches!(self.explain_format, Some(crate::explain_format::ExplainFormat::Verbose))
        {
            self.append_note_parts(1105, message);
        } else {
            self.append_extra_leveled(WarningLevel::Note, 1105, message);
        }
    }

    /// Drains Go's extra-warning handler without exposing entries through the
    /// ordinary statement warning path.
    #[must_use]
    pub fn take_extra_warnings(&self) -> Vec<SqlWarn> {
        std::mem::take(
            &mut *self
                .extra_warnings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Records one optimizer warning even when physical-plan enumeration
    /// revisits the same logical operator through several candidates.
    pub fn append_warning_once_parts(&self, code: u16, message: &str) {
        if self
            .warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|warning| warning.code() == code && warning.message() == message)
        {
            return;
        }
        self.append_warning(code, message);
    }

    /// Go `sctx.GetSessionVars()` as the statement's builtins see it.
    fn session_vars(&self) -> StmtSessionVars {
        StmtSessionVars {
            user: session_user(self.current_user.as_deref(), self.login_user.as_deref(), &self.auth_plugin),
            active_roles: self
                .active_roles
                .iter()
                .flat_map(|roles| roles.iter())
                .map(|(username, hostname)| {
                    Arc::new(tidb_parser::auth::RoleIdentity { username: username.clone(), hostname: hostname.clone() })
                })
                .collect(),
            connection_id: self.connection_id.unwrap_or(0),
            last_found_rows: self.last_found_rows.unwrap_or(0),
            prev_affected_rows: self.prev_row_count,
            prev_last_insert_id: self.prev_last_insert_id,
            last_insert_id: Arc::clone(&self.handles.last_insert_id),
            resource_group_name: self.resource_group_name.clone(),
            user_vars: self.user_vars.clone(),
            sql_killer: Arc::clone(self.memory.get().sql_killer()),
            stmt_mem_tracker: Arc::clone(self.memory.get().stmt_tracker()),
            // Go's `StmtCtx.TableIDs` lists the tables the statement reads;
            // the statement's physical table reader is that here.
            has_table_ids: self.has_physical_table_reader.load(Ordering::Relaxed),
            in_insert_update_or_delete: matches!(
                self.statement_class,
                StatementClass::Insert | StatementClass::Update | StatementClass::Delete
            ),
            current_tso: self.current_tso.clone(),
            current_insert_values: Arc::clone(&self.current_insert_values),
            sequence_state: Arc::clone(&self.handles.sequence_state),
            stmt_safe_ts: Arc::clone(&self.stmt_safe_ts),
            fts_function_is_used: Arc::clone(&self.fts_function_is_used),
            connection_info: self.connection_info.clone(),
            global_sysvars: self.handles.global_sysvars.clone(),
        }
    }

    /// Go `SessionVars.SetLastInsertID`: publishes the id `LAST_INSERT_ID()`
    /// reports after this statement. The first publication of a statement
    /// wins, as Go's statement-scoped `e.lastInsertID` does.
    pub fn publish_last_insert_id(&self, id: u64) {
        let mut published = self
            .handles.last_insert_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.is_none() {
            *published = Some(id);
        }
    }

    /// The id this statement published, if any.
    #[must_use]
    pub fn published_last_insert_id(&self) -> Option<u64> {
        *self
            .handles.last_insert_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The id a previous attempt at this statement gave the next
    /// AUTO_INCREMENT row, or `None` if there was no previous attempt or it
    /// did not reach this row. See [`RetryAutoIds::reuse`].
    /// See [`RetryAutoIds::pending`].
    pub fn auto_increment_retry_pending(&self) -> bool {
        self.handles.retry_auto_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending()
    }

    pub fn reuse_auto_increment_id(&self) -> Option<u64> {
        self.handles.retry_auto_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reuse()
    }

    /// Records the id a row was given, reused or freshly allocated, so a
    /// replay of this statement writes the same one.
    pub fn record_auto_increment_id(&self, id: u64) {
        self.handles.retry_auto_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .record(id);
    }

    /// The complete AUTO_RANDOM id assigned to this row by the previous
    /// retry attempt, if that attempt reached the row.
    pub fn reuse_auto_random_id(&self) -> Option<u64> {
        self.handles.retry_auto_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_curr_auto_random_id()
    }

    /// Records one complete AUTO_RANDOM id for a possible statement replay.
    pub fn record_auto_random_id(&self, id: u64) {
        self.handles.retry_auto_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .add_auto_random_id(id);
    }

    /// Go `GetRowIDShardGenerator().GetCurrentShard(count)`: the shard
    /// covering the next `count` generated row ids. ONE generator serves both
    /// `SHARD_ROW_ID_BITS` and `AUTO_RANDOM`, as Go's does.
    /// Go `SessionVars.ShardAllocateStep` (`tidb_shard_allocate_step`).
    #[must_use]
    pub fn shard_allocate_step(&self) -> u64 {
        self.shard_allocate_step
    }

    pub fn next_row_id_shard(&self, count: u64) -> u64 {
        self.handles.row_id_shards
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .next(self.shard_allocate_step, count)
    }

    /// Whether this session permits a caller-provided AUTO_RANDOM value.
    #[must_use]
    pub fn allow_auto_random_explicit_insert(&self) -> bool {
        self.allow_auto_random_explicit_insert
    }

    /// Whether unchanged matched update rows count as affected.
    #[must_use]
    pub fn client_found_rows(&self) -> bool {
        self.client_found_rows
    }

    /// Attaches the session's live transaction timestamp authority.
    #[must_use]
    pub fn with_current_tso(mut self, current_tso: CurrentTso) -> Self {
        self.current_tso = current_tso;
        self
    }

    /// The current transaction's (or, in autocommit, current statement's)
    /// staged-write tracker, for the table layer's `TableCommon::has_dirty_content`
    /// and `TableCommon::record_key_is_staged`.
    #[must_use]
    pub fn staged_writes(&self) -> &tidb_kv::staged_writes::StagedWrites {
        &self.staged_writes
    }

    /// Go `GetSessionVars().TemporaryTableData`: the session's local
    /// temporary tables' rows, once it has any.
    #[must_use]
    pub fn temporary_table_data(&self) -> Option<&tidb_variable::temporary_table_data::SessionData> {
        self.temporary_table_data.as_ref()
    }

    /// Go `sctx.Txn()`: a handle on the store the session's tables read and
    /// write through; `None` for a statement no session runs.
    #[must_use]
    pub fn txn_store(&self) -> Option<Box<dyn tidb_kv::storage::TableStorage>> {
        self.txn_store.clone()
    }

    /// [`Self::txn_store`] borrowed, for a caller that only reads through it.
    #[must_use]
    pub fn txn_store_ref(&self) -> Option<&dyn tidb_kv::storage::TableStorage> {
        self.txn_store.as_deref()
    }

    /// Go `executorBuilder.getSnapshot` outside `inSelectLockStmt` (and the
    /// insert / update / delete flags): this statement with its readers on the
    /// read-timestamp view of its store, when the statement reads at two
    /// timestamps; [`Self::for_update_view`] returns to the for-update store.
    #[must_use]
    pub fn statement_read_view(&self) -> Option<Self> {
        let store = self.txn_store.as_ref()?;
        let view = store.statement_read_view()?;
        let mut ctx = self.clone();
        let data = Arc::make_mut(&mut ctx.0);
        data.for_update_store = data.txn_store.replace(view);
        Some(ctx)
    }

    /// Go `executorBuilder.getSnapshot` inside `inSelectLockStmt`: this
    /// statement on its for-update store, when [`Self::statement_read_view`]
    /// moved its readers off it.
    #[must_use]
    pub fn for_update_view(&self) -> Option<Self> {
        let store = self.for_update_store.clone()?;
        let mut ctx = self.clone();
        let data = Arc::make_mut(&mut ctx.0);
        data.txn_store = Some(store);
        data.for_update_store = None;
        Some(ctx)
    }

    /// The statement runs over `store`, as Go's `sctx.Txn()` (a test
    /// context over its mock store).
    #[must_use]
    pub fn with_txn_store(mut self, store: Box<dyn tidb_kv::storage::TableStorage>) -> Self {
        self.txn_store = Some(store);
        self
    }

    /// The shared handle behind [`Self::staged_writes`], for a coprocessor
    /// context ([`tidb_distsql::remote_scan::PushdownStatementContext`]) built once
    /// per statement and carried by executors that outlive this borrow.
    #[must_use]
    pub fn staged_writes_handle(&self) -> Arc<tidb_kv::staged_writes::StagedWrites> {
        Arc::clone(&self.staged_writes)
    }

    /// Go `StmtCtx.InsertID`: the explicit non-zero value a row GAVE the
    /// `AUTO_INCREMENT` column. Go overwrites it per row, so the LAST such
    /// value of the statement is the one that survives.
    pub fn record_given_insert_id(&self, id: u64) {
        self.given_insert_id.store(id, Ordering::Relaxed);
    }

    /// The explicit auto-increment value this statement last saw, or 0.
    ///
    /// This is the OK packet's fallback: Go's `session.LastInsertID()` answers
    /// `StmtCtx.LastInsertID` when the statement PUBLISHED one and
    /// `StmtCtx.InsertID` otherwise, which is why
    /// `INSERT INTO t (id,v) VALUES (50,2)` reports 50 on the wire while
    /// `LAST_INSERT_ID()` -- which never follows an explicit value -- does not
    /// move (captured).
    #[must_use]
    pub fn given_insert_id(&self) -> u64 {
        self.given_insert_id.load(Ordering::Relaxed)
    }

    /// Whether an explicit `0` written to an AUTO_INCREMENT column must be
    /// STORED as zero, which is what `NO_AUTO_VALUE_ON_ZERO` asks for.
    #[must_use]
    pub fn auto_increment_zero_is_explicit(&self) -> bool {
        self.session_sql_mode().has_no_auto_value_on_zero_mode()
    }

    /// `@@auto_increment_increment` and `@@auto_increment_offset` as the
    /// session set them, BEFORE Go's `getIncrementAndOffset` clamp -- the
    /// allocator applies that clamp itself so the raw pair is what a caller
    /// reading the session's state sees.
    #[must_use]
    pub fn auto_increment_step(&self) -> (u64, u64) {
        self.auto_increment_step
    }

    /// The warnings evaluation recorded, in the order they were raised,
    /// followed by the warnings TiKV reported for this statement's
    /// coprocessor requests.
    ///
    /// The two sources are merged HERE rather than at the session, because
    /// this is the one door the session already comes through
    /// (`Session::drain_eval_warnings`): a coprocessor warning cannot be lost
    /// by a drain site that forgot the second buffer, which is exactly how
    /// TiKV's warnings stayed invisible while `response_channel` appended
    /// them correctly.
    ///
    /// DIVERGENCE: Go interleaves the two by arrival, because a `SelectResult`
    /// appends into the same handler local evaluation writes to. Here the
    /// remote ones come last. Only the ORDER differs; both sets are reported,
    /// with their codes.
    /// How many warnings this statement has recorded, which is Go's
    /// `warnCnt` bookmark in `doDupRowUpdate` (`pkg/executor/insert.go:479`).
    #[must_use]
    pub fn warning_count(&self) -> usize {
        self.warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Go `StatementContext.TruncateWarnings`: drops the warnings recorded
    /// after the first `start`, for work that is redone from that point.
    pub fn truncate_warnings(&self, start: usize) {
        self.warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .truncate(start);
    }

    /// Removes and returns the warnings recorded after the first `start`.
    pub fn split_off_warnings(&self, start: usize) -> Vec<SqlWarn> {
        let mut warnings = self
            .warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let start = start.min(warnings.len());
        warnings.split_off(start)
    }

    /// Appends warnings taken off with [`Self::split_off_warnings`].
    pub fn extend_warnings(&self, extra: Vec<SqlWarn>) {
        self.warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(extra);
    }

    /// Publishes the statement's human-readable info string for the protocol
    /// layer. The value is shared because executor helpers receive the context
    /// by reference, just like Go's `StatementContext`.
    pub fn set_message(&self, message: impl Into<String>) {
        *self
            .message
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = message.into();
    }

    /// Marks the planning of a foreign-key cascade statement (Go
    /// `FKCascadeExec.buildFKCascadePlan`), which runs after the statement's
    /// `StmtCommit` put its writes in the transaction's membuffer.
    pub fn set_plans_fk_cascade(&self, planning: bool) {
        self.plans_fk_cascade
            .store(planning, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether a foreign-key cascade statement is being planned: Go's
    /// `HasDirtyContent` then sees the tables the statement wrote, an
    /// autocommit statement's included.
    #[must_use]
    pub fn plans_fk_cascade(&self) -> bool {
        self.plans_fk_cascade.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Go `StatementContext.AddUpdatedRows`.
    pub fn add_updated_rows(&self, rows: u64) {
        self.updated_rows
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
    }

    /// Go `StatementContext.UpdatedRows`.
    #[must_use]
    pub fn updated_rows(&self) -> u64 {
        self.updated_rows.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Go `StatementContext.AddAffectedRows`: the rows a foreign-key trigger writes
    /// (`InHandleForeignKeyTrigger`) do not count, for MySQL compatibility.
    pub fn add_affected_rows(&self, rows: u64) {
        if self
            .in_handle_foreign_key_trigger
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        self.affected_rows
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
    }

    /// Go `StatementContext.AffectedRows`: the rows [`Self::add_affected_rows`]
    /// recorded.
    #[must_use]
    pub fn affected_rows(&self) -> u64 {
        self.affected_rows
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Returns the statement info string that Go exposes as `LastMessage`.
    #[must_use]
    pub fn message(&self) -> String {
        self.message
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Drains local diagnostics without consuming the shared coprocessor sinks.
    #[must_use]
    pub fn take_local_warnings(&self) -> Vec<SqlWarn> {
        std::mem::take(
            &mut *self
                .warnings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Drains local and coprocessor warnings for statement delivery.
    #[must_use]
    pub fn take_warnings(&self) -> Vec<SqlWarn> {
        let mut warnings = self.take_local_warnings();
        // Go appends the store's warnings, and those of the expressions it
        // evaluates, through `ErrCtx` -- `EvalWarnAppender`, which redacts
        // them as evaluated diagnostics once the statement reads a masked
        // column.
        let redact = self.redact_diagnostics();
        let evaluated = |warning: SqlWarn| if redact { redact_masking_warning(warning, true) } else { warning };
        // The coprocessor-equivalent batch next: these are the warnings a
        // pushed filter raised inside a source, reported TiKV-style (one entry
        // per DISTINCT message; see the field's doc).
        for warning in std::mem::take(
            &mut *self
                .cop_batch_warnings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        ) {
            if warnings.len() >= MAX_WARNING_COUNT {
                break;
            }
            warnings.push(evaluated(warning));
        }
        for warning in self.cop_warnings.take() {
            if warnings.len() >= MAX_WARNING_COUNT {
                break;
            }
            // A TiKV warning without a code is one the region could not name;
            // 1105 (`ErrUnknown`) is what TiDB reports for exactly that.
            let code = u16::try_from(warning.code.unwrap_or(1105)).unwrap_or(1105);
            warnings.push(evaluated(match warning.class {
                // Go `selectResult`: `dbterror.ClassTiKV.Synthesize(code, msg)`.
                tidb_context::WarningClass::TiKv => SqlWarn::new(
                    warning.level,
                    tidb_context::WarnErr::Terror(
                        tidb_terror::TerrorError::synthesize(
                            tidb_terror::TerrorClass::TiKv,
                            tidb_terror::TerrorCode::new(isize::try_from(code).unwrap_or(isize::MAX)),
                            warning.message,
                        ),
                    ),
                ),
                tidb_context::WarningClass::Statement => {
                    SqlWarn::with_code(warning.level, code, warning.message)
                }
            }));
        }
        warnings
    }

    /// Opens one coprocessor-equivalent evaluation: while open, warnings the
    /// evaluation raises accumulate deduplicated in the cop batch instead of
    /// the row warning buffer.
    ///
    /// The guard is not `Send`: a scan applies its filter on one thread, and
    /// nesting across sources shares the same statement's batch, which is
    /// exactly how TiKV's per-response reporting composes with several scans
    /// in one statement -- each distinct message still appears once.
    #[must_use]
    pub fn enter_cop_eval(&self) -> CopEvalGuard<'_> {
        self.cop_eval_depth.fetch_add(1, Ordering::Relaxed);
        CopEvalGuard { context: self }
    }

    /// Go `StatementContext.AppendNote`: the level an `IF EXISTS` / `IF NOT EXISTS`
    /// files the error it swallowed under.
    ///
    /// The note carries the SUPPRESSED error's own code and text rather than
    /// a second string beside it, exactly as Go's `dropTableObject` hands
    /// `AppendNote` the very `ErrBadTable` it would otherwise have returned --
    /// so the two can never drift.
    pub fn append_suppressed(&self, error: &tidb_terror::MysqlError) {
        self.append_mysql_error(WarningLevel::Note, error);
    }

    /// Go `StatementContext.AppendWarning` / `AppendNote` / `AppendError` of the error
    /// `error`, which keeps its identity.
    pub fn append_mysql_error(&self, level: WarningLevel, error: &tidb_terror::MysqlError) {
        self.push_warning(sql_warn_of(level, error));
    }

    /// Go `StatementContext.AppendWarning` / `AppendNote` / `AppendError` of `err`.
    pub fn append_warn_err(&self, level: WarningLevel, err: tidb_context::WarnErr) {
        self.push_warning(SqlWarn::new(level, err));
    }

    /// Puts back a warning taken off this context, error and all.
    pub fn append_sql_warn(&self, warning: SqlWarn) {
        self.push_warning(warning);
    }

    /// A warning known by its code and text only (see
    /// [`SqlWarn::with_code`]).
    pub fn append_leveled(&self, level: WarningLevel, code: u16, message: &str) {
        self.push_warning(SqlWarn::with_code(level, code, message));
    }

    /// The one push onto the buffer, so its retention limit lives in one
    /// place regardless of which level came through.
    fn push_warning(&self, warning: SqlWarn) {
        // Go `StaticWarnHandler`'s redactor, which `SetRedactTxnDiagnostics`
        // installs: `redactMaskingWarning`.
        let warning = if self.redact_diagnostics() { redact_masking_warning(warning, false) } else { warning };
        if self.cop_eval_depth.load(Ordering::Relaxed) > 0 {
            let mut batch = self
                .cop_batch_warnings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // TiKV's EvalWarnings keeps the FIRST of every equal (code,
            // message) pair and drops the rest, so a cast that fails once per
            // row of a whole scan reports once.
            if batch.len() < MAX_WARNING_COUNT
                && !batch.iter().any(|seen| {
                    seen.code() == warning.code() && seen.message() == warning.message()
                })
            {
                batch.push(warning);
            }
            return;
        }
        // Go keeps ONE warning buffer in order of occurrence, and a constant
        // fold raises its warnings while planning -- before anything the
        // executor raises. The fold stash is thread-local and joins this list
        // only when drained, so an executor warning appended first would
        // overtake it: move the stash in ahead of every later append.
        let folded = tidb_context::fold_warnings::take_fold_warnings();
        let mut warnings = self
            .warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for fold_warning in folded {
            if warnings.len() >= MAX_WARNING_COUNT {
                break;
            }
            warnings.push(fold_warning);
        }
        if warnings.len() >= MAX_WARNING_COUNT {
            return;
        }
        warnings.push(warning);
    }

    fn append_extra_leveled(&self, level: WarningLevel, code: u16, message: &str) {
        let mut warnings = self
            .extra_warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if warnings.len() < MAX_WARNING_COUNT {
            warnings.push(SqlWarn::with_code(level, code, message));
        }
    }
}

/// Go `StmtCtx.StatsLoad`: the synchronous statistics loads one statement
/// waits for.
pub struct PendingStatisticsLoad {
    /// Go `StatsLoad.ResultCh`, whose results are `singleflight.Result`
    /// values (`any`); the executor's `StatsStmtCtx` reads them.
    pub receivers: Box<dyn std::any::Any + Send>,
    pub items: Vec<tidb_model::StatsLoadItem>,
    pub timeout: std::time::Duration,
    pub started: std::time::Instant,
}

/// The open [`StmtContext::enter_cop_eval`] scope. Closing it returns warning
/// routing to the statement buffer.
#[must_use]
pub struct CopEvalGuard<'a> {
    context: &'a StmtContext,
}

impl Drop for CopEvalGuard<'_> {
    fn drop(&mut self) {
        self.context.cop_eval_depth.fetch_sub(1, Ordering::Relaxed);
    }
}

use tidb_tblctx::resolve_statement_clock;

/// Go `table.MutateContext` over this statement.
impl tidb_tblctx::MutateContext for StmtContext {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn allocator_runtime_stats(&self) -> Option<Arc<tidb_autoid::AllocatorRuntimeStats>> {
        self.allocator_runtime_stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn query_default_conversion_flags(&self) -> tidb_datatype::ConversionFlags {
        StmtContext::query_default_conversion_flags(self)
    }

    fn show_default_conversion_flags(&self) -> tidb_datatype::ConversionFlags {
        StmtContext::show_default_conversion_flags(self)
    }

    fn keys_read(&self) -> &KeysReadBudget {
        StmtContext::keys_read(self)
    }

    fn for_reorg(&self) -> Arc<dyn tidb_tblctx::MutateContext> {
        Arc::new(StmtContext::for_reorg(self))
    }

    fn with_new_collation_enabled(&self, enabled: bool) -> Arc<dyn tidb_tblctx::MutateContext> {
        Arc::new(self.clone().with_new_collation_enabled(enabled))
    }

    fn to_shared(&self) -> Arc<dyn tidb_tblctx::MutateContext> {
        Arc::new(self.clone())
    }

    fn write_conversion_flags(&self) -> tidb_datatype::ConversionFlags {
        StmtContext::write_conversion_flags(self)
    }

    fn update_delta_for_table(&self, physical_table_id: i64, delta: i64, count: i64) {
        StmtContext::update_delta_for_table(self, physical_table_id, delta, count);
    }

    fn staged_writes(&self) -> &tidb_kv::staged_writes::StagedWrites {
        StmtContext::staged_writes(self)
    }

    fn staged_writes_handle(&self) -> std::sync::Arc<tidb_kv::staged_writes::StagedWrites> {
        StmtContext::staged_writes_handle(self)
    }

    fn pessimistic_transaction(&self) -> bool {
        StmtContext::pessimistic_transaction(self)
    }

    fn pessimistic_check_in_prewrite(&self) -> bool {
        StmtContext::pessimistic_check_in_prewrite(self)
    }

    fn enable_mutation_checker(&self) -> bool {
        self.enable_mutation_checker
    }

    fn optimistic_transaction(&self) -> bool {
        StmtContext::optimistic_transaction(self)
    }

    fn writes_untouched_indices(&self) -> bool {
        StmtContext::writes_untouched_indices(self)
    }

    fn next_row_id_shard(&self, count: u64) -> u64 {
        StmtContext::next_row_id_shard(self, count)
    }

    fn get_reserved_row_id_alloc(&self) -> Option<&tidb_goruntime::sync::Mutex<tidb_stmtctx::ReservedRowIdAlloc>> {
        Some(&self.reserved_row_id_alloc)
    }

    fn tmp_table_max_size(&self) -> i64 {
        StmtContext::tmp_table_max_size(self)
    }

    fn row_encoding_config(&self) -> tidb_tblctx::RowEncodingConfig {
        self.row_encoding_config
    }

    fn add_temporary_table_to_txn(
        &self,
        table: &tidb_model::TableInfo,
    ) -> Option<tidb_tblctx::temporary_table::TemporaryTableHandler> {
        Some(tidb_tblctx::temporary_table::add_temporary_table_to_txn(
            &self.txn_temporary_tables,
            table,
            self.temporary_table_data.as_ref(),
        ))
    }

    fn get_temporary_table(
        &self,
        table: &tidb_model::TableInfo,
    ) -> Option<Arc<tidb_tblctx::temporary_table::TempTable>> {
        Some(tidb_tblctx::temporary_table::get_temporary_table(
            &self.txn_temporary_tables,
            table,
        ))
    }

    fn add_cached_table_handle_to_txn(
        &self,
        table_id: i64,
        handle: Arc<dyn std::any::Any + Send + Sync>,
    ) {
        self.txn_cached_tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(table_id)
            .or_insert(handle);
    }

    fn statement_memory(&self) -> tidb_variable::mem_quota::StatementMemory {
        StmtContext::statement_memory(self)
    }

    fn snapshot_read_options(&self, avg_row_bytes: f64) -> tidb_kv::SnapshotReadOptions {
        StmtContext::snapshot_read_options(self, avg_row_bytes)
    }

    fn reorg_type_flags_with_sql_mode(&self) -> tidb_datatype::ConversionFlags {
        StmtContext::reorg_type_flags_with_sql_mode(self)
    }

    fn take_warnings(&self) -> Vec<SqlWarn> {
        StmtContext::take_warnings(self)
    }

    fn append_leveled(&self, level: tidb_context::WarningLevel, code: u16, message: &str) {
        StmtContext::append_leveled(self, level, code, message);
    }


    fn strict(&self) -> bool {
        StmtContext::strict(self)
    }

    fn ignore_err(&self) -> bool {
        StmtContext::ignore_err(self)
    }

    fn new_collation_enabled(&self) -> bool {
        StmtContext::new_collation_enabled(self)
    }

    fn append_warning_parts(&self, code: u16, message: &str) {
        StmtContext::append_warning_parts(self, code, message);
    }

    fn session_zone(&self) -> tidb_datatype::SessionTimeZone {
        StmtContext::session_zone(self)
    }
}

/// Go `sctx.GetExprCtx()` as `metabuild.WithExprCtx` receives it
/// (`pkg/ddl/metabuild.go`): the session's expression context.
impl tidb_metabuild::ExprContext for StmtContext {
    fn get_eval_ctx(&self) -> &dyn tidb_metabuild::EvalContext {
        self
    }

    fn get_default_collation_for_utf8mb4(&self) -> &str {
        StmtContext::default_collation_for_utf8mb4(self)
    }

    fn get_charset_info(&self) -> (&str, &str) {
        StmtContext::connection_charset_info(self)
    }
}

/// Go `sctx.GetExprCtx().GetEvalCtx()`: the session's evaluation context.
impl tidb_metabuild::EvalContext for StmtContext {
    /// Go `SessionVars.SQLMode`, which this context carries whole as the
    /// mode a DDL job persists.
    fn sql_mode(&self) -> tidb_mysql::SqlMode {
        tidb_mysql::SqlMode(self.ddl_sql_mode)
    }

    /// Go `TypeCtx().Flags()` of a statement `ResetContextOfStmt` set up as
    /// CREATE/ALTER: the only statements that build a metabuild context.
    fn type_ctx_flags(&self) -> tidb_datatype::ConversionFlags {
        self.ddl_default_conversion_flags()
    }

    /// Go `StatementContext.AppendWarning`; `SHOW WARNINGS` renders the error through
    /// `terror.ToSQLError`, and a plain error as `ErrUnknown`.
    fn append_warning(&self, err: tidb_context::WarnErr) {
        self.append_warn_err(WarningLevel::Warning, err);
    }

    /// Go `StatementContext.AppendNote`.
    fn append_note(&self, note: tidb_context::WarnErr) {
        self.append_warn_err(WarningLevel::Note, note);
    }
}

/// Go `redactMaskingDiagnostic` of a warning's error.
fn redact_masking_warning(warning: SqlWarn, evaluated: bool) -> SqlWarn {
    use tidb_stmtctx::masking_diagnostics::{redact_masking_diagnostic, Redacted, MASKING_DIAGNOSTIC_HIDDEN};
    let (code, message) = match &warning.err {
        tidb_context::WarnErr::Terror(error) => (u16::try_from(error.code().value()).ok(), error.message()),
        tidb_context::WarnErr::Message(message) => (None, message.as_str()),
    };
    let err = match redact_masking_diagnostic(code, message, evaluated) {
        Redacted::Keep => return warning,
        Redacted::Hidden => tidb_context::WarnErr::Message(MASKING_DIAGNOSTIC_HIDDEN.to_owned()),
        Redacted::Message(message) => match &warning.err {
            tidb_context::WarnErr::Terror(error) => tidb_context::WarnErr::Terror(error.generate(message)),
            tidb_context::WarnErr::Message(_) => tidb_context::WarnErr::Message(message),
        },
    };
    SqlWarn { level: warning.level, err }
}

/// The `(code, message)` pair `SHOW WARNINGS` reports for one warning.
/// The warning Go's `StmtCtx` keeps for `error`.
pub fn sql_warn_of(level: WarningLevel, error: &tidb_terror::MysqlError) -> SqlWarn {
    SqlWarn::from_error(level, error.code, error.message.clone(), error.identity)
}

impl Columns for StmtContext {
    fn in_mview_maintenance(&self) -> bool {
        self.in_mview_maintenance
    }

    fn mlog_commit_ts_estimation(&self) -> Option<tidb_exprctx::MLogCommitTSEstimation> {
        self.mlog_commit_ts_estimation
    }

    fn in_restricted_sql(&self) -> bool {
        self.in_restricted_sql
    }

    fn auth_user(&self) -> Option<(String, String)> {
        self.current_user.as_deref().map(|identity| {
            let (user, host) = identity.rsplit_once('@').unwrap_or((identity, ""));
            (user.to_owned(), host.to_owned())
        })
    }

    /// Go `shouldRemoveColumnNumbers` (`expression/column.go:456`).
    fn remove_column_numbers(&self) -> bool {
        self.in_explain_stmt && matches!(self.explain_format, Some(crate::explain_format::ExplainFormat::PlanTree))
    }

    fn context_id(&self) -> u64 {
        if self.context_id != 0 {
            self.context_id
        } else {
            // `StmtContext::default()` is an expression-only test helper, not
            // a real statement constructor. Its allocation identity still
            // prevents two such helpers from sharing a signature cache.
            Arc::as_ptr(&self.0) as usize as u64
        }
    }

    fn use_plan_cache(&self) -> bool {
        self.range_fallback.get().is_some_and(|state| {
            state.cache_started.load(Ordering::Acquire) && state.tracker.use_cache()
        }) && !self.skip_plan_cache()
    }

    fn set_skip_plan_cache(&self, reason: &str) {
        if self.use_plan_cache() {
            Self::set_skip_plan_cache(self, reason);
        }
    }

    fn set_force_plan_cache(&self, force: bool) {
        if let Some(state) = self.range_fallback.get() {
            state.tracker.set_force_plan_cache(force);
        }
    }

    fn enable_alternative_logical_plans(&self) -> bool {
        self.enable_alternative_logical_plans
    }

    fn txn_is_explicit(&self) -> bool {
        self.txn_is_explicit
    }

    /// Go `SessionVars.PlanRedactLog()`, which every reader of this setting
    /// (the plan's rendering) uses: the plan of a statement that reads a
    /// masked column holds original values -- the result of a subquery
    /// evaluated while planning, the ranges built from it -- so it renders
    /// as with `tidb_redact_log = ON`, whatever the session has set.
    fn tidb_redact_log(&self) -> String {
        self.tidb_redact_log_ref().into_owned()
    }

    fn tidb_redact_log_ref(&self) -> std::borrow::Cow<'_, str> {
        if self.reads_masked_column() {
            return std::borrow::Cow::Borrowed("ON");
        }
        std::borrow::Cow::Borrowed(&self.enable_redact_log)
    }

    fn fts_function_is_used(&self) -> bool {
        self.fts_function_is_used.load(Ordering::Relaxed)
    }

    fn alternative_logical_plan_signals(
        &self,
    ) -> Option<&tidb_exprctx::context::AlternativeLogicalPlanSignals> {
        Some(&self.alternative_logical_plan_signals)
    }

    fn enable_vectorized_expression(&self) -> bool {
        self.enable_vectorized_expression
    }

    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }

    fn param_value(&self, order: usize) -> Result<Datum, tidb_exprctx::EvalError> {
        self.prepared_params
            .as_deref()
            .unwrap_or_default()
            .get(order)
            .cloned()
            .ok_or(tidb_exprctx::EvalError::Unsupported(
                "unbound prepared parameter",
            ))
    }

    fn connection_charset_info(&self) -> (&str, &str) {
        StmtContext::connection_charset_info(self)
    }

    fn no_unsigned_subtraction(&self) -> bool {
        StmtContext::no_unsigned_subtraction(self)
    }

    fn now(&self) -> Option<(i64, u32, i32)> {
        if !self.has_statement_clock {
            return None;
        }
        Some(*self.statement_clock.get_or_init(|| {
            resolve_statement_clock(
                self.statement_timestamp,
                self.time_zone
                    .as_ref()
                    .expect("a statement clock has a zone"),
            )
        }))
    }

    fn sysdate_is_now(&self) -> bool {
        self.sysdate_is_now
    }

    fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.time_zone
            .clone()
            .unwrap_or_else(|| tidb_datatype::SessionTimeZone::Fixed {
                name: "UTC".to_owned(),
                offset_secs: 0,
            })
    }

    fn like_default_escape(&self) -> u8 {
        self.like_default_escape
    }

    fn connection_id(&self) -> Option<u64> {
        self.connection_id
    }

    fn optimizer_use_invisible_indexes(&self) -> bool {
        self.optimizer_use_invisible_indexes
    }



    /// Go `sessionexpr`'s providers: the session-vars and current-user ones
    /// answer the statement's state as it is when a builtin reads them (Go's
    /// call `sctx.GetSessionVars()` then); the others were installed as the
    /// statement context was built.
    fn get_optional_prop_provider(
        &self,
        key: tidb_exprctx::OptionalEvalPropKey,
    ) -> Option<Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
        tidb_sessionexpr::optional_prop_provider(&Arc::new(self.clone()), key)
    }

    fn tidb_info(&self) -> String {
        tidb_printer::get_tidb_info()
    }

    fn block_encryption_mode(&self) -> tidb_exprctx::BlockEncryptionMode {
        self.block_encryption_mode
    }

    fn user_vars(&self) -> Option<&tidb_variable::user_vars::UserVars> {
        self.user_vars.as_ref()
    }

    fn builtin_function_usage_inc(&self, scalar_func_sig_name: &str) {
        if let Some(inc) = &self.handles.builtin_function_usage_inc {
            inc(scalar_func_sig_name);
        }
    }

    fn is_readonly_user_var(&self, name: &str) -> bool {
        self.readonly_user_vars.contains(name)
    }

    /// Go `SessionVars.GetUserVarVal`: names are case-insensitive, and an
    /// unset one is NULL rather than an error.
    fn get_uservar(&self, name: &str) -> Option<Datum> {
        let vars = self.user_vars.as_ref()?;
        tidb_variable::user_vars::UserVarsReader::get_user_var_val(vars, &tidb_hack::go_to_lower(name))
    }

    fn rand_next(&self) -> Option<f64> {
        self.handles.rand_session.as_ref().map(|rng| rng.gen())
    }

    fn rand_seeded_next(&self, key: usize, seed: i64) -> Option<f64> {
        Some(
            self.rand_seeded
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(key)
                .or_insert_with(|| MysqlRng::new_with_seed(seed))
                .gen(),
        )
    }

    fn current_database(&self) -> Option<String> {
        self.current_db.as_deref().map(str::to_owned)
    }

    fn max_allowed_packet(&self) -> u64 {
        self.max_allowed_packet
    }

    fn sysvar(&self, scope: Option<tidb_ast::SysVarScope>, name: &str) -> Option<Datum> {
        // Only the variables a builtin reads are answered here; the session
        // resolves every other `@@var` before the driver sees the statement.
        // `GROUP_CONCAT`'s byte budget travels this way rather than as its own
        // `Columns` method: the aggregate reads it once per statement, and the
        // trait already has a general variable channel.
        if name.eq_ignore_ascii_case("group_concat_max_len") {
            return Some(Datum::UInt(self.group_concat_max_len));
        }
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_STEP) {
            return Some(Datum::Int(self.metric_schema_step));
        }
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_RANGE_DURATION) {
            return Some(Datum::Int(self.metric_schema_range_duration));
        }
        if name.eq_ignore_ascii_case("default_collation_for_utf8mb4") {
            return Some(Datum::Bytes(
                self.default_collation_for_utf8mb4.as_bytes().to_vec(),
            ));
        }
        if name.eq_ignore_ascii_case("error_count") {
            return Some(Datum::UInt(self.client_error_count as u64));
        }
        if name.eq_ignore_ascii_case("warning_count") {
            return Some(Datum::UInt(self.client_warning_count as u64));
        }
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE) {
            return Some(Datum::UInt(self.tiflash_fine_grained_shuffle_batch_size));
        }
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_ENABLE_PARALLEL_HASHAGG_SPILL) {
            return Some(Datum::Int(i64::from(self.enable_parallel_hashagg_spill)));
        }
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_TRACK_AGGREGATE_MEMORY_USAGE) {
            return Some(Datum::Int(i64::from(self.track_aggregate_memory_usage)));
        }
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_SLOW_QUERY_FILE) {
            return Some(Datum::Bytes(self.slow_query_file.as_bytes().to_vec()));
        }
        if matches!(scope, Some(tidb_ast::SysVarScope::Global)) {
            return self
                .handles.global_sysvars
                .as_ref()
                .and_then(|accessor| accessor.get_global_sysvar(name))
                .map(|value| Datum::Bytes(value.as_bytes().to_vec()));
        }
        // A session variable this context holds no snapshot of would read
        // as its caller's default however the session set it: answer it
        // from a field filled at statement start (stmt_ctx_build) instead.
        debug_assert!(
            false,
            "StmtContext::sysvar has no snapshot of @@{name}; add it as a field filled from the session's variables"
        );
        None
    }

    fn default_week_format(&self) -> i64 {
        self.default_week_format
    }

    fn div_precision_increment(&self) -> u32 {
        self.div_precision_increment
    }

    fn windowing_use_high_precision(&self) -> bool {
        self.windowing_use_high_precision
    }

    fn division_by_zero_level(&self) -> ErrorLevel {
        self.division_by_zero
    }

    fn truncate_level(&self) -> ErrorLevel {
        self.truncate
    }

    fn bad_null_level(&self) -> ErrorLevel {
        self.bad_null
    }

    fn expr_pushdown_blacklist(&self) -> &std::collections::HashMap<String, u32> {
        StmtContext::expr_pushdown_blacklist(self)
    }

    fn strict_sql_mode(&self) -> bool {
        self.session_sql_mode().has_strict_mode()
    }

    fn type_flags(&self) -> tidb_datatype::ConversionFlags {
        if self.reorg {
            return self.reorg_type_flags_with_sql_mode();
        }
        // ResetContextOfStmt starts from DefaultStmtFlags, independently of
        // strict SQL mode. The column-write helper's strict-zero base is not
        // the expression context's base.
        self.string_type_flags
            .with_ignore_zero_date_err(true)
            .with_ignore_truncate_err(self.truncate == ErrorLevel::Ignore)
            .with_truncate_as_warning(self.truncate == ErrorLevel::Warn)
            .with_ignore_invalid_date_err(self.date_modes().allow_invalid_dates)
            .with_ignore_zero_in_date_err(self.ignore_zero_in_date())
            .with_allow_negative_to_unsigned(matches!(
                self.statement_class,
                StatementClass::Select | StatementClass::Delete | StatementClass::Other,
            ))
    }

    // Go `sessionexpr.EvalContext.AppendWarning` / `AppendNote`: the
    // statement context's `EvalWarnAppender()`.
    fn append_warning(&self, code: u16, message: &str) {
        self.append_eval_warning(SqlWarn::with_code(WarningLevel::Warning, code, message));
    }

    fn append_advice_warning(&self, code: u16, message: &str) {
        self.append_leveled(WarningLevel::Warning, code, message);
    }

    fn record_masking_policy_check(
        &self,
        policy_id: i64,
        table_id: i64,
        column_id: i64,
        operation: tidb_ast::MaskingPolicyRestrictOps,
    ) {
        StmtContext::record_masking_policy_check(
            self,
            tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck {
                policy_id,
                table_id,
                column_id,
                operation,
            },
        );
    }

    fn append_error_warning(&self, error: &tidb_mysql::errors::SqlError) {
        self.append_eval_warning(SqlWarn::from_error(
            WarningLevel::Warning,
            error.code,
            error.message.clone(),
            error.identity,
        ));
    }

    fn append_note(&self, code: u16, message: &str) {
        self.append_eval_warning(SqlWarn::with_code(WarningLevel::Note, code, message));
    }

    fn append_sql_warn(&self, warning: SqlWarn) {
        self.append_eval_warning(warning);
    }

    fn append_error_note(&self, error: &tidb_mysql::errors::SqlError) {
        self.append_eval_warning(SqlWarn::from_error(
            WarningLevel::Note,
            error.code,
            error.message.clone(),
            error.identity,
        ));
    }

    fn warning_count(&self) -> usize {
        StmtContext::warning_count(self)
    }

    fn truncate_warnings(&self, bookmark: usize) {
        self.warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .truncate(bookmark);
    }

    fn take_warnings_since(&self, bookmark: usize) -> Vec<SqlWarn> {
        let mut warnings = self
            .warnings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let taken = warnings.drain(bookmark..).collect();
        taken
    }

    /// The same three mode bits the WRITE path reads from
    /// [`Self::write_conversion_flags`], handed to expression evaluation so a
    /// `CAST` to a temporal type answers under the session's SQL mode.
    fn date_modes(&self) -> tidb_datatype::DateModes {
        StmtContext::date_modes(self)
    }




}

/// A sequence error as its producer raised it.
fn sequence_error(error: tidb_terror::TerrorError) -> tidb_exprctx::EvalError {
    tidb_exprctx::EvalError::Sequence(tidb_exprctx::SequenceEvalError::Raised(error))
}

#[cfg(test)]
mod tests {
    /// A statement that captures no DDL settings reads Go's defaults; one
    /// that captures them reads its own. The session strings the statement
    /// keeps read back as set.
    #[test]
    fn statement_settings_read_back_as_captured() {
        let context = super::StmtContext::default();
        assert!(*context.ddl_reorg_vars() == tidb_variable::session_vars::DdlReorgVars::default());
        let vars = tidb_variable::session_vars::DdlReorgVars { worker_count: 9, ..Default::default() };
        let context = context.with_ddl_reorg_vars(vars).with_enable_redact_log("MARKER").with_tiflash_pre_agg_mode("auto");
        assert_eq!(context.ddl_reorg_vars().worker_count, 9);
        assert_eq!(context.enable_redact_log(), "MARKER");
        assert_eq!(context.tiflash_pre_agg_mode(), "auto");
        let context = context.with_enable_redact_log(String::from("unknown")).with_tiflash_pre_agg_mode("x");
        assert_eq!((context.enable_redact_log(), context.tiflash_pre_agg_mode()), ("unknown", "x"));
    }

    /// Go `ResetContextOfStmt`'s `NewRuntimeStatsColl(sc.RuntimeStatsColl)`:
    /// a statement takes the previous collection back, cleared, even while
    /// a process-list row still holds it; the statement's later contexts
    /// share it; `EXPLAIN FOR CONNECTION` gets a new one.
    #[test]
    fn a_statement_reuses_the_previous_runtime_stats_collection() {
        let cache = CachedStmtCtx::new();
        cache.begin_statement();
        let first = cache.runtime_stats_coll(true);
        drop(first.get_basic_runtime_stats(7, true));
        let process_row = Arc::clone(&first);
        // A second context of the same statement shares it, stats intact.
        let inner = cache.runtime_stats_coll(true);
        assert_eq!(Arc::as_ptr(&inner), Arc::as_ptr(&first));
        assert!(inner.exists_root_stats(7));
        drop((first, inner));

        cache.begin_statement();
        let second = cache.runtime_stats_coll(true);
        assert_eq!(Arc::as_ptr(&second), Arc::as_ptr(&process_row), "reused while the row holds it");
        assert!(!second.exists_root_stats(7), "and cleared");
        drop(second.get_basic_runtime_stats(8, true));
        drop(second);

        cache.begin_statement();
        let explain_for = cache.runtime_stats_coll(false);
        assert_ne!(Arc::as_ptr(&explain_for), Arc::as_ptr(&process_row));
        assert!(process_row.exists_root_stats(8), "EXPLAIN FOR leaves the last statement's");
    }

    /// Without a boundary (a caller that builds contexts on its own), a
    /// collection is reused only once nothing else holds it.
    #[test]
    fn without_a_boundary_a_held_collection_is_shared_and_a_free_one_reused() {
        let cache = CachedStmtCtx::new();
        let first = cache.runtime_stats_coll(true);
        let first_ptr = Arc::as_ptr(&first);
        drop(first.get_basic_runtime_stats(7, true));
        drop(first);
        let second = cache.runtime_stats_coll(true);
        assert_eq!(Arc::as_ptr(&second), first_ptr);
        assert!(!second.exists_root_stats(7), "a free collection is cleared");
        drop(second.get_basic_runtime_stats(9, true));
        let third = cache.runtime_stats_coll(true);
        assert_eq!(Arc::as_ptr(&third), first_ptr, "a held one is shared");
        assert!(third.exists_root_stats(9), "and kept");
    }

    /// Go `ExecStmt.Exec`: `DeriveChecker` over the statement's group and
    /// plan digest, then `BeforeExecutor`; a switch group becomes the
    /// statement's `ResourceGroupName`, a quarantine fails the statement.
    #[test]
    fn runaway_before_executor_switches_or_refuses_the_statement() {
        struct Switching(Result<String, tidb_terror::TerrorError>);
        impl tidb_kv::RunawayChecker for Switching {
            fn before_executor(&self) -> Result<String, tidb_terror::TerrorError> {
                self.0.clone()
            }
            fn before_cop_request(&self, _: &mut tidb_proto::kvrpcpb::Context) -> Result<(), tidb_terror::TerrorError> {
                Ok(())
            }
            fn check_thresholds(&self, _: Option<&tikv_client::RuDetails>, _: i64, _: Option<&str>) -> Option<tidb_terror::TerrorError> {
                None
            }
            fn reset_total_processed_keys(&self) {}
            fn check_action(&self) -> tidb_proto::resource_manager::RunawayAction {
                tidb_proto::resource_manager::RunawayAction::NoneAction
            }
            fn check_rule_kill_action(&self) -> (String, bool) {
                (String::new(), false)
            }
        }
        let derived = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let context = |answer: Result<String, tidb_terror::TerrorError>| {
            let derived = Arc::clone(&derived);
            let answer = tidb_goruntime::sync::Mutex::new(Some(answer));
            struct Deriving {
                derived: Arc<tidb_goruntime::sync::Mutex<Vec<(String, String)>>>,
                answer: tidb_goruntime::sync::Mutex<Option<Result<String, tidb_terror::TerrorError>>>,
            }
            impl tidb_kv::RunawayCheckerDeriver for Deriving {
                fn derive_checker(
                    self: Arc<Self>,
                    group: &str,
                    _: &str,
                    sql_digest: &str,
                    plan_digest: &str,
                    _: std::time::SystemTime,
                ) -> Option<Arc<dyn tidb_kv::RunawayChecker>> {
                    assert_eq!(sql_digest, "sd");
                    self.derived.lock().unwrap().push((group.to_owned(), plan_digest.to_owned()));
                    self.answer.lock().unwrap().take().map(|answer| Arc::new(Switching(answer)) as Arc<dyn tidb_kv::RunawayChecker>)
                }
            }
            let deriver = RunawayDeriver {
                manager: Arc::new(Deriving { derived, answer }),
                original_sql: String::new(),
                start_time: std::time::SystemTime::UNIX_EPOCH,
            };
            StmtContext::for_query_with_session(
                StatementMemory::default(),
                StmtContextSessionState {
                    resource_group_name: "rg1".to_owned().into(),
                    runaway: Arc::new(StatementRunaway::new("".into(), "sd".into(), Some(deriver))),
                    ..StmtContextSessionState::default()
                },
            )
        };
        let ctx = context(Ok("rg2".to_owned()));
        assert_eq!(ctx.resource_group_name(), "rg1");
        // Go `StatementContext.GetPlanDigest` before `ExecStmt.Exec` computed it.
        assert_eq!((ctx.sql_digest(), ctx.plan_digest()), ("sd", ""));
        ctx.check_runaway_before_executor("pd").unwrap();
        assert_eq!((ctx.sql_digest(), ctx.plan_digest()), ("sd", "pd"));
        assert_eq!(ctx.resource_group_name(), "rg2");
        assert!(ctx.runaway_checker().is_some());
        assert_eq!(*derived.lock().unwrap(), [("rg1".to_owned(), "pd".to_owned())]);
        let ctx = context(Err(tidb_exeerrors::ERR_RESOURCE_GROUP_QUERY_RUNAWAY_QUARANTINE.clone()));
        assert!(ctx.check_runaway_before_executor("pd").is_err());
        assert_eq!(ctx.resource_group_name(), "rg1");

        // Without a checker (resource control off, or no runaway manager) Go
        // has no plan digest but the one the plan cache set.
        let no_checker = || {
            StmtContext::for_query_with_session(
                StatementMemory::default(),
                StmtContextSessionState {
                    runaway: Arc::new(StatementRunaway::new("".into(), "sd".into(), None)),
                    ..StmtContextSessionState::default()
                },
            )
        };
        let ctx = no_checker();
        ctx.check_runaway_before_executor("pd").unwrap();
        assert_eq!((ctx.sql_digest(), ctx.plan_digest()), ("sd", ""));
        let cached = Arc::new(std::sync::OnceLock::new());
        let ctx = no_checker().with_cached_plan_digest(Arc::clone(&cached));
        assert_eq!(ctx.plan_digest(), "");
        cached.set(("normalized".to_owned(), "cached".to_owned())).unwrap();
        assert_eq!(ctx.plan_digest(), "cached");
    }

    /// Go `StmtCtx.IsDDLJobInQueue`: a DDL marking its job queued reaches the
    /// cell the process list reads.
    #[test]
    fn a_queued_ddl_job_reaches_the_process_list_cell() {
        let cell = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(tidb_stmtctx::ProcessPlanInfo::default()));
        let ctx = super::StmtContext::for_query().with_process_plan_info_sink(std::sync::Arc::clone(&cell));
        ctx.set_ddl_job_in_queue(true);
        assert!(cell.lock().unwrap().is_ddl_job_in_queue);
        ctx.set_ddl_job_in_queue(false);
        assert!(!cell.lock().unwrap().is_ddl_job_in_queue);
    }

    /// The lazy plan sources a statement's process info keeps plan under the
    /// statement's context without its sink, so the two do not own each
    /// other. Leaving the sink out shares the statement's data rather than
    /// copying it per statement, and the statement still publishes.
    #[test]
    fn a_context_without_its_process_info_sink_shares_the_statement_data() {
        let cell = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(tidb_stmtctx::ProcessPlanInfo::default()));
        let ctx = super::StmtContext::for_query().with_process_plan_info_sink(std::sync::Arc::clone(&cell));
        let source = ctx.clone().without_process_plan_info();
        assert!(Arc::ptr_eq(&ctx.0, &source.0), "the statement data was copied");
        source.set_ddl_job_in_queue(true);
        assert!(!cell.lock().unwrap().is_ddl_job_in_queue, "the source publishes nothing");
        ctx.set_ddl_job_in_queue(true);
        assert!(cell.lock().unwrap().is_ddl_job_in_queue);
    }

    /// Go `initStats`' `RecordUsedInfo` stores a source's table entry like
    /// `sync.Map.Store`: a later source over the same physical table
    /// replaces it, and `recordUsedItemStatsStatus` adds item statuses to
    /// the entry in force.
    #[test]
    fn used_stats_ledger_records_sources_and_item_statuses() {
        let ctx = super::StmtContext::for_query();
        ctx.record_used_stats_info(7, "t".to_owned(), 100, 5, 1);
        ctx.record_used_stats_status(7, "ignored", 0, 0, 0, 2, true, "allEvicted");
        let entry = ctx.used_stats_info(7).expect("the source's entry");
        assert_eq!(
            entry.write_to_slow_log(),
            "t:stats_meta_version=100[realtime_count=5;modify_count=1][ID 2:allEvicted][]"
        );
        // The next source over the same table starts a fresh entry.
        ctx.record_used_stats_info(7, "t".to_owned(), 0, 10000, 0);
        assert_eq!(
            ctx.used_stats_info(7).unwrap().write_to_slow_log(),
            "t:stats_meta_version=pseudo[realtime_count=10000;modify_count=0]"
        );
    }



    #[test]
    fn range_fallback_honors_force_plan_cache() {
        let (control, _) =
            tidb_fixcontrol::OptimizerFixControl::parse("49736:ON").unwrap();
        let context = super::StmtContext::for_query().with_optimizer_fix_control(control);
        context.start_prepared_range_tracking();
        for _ in 0..2 {
            context.range_fallback_handler().record_range_fallback(1);
        }
        assert!(!context.skip_plan_cache());
        let warnings = context.take_warnings();
        assert_eq!(warnings.len(), 3);
    }

    #[test]
    fn range_fallback_shares_statement_warnings_and_cache_admission() {
        let context = super::StmtContext::default();
        context.start_prepared_range_tracking();
        let clone = context.clone().with_resource_group_name("worker");
        clone.range_fallback_handler().record_range_fallback(1);
        assert!(context.skip_plan_cache());
        context.start_prepared_range_tracking();
        context.range_fallback_handler().record_range_fallback(1);
        assert!(clone.skip_plan_cache());
        let warnings = context.take_warnings();
        assert_eq!(warnings.len(), 2);
        let fresh = super::StmtContext::default();
        assert!(!fresh.skip_plan_cache());
        assert!(fresh.take_warnings().is_empty());
    }

    use super::*;

    #[test]
    fn stmt_ctx_shared_reset_in_place_clears_statement_ru_root_eof() {
        let mut shared = StmtCtxShared::default();
        shared.set_ignore_calc_found_rows(true);
        shared.set_found_rows(123);
        shared.set_read_from_table_cache(true);
        shared.set_short_point_get(true);
        shared.set_preserve_found_rows(true);
        shared.record_statement_ru_root_eof();
        assert!(shared.statement_ru_root_eof());

        shared.reset_in_place();
        assert!(!shared.ignore_calc_found_rows());
        assert_eq!(shared.found_rows(), None);
        assert!(!shared.read_from_table_cache());
        assert!(!shared.short_point_get());
        assert!(!shared.preserve_found_rows());
        assert!(!shared.statement_ru_root_eof());
    }


    #[test]
    fn stats_load_wait_is_capped_and_failure_state_is_shared_by_clones() {
        let ctx = StmtContext::for_query().with_stats_load_policy(100, true, 7);
        let clone = ctx.clone().configure(|config| {
            let _ = config
                .with_stats_load_policy(100, true, 11)
                .with_executor_chunk_sizes(8, 64);
        });
        assert_eq!(ctx.stats_load_wait_ms(), 7);
        assert_eq!(clone.stats_load_wait_ms(), 11);
        assert_eq!(ctx.executor_chunk_sizes(), (32, 1024));
        assert_eq!(clone.executor_chunk_sizes(), (8, 64));
        assert!(!clone.sync_stats_failed());
        assert!(!clone.skip_plan_cache());

        ctx.report_sync_stats_failed();
        ctx.set_skip_plan_cache("sync-load timed out and fell back to pseudo stats");
        assert!(clone.sync_stats_failed());
        assert!(clone.skip_plan_cache());
    }

    #[test]
    fn sleep_sees_the_statements_killer_and_its_table_reads() {
        let session = tidb_variable::mem_quota::SessionMemory::new(-1, tidb_vardef::OomAction::Cancel, 7);
        let cancellation = session.begin_query_cancellation();
        cancellation.cancel();
        let ctx = StmtContext::for_query_with_memory(session.statement());
        // Go `doSleep` reads `SessionVars.SQLKiller` and, to decide whether to
        // reset it, `StmtCtx.TableIDs` and the DML flags.
        let vars = tidb_expropt::SessionVarsPropReader.get_session_vars(&ctx as &dyn tidb_exprctx::Columns).unwrap();
        assert!(!vars.stmt_has_table_ids());
        assert!(!vars.stmt_in_insert_update_or_delete());
        assert!(vars.sql_killer().unwrap().handle_signal().is_some(), "the cancelled statement's killer");
        ctx.mark_physical_table_reader();
        let vars = tidb_expropt::SessionVarsPropReader.get_session_vars(&ctx as &dyn tidb_exprctx::Columns).unwrap();
        assert!(vars.stmt_has_table_ids(), "a physical table reader is Go's non-empty TableIDs");
    }

    /// Go `EvalContext.GetMaxAllowedPacket`, read by every result-sizing
    /// string builtin: `SPACE(n)` past the limit is NULL with warning 1301
    /// (`handleAllowedPacketOverflowed`).
    ///
    /// Asserted through an EVALUATED builtin rather than through the getter,
    /// because the getter agreeing with the setter proves nothing: what broke
    /// was that `StmtContext` did not override the trait default at all, so
    /// every builtin sized against 64 MiB whatever the session said.
    #[test]
    fn a_string_builtin_sizes_its_result_against_this_contexts_packet_limit() {
        fn space_2000(ctx: &StmtContext) -> Datum {
            let stmt = tidb_parser::parse("SELECT SPACE(2000)").expect("the probe SQL parses");
            let tidb_ast::Stmt::Query(query) = &stmt else {
                panic!("not a query")
            };
            let tidb_ast::QueryStmt::Select(select) = &**query else {
                panic!("not a select")
            };
            let tidb_ast::SelectField::Expr { expr, .. } = &select.fields.fields()[0] else {
                panic!("not an expression field")
            };
            let expression =
                tidb_expr::column_resolver::rewrite_expr_resolved(expr, &tidb_expr::column_resolver::NoResolver)
                    .expect("SPACE rewrites");
            let mut dual = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
            dual.set_num_virtual_rows(1);
            expression
                .eval(ctx, dual.get_row(0))
                .expect("SPACE evaluates")
        }

        let default = StmtContext::for_query();
        assert!(
            matches!(space_2000(&default), Datum::String(_) | Datum::Bytes(_)),
            "the shipped 64 MiB limit fits 2000 spaces"
        );
        assert!(default.take_warnings().is_empty());

        let narrow = StmtContext::for_query().with_max_allowed_packet(1024);
        assert_eq!(space_2000(&narrow), Datum::Null);
        let warnings = narrow.take_warnings();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].code(), 1301);
    }

    /// Go `handleAllowedPacketOverflowed` (`pkg/expression/errors.go:88-96`)
    /// returns the 1301 condition as an ERROR when the statement has neither
    /// `TruncateAsWarning` nor `IgnoreTruncateErr` -- a STRICT write. Only
    /// the warning spelling existed here, so a strict `INSERT` of an
    /// oversized `SPACE()` silently stored NULL.
    #[test]
    fn a_strict_write_raises_the_packet_overflow_as_an_error() {
        
        // `for_dml(error_for_division_by_zero, strict, ignore_err)`.
        let strict = StmtContext::for_dml(true, true, false).with_max_allowed_packet(1024);
        let error = tidb_expr::expression_errors::handle_allowed_packet_overflowed(&strict, "space")
            .expect_err("a strict write must fail rather than warn");
        let wire =
            tidb_driver_error::DriverError::Exec(tidb_driver_error::ExecError::Eval(error)).to_mysql_error();
        assert_eq!(wire.code, 1301);
        assert_eq!(
            wire.message,
            "Result of space() was larger than max_allowed_packet (1024) - truncated"
        );
        assert!(
            strict.take_warnings().is_empty(),
            "the error arm appends no warning"
        );

        // Non-strict, and every read: the warning spelling, and the caller's
        // NULL stands.
        let lenient = StmtContext::for_dml(true, false, false).with_max_allowed_packet(1024);
        tidb_expr::expression_errors::handle_allowed_packet_overflowed(&lenient, "space")
            .expect("a non-strict write warns");
        let warnings = lenient.take_warnings();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].code(), 1301);
    }

    #[test]
    fn insert_ignore_keeps_the_raw_strict_sql_mode() {
        let ignored = StmtContext::for_dml(true, true, true);

        assert!(
            !ignored.strict(),
            "IGNORE makes value conversion errors lenient"
        );
        assert!(
            Columns::strict_sql_mode(&ignored),
            "CHAR decoding reads the session SQL mode, not the IGNORE policy"
        );
    }

    #[test]
    fn connection_id_absent_by_default() {
        assert_eq!(StmtContext::for_query().connection_id(), None);
    }

    #[test]
    fn lazy_statement_clock_initializes_once_across_clones() {
        let ctx = StmtContext::for_query().with_lazy_clock(
            Some(1_700_000_000.654_321),
            tidb_datatype::SessionTimeZone::Fixed {
                name: "+00:00".to_owned(),
                offset_secs: 0,
            },
        );
        assert!(ctx.has_statement_clock);
        let shared = &ctx.statement_clock;
        assert!(shared.get().is_none());

        let worker = ctx.clone().with_resource_group_name("worker");
        assert_eq!(ctx.resource_group_name(), "default");
        assert_eq!(worker.resource_group_name(), "worker");
        assert_eq!(Columns::now(&ctx), Some((1_700_000_000, 654_320_955, 0)));
        assert_eq!(Columns::now(&worker), Columns::now(&ctx));
        assert!(Arc::ptr_eq(&ctx.statement_clock, &worker.statement_clock));
    }

    /// Go's `StaticWarnHandler` stops appending at `math.MaxUint16`, so a
    /// non-strict bulk write that converts millions of values retains the
    /// first 65,535 rather than one entry per value.
    #[test]
    fn the_warning_buffer_stops_at_the_source_retention_limit() {
        let ctx = StmtContext::for_query();
        for index in 0..MAX_WARNING_COUNT + 16 {
            ctx.append_warning_parts(1292, &format!("value {index}"));
        }
        let warnings = ctx.take_warnings();
        assert_eq!(warnings.len(), MAX_WARNING_COUNT);
        // The entries kept are the FIRST ones: Go appends until the limit and
        // then drops, rather than evicting the oldest.
        assert_eq!(warnings[0].message(), "value 0");
        assert_eq!(warnings[MAX_WARNING_COUNT - 1].message(), "value 65534");
    }

    #[test]
    fn connection_id_reports_the_attached_value() {
        let ctx = StmtContext::for_query().with_connection_id(Some(7));
        assert_eq!(ctx.connection_id(), Some(7));
    }

    /// Go `builtinCurrentResourceGroupSig` reads the effective
    /// `StmtCtx.ResourceGroupName`, which is the value storage requests also
    /// receive after statement-hint activation.
    #[test]
    fn current_resource_group_evaluates_from_statement_context() {
        let stmt = tidb_parser::parse("SELECT CURRENT_RESOURCE_GROUP()")
            .expect("the information builtin parses");
        let tidb_ast::Stmt::Query(query) = &stmt else {
            panic!("not a query")
        };
        let tidb_ast::QueryStmt::Select(select) = &**query else {
            panic!("not a select")
        };
        let tidb_ast::SelectField::Expr { expr, .. } = &select.fields.fields()[0] else {
            panic!("not an expression field")
        };
        let expression =
            tidb_expr::column_resolver::rewrite_expr_resolved(expr, &tidb_expr::column_resolver::NoResolver)
                .expect("CURRENT_RESOURCE_GROUP rewrites");
        let mut dual = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
        dual.set_num_virtual_rows(1);
        let ctx = StmtContext::for_query().with_resource_group_name("rg1");
        assert_eq!(
            expression
                .eval(&ctx, dual.get_row(0))
                .expect("CURRENT_RESOURCE_GROUP evaluates"),
            Datum::new_string_datum(b"rg1".to_vec())
        );
    }

    #[test]
    fn rand_next_is_unsupported_without_a_session_generator() {
        assert_eq!(StmtContext::for_query().rand_next(), None);
    }

    #[test]
    fn rand_next_advances_the_attached_session_generator() {
        let rng = Arc::new(MysqlRng::new_with_seed(1));
        let ctx = StmtContext::for_query().with_rand_session(Arc::clone(&rng));
        // Matches `MysqlRng::new_with_seed(1)`'s own pinned sequence
        // (`tidb-util::mathutil`'s source seed vectors), read through the
        // `Columns` seam instead of the generator directly.
        assert_eq!(ctx.rand_next(), Some(0.40540353712197724));
        assert_eq!(ctx.rand_next(), Some(0.8716141803857071));
    }

    #[test]
    fn rand_seeded_next_is_one_generator_per_key_advancing_across_calls() {
        let ctx = StmtContext::for_query();
        assert_eq!(ctx.rand_seeded_next(1, 1), Some(0.40540353712197724));
        assert_eq!(ctx.rand_seeded_next(1, 1), Some(0.8716141803857071));
        // A different key is seeded independently, even with the same seed.
        assert_eq!(ctx.rand_seeded_next(2, 1), Some(0.40540353712197724));
    }

    #[test]
    fn reorg_flags_are_not_ddl_default_admission_flags() {
        let strict =
            StmtContext::for_dml(true, true, false).with_date_modes(tidb_datatype::DateModes {
                no_zero_date: true,
                no_zero_in_date: true,
                allow_invalid_dates: false,
            });
        let flags = strict.reorg_type_flags_with_sql_mode();
        assert!(!flags.truncate_as_warning());
        assert!(!flags.ignore_zero_date_err());
        assert!(!flags.ignore_zero_in_date_err());
        assert!(!flags.ignore_invalid_date_err());
        assert!(flags.cast_time_to_year_through_concat());
        assert_ne!(flags, strict.ddl_default_conversion_flags());

        let permissive =
            StmtContext::for_dml(true, false, false).with_date_modes(tidb_datatype::DateModes {
                no_zero_date: true,
                no_zero_in_date: true,
                allow_invalid_dates: true,
            });
        let flags = permissive.reorg_type_flags_with_sql_mode();
        assert!(flags.truncate_as_warning());
        assert!(!flags.ignore_zero_date_err());
        assert!(flags.ignore_zero_in_date_err());
        assert!(flags.ignore_invalid_date_err());
        assert!(flags.cast_time_to_year_through_concat());
    }

    #[test]
    fn prepared_type_flags_preserve_statement_class_and_policy() {
        let modes = tidb_datatype::DateModes::TIDB_DEFAULT_SQL_MODE;
        let query = StmtContext::for_query().with_date_modes(modes);
        assert_eq!(query.type_flags().bits(), 30);
        let base = StmtContext::for_dml(true, true, false).with_date_modes(modes);
        let insert = base.clone().with_statement_class(StatementClass::Insert);
        let update = base.clone().with_statement_class(StatementClass::Update);
        let delete = base.clone().with_statement_class(StatementClass::Delete);
        assert_eq!(insert.type_flags().bits(), 8);
        assert_eq!(update.type_flags().bits(), 8);
        assert_eq!(delete.type_flags().bits(), 12);
        assert_eq!(update.push_down_flags(), delete.push_down_flags());
        let ignored = StmtContext::for_dml(true, true, true)
            .with_date_modes(modes)
            .with_statement_class(StatementClass::Insert);
        assert_eq!(ignored.type_flags().bits(), 26);
        let strings = tidb_datatype::ConversionFlags::from_bits(u16::MAX);
        let with_strings = query.clone().with_string_type_flags(strings);
        assert_eq!(with_strings.type_flags().bits(), 30 | 64 | 128 | 256);
        assert_eq!(query.type_flags().bits(), 30);
    }

    #[test]
    fn cached_stmt_ctx_reuses_two_slots_and_resets_state() {
        let cache = CachedStmtCtx::new();

        let ctx1 = cache
            .acquire_for_query(StatementMemory::default(), StmtContextSessionState::default())
            .with_in_explain_stmt(true)
            .with_strict(false);
        let ptr0 = Arc::as_ptr(&ctx1.0);
        let warn_ptr0 = Arc::as_ptr(&ctx1.warnings);
        let id1 = ctx1.context_id();
        ctx1.append_warning_parts(1234, "stale warning");
        ctx1.append_extra_warning_parts(1235, "stale extra");
        ctx1.set_message("stale message");
        ctx1.add_affected_rows(7);
        ctx1.add_updated_rows(5);
        ctx1.cop_warnings.append_warning("stale cop warning");
        assert_eq!(Arc::strong_count(&ctx1.0), 1);
        drop(ctx1);

        let ctx2 = cache.acquire_for_dml(
            true,
            true,
            false,
            StatementMemory::default(),
            StmtContextSessionState::default(),
        );
        let ptr1 = Arc::as_ptr(&ctx2.0);
        let id2 = ctx2.context_id();
        assert_ne!(ptr0, ptr1);
        assert_ne!(id1, id2);
        assert!(ctx2.strict());
        drop(ctx2);

        let ctx3 = cache.acquire_for_query(
            StatementMemory::default(),
            StmtContextSessionState::default(),
        );
        assert_eq!(Arc::as_ptr(&ctx3.0), ptr0);
        assert_eq!(Arc::as_ptr(&ctx3.warnings), warn_ptr0);
        assert_eq!(Arc::strong_count(&ctx3.0), 1);
        assert_ne!(ctx3.context_id(), id1);
        assert_ne!(ctx3.context_id(), id2);
        assert!(!ctx3.in_explain_stmt());
        assert!(ctx3.strict());
        assert!(ctx3.take_warnings().is_empty());
        assert!(ctx3.take_extra_warnings().is_empty());
        assert_eq!(ctx3.message(), "");
        assert_eq!(ctx3.affected_rows(), 0);
        assert_eq!(ctx3.updated_rows(), 0);
        assert!(ctx3.cop_warnings.is_empty());
        drop(ctx3);

        let ctx4 = cache.acquire_for_query(
            StatementMemory::default(),
            StmtContextSessionState::default(),
        );
        assert_eq!(Arc::as_ptr(&ctx4.0), ptr1);
        assert_eq!(Arc::strong_count(&ctx4.0), 1);
    }

    #[test]
    fn cached_stmt_ctx_falls_back_when_reference_count_held_or_slot_in_use() {
        let cache = CachedStmtCtx::new();

        let c0 = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        let ptr0 = Arc::as_ptr(&c0.0);
        drop(c0);
        let c1 = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        let ptr1 = Arc::as_ptr(&c1.0);
        drop(c1);

        assert!(cache.ref_count().try_increase());
        let observed = cache.acquire_for_query(
            StatementMemory::default(),
            StmtContextSessionState::default(),
        );
        assert_ne!(Arc::as_ptr(&observed.0), ptr0);
        assert_ne!(Arc::as_ptr(&observed.0), ptr1);
        cache.ref_count().decrease();
        drop(observed);

        let live0 = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        assert_eq!(Arc::as_ptr(&live0.0), ptr0);
        let live1 = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        assert_eq!(Arc::as_ptr(&live1.0), ptr1);
        let overflow = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        assert_ne!(Arc::as_ptr(&overflow.0), ptr0);
        assert_ne!(Arc::as_ptr(&overflow.0), ptr1);

        drop(overflow);
        drop(live1);
        drop(live0);

        let reused = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        assert!(Arc::as_ptr(&reused.0) == ptr0 || Arc::as_ptr(&reused.0) == ptr1);
    }

    #[test]
    fn cached_stmt_ctx_does_not_alias_shared_inner_arc_and_releases_memory_on_drop() {
        let cache = CachedStmtCtx::new();
        let sess_mem = tidb_variable::mem_quota::SessionMemory::new(
            1 << 20,
            OomAction::Cancel,
            11,
        );
        let stmt_mem = sess_mem.statement();
        let stmt_tracker = Arc::clone(stmt_mem.stmt_tracker());

        let c0 = cache.acquire_for_query(stmt_mem, StmtContextSessionState::default());
        let ptr0 = Arc::as_ptr(&c0.0);
        let leaked_cop_warnings = c0.cop_warnings.clone();
        leaked_cop_warnings.append_warning("retained externally");
        drop(c0);

        assert_eq!(Arc::strong_count(&stmt_tracker), 1);

        let c1 = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        drop(c1);

        let c2 = cache.acquire_for_query(StatementMemory::default(), StmtContextSessionState::default());
        assert_eq!(Arc::as_ptr(&c2.0), ptr0);
        assert!(!c2.cop_warnings.shares_handler_with(&leaked_cop_warnings));
        assert!(c2.cop_warnings.is_empty());
        assert_eq!(leaked_cop_warnings.len(), 1);
    }

    #[test]
    fn stmt_ctx_shared_reset_in_place_clears_all_fields() {
        let mut shared = Arc::new(StmtCtxShared::default());
        let ptr = Arc::as_ptr(&shared);
        shared.set_ignore_calc_found_rows(true);
        shared.set_found_rows(42);
        shared.set_read_from_table_cache(true);
        shared.set_short_point_get(true);
        shared.set_preserve_found_rows(true);

        Arc::get_mut(&mut shared).unwrap().reset_in_place();
        assert_eq!(Arc::as_ptr(&shared), ptr);
        assert!(!shared.ignore_calc_found_rows());
        assert_eq!(shared.found_rows(), None);
        assert!(!shared.read_from_table_cache());
        assert!(!shared.short_point_get());
        assert!(!shared.preserve_found_rows());
    }

    #[test]
    fn cached_stmt_ctx_init_statement_trackers_alternates_two_slots_and_guards_observers() {
        let cache = CachedStmtCtx::new();
        let (mem0, disk0) = cache.init_statement_trackers(tidb_memory::LABEL_FOR_SQL_TEXT, -1);
        let ptr_mem0 = Arc::as_ptr(&mem0);
        let ptr_disk0 = Arc::as_ptr(&disk0);
        let _ = mem0.consume(128);
        // Simulate ProcessInfo holding slot 0 while statement 2 starts.
        let process_info_held = Arc::clone(&mem0);
        drop(mem0);
        drop(disk0);

        let (mem1, disk1) = cache.init_statement_trackers(tidb_memory::LABEL_FOR_SQL_TEXT, -1);
        let ptr_mem1 = Arc::as_ptr(&mem1);
        let ptr_disk1 = Arc::as_ptr(&disk1);
        assert_ne!(ptr_mem1, ptr_mem0);
        assert_ne!(ptr_disk1, ptr_disk0);
        // Statement 2 publishes mem1 into ProcessInfo, releasing mem0.
        let process_info_held = {
            drop(process_info_held);
            Arc::clone(&mem1)
        };
        drop(mem1);
        drop(disk1);

        // Statement 3 reuses slot 0 in place with zeroed state.
        let (mem2, disk2) = cache.init_statement_trackers(tidb_memory::LABEL_FOR_SQL_TEXT, -1);
        assert_eq!(Arc::as_ptr(&mem2), ptr_mem0);
        assert_eq!(Arc::as_ptr(&disk2), ptr_disk0);
        assert_eq!(mem2.bytes_consumed(), 0);
        drop(process_info_held);

        // While slot 0 is still held (e.g. open cursor), wrap-around allocates fresh
        // trackers without mutating the retained ones.
        let (mem3, disk3) = cache.init_statement_trackers(tidb_memory::LABEL_FOR_SQL_TEXT, -1);
        assert_eq!(Arc::as_ptr(&mem3), ptr_mem1);
        assert_eq!(Arc::as_ptr(&disk3), ptr_disk1);
        drop(mem3);
        drop(disk3);

        let (mem4, disk4) = cache.init_statement_trackers(tidb_memory::LABEL_FOR_SQL_TEXT, -1);
        assert_ne!(Arc::as_ptr(&mem4), ptr_mem0);
        assert_ne!(Arc::as_ptr(&disk4), ptr_disk0);
        drop(mem2);
        drop(disk2);
        drop(mem4);
        drop(disk4);

        // Frozen ref_count falls back to fresh allocations without mutating slots.
        assert!(cache.ref_count().try_increase());
        let (mem_obs, disk_obs) = cache.init_statement_trackers(tidb_memory::LABEL_FOR_SQL_TEXT, -1);
        assert_ne!(Arc::as_ptr(&mem_obs), ptr_mem1);
        assert_ne!(Arc::as_ptr(&disk_obs), ptr_disk1);
        cache.ref_count().decrease();
    }
}

/// The scanner's view of a session `SQLMode` (Go's lexer reads these bits
/// from the same mode).
#[must_use]
pub const fn scanner_sql_mode(mode: tidb_mysql::SqlMode) -> tidb_lexer::SqlMode {
    tidb_lexer::SqlMode {
        real_as_float: mode.has_real_as_float_mode(),
        no_backslash_escapes: mode.has_no_backslash_escapes_mode(),
        ansi_quotes: mode.has_ansi_quotes_mode(),
        high_not_precedence: mode.has_high_not_precedence_mode(),
        ignore_space: mode.has_ignore_space_mode(),
        pipes_as_concat: mode.has_pipes_as_concat_mode(),
        strict_mode: mode.has_strict_mode(),
    }
}

/// `StmtCtx.Priority`'s stored code.
const fn priority_code(priority: tidb_ast::StatementPriority) -> u8 {
    match priority {
        tidb_ast::StatementPriority::None => 0,
        tidb_ast::StatementPriority::Low => 1,
        tidb_ast::StatementPriority::High => 2,
        tidb_ast::StatementPriority::Delayed => 3,
    }
}

/// A session string the statement keeps: one of the variable's own spellings
/// is borrowed, anything else copied.
fn static_or_owned(value: &str, statics: &[&'static str]) -> std::borrow::Cow<'static, str> {
    statics
        .iter()
        .find(|known| **known == value)
        .map_or_else(|| std::borrow::Cow::Owned(value.to_owned()), |known| std::borrow::Cow::Borrowed(*known))
}

/// The empty shared string, reused rather than allocated per statement.
fn empty_arc_str() -> Arc<str> {
    static EMPTY: std::sync::LazyLock<Arc<str>> = std::sync::LazyLock::new(|| Arc::from(""));
    Arc::clone(&EMPTY)
}

/// The `default` resource group's name, shared rather than allocated per
/// statement.
#[must_use]
pub fn default_resource_group_name() -> Arc<str> {
    static DEFAULT: std::sync::LazyLock<Arc<str>> = std::sync::LazyLock::new(|| Arc::from("default"));
    Arc::clone(&DEFAULT)
}
