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

//! `tidb_mem_quota_query` enforcement: the session and per-statement memory
//! trackers, and the OOM action `tidb_mem_oom_action` selects.
//!
//! The trackers and the killer are Go `SessionVars.MemTracker`,
//! `DiskTracker` and `SQLKiller` with the statement's `StmtCtx.MemTracker`
//! hung beneath (`pkg/sessionctx/variable`, which imports `stmtctx`); what
//! installs them is the executor side of Go's `ResetContextOfStmt`
//! (`pkg/executor/select.go`), which builds exactly this shape per statement:
//!
//! ```text
//! SessionVars.MemTracker   LabelForSession, limit = tidb_mem_quota_query
//!                          action = PanicOnExceed (CANCEL) / LogOnExceed (LOG)
//!   └─ StmtCtx.MemTracker  LabelForSQLText, no limit of its own
//!        └─ operator trackers, one per memory-tracked executor
//! ```
//!
//! The limit lives on the SESSION tracker, not the statement one, and every
//! operator's tracker hangs off the statement tracker -- so an operator's
//! `Consume` bubbles to the session root, and the root is where the action
//! fires. That placement is what makes a quota a per-statement bound even
//! though it is a session-scoped tracker: `ResetContextOfStmt` detaches and
//! re-attaches a fresh statement tracker for each statement.
//!
//! FAITHFUL ADAPTATION (transport, not accounting): Go's `PanicOnExceed`
//! sends `QueryMemoryExceeded` to the session's `SQLKiller` and then PANICS
//! with the kill error, which `pkg/executor`'s recover turns back into the
//! statement's error. Panicking across an operator is Go-runtime shaping, not
//! observable behavior, so [`CancelOnExceed`] here sends the same kill signal
//! to the statement's canonical killer and stops; the accounting operator
//! then calls [`StatementMemory::check`], which polls that killer and returns
//! the error it yields. The errno, the SQL state and the message text come
//! from the ported `SqlKiller`/`exeerrors` path unchanged -- errno 8175,
//! `ErrMemoryExceedForQuery` (captured: `[executor:8175]Your query has been
//! cancelled due to exceeding the allowed memory limit for a single SQL
//! query. Please try narrowing your query scope or increase the
//! tidb_mem_quota_query limit and try again.[conn=1]`).
//!
//! WHICH OPERATORS ACCOUNT: the sort (`tidb_kv::sort`), and the WRITE path --
//! `UPDATE`, `DELETE`, `INSERT`/`REPLACE`, and the rows a foreign-key cascade
//! reads and rewrites -- through [`WriteMemory`], whose doc states what is
//! counted and how it differs from Go's chunk arithmetic. A read path other
//! than the sort still accounts nothing, so a `SELECT` under a small quota
//! runs to completion here where TiDB cancels it.

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use tidb_goruntime::sync::Mutex;

use tidb_datatype::{estimated_mem_usage, Datum};
use tidb_memory::{
    ActionOnExceed, ArcAction, BaseOomAction, KillSignalTransport, LogOnExceed, Tracker,
    DEF_MEM_QUOTA_QUERY, DEF_PANIC_PRIORITY, LABEL_FOR_SESSION, LABEL_FOR_SQL_TEXT,
};
use tidb_spill_storage::{SpillEncryptionMethod, SpillStorage, SpillStorageSpec};
use tidb_sqlkiller::{KillSignal, SqlKiller};

use tidb_vardef::OomAction;



pub use tidb_memory::KillStop;

/// Go `PanicOnExceed` in everything but its panic: it sends
/// `QueryMemoryExceeded` to a killer, once, and logs the overrun.
struct CancelOnExceed {
    base: BaseOomAction,
    killer: Arc<SqlKiller>,
    conn_id: u64,
    log_hook: Option<OomLogHook>,
    acted: AtomicBool,
}

/// Go `memory.LogOnExceed.SetLogHook`'s hook: the domain's
/// `ExpensiveQueryHandle().LogOnQueryExceedMemQuota`, called with the
/// connection ID instead of the action's own log line.
pub type OomLogHook = Arc<dyn Fn(u64) + Send + Sync>;

impl ActionOnExceed for CancelOnExceed {
    fn action(&self, t: &Arc<Tracker>) {
        // Go `PanicOnExceed.Action`: the hook, or Go's log line.
        if !self.acted.swap(true, SeqCst) {
            match &self.log_hook {
                Some(hook) => hook(self.conn_id),
                None => tidb_logutil::bg_logger().warn(
                    "memory exceeds quota",
                    &[
                        tidb_log::Field::new("conn", tidb_log::Value::U64(t.session_id.load(SeqCst))),
                        tidb_logutil::zap_error(tidb_memory::mem_exceed_error(t)),
                    ],
                ),
            }
        }
        self.killer
            .send_kill_signal(KillSignal::QueryMemoryExceeded);
    }

    fn set_fallback(&self, a: Option<ArcAction>) {
        self.base.set_fallback(a);
    }

    fn get_fallback(&self) -> Option<ArcAction> {
        self.base.get_fallback()
    }

    /// Go `PanicOnExceed.GetPriority`.
    fn get_priority(&self) -> i64 {
        DEF_PANIC_PRIORITY
    }

    fn set_finished(&self) {
        self.base.set_finished();
    }

    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

fn fallback_spill_storage() -> Arc<SpillStorage> {
    static STORAGE: OnceLock<Arc<SpillStorage>> = OnceLock::new();
    Arc::clone(STORAGE.get_or_init(|| {
        let path =
            std::env::temp_dir().join(format!("tidb-rust-standalone-spill-{}", std::process::id()));
        Arc::new(
            SpillStorage::open(SpillStorageSpec {
                path,
                quota_bytes: -1,
                encryption: SpillEncryptionMethod::Plaintext,
            })
            .expect("standalone executor spill storage"),
        )
    }))
}

/// Go `ResetContextOfStmt`'s OOM action for the session tracker:
/// `PanicOnExceed` (here [`CancelOnExceed`]) or `LogOnExceed`, each with
/// `SetLogHook(logOnQueryExceedMemQuota)`.
fn install_oom_action(
    session: &Arc<Tracker>,
    oom_action: OomAction,
    connection_id: u64,
    config: &mut SessionMemoryConfig,
) {
    let killer = &session.killer;
    killer.reset();
    killer.conn_id.store(connection_id, SeqCst);
    match oom_action {
        OomAction::Cancel => {
            // The statement end's detach unbinds the session root's actions
            // (Go `Detach`); the action is reinstalled only when nothing
            // else holds it (no slot, no other action's fallback chain).
            let reusable = config.cancel_action.as_ref().filter(|action| {
                Arc::strong_count(action) == 1
                    && action.conn_id == connection_id
                    && Arc::ptr_eq(&action.killer, killer)
                    && match (&action.log_hook, &config.log_hook) {
                        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                        (None, None) => true,
                        _ => false,
                    }
                    && !action.acted.load(SeqCst)
                    && !action.base.is_finished()
                    && action.base.get_fallback().is_none()
            });
            let action = match reusable {
                Some(action) => Arc::clone(action),
                None => {
                    let action = Arc::new(CancelOnExceed {
                        base: BaseOomAction::default(),
                        killer: Arc::clone(killer),
                        conn_id: connection_id,
                        log_hook: config.log_hook.clone(),
                        acted: AtomicBool::new(false),
                    });
                    config.cancel_action = Some(Arc::clone(&action));
                    action
                }
            };
            session.set_action_on_exceed(Some(action as tidb_memory::ArcAction));
        }
        OomAction::Log => {
            config.cancel_action = None;
            let mut action = LogOnExceed::default();
            action.conn_id = connection_id;
            if let Some(hook) = &config.log_hook {
                let hook = Arc::clone(hook);
                action.set_log_hook(Box::new(move |conn_id| hook(conn_id)));
            }
            session.set_action_on_exceed(Some(Arc::new(action)));
        }
    }
}

fn refresh_global_disk_attachment(
    disk_session: &Arc<Tracker>,
    tmp_storage_on_oom: bool,
    spill_storage: Option<&Arc<SpillStorage>>,
) {
    disk_session.detach();
    if tmp_storage_on_oom {
        if let Some(storage) = spill_storage {
            disk_session.attach_to_global_tracker(storage.global_tracker());
        }
    }
}

/// One connection's persistent memory and disk accounting roots.
///
/// Go retains `SessionVars.MemTracker`/`DiskTracker` across statements, while
/// `ResetContextOfStmt` installs a fresh statement tracker, OOM action and
/// kill signal for each execution. Keeping that split explicit prevents one
/// cancelled cursor materialization from poisoning the next execution while
/// still charging all open cursors to the same connection quota.
#[derive(Clone)]
pub struct SessionMemory {
    roots: Arc<SessionRoots>,
    config: Arc<Mutex<SessionMemoryConfig>>,
    query_cancellation: tidb_sqlkiller::QueryCancellation,
}

/// A session's memory and disk roots, one handle for a statement to take.
/// The memory root's `killer` is the session's SQL killer (Go
/// `SessionVars.SQLKiller`).
struct SessionRoots {
    session: Arc<Tracker>,
    disk_session: Arc<Tracker>,
}

/// Whether statements register with `arbitrator`.
fn arbitrates(arbitrator: &Arc<tidb_memory::MemArbitrator>) -> bool {
    arbitrator.work_mode() != tidb_memory::ArbitratorWorkMode::Disable
}

/// The process's spill storage behind the session's own handle: every
/// statement takes and drops one, and a count of the storage's own would be
/// one cache line every connection writes.
type SessionSpillStorage = Arc<Arc<SpillStorage>>;

#[derive(Clone)]
struct SessionMemoryConfig {
    log_hook: Option<OomLogHook>,
    spill_storage: Option<SessionSpillStorage>,
    arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
    tmp_storage_on_oom: bool,
    oom_action: OomAction,
    /// The `CANCEL` action the last statement installed on the session
    /// tracker, reused while it is still installed, has not fired and is
    /// built from the same inputs: Go allocates one per statement, and an
    /// unfired one with no fallback behaves as a new one.
    cancel_action: Option<Arc<CancelOnExceed>>,
}

pub struct StatementLifetime {
    stmt: Arc<Tracker>,
    pub disk_stmt: Arc<Tracker>,
    finished: AtomicBool,
}

impl StatementLifetime {
    fn finish(&self) {
        if self.finished.swap(true, SeqCst) {
            return;
        }
        self.stmt.detach_mem_arbitrator(false);
        self.stmt.detach();
        self.disk_stmt.detach();
    }
}

impl Drop for StatementLifetime {
    fn drop(&mut self) {
        self.finish();
    }
}

impl SessionMemory {
    /// Creates persistent session roots. Call [`Self::statement`] for each
    /// execution; the returned statement owns fresh cancellation state.
    #[must_use]
    pub fn new(quota: i64, oom_action: OomAction, connection_id: u64) -> Self {
        let session = Tracker::new(LABEL_FOR_SESSION, -1);
        session.set_bytes_limit(quota);
        session.is_root_tracker_of_sess.store(true, SeqCst);
        session.session_id.store(connection_id, SeqCst);
        session.set_kill_signal_transport(KillSignalTransport::Deferred);

        let disk_session = Tracker::new(LABEL_FOR_SESSION, -1);
        disk_session.session_id.store(connection_id, SeqCst);

        Self {
            roots: Arc::new(SessionRoots { session, disk_session }),
            config: Arc::new(Mutex::new(SessionMemoryConfig {
                log_hook: None,
                spill_storage: None,
                arbitrator: None,
                tmp_storage_on_oom: true,
                oom_action,
                cancel_action: None,
            })),
            query_cancellation: tidb_sqlkiller::QueryCancellation::default(),
        }
    }

    /// Installs the OOM actions' log hook (Go `ResetContextOfStmt`'s
    /// `sessDom.ExpensiveQueryHandle().LogOnQueryExceedMemQuota`).
    pub fn set_log_hook(&self, hook: OomLogHook) {
        self.config.lock().unwrap().log_hook = Some(hook);
    }

    /// The session's SQL killer (Go `SessionVars.SQLKiller`), shared by every
    /// statement this session runs.
    #[must_use]
    pub fn sql_killer(&self) -> &Arc<SqlKiller> {
        &self.roots.session.killer
    }

    /// Starts the cancellation lifetime for one wire command.
    #[must_use]
    pub fn begin_query_cancellation(&self) -> tidb_sqlkiller::StatementCancellation {
        self.query_cancellation.begin(Arc::clone(&self.roots.session.killer))
    }

    /// Sets `@@tidb_enable_tmp_storage_on_oom` for subsequently created
    /// statements.
    #[must_use]
    pub fn with_tmp_storage_on_oom(self, enabled: bool) -> Self {
        self.set_tmp_storage_on_oom(enabled);
        self
    }

    /// Installs the process spill authority on the persistent disk root.
    #[must_use]
    pub fn with_spill_storage(self, storage: Arc<SpillStorage>) -> Self {
        self.set_spill_storage(storage);
        self
    }

    /// Installs the server-owned memory arbitrator for subsequently created
    /// statement roots. Existing statements retain their own registration
    /// until they finish, just as Go keeps the tracker chosen at execution
    /// start.
    #[must_use]
    pub fn with_mem_arbitrator(self, arbitrator: Arc<tidb_memory::MemArbitrator>) -> Self {
        self.set_mem_arbitrator(arbitrator);
        self
    }

    /// Reconfigures the policy read for the next statement while retaining
    /// this connection's session roots and any cursor bytes below them.
    ///
    /// Go mutates `SessionVars.MemTracker` in `ResetContextOfStmt`; replacing
    /// the root here would strand a cursor opened by the preceding statement
    /// outside the current connection's accounting tree.
    pub fn configure(&self, quota: i64, oom_action: OomAction, tmp_storage_on_oom: bool) {
        self.roots.session.set_bytes_limit(quota);
        let mut config = self.config.lock().unwrap();
        config.oom_action = oom_action;
        let refresh_disk = config.tmp_storage_on_oom != tmp_storage_on_oom;
        config.tmp_storage_on_oom = tmp_storage_on_oom;
        let storage = config.spill_storage.as_deref().filter(|_| refresh_disk).map(Arc::clone);
        drop(config);
        if refresh_disk {
            refresh_global_disk_attachment(
                &self.roots.disk_session,
                tmp_storage_on_oom,
                storage.as_ref(),
            );
        }
    }

    /// Gives the persistent roots the connection identity the front end just
    /// assigned. Existing children are statement-scoped and are never moved
    /// between connection ids.
    pub fn set_connection_id(&self, connection_id: u64) {
        self.roots.session.session_id.store(connection_id, SeqCst);
        self.roots.disk_session.session_id.store(connection_id, SeqCst);
    }

    /// Installs the server's immutable spill authority without replacing the
    /// session roots that already own open cursor accounting.
    pub fn set_spill_storage(&self, storage: Arc<SpillStorage>) {
        let mut config = self.config.lock().unwrap();
        config.spill_storage = Some(Arc::new(storage));
        let tmp_storage_on_oom = config.tmp_storage_on_oom;
        let storage = config.spill_storage.as_deref().map(Arc::clone);
        drop(config);
        refresh_global_disk_attachment(&self.roots.disk_session, tmp_storage_on_oom, storage.as_ref());
    }

    /// Replaces the global arbitrator used by future statements without
    /// moving this connection's persistent tracker roots.
    pub fn set_mem_arbitrator(&self, arbitrator: Arc<tidb_memory::MemArbitrator>) {
        self.config.lock().unwrap().arbitrator = Some(arbitrator);
    }

    /// Updates only the future-statement spill decision.
    pub fn set_tmp_storage_on_oom(&self, enabled: bool) {
        let mut config = self.config.lock().unwrap();
        config.tmp_storage_on_oom = enabled;
        let storage = config.spill_storage.as_deref().map(Arc::clone);
        drop(config);
        refresh_global_disk_attachment(&self.roots.disk_session, enabled, storage.as_ref());
    }

    /// Starts one statement with fresh OOM action and kill state while
    /// retaining the connection's accumulated cursor bytes.
    #[must_use]
    pub fn statement(&self) -> StatementMemory {
        self.statement_with_arbitration(Some(false), 0, "")
    }

    /// Whether statements register with the process memory arbitrator
    /// (Go: `GlobalMemArbitrator() != nil && mode != disable`).
    pub fn arbitrator_enabled(&self) -> bool {
        self.config
            .lock()
            .unwrap()
            .arbitrator
            .as_ref()
            .is_some_and(arbitrates)
    }

    /// Starts one statement with its session-local global-memory-arbitration
    /// policy. `None` is Go's `tidb_mem_arbitrator_wait_averse=nolimit`: the
    /// statement deliberately bypasses the process arbitrator.
    #[must_use]
    pub fn statement_with_arbitration(
        &self,
        wait_averse: Option<bool>,
        reserve_size: i64,
        digest_key: &str,
    ) -> StatementMemory {
        self.statement_with_arbitration_trackers(
            Tracker::new(LABEL_FOR_SQL_TEXT, -1),
            Tracker::new(LABEL_FOR_SQL_TEXT, -1),
            wait_averse,
            reserve_size,
            digest_key,
        )
    }

    /// Starts one statement using statement trackers already initialized via
    /// Go `StatementContext.InitMemTracker` / `InitDiskTracker`
    /// (`pkg/sessionctx/stmtctx/stmtctx.go:1078-1088`).
    #[must_use]
    pub fn statement_with_arbitration_trackers(
        &self,
        stmt: Arc<Tracker>,
        disk_stmt: Arc<Tracker>,
        wait_averse: Option<bool>,
        reserve_size: i64,
        digest_key: &str,
    ) -> StatementMemory {
        let connection_id = self.roots.session.session_id.load(SeqCst);
        let (tmp_storage_on_oom, spill_storage, arbitrator) = {
            let mut config = self.config.lock().unwrap();
            install_oom_action(&self.roots.session, config.oom_action, connection_id, &mut config);
            (
                config.tmp_storage_on_oom,
                config.spill_storage.clone(),
                // The arbitrator's count is shared by every connection: it is
                // written only while statements register with it.
                wait_averse.and(config.arbitrator.as_ref()).filter(|arbitrator| arbitrates(arbitrator)).cloned(),
            )
        };
        if self.query_cancellation.requested() {
            self.roots.session.killer.send_kill_signal(KillSignal::QueryInterrupted);
        }

        stmt.session_id.store(connection_id, SeqCst);
        stmt.attach_to(&self.roots.session);

        disk_stmt.session_id.store(connection_id, SeqCst);
        disk_stmt.attach_to(&self.roots.disk_session);

        // The configuration's handle moves into the registration: the
        // arbitrator's count is shared by every connection.
        if let (Some(arbitrator), Some(wait_averse)) = (arbitrator, wait_averse) {
            let _ = stmt.init_mem_arbitrator(
                arbitrator,
                Arc::clone(&self.roots.session.killer),
                tidb_memory::ArbitrationPriority::Medium,
                wait_averse,
                reserve_size.max(0),
                digest_key,
            );
        }

        StatementMemory(Arc::new(StatementMemoryParts {
            lifetime: Arc::new(StatementLifetime {
                stmt,
                disk_stmt,
                finished: AtomicBool::new(false),
            }),
            roots: Arc::clone(&self.roots),
            spill_storage,
            tmp_storage_on_oom,
            coprocessor_scope: None,
        }))
    }

    /// Bytes retained by every statement and open cursor in this connection.
    #[must_use]
    pub fn bytes_consumed(&self) -> i64 {
        self.roots.session.bytes_consumed()
    }

    /// The persistent memory root stored in `sessmgr.ProcessInfo`.
    #[must_use]
    pub fn session_tracker(&self) -> &Arc<Tracker> {
        &self.roots.session
    }

    /// The persistent disk root stored in `sessmgr.ProcessInfo`.
    #[must_use]
    pub fn session_disk_tracker(&self) -> &Arc<Tracker> {
        &self.roots.disk_session
    }
}

/// One statement's memory budget: the session tracker holding
/// `tidb_mem_quota_query` and the statement tracker every operator attaches
/// to.
///
/// Cloning shares the same trackers, so the handle can be copied to each
/// operator that accounts; it is created ONCE per statement, by
/// [`tidb_kv::StmtContext`]'s single constructor.
#[derive(Clone)]
pub struct StatementMemory(Arc<StatementMemoryParts>);

/// [`StatementMemory`]'s handles, in one allocation: every operator and
/// context clones the statement's memory, and a clone is one count, not one
/// per handle (copied on write by the setters).
#[derive(Clone)]
pub struct StatementMemoryParts {
    /// Shared final-clone cleanup for this statement's tracker children.
    /// Operators clone `StatementMemory`; only the last handle may detach.
    pub lifetime: Arc<StatementLifetime>,
    roots: Arc<SessionRoots>,
    spill_storage: Option<SessionSpillStorage>,
    /// `@@tidb_enable_tmp_storage_on_oom` (Go `vardef.EnableTmpStorageOnOOM`,
    /// default ON): whether an operator that can spill is allowed to, instead
    /// of failing the statement with 8175.
    tmp_storage_on_oom: bool,
    coprocessor_scope: Option<Arc<CoprocessorScope>>,
}

/// Go `context.WithCancel(workerCtx)`: nested Apply scopes retain their
/// parent, and each Open links its fresh generation to the parent's current
/// generation. Closing an inner Apply cannot cancel its outer siblings.
struct CoprocessorScope {
    current: Mutex<Option<Arc<tidb_kv::CancelHandle>>>,
    parent: Option<Arc<CoprocessorScope>>,
}
impl CoprocessorScope {
    /// Go `context.WithCancel`'s parent-child registration.
    fn new_generation(parent: Option<&Arc<Self>>) -> Arc<tidb_kv::CancelHandle> {
        parent.map_or_else(|| Arc::new(tidb_kv::CancelHandle::default()), |parent| {
            parent.request_child()
        })
    }

    /// Go `executorBuilder.buildApply.constructSerialExec`: without a started parallel owner there is
    /// no WithCancel context, so requests inherit the live parent directly.
    fn request_child(&self) -> Arc<tidb_kv::CancelHandle> {
        if let Some(current) = self.current.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref() {
            return current.request_child();
        }
        Self::new_generation(self.parent.as_ref())
    }
}

impl StatementMemory {
    /// The handle itself, for a holder that keeps it untyped
    /// ([`Self::from_parts`] takes it back).
    #[must_use]
    pub fn into_parts(self) -> Arc<StatementMemoryParts> {
        self.0
    }

    /// The statement memory `parts` is.
    #[must_use]
    pub fn from_parts(parts: Arc<StatementMemoryParts>) -> Self {
        Self(parts)
    }
}

impl std::ops::Deref for StatementMemory {
    type Target = StatementMemoryParts;

    fn deref(&self) -> &StatementMemoryParts {
        &self.0
    }
}

impl std::fmt::Debug for StatementMemory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StatementMemory")
            .field("bytes_consumed", &self.bytes_consumed())
            .finish_non_exhaustive()
    }
}

impl Default for StatementMemory {
    /// A budget with the SHIPPED defaults: `tidb_mem_quota_query` = 1GiB and
    /// `tidb_mem_oom_action` = `CANCEL`.
    ///
    /// Defaulting to the real quota rather than to "unlimited" is deliberate:
    /// a context built without a session behind it still protects, so a new
    /// call site cannot opt out of the limit by forgetting to set it.
    fn default() -> Self {
        StatementMemory::new(DEF_MEM_QUOTA_QUERY, OomAction::Cancel, 0)
    }
}

impl StatementMemory {
    /// Go `ParallelNestedLoopApplyExec.Next`'s deferred worker context,
    /// independent of the statement's SQL killer.
    /// It becomes active at Open; a serial fallback keeps inheriting its parent.
    /// All worker clones see its current generation across executor reopen.
    pub fn with_coprocessor_worker_scope(mut self) -> Self {
        let parts = tidb_hack::shared::make_mut(&mut self.0);
        let parent = parts.coprocessor_scope.take();
        parts.coprocessor_scope = Some(Arc::new(CoprocessorScope {
            current: Mutex::new(None),
            parent,
        }));
        self
    }
    /// Go `context.WithCancel(workerCtx)`: a request-local child.
    /// Closing a response cancels only this child;
    /// closing its Apply owner cancels every outstanding sibling request.
    pub fn coprocessor_request_cancellation(&self) -> Arc<tidb_kv::CancelHandle> {
        self.coprocessor_scope.as_ref().map_or_else(
            || Arc::new(tidb_kv::CancelHandle::default()),
            |scope| scope.request_child(),
        )
    }
    /// Go `ParallelNestedLoopApplyExec.Next`: a fresh execution context,
    /// rotated only after all workers from the previous Open have joined.
    pub fn renew_coprocessor_worker_scope(&self) {
        if let Some(scope) = &self.coprocessor_scope {
            *scope.current
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some(CoprocessorScope::new_generation(scope.parent.as_ref()));
        }
    }
    /// Go `ParallelNestedLoopApplyExec.Close` calls `cancelWorkers`.
    pub fn cancel_coprocessor_workers(&self) {
        if let Some(scope) = &self.coprocessor_scope {
            if let Some(current) = scope.current.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref() {
                current.cancel();
            }
        }
    }

    /// Builds the two-tracker shape `ResetContextOfStmt` builds, with
    /// `quota` on the session root and the action `oom_action` selects.
    ///
    /// A `quota <= 0` is Go's "no limit", which `SetBytesLimit` normalizes.
    #[must_use]
    pub fn new(quota: i64, oom_action: OomAction, connection_id: u64) -> Self {
        SessionMemory::new(quota, oom_action, connection_id).statement()
    }

    /// Sets `@@tidb_enable_tmp_storage_on_oom`. Go reads the sysvar in
    /// `SortExec.Open`; the budget carries it here so an operator does not
    /// need a session handle.
    #[must_use]
    pub fn with_tmp_storage_on_oom(mut self, enabled: bool) -> Self {
        self.set_tmp_storage_on_oom(enabled);
        self
    }

    /// Changes spill policy without replacing the statement's tracker owner.
    pub fn set_tmp_storage_on_oom(&mut self, enabled: bool) {
        tidb_hack::shared::make_mut(&mut self.0).tmp_storage_on_oom = enabled;
        self.refresh_global_disk_attachment();
    }

    /// Installs the process spill-storage authority captured at server
    /// startup. This must happen before executor construction so every disk
    /// tracker and physical file shares one policy.
    #[must_use]
    pub fn with_spill_storage(mut self, storage: Arc<SpillStorage>) -> Self {
        self.set_spill_storage(storage);
        self
    }

    /// Changes the spill authority while retaining the statement lifetime.
    pub fn set_spill_storage(&mut self, storage: Arc<SpillStorage>) {
        self.roots.disk_session.detach();
        tidb_hack::shared::make_mut(&mut self.0).spill_storage = Some(Arc::new(storage));
        self.refresh_global_disk_attachment();
    }

    fn refresh_global_disk_attachment(&self) {
        refresh_global_disk_attachment(
            &self.roots.disk_session,
            self.tmp_storage_on_oom,
            self.spill_storage.as_deref(),
        );
    }

    /// Whether spilling is enabled for this statement.
    #[must_use]
    pub fn tmp_storage_on_oom(&self) -> bool {
        self.tmp_storage_on_oom
    }

    /// The session root tracker, which carries the quota and is where Go
    /// registers a spill action (`MemTracker.FallbackOldAndSetNewAction`).
    #[must_use]
    pub fn session_tracker(&self) -> &Arc<Tracker> {
        &self.roots.session
    }

    /// The statement's canonical SQL killer.
    #[must_use]
    pub fn sql_killer(&self) -> &Arc<SqlKiller> {
        &self.roots.session.killer
    }

    /// The statement tracker an operator attaches its own tracker to (Go
    /// `StmtCtx.MemTracker`).
    #[must_use]
    pub fn stmt_tracker(&self) -> &Arc<Tracker> {
        &self.lifetime.stmt
    }

    /// The statement disk tracker an operator attaches its disk tracker to
    /// (Go `StmtCtx.DiskTracker`).
    #[must_use]
    pub fn stmt_disk_tracker(&self) -> &Arc<Tracker> {
        &self.lifetime.disk_stmt
    }

    /// The session disk root, which Go exposes as `SessionVars.DiskTracker`.
    /// Long-lived cursor storage attaches directly here and retains this
    /// [`StatementMemory`] for the cursor's lifetime.
    #[must_use]
    pub fn session_disk_tracker(&self) -> &Arc<Tracker> {
        &self.roots.disk_session
    }

    /// A fresh operator tracker with no limit of its own, already attached to
    /// the statement tracker -- Go's `memory.NewTracker(e.ID(), -1)` +
    /// `AttachTo(StmtCtx.MemTracker)`.
    #[must_use]
    pub fn operator_tracker(&self, label: i64) -> Arc<Tracker> {
        let tracker = Tracker::new(label, -1);
        tracker
            .session_id
            .store(self.roots.session.session_id.load(SeqCst), SeqCst);
        tracker.attach_to(&self.lifetime.stmt);
        tracker
    }

    /// Go's `e.memTracker` of an executor whose workers attach their own
    /// trackers to it and detach them when they finish: the statement's
    /// tracker labelled `label`, created on first use and kept on the
    /// statement tracker for its lifetime.
    #[must_use]
    pub fn persistent_operator_tracker(&self, label: i64) -> Arc<Tracker> {
        self.lifetime
            .stmt
            .search_tracker_without_lock(label)
            .filter(|tracker| tracker.label() == label && !Arc::ptr_eq(tracker, &self.lifetime.stmt))
            .unwrap_or_else(|| self.operator_tracker(label))
    }

    /// A fresh operator disk tracker attached to the statement disk root.
    #[must_use]
    pub fn operator_disk_tracker(&self, label: i64) -> Arc<Tracker> {
        let tracker = self.new_operator_disk_tracker(label);
        tracker.attach_to(&self.lifetime.disk_stmt);
        tracker
    }

    /// Go `disk.NewTracker(e.ID(), -1)` before its `AttachTo`: an operator
    /// disk tracker its executor attaches only when it may spill.
    #[must_use]
    pub fn new_operator_disk_tracker(&self, label: i64) -> Arc<Tracker> {
        let tracker = Tracker::new(label, -1);
        tracker
            .session_id
            .store(self.roots.session.session_id.load(SeqCst), SeqCst);
        tracker
    }

    /// Immutable storage authority used by physical spill stores.
    ///
    /// Production sessions always install the server-owned authority. The
    /// lazy process-local fallback keeps standalone executor/unit construction
    /// safe without a mutable global configuration seam.
    #[must_use]
    pub fn spill_storage(&self) -> Arc<SpillStorage> {
        self.spill_storage
            .as_ref()
            .map_or_else(fallback_spill_storage, |storage| Arc::clone(storage))
    }

    /// The explicitly installed server authority, without creating the
    /// standalone fallback. Statement-context rebuilds use this to preserve
    /// the session's startup policy across quota changes.
    #[must_use]
    pub fn configured_spill_storage(&self) -> Option<Arc<SpillStorage>> {
        self.spill_storage.as_deref().map(Arc::clone)
    }

    /// Whether the quota has been exceeded and the statement must stop, as
    /// the error Go's `SQLKiller.HandleSignal` yields.
    ///
    /// An accounting operator calls this immediately after each `Consume`.
    /// Under `LOG` it can never fail, which is exactly the captured behavior.
    pub fn check(&self) -> Result<(), KillStop> {
        KillStop::from_killer(&self.roots.session.killer).map_or(Ok(()), Err)
    }


    /// Whether this statement's tracker lifetime has already retired.
    /// Rebuilding a context must share an active lifetime, while a completed
    /// materialization must not be reused as a new statement's tracker.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.lifetime.finished.load(SeqCst)
    }

    /// Ends the statement-scoped tracker/action lifetime after every source
    /// and operator has closed. Persistent cursor rows may remain attached to
    /// the session root; a later [`SessionMemory::statement`] installs fresh
    /// cancellation state over that retained accounting.
    pub fn finish_statement(&self) {
        self.lifetime.finish();
    }

    /// An accountant for one write operator, labelled by the operator it
    /// stands for: Go's `memory.NewTracker(e.ID(), -1)` attached to the
    /// statement tracker in the write executor's `Open`. See [`WriteMemory`].
    #[must_use]
    pub fn write_accountant(&self, label: i64) -> WriteMemory {
        WriteMemory {
            tracker: self.operator_tracker(label),
            memory: self.clone(),
        }
    }

    /// Bytes the whole statement currently accounts for (Go
    /// `SessionVars.MemTracker.BytesConsumed()`).
    #[must_use]
    pub fn bytes_consumed(&self) -> i64 {
        self.roots.session.bytes_consumed()
    }

    /// The quota in force (Go `SessionVars.MemTracker.GetBytesLimit()`).
    #[must_use]
    pub fn quota(&self) -> i64 {
        self.roots.session.get_bytes_limit()
    }
}

/// Labels for the write accounting that is not yet an executor labelled by
/// its PLAN ID, as Go labels every operator's tracker. `UPDATE` and `DELETE`
/// are: their trackers carry the `Update_N` / `Delete_N` plan's ID, which is
/// what EXPLAIN ANALYZE's memory column searches.
pub mod label {
    /// Go `InsertValues.memTracker`, shared by `INSERT` and `REPLACE`.
    pub const INSERT: i64 = 3;
}

/// The write path's memory accounting: one operator tracker plus the check
/// that turns an overrun into 8175.
///
/// # What is counted, and why it is the datum rows
///
/// Go's three write executors all account the ROWS they hold, in two shapes:
///
/// * `types.EstimatedMemUsage(rows[0], len(rows))` over the datum rows a
///   statement has staged but not yet written (`InsertValues.insertRows`,
///   `UpdateExec.mergeNonGenerated`, `DeleteExec.composeTblRowMap`).
/// * `chk.MemoryUsage()` for the CHUNK the child produced, consumed on the way
///   in and released on the way out, so one chunk is held at a time
///   (`UpdateExec.updateRows`, `DeleteExec.deleteSingleTableByChunk`,
///   `InsertValues.insertRowsFromSelect`).
///
/// Every write executor charges exactly Go's numbers through
/// [`Self::consume_checked`]: the chunk it holds, the rows it stages and its
/// row maps.
///
/// [`Self::account_row`] remains for a foreign-key cascade, which this tier
/// runs without building Go's sub-statement executor (the register's E02):
/// it charges each child row it holds, so a cascade past the quota stops
/// before it repoints anything.
#[derive(Clone)]
pub struct WriteMemory {
    tracker: Arc<Tracker>,
    memory: StatementMemory,
}

impl WriteMemory {
    /// Accounts one row the statement has read or staged, and stops the
    /// statement if that crossed the quota.
    ///
    /// Called INSIDE the loop that produces rows, which is what makes a write
    /// over a large table stop before staging the rest rather than after
    /// materializing all of it.
    pub fn account_row(&self, row: &[Datum]) -> Result<(), KillStop> {
        self.consume(estimated_mem_usage(row, 1));
        self.memory.check()
    }

    /// Go `memTracker.Consume(bytes)`, then the check that turns an overrun
    /// into 8175. A release (`bytes < 0`) cannot overrun.
    pub fn consume_checked(&self, bytes: i64) -> Result<(), KillStop> {
        self.consume(bytes);
        self.memory.check()
    }

    /// Go `memTracker.ReplaceBytesUsed(bytes)`, which a write executor's
    /// `Close` defers with `0`: what it still holds is released, and its
    /// `MaxConsumed` is kept for EXPLAIN ANALYZE.
    pub fn replace_bytes_used(&self, bytes: i64) {
        let _ = self.tracker.replace_bytes_used(bytes);
    }

    fn consume(&self, bytes: i64) {
        let _ = self.tracker.consume(bytes);
    }
}


#[cfg(test)]
mod kill_stop_tests {
    use super::*;

    fn installed(memory: &SessionMemory) -> usize {
        let action = memory.session_tracker().get_fallback_for_test(false).expect("an installed action");
        Arc::as_ptr(&action).cast::<()>() as usize
    }

    /// Go installs a new `PanicOnExceed` per statement, and the statement's
    /// detach unbinds it. One that has not fired, has no fallback and that
    /// nothing else holds behaves as a new one and is reinstalled; one that
    /// fired or is still held elsewhere is not.
    #[test]
    fn an_unfired_cancel_action_serves_the_next_statement() {
        let memory = SessionMemory::new(1 << 30, OomAction::Cancel, 9);
        drop(memory.statement());
        let _second = memory.statement();
        let kept = installed(&memory);
        drop(_second);
        let third = memory.statement();
        assert_eq!(installed(&memory), kept, "an unfired action is reinstalled");

        let action = memory.session_tracker().get_fallback_for_test(false).unwrap();
        action.action(memory.session_tracker());
        drop(action);
        drop(third);
        let fourth = memory.statement();
        let fresh = installed(&memory);
        assert_ne!(fresh, kept, "a fired action is replaced");
        assert_eq!(fourth.check(), Ok(()), "the new statement starts unkilled");

        let held = memory.session_tracker().get_fallback_for_test(false).unwrap();
        drop(fourth);
        let fifth = memory.statement();
        assert_ne!(installed(&memory), fresh, "an action held elsewhere is not reused");
        drop(held);

        fifth.session_tracker().get_fallback_for_test(false).unwrap().action(memory.session_tracker());
        assert!(fifth.check().is_err(), "the installed action cancels the statement");
    }

    #[test]
    fn a_memory_kill_reports_the_killers_connection() {
        let memory = StatementMemory::new(1, OomAction::Cancel, 9);
        memory.sql_killer().send_kill_signal(KillSignal::QueryMemoryExceeded);
        assert_eq!(
            memory.check(),
            Err(KillStop::MemoryExceedForQuery { conn_id: 9 })
        );
    }
}
