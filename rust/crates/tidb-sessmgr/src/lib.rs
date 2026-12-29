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

//! The process list: what every live connection of one server is doing, and
//! the handle a `KILL` uses to reach one of them.
//!
//! This is the seam of Go's `sessmgr.Manager` (`pkg/session/sessmgr`): the
//! server front end owns a registry of `ProcessInfo` records, `SHOW
//! PROCESSLIST` reads it (Go `ShowExec.fetchShowProcessList`) and `KILL`
//! reaches one entry through it (Go `SimpleExec.executeKillStmt` ->
//! `sessmgr.KillWithNormalCloseMsg`).
//!
//! Layering: the kill mechanism itself (a connection's cancellation carrier
//! and its socket) belongs to the server crate, which sits ABOVE this one, so
//! the registry stores it behind the [`ProcessKillTarget`] trait. A session
//! therefore kills a peer without knowing anything about sockets.
//!
//! Remote server-ID-routed KILL remains a separate integration obligation.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::time::Instant;

use chrono::{DateTime, Utc};
use tidb_execdetails::exec_details::SyncExecDetails;
use tidb_memory::Tracker;
use tidb_txninfo::txn_info::{txn_duration_histogram, txn_status_entering_counter, TxnRunningState};
pub mod processinfo;

use processinfo::{OOMAlarmVariablesInfo, ProcessInfo, SessionManager};

const MAX_TRANSACTION_STMT_HISTORY: usize = 50;

/// Go `sessmgr.NormalCloseMsgKillStmt`: marks a connection closed by a SQL
/// KILL statement.
pub const NORMAL_CLOSE_MSG_KILL_STMT: &str = "kill stmt";
/// Go `sessmgr.NormalCloseMsgKillStmtFromRemote`: marks a connection closed
/// by a SQL KILL statement redirected from another TiDB node.
pub const NORMAL_CLOSE_MSG_KILL_STMT_FROM_REMOTE: &str = "kill stmt from remote";

/// One live connection's kill mechanism, owned by the server front end.
///
/// Go's `KillWithNormalCloseMsg` splits exactly this way: `KILL QUERY` only
/// cancels the running statement and leaves the connection open, while `KILL`
/// / `KILL CONNECTION` also ends the connection.
pub trait ProcessKillTarget: Send + Sync {
    /// Cancels the statement currently running on the connection, leaving the
    /// connection itself open (Go `KILL QUERY`).
    fn cancel_query(&self);

    /// Cancels the running statement and ends the connection (Go `KILL` /
    /// `KILL CONNECTION`).
    fn kill_connection(&self);

    /// [`Self::kill_connection`] with the reason the connection counts as
    /// normally closed (Go `Server.kill`'s `normalCloseMsg`, which the server
    /// records under the connection's gateway id).
    fn kill_connection_with_normal_close_msg(&self, normal_close_msg: &str) {
        let _ = normal_close_msg;
        self.kill_connection();
    }

    /// Cancels the running statement with a watchdog's own signal (Go server
    /// `killQuery`), so it fails as `max_execution_time` or a runaway rule
    /// rather than as `KILL QUERY`.
    fn cancel_query_with(&self, signal: tidb_sqlkiller::KillSignal) {
        let _ = signal;
        self.cancel_query();
    }
}

/// What `ProcessInfo.Plan` holds for a connection (`EXPLAIN FOR CONNECTION`).
pub enum ProcessPlan {
    /// A statement plan, with what its execution left for rendering it.
    Plan(PublishedPlan),
    /// An `Explain` plan, which renders as no rows.
    Explain,
    /// No plan: the statement had none to publish.
    None,
}

/// A connection's published plan (`ProcessInfo.Plan`) and what Go renders it
/// with.
pub struct PublishedPlan {
    /// The plan.
    pub plan: tidb_stmtctx::StoredPlan,
    /// Go `ProcessInfo.RuntimeStatsColl`: the collector its execution
    /// recorded into.
    pub runtime_stats_coll: Option<tidb_stmtctx::StoredPlan>,
    /// The statement memory whose trackers the plan's operators charged.
    pub statement_memory: Option<tidb_stmtctx::StoredPlan>,
    /// Go `ProcessInfo.BriefBinaryPlan`.
    pub brief_binary_plan: tidb_stmtctx::process_plan::BriefPlan,
    /// The plan is Go's `Execute` plan (a text `EXECUTE`).
    pub in_execute: bool,
    /// Go `ProcessInfo.RedactPlanValues`.
    pub redact_plan_values: bool,
    /// Go `ProcessInfo.PlanExplainRows`.
    pub plan_explain_rows: Option<Arc<Vec<Vec<String>>>>,
}

/// One snapshot shared by SHOW and information_schema.PROCESSLIST.
#[derive(Clone, Debug, Default)]
pub struct ProcessRow {
    /// Connection identity (`Id`).
    pub id: u64,
    /// Authenticated user (`User`), empty when the front end has none.
    pub user: String,
    /// Client address (`Host`), empty for a session with no front end.
    pub host: String,
    /// Selected schema (`db`), empty meaning SQL NULL.
    pub db: String,
    /// Command kind (`Command`); this tier only ever reports `Query` or
    /// `Sleep`, which are the two states a text-protocol connection has.
    pub command: String,
    /// Seconds the current command has been running (`Time`).
    pub time: u64,
    /// Session status text (`State`), Go `serverStatus2Str`.
    pub state: String,
    /// The statement currently running (`Info`), `None` for an idle
    /// connection, which Go reports as SQL NULL.
    pub info: Option<String>,
    /// Published SQL digest, including the original prepared statement digest.
    pub digest: String,
    /// Bytes consumed by the target's retained memory tracker.
    pub mem_bytes: i64,
    /// Bytes consumed by the target's retained disk tracker.
    pub disk_bytes: i64,
    /// Target transaction timestamp, zero when no transaction is published.
    pub cur_txn_start_ts: u64,
    /// Target connection's resource group.
    pub resource_group: String,
    /// Target connection's session alias.
    pub session_alias: String,
    /// Statement affected rows; absent when no statement trackers are attached.
    pub affected_rows: Option<u64>,
    /// Go `StmtCtx.MemTracker.MemArbitration()` in seconds, when positive.
    pub mem_arbitration: Option<f64>,
    /// Go `StmtCtx.MemTracker.WaitArbitrate()`: the start (Unix nanoseconds)
    /// and size of the grant the statement is waiting for, when any.
    pub mem_wait_arbitrate: Option<(i64, i64)>,
    /// Go `ProcessInfo.SQLCPUUsage.GetCPUUsages()`: the statement's TiDB and
    /// TiKV CPU time.
    pub cpu_usages: tidb_ppcpuusage::CpuUsages,
}

/// One live transaction exposed by `information_schema.TIDB_TRX`.
#[derive(Clone, Debug)]
pub struct TransactionRow {
    /// Transaction start timestamp (TSO).
    pub start_ts: u64,
    /// Digest of the statement currently running, if any.
    pub current_sql_digest: Option<String>,
    /// Go `TxnInfo.State`.
    pub state: TxnRunningState,
    /// Lock-wait start, absent outside `LockWaiting`.
    pub waiting_start: Option<DateTime<Utc>>,
    /// Number of entries in the transaction memory buffer.
    pub mem_buffer_keys: u64,
    /// Bytes consumed by the transaction memory buffer.
    pub mem_buffer_bytes: i64,
    /// Owning connection ID.
    pub session_id: u64,
    /// Login username.
    pub user: String,
    /// Current schema.
    pub db: String,
    /// Digests executed by this transaction.
    pub all_sql_digests: Vec<String>,
    /// Physical table IDs touched by this transaction.
    pub related_table_ids: Vec<i64>,
}

/// `at` on std's clock, for the process list's readers.
fn std_instant(at: Instant) -> std::time::Instant {
    std::time::Instant::now() - at.elapsed()
}

/// Derives a UTC wall-clock timestamp from an already-sampled `Instant` using
/// a per-thread anchor refreshed every second, eliminating `CLOCK_REALTIME`
/// syscalls on every statement start/finish.
fn fast_utc_now(now: Instant) -> DateTime<Utc> {
    thread_local! {
        static ANCHOR: std::cell::Cell<Option<(Instant, DateTime<Utc>)>> = const { std::cell::Cell::new(None) };
    }
    ANCHOR.with(|cell| {
        if let Some((anchor_inst, anchor_utc)) = cell.get() {
            if let Some(delta) = now.checked_duration_since(anchor_inst) {
                if delta.as_secs() == 0 {
                    if let Ok(cd) = chrono::Duration::from_std(delta) {
                        return anchor_utc + cd;
                    }
                }
            }
        }
        let utc = Utc::now();
        cell.set(Some((now, utc)));
        utc
    })
}

struct TransactionEntry {
    start_ts: u64,
    /// Go `ProcessInfo.CurTxnCreateTime`.
    created: Instant,
    /// The running statement's digest; `None` between statements.
    current_sql_digest: Option<Arc<str>>,
    mem_buffer_keys: u64,
    mem_buffer_bytes: i64,
    all_sql_digests: Vec<Arc<str>>,
    related_table_ids: RelatedTableIds,
}

/// Go `ProcessInfo.ToRowForShow`: without `FULL`, `Info` is truncated with
/// `fmt.Sprintf("%.100v", pi.Info)`, i.e. to its first 100 characters.
pub const PROCESS_INFO_SHOW_LIMIT: usize = 100;

/// Truncates a statement to what `SHOW PROCESSLIST` (no `FULL`) reports.
///
/// Go truncates by `%.100v`, which counts RUNES, not bytes, so this does too.
#[must_use]
pub fn truncate_process_info(info: &str, full: bool) -> String {
    if full {
        return info.to_owned();
    }
    match info.char_indices().nth(PROCESS_INFO_SHOW_LIMIT) {
        Some((end, _)) => info[..end].to_owned(),
        None => info.to_owned(),
    }
}

struct ProcessEntry {
    /// Its guard is dropped; the connection's session is gone.
    retired: bool,
    connection_id: u64,
    /// Go `SessionVars.RequestSourceType` of an internal session.
    request_source: String,
    user: String,
    host: String,
    db: String,
    state: String,
    info: String,
    info_active: bool,
    /// The shown statement runs elsewhere while this session waits for it:
    /// the row's command stays `Sleep` (Go `session.ShowAsRunning`).
    shown_as_running: bool,
    /// The running statement's digest, shared with its prepared statement
    /// and its transaction's history (Go copies a string header).
    digest: Option<Arc<str>>,
    /// When the current command started, which `Time` counts from.
    since: Instant,
    started_at: DateTime<Utc>,
    mem_tracker: Option<Arc<Tracker>>,
    disk_tracker: Option<Arc<Tracker>>,
    /// Go `StmtCtx.MemTracker`: the running statement's tracker.
    stmt_mem_tracker: Option<Arc<Tracker>>,
    /// Let go when the statement ends, so that the session resets it in
    /// place for the next one.
    stmt_exec_details: Option<Arc<SyncExecDetails>>,
    cur_txn_start_ts: u64,
    /// Go `SessionVars.SnapshotTS` as the last statement left it, 0 without
    /// one.
    snapshot_ts: u64,
    resource_group_name: String,
    session_alias: String,
    redact_sql: tidb_parser::RedactMode,
    affected_rows: u64,
    oom_alarm_variables_info: OOMAlarmVariablesInfo,
    kill: Option<Arc<dyn ProcessKillTarget>>,
    transaction: Option<TransactionEntry>,
    /// Whether Go's `LazyTxn.mu.TxnInfo` still records the running
    /// statement: `changeToInvalid` forgets it with the transaction.
    txn_info_holds_digest: bool,
    txn_state: TxnState,
    /// Go `TxnCtx`'s related tables recorded before the transaction is
    /// active: `PrepareTxnCtx` creates the context before the statement
    /// plans, so the tables it plans join the transaction it activates.
    pending_related_table_ids: RelatedTableIds,
    external_transaction_owner: bool,
    transaction_history: Arc<tidb_txninfo::TransactionHistoryRecorder>,
    process_plan_info: Option<Arc<Mutex<tidb_stmtctx::ProcessPlanInfo>>>,
    /// Go `ProcessInfo.SQLCPUUsage`: the session's `SessionVars.SQLCPUUsages`.
    sql_cpu_usage: Option<Arc<tidb_ppcpuusage::SqlCpuUsages>>,
    /// Go `ProcessInfo.CursorTracker`: the session's `cursorTracker`.
    cursor_tracker: Option<tidb_session_cursor::CursorTracker>,
    /// An internal session's entry: its statements are restricted SQL (Go
    /// `StmtCtx.InRestrictedSQL`).
    restricted: bool,
    /// Result-set owners retaining the current command after execution has
    /// returned. Go clears `ProcessInfo` only when the server command ends,
    /// after `writeResultSet` has drained the executor.
    statement_holds: usize,
    /// Go `clientConn.capability`.
    client_capability: u32,
    /// Go `clientConn.peerHost`: the client's host without its port.
    peer_host: String,
    /// Go `clientConn.attrs`: the handshake's connection attributes.
    conn_attrs: std::collections::BTreeMap<String, String>,
    /// Go `clientConn.getTLSState()` as `GetStatusVars` names it: the
    /// negotiated cipher suite and protocol version, for a TLS connection.
    tls_status: Option<(String, String)>,
}

type SharedProcessEntry = Arc<Mutex<ProcessEntry>>;

/// The tables a transaction read or wrote: every statement of every
/// transaction adds its own.
type RelatedTableIds = std::collections::HashSet<i64, foldhash::fast::RandomState>;

/// The state fields of Go's `LazyTxn.mu.TxnInfo`, which a session has with or
/// without a transaction.
#[derive(Default)]
struct TxnState {
    /// Go `State`.
    state: TxnRunningState,
    /// Go `LastStateChangeTime`: when `state` last changed, for metrics.
    last_state_change_time: Option<Instant>,
    /// Go `BlockStartTime` while `Valid`: when the lock being waited for was
    /// asked for.
    waiting_start: Option<DateTime<Utc>>,
    /// Go `!BlockStartTime.IsZero()`: the transaction asked for a lock.
    has_lock: bool,
    /// Go `LockKeysFunc`'s `originState`, which the state goes back to.
    before_lock: TxnRunningState,
}

impl TxnState {
    /// Go `LazyTxn.updateState`.
    fn update_state(&mut self, state: TxnRunningState, now: Instant) {
        if self.state != state {
            self.observe_duration(now);
            self.state = state;
            self.last_state_change_time = Some(now);
            txn_status_entering_counter(state).inc();
        }
    }

    /// The time spent in the state that ends `now`.
    fn observe_duration(&self, now: Instant) {
        if let Some(last) = self.last_state_change_time {
            txn_duration_histogram(self.state, self.has_lock).observe(now.duration_since(last).as_secs_f64());
        }
    }

    /// The state half of Go `LazyTxn.resetTxnInfo`: the transaction became
    /// valid.
    fn reset(&mut self) {
        let now = Instant::now();
        self.observe_duration(now);
        *self = Self { last_state_change_time: Some(now), ..Self::default() };
        txn_status_entering_counter(self.state).inc();
    }

    /// The state half of Go `LazyTxn.changeToInvalid`.
    fn clear(&mut self) {
        if self.last_state_change_time.is_some() {
            self.observe_duration(Instant::now());
        }
        *self = Self::default();
    }

    /// Go `LazyTxn.LockKeysFunc`'s state changes around the lock request.
    fn lock_waiting(&mut self, waiting: bool) {
        let now = Instant::now();
        if waiting {
            if self.state != TxnRunningState::LockAcquiring {
                self.before_lock = self.state;
            }
            self.update_state(TxnRunningState::LockAcquiring, now);
            self.waiting_start = Some(fast_utc_now(now));
            self.has_lock = true;
        } else {
            self.update_state(self.before_lock, now);
            self.waiting_start = None;
        }
    }
}

fn transaction_lock_waiting_of(entry: &SharedProcessEntry, waiting: bool) {
    let mut entry = entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if entry.transaction.is_some() {
        entry.txn_state.lock_waiting(waiting);
    }
}

impl ProcessEntry {
    /// The tables of the live transaction, or of the one still to activate.
    fn related_table_ids(&mut self) -> &mut RelatedTableIds {
        match &mut self.transaction {
            Some(transaction) => &mut transaction.related_table_ids,
            None => &mut self.pending_related_table_ids,
        }
    }
}

/// Go `session.TxnInfo`: the live transaction of the process `id`.
fn transaction_row(id: u64, entry: &SharedProcessEntry) -> Option<TransactionRow> {
    let entry = entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let transaction = entry.transaction.as_ref()?;
    Some(TransactionRow {
        start_ts: transaction.start_ts,
        current_sql_digest: transaction.current_sql_digest.as_deref().map(str::to_owned),
        state: entry.txn_state.state,
        waiting_start: entry.txn_state.waiting_start,
        mem_buffer_keys: transaction.mem_buffer_keys,
        mem_buffer_bytes: transaction.mem_buffer_bytes,
        session_id: id,
        user: entry.user.clone(),
        db: entry.db.clone(),
        all_sql_digests: transaction.all_sql_digests.iter().map(|digest| digest.to_string()).collect(),
        related_table_ids: transaction.related_table_ids.iter().copied().collect(),
    })
}

/// Whether the table is new to the transaction.
fn transaction_related_table_of(entry: &SharedProcessEntry, table_id: i64) -> bool {
    let mut entry = entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    entry.related_table_ids().insert(table_id)
}

/// [`ProcessGuard::transaction_updater`]: one process's transaction state
/// and related tables, updated on its entry.
#[derive(Clone)]
pub struct ProcessTransactionUpdater(SharedProcessEntry);

impl ProcessTransactionUpdater {
    /// [`ProcessGuard::transaction_lock_waiting`].
    pub fn transaction_lock_waiting(&self, waiting: bool) {
        transaction_lock_waiting_of(&self.0, waiting);
    }

    /// [`ProcessGuard::transaction_related_table`].
    pub fn transaction_related_table(&self, table_id: i64) {
        transaction_related_table_of(&self.0, table_id);
    }
}

impl ProcessEntry {

    /// `digest` is the statement's known digest -- a prepared statement's,
    /// fixed at PREPARE like Go's `PlanCacheStmt.SQLDigest` -- or `None` to
    /// derive it from `sql` here.
    fn publish_statement_with_digest(&mut self, sql: &str, digest: Option<&Arc<str>>, state: &str) {
        // Go SetProcessInfo reuses StatementContext.SQLDigest when planning
        // republishes the active command. LazyTxn.onStmtStart records that
        // execution once, independently of process-list publication.
        let same_held_statement = self.statement_holds > 0 && self.info_active && self.info == sql;
        if !same_held_statement {
            self.info.clear();
            self.info.push_str(sql);
            self.info_active = true;
            self.shown_as_running = false;
            self.digest = match digest {
                Some(digest) => Some(Arc::clone(digest)),
                None => Some(Arc::clone(normalize_statement_digest(sql).1.shared_str())),
            }
            .filter(|digest| !digest.is_empty());
            let now = Instant::now();
            self.since = now;
            self.started_at = fast_utc_now(now);
        }
        if self.state != state {
            self.state.clear();
            self.state.push_str(state);
        }
        self.affected_rows = 0;
    }

    fn statement_started(&mut self, sql: &str, state: &str) {
        self.statement_started_with_digest(sql, None, state);
    }

    fn statement_started_with_digest(&mut self, sql: &str, digest: Option<&Arc<str>>, state: &str) {
        self.publish_statement_with_digest(sql, digest, state);
        // Go `LazyTxn.onStmtStart`.
        let Some(digest) = &self.digest else { return };
        self.txn_info_holds_digest = true;
        self.txn_state.update_state(TxnRunningState::Running, Instant::now());
        if let Some(transaction) = &mut self.transaction {
            transaction.current_sql_digest = Some(Arc::clone(digest));
            if transaction.all_sql_digests.len() < MAX_TRANSACTION_STMT_HISTORY {
                transaction.all_sql_digests.push(Arc::clone(digest));
            }
        }
    }

    /// Go `ResetContextOfStmt`'s `InitSQLDigest` for EXECUTE: the running
    /// statement is the prepared one, whose digest the process list and the
    /// transaction's `onStmtStart` carry instead of the EXECUTE text's.
    fn retarget_statement_digest(&mut self, digest: &Arc<str>) {
        if self.digest.as_ref() == Some(digest) {
            return;
        }
        let old = self.digest.replace(Arc::clone(digest));
        if let Some(transaction) = &mut self.transaction {
            if transaction.current_sql_digest.is_some() && transaction.current_sql_digest == old {
                transaction.current_sql_digest = Some(Arc::clone(digest));
            }
            if let Some(last) = transaction.all_sql_digests.last_mut().filter(|last| Some(&**last) == old.as_ref()) {
                *last = Arc::clone(digest);
            }
        }
    }

    fn redact_statement_info(&mut self, text: &str) {
        if self.info_active {
            self.info.clear();
            self.info.push_str(text);
        }
    }

    /// `db`: the database the entry shows from now on; `None` keeps it.
    fn statement_finished(&mut self, db: Option<&str>, state: &str) {
        let now = Instant::now();
        // Go `LazyTxn.onStmtEnd`.
        if let Some(transaction) = &mut self.transaction {
            transaction.current_sql_digest = None;
        }
        self.txn_state.update_state(TxnRunningState::Idle, now);
        if self.statement_holds > 0 {
            return;
        }
        self.info_active = false;
        self.shown_as_running = false;
        self.stmt_exec_details = None;
        self.digest = None;
        self.since = now;
        self.started_at = fast_utc_now(now);
        if let Some(db) = db.filter(|db| self.db != *db) {
            self.db.clear();
            self.db.push_str(db);
        }
        if self.state != state {
            self.state.clear();
            self.state.push_str(state);
        }
        if self.transaction.is_none() {
            // The next statement's `PrepareTxnCtx` starts a new context.
            self.pending_related_table_ids.clear();
        }
    }

    /// Go `SetProcessInfo(sql, time.Now(), mysql.ComSleep, 0)`; an empty
    /// `sql` shows none.
    fn set_waiting_process_info(&mut self, sql: &str) {
        self.info.clear();
        self.info.push_str(sql);
        self.info_active = !sql.is_empty();
        self.shown_as_running = self.info_active;
        self.digest = None;
        self.affected_rows = 0;
        let now = Instant::now();
        self.since = now;
        self.started_at = fast_utc_now(now);
    }

    fn activate_transaction(&mut self, start_ts: u64) {
        if start_ts == 0 || self.transaction.is_some() {
            return;
        }
        self.txn_state.reset();
        if start_ts == u64::MAX {
            return;
        }
        // Go `LazyTxn.changeToValid`: `resetTxnInfo(startTS, TxnIdle, ...)`,
        // keeping the statement it recorded while pending. One that ended a
        // transaction before it opened this was forgotten with that one.
        let recorded = self.digest.as_ref().filter(|_| self.txn_info_holds_digest);
        self.transaction = Some(TransactionEntry {
            start_ts,
            created: Instant::now(),
            current_sql_digest: recorded.cloned(),
            mem_buffer_keys: 0,
            mem_buffer_bytes: 0,
            all_sql_digests: recorded.into_iter().cloned().collect(),
            related_table_ids: std::mem::take(&mut self.pending_related_table_ids),
        });
        self.cur_txn_start_ts = start_ts;
    }

    /// Go `SetProcessInfo`'s `CurTxnStartTS`: a session on a
    /// `tidb_snapshot` publishes that timestamp, idle or not, which holds the
    /// GC safe point below it.
    fn published_start_ts(&self) -> u64 {
        match self.snapshot_ts {
            0 => self.cur_txn_start_ts,
            snapshot_ts => snapshot_ts,
        }
    }

    /// Go `LazyTxn.changeToInvalid`.
    fn finish_transaction(&mut self) {
        self.txn_state.clear();
        if let Some(transaction) = self.transaction.take() {
            self.txn_info_holds_digest = false;
            self.transaction_history
                .on_transaction_end(transaction.start_ts, transaction.all_sql_digests);
        }
        self.cur_txn_start_ts = 0;
    }

    /// `db`: the database the statement started in, `None` when it was the
    /// entry's already (see [`ProcessStatementGuard`]).
    fn release_statement(&mut self, db: Option<&str>, state: &str) {
        self.statement_holds = self.statement_holds.saturating_sub(1);
        self.statement_finished(db, state);
    }
}

/// Go SessionManager's TLS configuration operation. The server retains the
/// material/transport owner; SQL supplies only the reload policy.
pub trait TlsManager: Send + Sync {
    /// Reload certificates and publish the new configuration on success.
    fn reload_tls(&self, no_rollback_on_error: bool) -> Result<(), String>;
}

/// The server's live connection registry, shared by every connection thread.
///
/// Cloning shares one registry, as every session of one TiDB instance sees
/// one `sessmgr.Manager`. Like Go session.processInfo, each connection owns
/// its publication state; the directory lock never covers entry updates.
#[derive(Clone)]
pub struct ProcessRegistry {
    entries: Arc<Mutex<HashMap<u64, SharedProcessEntry>>>,
    internal: Arc<Mutex<HashMap<usize, SharedProcessEntry>>>,
    systems: Arc<Mutex<HashMap<u64, SystemProcess>>>,
    tls: Arc<Mutex<Option<Arc<dyn TlsManager>>>>,
    transaction_history: Arc<tidb_txninfo::TransactionHistoryRecorder>,
}

impl Default for ProcessRegistry {
    fn default() -> Self {
        Self {
            entries: Arc::default(),
            internal: Arc::default(),
            systems: Arc::default(),
            tls: Arc::default(),
            transaction_history: Arc::clone(&tidb_txninfo::RECORDER),
        }
    }
}

impl std::fmt::Debug for ProcessRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProcessRegistry")
            .finish_non_exhaustive()
    }
}

impl ProcessRegistry {
    /// A registry recording finished transactions into `history`.
    #[cfg(any(test, feature = "test-util"))]
    pub fn with_transaction_history(
        history: Arc<tidb_txninfo::TransactionHistoryRecorder>,
    ) -> Self {
        Self {
            transaction_history: history,
            ..Self::default()
        }
    }

    /// A registry whose completed transactions go to a recorder of its own
    /// ([`tidb_txninfo::TransactionHistoryRecorder::fork`] of the process's),
    /// as each keyspace's of a multi-keyspace node does (design §6.8).
    #[must_use]
    pub fn with_own_transaction_history() -> Self {
        Self {
            transaction_history: tidb_txninfo::RECORDER.fork(),
            ..Self::default()
        }
    }

    /// Completed transaction rows from this process's shared recorder.
    pub fn transaction_history_rows(&self) -> Vec<Vec<tidb_datatype::Datum>> {
        self.transaction_history.rows()
    }

    /// Attach this server's shared TLS configuration owner.
    pub fn set_tls_manager(&self, manager: Arc<dyn TlsManager>) {
        *self
            .tls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(manager);
    }

    /// Go ALTER INSTANCE uses the same manager as the connection accept path.
    pub fn reload_tls(&self, no_rollback_on_error: bool) -> Result<(), String> {
        let manager = self
            .tls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| "TLS reload requires a running server".to_owned())?;
        manager.reload_tls(no_rollback_on_error)
    }

    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, HashMap<u64, SharedProcessEntry>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn with_entry<R>(&self, id: u64, access: impl FnOnce(&mut ProcessEntry) -> R) -> Option<R> {
        let entry = self.lock().get(&id).cloned().or_else(|| {
            self.systems
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&id)
                .map(|process| Arc::clone(&process.entry))
        })?;
        let mut entry = entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Some(access(&mut entry))
    }

    /// A session's transaction, internal sessions included: its start
    /// timestamp, whether it is internal and an internal one's request source.
    pub fn connection_transaction(&self, connection_id: u64) -> Option<(u64, bool, String)> {
        fn read(entry: &ProcessEntry) -> (u64, bool, String) {
            (entry.published_start_ts(), entry.restricted, entry.request_source.clone())
        }
        self.with_entry(connection_id, |entry| read(entry)).or_else(|| {
            let internal: Vec<SharedProcessEntry> = self
                .internal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .values()
                .cloned()
                .collect();
            internal.iter().find_map(|entry| {
                let entry = entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                (entry.connection_id == connection_id).then(|| read(&entry))
            })
        })
    }

    fn client_entry_snapshot(&self) -> Vec<(u64, SharedProcessEntry)> {
        self.lock()
            .iter()
            .map(|(&id, entry)| (id, Arc::clone(entry)))
            .collect()
    }

    fn entry_snapshot(&self) -> Vec<(u64, SharedProcessEntry)> {
        let mut entries = self.client_entry_snapshot();
        let clients = entries
            .iter()
            .map(|(id, _)| *id)
            .collect::<std::collections::HashSet<_>>();
        entries.extend(
            self.systems
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .filter(|(id, _)| !clients.contains(id))
                .map(|(&id, process)| (id, Arc::clone(&process.entry))),
        );
        entries
    }

    /// Go SysProcesses.Track: publish the actual internal session, rejecting an occupied ID.
    pub fn track_system_process(&self, id: u64, process: SystemProcess) -> Result<(), String> {
        let mut systems = self
            .systems
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if systems
            .get(&id)
            .is_some_and(|old| !Arc::ptr_eq(&old.entry, &process.entry))
        {
            return Err(format!("The ID is in use: {id}"));
        }
        process.cancellation.reset();
        systems.insert(id, process);
        Ok(())
    }

    /// Retires only task publication; the pooled session remains reusable.
    pub fn untrack_system_process(&self, id: u64) {
        let process = self
            .systems
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&id);
        if let Some(process) = process {
            process.cancellation.reset();
        }
    }

    /// Go `SysProcesses.KillSysProcess`: interrupts the statement of system
    /// process `id`, under the lock that serializes it with UnTrack's reset.
    /// Whether there is such a process.
    pub fn kill_sys_process(&self, id: u64) -> bool {
        let systems = self.systems.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let process = systems.get(&id);
        if let Some(process) = process {
            process.cancellation.cancel();
        }
        process.is_some()
    }

    /// Go `Tracker.GetSysProcessList`: the system processes that run.
    #[must_use]
    pub fn get_sys_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        let ids: Vec<u64> =
            self.systems.lock().unwrap_or_else(std::sync::PoisonError::into_inner).keys().copied().collect();
        ids.into_iter().filter_map(|id| Some((id, self.process_info(id)?))).collect()
    }

    /// Go `Server.KillSysProcesses`: interrupts every system process.
    pub fn kill_sys_processes(&self) {
        for id in self.get_sys_process_list().into_keys() {
            self.kill_sys_process(id);
        }
    }

    /// Go GetInternalSessionStartTSList, separate from visible clients/system tasks.
    /// `is_auto_analyze` is Go's `GlobalAutoAnalyzeProcessList.Contains`,
    /// which the server consults: an auto-analyze session's start TS is not
    /// an internal session's.
    pub fn internal_session_start_ts(&self, is_auto_analyze: impl Fn(u64) -> bool) -> Vec<u64> {
        let excluded = self
            .systems
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(id, _)| is_auto_analyze(**id))
            .map(|(_, process)| Arc::as_ptr(&process.entry) as usize)
            .collect::<std::collections::HashSet<_>>();
        let entries = self
            .internal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(key, _)| !excluded.contains(key))
            .map(|(_, entry)| Arc::clone(entry))
            .collect::<Vec<_>>();
        entries
            .into_iter()
            .filter_map(|entry| {
                let ts = entry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .published_start_ts();
                (ts != 0).then_some(ts)
            })
            .collect()
    }

    /// Registers one connection and returns the guard that removes it again.
    ///
    /// The guard is what makes the list honest: a connection leaves the
    /// process list exactly when its session is dropped, whatever ended it.
    pub fn register(
        &self,
        id: u64,
        user: String,
        host: String,
        db: String,
        kill: Option<Arc<dyn ProcessKillTarget>>,
    ) -> ProcessGuard {
        let entry = Arc::new(Mutex::new(ProcessEntry {
            retired: false,
            connection_id: id,
            request_source: String::new(),
            user,
            host,
            db,
            state: String::new(),
            info: String::new(),
            info_active: false,
            shown_as_running: false,
            digest: None,
            since: Instant::now(),
            started_at: Utc::now(),
            mem_tracker: None,
            disk_tracker: None,
            stmt_mem_tracker: None,
            stmt_exec_details: None,
            cur_txn_start_ts: 0,
            snapshot_ts: 0,
            resource_group_name: "default".to_owned(),
            session_alias: String::new(),
            redact_sql: tidb_parser::RedactMode::Disabled,
            affected_rows: 0,
            oom_alarm_variables_info: OOMAlarmVariablesInfo::default(),
            kill,
            transaction: None,
            txn_info_holds_digest: false,
            txn_state: TxnState::default(),
            pending_related_table_ids: RelatedTableIds::default(),
            external_transaction_owner: false,
            transaction_history: Arc::clone(&self.transaction_history),
            process_plan_info: None,
            sql_cpu_usage: None,
            cursor_tracker: None,
            restricted: false,
            statement_holds: 0,
            client_capability: 0,
            peer_host: String::new(),
            conn_attrs: std::collections::BTreeMap::new(),
            tls_status: None,
        }));
        let replaced = self.lock().insert(id, Arc::clone(&entry));
        ProcessGuard {
            registry: self.clone(),
            internal_owner: None,
            id,
            entry,
            replaced,
        }
    }

    /// Internal sessions retain transaction history without entering the client list.
    pub fn register_internal(&self, id: u64, db: String) -> ProcessGuard {
        let mut guard = Self {
            transaction_history: Arc::clone(&self.transaction_history),
            ..Self::default()
        }
        .register(id, String::new(), String::new(), db, None);
        guard
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .restricted = true;
        self.internal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(Arc::as_ptr(&guard.entry) as usize, Arc::clone(&guard.entry));
        guard.internal_owner = Some(self.clone());
        guard
    }

    /// Records one execution in transaction history and publishes its process
    /// information. Retaining a result-set guard only publishes, without
    /// recording another execution.
    pub fn statement_started(&self, id: u64, sql: &str, state: &str) {
        self.with_entry(id, |entry| entry.statement_started(sql, state));
    }

    /// See `ProcessEntry::retarget_statement_digest`: an EXECUTE runs as its
    /// prepared statement's digest.
    pub fn retarget_statement_digest(&self, id: u64, digest: &Arc<str>) {
        self.with_entry(id, |entry| entry.retarget_statement_digest(digest));
    }

    /// [`Self::statement_started`] with the statement's digest already
    /// computed by the caller, so the process list does not normalize the
    /// statement text a second time.
    pub fn statement_started_with_digest(
        &self,
        id: u64,
        sql: &str,
        digest: Option<&Arc<str>>,
        state: &str,
    ) {
        self.with_entry(id, |entry| {
            entry.statement_started_with_digest(sql, digest, state);
        });
    }

    /// Go `SetProcessInfo`'s transaction and memory fields for the
    /// connection's running statement.
    pub fn statement_metadata(
        &self,
        id: u64,
        cur_txn_start_ts: u64,
        resource_group_name: String,
        session_alias: String,
        redact_sql: tidb_parser::RedactMode,
        oom_alarm_variables_info: OOMAlarmVariablesInfo,
    ) {
        self.with_entry(id, |entry| {
            entry.cur_txn_start_ts = cur_txn_start_ts;
            entry.resource_group_name = resource_group_name;
            entry.session_alias = session_alias;
            entry.redact_sql = redact_sql;
            entry.oom_alarm_variables_info = oom_alarm_variables_info;
        });
    }

    /// Publishes the running statement's resource group, which a statement
    /// hint may override once the statement is parsed.
    pub fn statement_resource_group(&self, id: u64, resource_group_name: String) {
        self.with_entry(id, |entry| {
            entry.resource_group_name = resource_group_name;
        });
    }

    /// Go `SetProcessInfo`'s `State` for the connection's running statement,
    /// which `ExecStmt.Exec` republishes once the executor is built.
    pub fn statement_state(&self, id: u64, state: &str) {
        self.with_entry(id, |entry| {
            if entry.state != state {
                entry.state.clear();
                entry.state.push_str(state);
            }
        });
    }

    /// Go `ProcessInfo`'s affected-row count for the connection's statement.
    pub fn statement_affected_rows(&self, id: u64, affected_rows: u64) {
        self.with_entry(id, |entry| {
            entry.affected_rows = affected_rows;
        });
    }

    /// Records that a connection finished its statement: `Info` becomes NULL,
    /// and `db` and `State` are refreshed, since `USE` may have just changed
    /// the schema and the statement may have opened or closed a transaction.
    /// Replaces a running statement's `INFO` with its secure text (Go
    /// `getSQLForProcessInfo`).
    pub fn redact_statement_info(&self, id: u64, text: &str) {
        self.with_entry(id, |entry| entry.redact_statement_info(text));
    }

    /// The connection's statement ended: its process row goes back to
    /// idle under `db` and `state`.
    pub fn statement_finished(&self, id: u64, db: &str, state: &str) {
        self.with_entry(id, |entry| entry.statement_finished(Some(db), state));
    }

    /// Publishes a newly activated transaction for `TIDB_TRX`.
    pub fn transaction_started(&self, id: u64, start_ts: u64) {
        self.with_entry(id, |entry| {
            if !entry.external_transaction_owner {
                entry.finish_transaction();
                entry.activate_transaction(start_ts);
            }
        });
    }

    /// Local sessions finish here; a physical owner finishes after storage.
    pub fn transaction_finished(&self, id: u64) {
        self.with_entry(id, |entry| {
            if !entry.external_transaction_owner {
                entry.finish_transaction();
            }
        });
    }

    /// Publishes the current transaction MemBuffer length and native memory
    /// footprint. Go updates these from `LazyTxn.Len` and the MemDB footprint
    /// hook while the transaction remains active.
    pub fn transaction_buffer_metrics(&self, id: u64, keys: u64, bytes: i64) {
        self.with_entry(id, |entry| {
            if let Some(transaction) = &mut entry.transaction {
                transaction.mem_buffer_keys = keys;
                transaction.mem_buffer_bytes = bytes;
            }
        });
    }

    /// Records one physical table used by the live transaction.
    pub fn transaction_related_table(&self, id: u64, table_id: i64) {
        self.with_entry(id, |entry| {
            entry.related_table_ids().insert(table_id);
        });
    }

    /// Returns every live transaction in stable connection-ID order.
    #[must_use]
    pub fn transaction_snapshot(&self) -> Vec<TransactionRow> {
        let mut rows = self
            .client_entry_snapshot()
            .into_iter()
            .filter_map(|(id, entry)| transaction_row(id, &entry))
            .collect::<Vec<_>>();
        rows.sort_by_key(|row| row.session_id);
        rows
    }

    /// Go `Server.ShowInternalTxnList`: the internal sessions' transactions,
    /// which have neither connection nor user.
    #[must_use]
    pub fn internal_transaction_snapshot(&self) -> Vec<TransactionRow> {
        let entries: Vec<_> = self
            .internal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        entries
            .iter()
            .filter_map(|entry| transaction_row(0, entry))
            .map(|row| TransactionRow { user: String::new(), db: String::new(), ..row })
            .collect()
    }

    /// Every live connection, ordered by identity so the list is stable.
    #[must_use]
    pub fn snapshot(&self) -> Vec<ProcessRow> {
        let now = Instant::now();
        let mut rows: Vec<ProcessRow> = self
            .entry_snapshot()
            .into_iter()
            .map(|(id, entry)| {
                let entry = entry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                ProcessRow {
                    id,
                    user: entry.user.clone(),
                    host: entry.host.clone(),
                    db: entry.db.clone(),
                    // Go reports `Query` while a statement runs and `Sleep` for a
                    // connection waiting on its next command.
                    command: if entry.info_active && !entry.shown_as_running {
                        "Query".to_owned()
                    } else {
                        "Sleep".to_owned()
                    },
                    time: now.saturating_duration_since(entry.since).as_secs(),
                    state: entry.state.clone(),
                    info: entry.info_active.then(|| entry.info.clone()),
                    digest: entry.digest.as_deref().unwrap_or_default().to_owned(),
                    mem_bytes: entry
                        .mem_tracker
                        .as_ref()
                        .map_or(0, |tracker| tracker.bytes_consumed()),
                    disk_bytes: entry
                        .disk_tracker
                        .as_ref()
                        .map_or(0, |tracker| tracker.bytes_consumed()),
                    cur_txn_start_ts: entry.published_start_ts(),
                    resource_group: entry.resource_group_name.clone(),
                    session_alias: entry.session_alias.clone(),
                    affected_rows: (entry.mem_tracker.is_some() || entry.disk_tracker.is_some())
                        .then_some(entry.affected_rows),
                    mem_arbitration: entry.stmt_mem_tracker.as_ref().and_then(|tracker| {
                        let dur = tracker.mem_arbitration();
                        (!dur.is_zero()).then(|| dur.as_secs_f64())
                    }),
                    mem_wait_arbitrate: entry.stmt_mem_tracker.as_ref().and_then(|tracker| {
                        let (ts, size) = tracker.wait_arbitrate();
                        (size > 0).then_some((ts, size))
                    }),
                    cpu_usages: entry
                        .sql_cpu_usage
                        .as_ref()
                        .map(|usage| usage.get_cpu_usages())
                        .unwrap_or_default(),
                }
            })
            .collect();
        rows.sort_by_key(|row| row.id);
        rows
    }

    /// Kills one connection, or only its running statement when `query`.
    ///
    /// Returns whether the id was live. Captured from TiDB: an unknown id is
    /// NOT an error -- `executeKillStmt` reaches `KillWithNormalCloseMsg`,
    /// which silently ignores an id it does not hold, and the statement
    /// answers OK. (`ErrNoSuchThread`/1094 is raised by `EXPLAIN FOR
    /// CONNECTION`, not by `KILL`.)
    pub fn kill(&self, id: u64, query: bool) -> bool {
        self.kill_with_signal(
            id,
            query,
            tidb_sqlkiller::KillSignal::QueryInterrupted,
            "",
        )
    }

    /// Go `Server.KillWithNormalCloseMsg`: [`SessionManager::kill`] that
    /// also hands a killed connection the reason it counts as normally
    /// closed.
    pub fn kill_with_normal_close_msg(
        &self,
        connection_id: u64,
        query: bool,
        max_execution_time: bool,
        runaway: bool,
        normal_close_msg: &str,
    ) -> bool {
        self.kill_with_signal(
            connection_id,
            query,
            kill_signal(max_execution_time, runaway),
            normal_close_msg,
        )
    }

    /// Go `clientConn.capability` of connection `id`, once it has a session.
    pub fn set_client_capability(&self, id: u64, capability: u32) {
        self.with_entry(id, |entry| entry.client_capability = capability);
    }

    /// Go `clientConn.peerHost`.
    pub fn set_peer_host(&self, id: u64, peer_host: String) {
        self.with_entry(id, |entry| entry.peer_host = peer_host);
    }

    /// Go `clientConn.attrs`, set from the handshake response.
    pub fn set_conn_attrs(&self, id: u64, attrs: std::collections::BTreeMap<String, String>) {
        self.with_entry(id, |entry| entry.conn_attrs = attrs);
    }

    /// Go `clientConn.tlsConn`'s state: the cipher suite and version names.
    pub fn set_tls_status(&self, id: u64, cipher: String, version: String) {
        self.with_entry(id, |entry| entry.tls_status = Some((cipher, version)));
    }

    /// [`Self::kill`] with the signal the statement observes (Go server
    /// `Kill`'s `killQuery`).
    fn kill_with_signal(
        &self,
        id: u64,
        query: bool,
        signal: tidb_sqlkiller::KillSignal,
        normal_close_msg: &str,
    ) -> bool {
        use tidb_log::{Field, Value};
        use tidb_sqlkiller::KillSignal;
        tidb_logutil::bg_logger().info(
            "kill",
            &[
                Field::new("conn", Value::U64(id)),
                Field::new("query", Value::Bool(query)),
                Field::new("maxExecutionTime", Value::Bool(signal == KillSignal::MaxExecTimeExceeded)),
                Field::new("runawayExceed", Value::Bool(signal == KillSignal::RunawayQueryExceeded)),
            ],
        );
        tidb_metrics::server::EVENT_TOTAL.with_label_values(&["kill"]).inc();
        let client = self.lock().get(&id).cloned();
        let Some(client) = client else {
            // Go KillSysProcess always interrupts the query, even for KILL CONNECTION.
            return self.kill_sys_process(id);
        };
        let target = client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .kill
            .clone();
        let Some(target) = target else {
            return true;
        };
        if query {
            target.cancel_query_with(signal);
        } else if normal_close_msg.is_empty() {
            target.kill_connection();
        } else {
            target.kill_connection_with_normal_close_msg(normal_close_msg);
        }
        true
    }

    fn set_trackers(&self, id: u64, mem: Arc<Tracker>, disk: Arc<Tracker>) {
        self.with_entry(id, |entry| {
            entry.mem_tracker = Some(mem);
            entry.disk_tracker = Some(disk);
        });
    }

    /// Go `ProcessInfo.Plan` of connection `id`: the plan its last statement
    /// published, `None` when it published none.
    pub fn plan_of(&self, id: u64) -> ProcessPlan {
        self.with_entry(id, |entry| {
            entry
                .process_plan_info
                .as_ref()
                .map_or(ProcessPlan::None, |plan| {
                    let cell = plan
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let current = cell.plan.clone().map(|plan| PublishedPlan {
                        plan,
                        runtime_stats_coll: cell.runtime_stats_coll.clone(),
                        statement_memory: cell.statement_memory.clone(),
                        brief_binary_plan: cell.brief_binary_plan.clone(),
                        in_execute: cell.in_execute,
                        redact_plan_values: cell.redact_plan_values,
                        plan_explain_rows: cell.plan_explain_rows.clone(),
                    });
                    let previous = || {
                        cell.previous_plan.clone().map(|plan| PublishedPlan {
                            plan,
                            runtime_stats_coll: cell.previous_runtime_stats_coll.clone(),
                            // Go reads the plan's memory through its
                            // session's current `StmtCtx`, whichever plan the
                            // process info kept.
                            statement_memory: cell.statement_memory.clone(),
                            brief_binary_plan: cell.previous_brief_binary_plan.clone(),
                            in_execute: cell.previous_in_execute,
                            redact_plan_values: cell.previous_redact_plan_values,
                            plan_explain_rows: cell.previous_plan_explain_rows.clone(),
                        })
                    };
                    if current.is_none() && cell.explain_marker {
                        return ProcessPlan::Explain;
                    }
                    match current.or_else(previous) {
                        Some(published) => ProcessPlan::Plan(published),
                        None if cell.previous_explain => ProcessPlan::Explain,
                        None => ProcessPlan::None,
                    }
                })
        })
        .unwrap_or(ProcessPlan::None)
    }

    fn set_process_plan_info(&self, id: u64, plan: Arc<Mutex<tidb_stmtctx::ProcessPlanInfo>>) {
        self.with_entry(id, |entry| {
            entry.process_plan_info = Some(plan);
        });
    }

    fn set_sql_cpu_usage(&self, id: u64, usage: Arc<tidb_ppcpuusage::SqlCpuUsages>) {
        self.with_entry(id, |entry| {
            entry.sql_cpu_usage = Some(usage);
        });
    }

    fn set_cursor_tracker(&self, id: u64, tracker: tidb_session_cursor::CursorTracker) {
        self.with_entry(id, |entry| {
            entry.cursor_tracker = Some(tracker);
        });
    }

    /// Go `Server.UpdateProcessCPUTime`: adds the profiler's TiDB CPU time to
    /// the connection's statement `sql_id`, if that is still the one running.
    pub fn update_process_cpu_time(&self, conn_id: u64, sql_id: u64, cpu_time: std::time::Duration) {
        let Some(usage) = self.lock().get(&conn_id).and_then(|entry| {
            entry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .sql_cpu_usage
                .clone()
        }) else {
            return;
        };
        usage.merge_tidb_cpu_time(sql_id, i64::try_from(cpu_time.as_nanos()).unwrap_or(i64::MAX));
    }

    fn process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
        self.with_entry(id, |entry| {
            let plan_info = entry
                .process_plan_info
                .as_ref()
                .map(|plan| {
                    plan.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone()
                })
                .unwrap_or_default();
            // A running statement's `Time` is its execution start, which Go's
            // `ExecStmt.Exec` republishes after planning; the plan cell is
            // reset when the next statement starts.
            let running = entry.info_active;
            let (since, started_at) = plan_info
                .execution_started
                .filter(|_| running)
                .unwrap_or_else(|| (std_instant(entry.since), entry.started_at));
            Arc::new(ProcessInfo {
                id,
                user: entry.user.clone(),
                host: entry.host.clone(),
                db: entry.db.clone(),
                digest: entry.digest.as_deref().unwrap_or_default().to_owned(),
                info: if entry.info_active { entry.info.clone() } else { String::new() },
                redact_sql: entry.redact_sql,
                time: started_at,
                started_instant: Some(since),
                mem_tracker: entry.mem_tracker.as_ref().map(Arc::clone),
                disk_tracker: entry.disk_tracker.as_ref().map(Arc::clone),
                stmt_mem_tracker: entry.stmt_mem_tracker.as_ref().map(Arc::clone),
                stmt_exec_details: entry.stmt_exec_details.as_ref().map(Arc::clone),
                cur_txn_start_ts: entry.published_start_ts(),
                resource_group_name: entry.resource_group_name.clone(),
                session_alias: entry.session_alias.clone(),
                affected_rows: entry.affected_rows,
                oom_alarm_variables_info: entry.oom_alarm_variables_info,
                table_ids: plan_info.facts().table_ids.to_vec(),
                index_names: plan_info.facts().index_names.to_vec(),
                brief_binary_plan: plan_info.brief_binary_plan,
                is_ddl_job_in_queue: plan_info.is_ddl_job_in_queue,
                stats_info: plan_info.stats_info,
                max_execution_time: if running {
                    plan_info.max_execution_time
                } else {
                    0
                },
                state: entry.state.clone(),
                cur_txn_create_time: entry.transaction.as_ref().map(|txn| std_instant(txn.created)),
                in_restricted_sql: entry.restricted,
                cursor_tracker: entry.cursor_tracker.clone(),
                runaway_rule_kill_action: plan_info
                    .runaway_rule_kill_action
                    .filter(|_| running)
                    .map(|action| action.0),
                ..ProcessInfo::default()
            })
        })
    }
}

impl SessionManager for ProcessRegistry {
    fn show_process_list(&self) -> Vec<Arc<ProcessInfo>> {
        let ids = self
            .entry_snapshot()
            .into_iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        ids.into_iter()
            .filter_map(|id| self.process_info(id))
            .collect()
    }

    fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
        self.process_info(id)
    }

    /// Go server `Kill` / `killQuery`: a runaway rule or `max_execution_time`
    /// interrupts the statement with its own signal; any other kill is
    /// `QueryInterrupted`.
    fn kill(&self, connection_id: u64, query: bool, max_execution_time: bool, runaway: bool) {
        self.kill_with_signal(connection_id, query, kill_signal(max_execution_time, runaway), "");
    }

    /// Go `Server.KillNonFlashbackClusterConn`.
    fn kill_non_flashback_cluster_conn(&self) {
        for (id, entry) in self.client_entry_snapshot() {
            let plan = entry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .process_plan_info
                .clone();
            let flashback_cluster = plan.is_some_and(|plan| {
                plan.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_flashback_cluster
            });
            if !flashback_cluster {
                SessionManager::kill(self, id, false, false, false);
            }
        }
    }

    fn get_client_capability_list(&self) -> Vec<u32> {
        self.entry_snapshot()
            .into_iter()
            .map(|(_, entry)| {
                entry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .client_capability
            })
            .collect()
    }

    /// Go `Server.GetConAttrs`: every client's attributes by process id, only
    /// `user`'s (user name and peer host) when given.
    fn get_con_attrs(&self, user: Option<(&str, &str)>) -> HashMap<u64, std::collections::BTreeMap<String, String>> {
        let mut rs = HashMap::new();
        for (id, entry) in self.client_entry_snapshot() {
            let entry = entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((username, hostname)) = user {
                if username != entry.user || hostname != entry.peer_host {
                    continue;
                }
            }
            rs.insert(id, entry.conn_attrs.clone());
        }
        rs
    }

    /// Go `Server.GetStatusVars`: each TLS client's `Ssl_cipher` and
    /// `Ssl_version`.
    fn get_status_vars(&self) -> HashMap<u64, std::collections::BTreeMap<String, String>> {
        let mut rs = HashMap::new();
        for (id, entry) in self.client_entry_snapshot() {
            let entry = entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((cipher, version)) = &entry.tls_status {
                rs.insert(
                    id,
                    std::collections::BTreeMap::from([
                        ("Ssl_cipher".to_owned(), cipher.clone()),
                        ("Ssl_version".to_owned(), version.clone()),
                    ]),
                );
            }
        }
        rs
    }
}

/// Go server `killQuery`'s signal: a runaway rule or `max_execution_time`
/// interrupts the statement with its own; any other kill is
/// `QueryInterrupted`.
const fn kill_signal(max_execution_time: bool, runaway: bool) -> tidb_sqlkiller::KillSignal {
    use tidb_sqlkiller::KillSignal;
    if runaway {
        KillSignal::RunawayQueryExceeded
    } else if max_execution_time {
        KillSignal::MaxExecTimeExceeded
    } else {
        KillSignal::QueryInterrupted
    }
}

/// [`ProcessGuard::statement_state_updater`]: Go `SetProcessInfo`'s state
/// write into the process row, held weakly.
#[derive(Clone)]
pub struct StatementStateUpdater(std::sync::Weak<Mutex<ProcessEntry>>);

impl StatementStateUpdater {
    /// Sets the row's `State`.
    pub fn update(&self, state: &str) {
        let Some(entry) = self.0.upgrade() else {
            return;
        };
        let mut entry = entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if entry.state != state {
            entry.state.clear();
            entry.state.push_str(state);
        }
    }
}

/// Removes one connection from the process list when its session is dropped.
pub struct ProcessGuard {
    registry: ProcessRegistry,
    internal_owner: Option<ProcessRegistry>,
    id: u64,
    entry: SharedProcessEntry,
    /// The entry that this one replaced under `id`. A change of user opens
    /// its session beside the connection's, and one of the two goes.
    replaced: Option<SharedProcessEntry>,
}

/// Live internal-session capability carried through restricted SQL tracking.
/// The process entry is shared; cancellation never locks the running SQL session.
#[derive(Clone)]
pub struct SystemProcess {
    entry: SharedProcessEntry,
    cancellation: Arc<tidb_sqlkiller::StatementCancellation>,
}

/// Retained physical transaction observation, independent of statement publication.
#[derive(Clone)]
pub struct ProcessTransactionObserver {
    entry: SharedProcessEntry,
}

impl std::fmt::Debug for ProcessTransactionObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcessTransactionObserver")
            .finish_non_exhaustive()
    }
}

impl ProcessTransactionObserver {
    /// Marks storage, rather than the catalog copy, as the completion owner.
    pub fn use_external_owner(&self) {
        self.entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .external_transaction_owner = true;
    }
    /// Publishes the first real storage timestamp, retaining it across later reads.
    pub fn activated(&self, start_ts: u64) {
        self.entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .activate_transaction(start_ts);
    }
    /// Retires a transaction exactly once after storage completion or rollback.
    pub fn finished(&self) {
        self.entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .finish_transaction();
    }
}

/// Shows a statement as the running one of a waiting session until dropped
/// ([`ProcessGuard::show_as_running`]).
pub struct ShownAsRunning(SharedProcessEntry);

impl Drop for ShownAsRunning {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).set_waiting_process_info("");
    }
}

/// Keeps one process-list statement active until its result set is finished.
pub struct ProcessStatementGuard {
    entry: SharedProcessEntry,
    /// The database the statement started in, which the entry shows once
    /// the statement ends. `None` when the entry shows it already: while a
    /// statement holds the entry nothing else writes its database (only the
    /// last release does), so a copy is kept only of a name that differs.
    db: Option<String>,
    state: std::borrow::Cow<'static, str>,
    finished: bool,
}

impl ProcessStatementGuard {
    /// Finishes the statement now. Dropping an unfinished guard does the same.
    pub fn finish(mut self) {
        self.entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .release_statement(self.db.as_deref(), &self.state);
        self.finished = true;
    }
}

impl Drop for ProcessStatementGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.entry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .release_statement(self.db.as_deref(), &self.state);
        }
    }
}

impl ProcessGuard {
    /// `Session::show_as_running`: shows `sql`, which another node runs while
    /// this session waits, until the answer is dropped. The command stays
    /// `Sleep`.
    #[must_use]
    pub fn show_as_running(&self, sql: &str) -> ShownAsRunning {
        self.entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).set_waiting_process_info(sql);
        ShownAsRunning(Arc::clone(&self.entry))
    }

    /// Go `processInfo.Store(nil)`'s half of `session.ForgetLastStatement`.
    pub fn forget_last_statement(&self) {
        let mut entry = self.entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.set_waiting_process_info("");
        entry.stmt_exec_details = None;
    }

    /// Retains this connection's transaction observation for physical storage.
    pub fn transaction_observer(&self) -> ProcessTransactionObserver {
        ProcessTransactionObserver {
            entry: Arc::clone(&self.entry),
        }
    }

    /// The registered connection's identity.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    /// Captures the live entry and the current command's cancellation lifetime.
    pub fn system_process(
        &self,
        cancellation: tidb_sqlkiller::StatementCancellation,
    ) -> SystemProcess {
        SystemProcess {
            entry: Arc::clone(&self.entry),
            cancellation: Arc::new(cancellation),
        }
    }

    /// The registry this connection is registered in.
    #[must_use]
    pub const fn registry(&self) -> &ProcessRegistry {
        &self.registry
    }

    /// Installs the session memory and disk trackers exposed by ProcessInfo.
    pub fn set_trackers(&self, mem: Arc<Tracker>, disk: Arc<Tracker>) {
        self.registry.set_trackers(self.id, mem, disk);
    }

    /// Go `ProcessInfo.StmtCtx`, as far as its readers go: the running
    /// statement's memory tracker and execution details.
    pub fn set_statement_context(&self, tracker: Arc<Tracker>, exec_details: Option<Arc<SyncExecDetails>>) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.stmt_mem_tracker = Some(tracker);
        entry.stmt_exec_details = exec_details;
    }

    /// Direct per-entry variant of [`ProcessRegistry::statement_started_with_digest`] + [`ProcessRegistry::statement_metadata`]
    /// in one uncontended per-connection lock without touching the global registry map.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_statement_start_with_metadata(
        &self,
        publish_sql: bool,
        sql: &str,
        digest: Option<&Arc<str>>,
        state: &str,
        cur_txn_start_ts: u64,
        resource_group_name: &str,
        session_alias: &str,
        redact_sql: tidb_parser::RedactMode,
        oom_alarm_variables_info: OOMAlarmVariablesInfo,
    ) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if publish_sql {
            entry.statement_started_with_digest(sql, digest, state);
        }
        entry.cur_txn_start_ts = cur_txn_start_ts;
        if entry.resource_group_name != resource_group_name {
            entry.resource_group_name.clear();
            entry.resource_group_name.push_str(resource_group_name);
        }
        if entry.session_alias != session_alias {
            entry.session_alias.clear();
            entry.session_alias.push_str(session_alias);
        }
        entry.redact_sql = redact_sql;
        entry.oom_alarm_variables_info = oom_alarm_variables_info;
    }

    /// Direct per-entry variant of [`ProcessRegistry::statement_started_with_digest`].
    pub fn record_statement_started_with_digest(
        &self,
        sql: &str,
        digest: Option<&Arc<str>>,
        state: &str,
    ) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.statement_started_with_digest(sql, digest, state);
    }

    /// Direct per-entry variant of [`ProcessRegistry::statement_finished`].
    pub fn statement_finished(&self, db: &str, state: &str, snapshot_ts: u64) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.snapshot_ts = snapshot_ts;
        entry.statement_finished(Some(db), state);
    }

    /// Combines `statement_affected_rows` + `statement_finished` under one
    /// uncontended per-connection entry lock without touching the global map.
    pub fn statement_finished_with_affected_rows(
        &self,
        affected_rows: u64,
        db: &str,
        state: &str,
        snapshot_ts: u64,
    ) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.affected_rows = affected_rows;
        entry.snapshot_ts = snapshot_ts;
        entry.statement_finished(Some(db), state);
    }

    /// Direct per-entry variant of [`ProcessRegistry::statement_affected_rows`].
    pub fn statement_affected_rows(&self, affected_rows: u64) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.affected_rows = affected_rows;
    }

    /// Direct per-entry variant of [`ProcessRegistry::statement_state`].
    pub fn statement_state(&self, state: &str) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if entry.state != state {
            entry.state.clear();
            entry.state.push_str(state);
        }
    }

    /// Direct per-entry callback for statement-state updates without touching the global registry map.
    /// Holds `entry` weakly so phase observers retained inside `ProcessPlanInfo`
    /// cannot form an `entry -> process_plan_info -> observer -> entry` cycle
    /// after `ProcessGuard` drops.
    pub fn statement_state_updater(&self) -> StatementStateUpdater {
        StatementStateUpdater(Arc::downgrade(&self.entry))
    }

    /// Whether [`Self::statement_state_updater`] would update this guard's
    /// entry (a kept updater serves the next statement as is).
    pub fn updates(&self, updater: &StatementStateUpdater) -> bool {
        std::ptr::eq(updater.0.as_ptr(), Arc::as_ptr(&self.entry))
    }

    /// Direct per-entry variant of [`ProcessRegistry::statement_resource_group`].
    pub fn statement_resource_group(&self, resource_group_name: &str) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if entry.resource_group_name != resource_group_name {
            entry.resource_group_name.clear();
            entry.resource_group_name.push_str(resource_group_name);
        }
    }

    /// Direct per-entry variant of [`ProcessRegistry::retarget_statement_digest`].
    pub fn retarget_statement_digest(&self, digest: &Arc<str>) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.retarget_statement_digest(digest);
    }

    /// Direct per-entry variant of [`ProcessRegistry::redact_statement_info`].
    pub fn redact_statement_info(&self, text: &str) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entry.redact_statement_info(text);
    }

    /// Direct per-entry variant of [`ProcessRegistry::transaction_started`].
    pub fn transaction_started(&self, start_ts: u64) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !entry.external_transaction_owner {
            entry.finish_transaction();
            entry.activate_transaction(start_ts);
        }
    }

    /// Direct per-entry variant of [`ProcessRegistry::transaction_finished`].
    pub fn transaction_finished(&self) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !entry.external_transaction_owner {
            entry.finish_transaction();
        }
    }

    /// The `updateState` of Go `LazyTxn.Commit` and `Rollback`.
    pub fn transaction_state(&self, state: TxnRunningState) {
        let mut entry = self.entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if entry.transaction.is_some() {
            entry.txn_state.update_state(state, Instant::now());
        }
    }

    /// The transaction starts or stops waiting for a lock (Go
    /// `LazyTxn.LockKeysFunc`).
    pub fn transaction_lock_waiting(&self, waiting: bool) {
        transaction_lock_waiting_of(&self.entry, waiting);
    }

    /// Direct per-entry variant of [`ProcessRegistry::transaction_related_table`].
    /// Returns whether the table is new to the transaction.
    pub fn transaction_related_table(&self, table_id: i64) -> bool {
        transaction_related_table_of(&self.entry, table_id)
    }

    /// Go `GetRelatedTableForReadOnly().Delete(tableID)`: the table's first
    /// access was refused.
    pub fn forget_transaction_related_table(&self, table_id: i64) {
        self.entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .related_table_ids()
            .remove(&table_id);
    }

    /// Which entry this is: the same value is the same entry.
    #[must_use]
    pub fn entry_identity(&self) -> usize {
        Arc::as_ptr(&self.entry) as usize
    }

    /// This process's transaction updates for an observer that outlives the
    /// borrow: they go to its entry directly, never through the registry's
    /// node-wide map lock.
    #[must_use]
    pub fn transaction_updater(&self) -> ProcessTransactionUpdater {
        ProcessTransactionUpdater(Arc::clone(&self.entry))
    }

    /// Direct per-entry variant of [`ProcessRegistry::transaction_buffer_metrics`].
    pub fn transaction_buffer_metrics(&self, keys: u64, bytes: i64) {
        let mut entry = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(transaction) = &mut entry.transaction {
            transaction.mem_buffer_keys = keys;
            transaction.mem_buffer_bytes = bytes;
        }
    }

    /// Installs the session's live `BriefBinaryPlan` publication cell.
    pub fn set_process_plan_info(&self, plan: Arc<Mutex<tidb_stmtctx::ProcessPlanInfo>>) {
        self.registry.set_process_plan_info(self.id, plan);
    }

    /// The request source an internal session runs under.
    pub fn set_request_source(&self, source: &str) {
        source.clone_into(
            &mut self.entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).request_source,
        );
    }

    /// Go `ProcessInfo.SQLCPUUsage = &vars.SQLCPUUsages`.
    pub fn set_sql_cpu_usage(&self, usage: Arc<tidb_ppcpuusage::SqlCpuUsages>) {
        self.registry.set_sql_cpu_usage(self.id, usage);
    }

    /// Go `ProcessInfo.CursorTracker = s.cursorTracker` (`session.ShowProcess`
    /// publishes the session's tracker on every process-info snapshot).
    pub fn set_cursor_tracker(&self, tracker: tidb_session_cursor::CursorTracker) {
        self.registry.set_cursor_tracker(self.id, tracker);
    }

    /// Publishes one running statement for the lifetime of the returned guard.
    #[must_use]
    pub fn statement_started(
        &self,
        sql: &str,
        db: &str,
        state: impl Into<std::borrow::Cow<'static, str>>,
    ) -> ProcessStatementGuard {
        self.statement_started_with_digest(sql, None, db, state)
    }

    /// [`Self::statement_started`] for a statement whose digest is already
    /// known, so the process list does not normalize the text again.
    #[must_use]
    pub fn statement_started_with_digest(
        &self,
        sql: &str,
        digest: Option<&Arc<str>>,
        db: &str,
        state: impl Into<std::borrow::Cow<'static, str>>,
    ) -> ProcessStatementGuard {
        let state = state.into();
        let db = {
            let mut entry = self
                .entry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            entry.publish_statement_with_digest(sql, digest, &state);
            entry.statement_holds = entry.statement_holds.saturating_add(1);
            (entry.db != db).then(|| db.to_owned())
        };
        ProcessStatementGuard {
            entry: Arc::clone(&self.entry),
            db,
            state,
            finished: false,
        }
    }
}

impl std::fmt::Debug for ProcessGuard {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProcessGuard")
            .field("id", &self.id)
            .finish()
    }
}

#[cfg(test)]
thread_local! {
    /// Runs once in the next guard drop on this thread, just before it takes
    /// the registry lock: a test interleaves another drop there.
    static BEFORE_GUARD_LOCKS_REGISTRY: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        self.transaction_observer().finished();
        let retired = |entry: &SharedProcessEntry| {
            entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).retired
        };
        #[cfg(test)]
        BEFORE_GUARD_LOCKS_REGISTRY.with(|hook| hook.take().map(|hook| hook()));
        // Retiring this entry and checking the replaced one happen under the
        // registry lock: a replaced session that closes concurrently is then
        // either seen as retired here, or finds itself restored and removes
        // itself.
        let mut entries = self.registry.lock();
        self.entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).retired = true;
        if entries.get(&self.id).is_some_and(|entry| Arc::ptr_eq(entry, &self.entry)) {
            // The connection's other session keeps its place in the list.
            match self.replaced.take().filter(|entry| !retired(entry)) {
                Some(entry) => entries.insert(self.id, entry),
                None => entries.remove(&self.id),
            };
        }
        drop(entries);
        if let Some(owner) = &self.internal_owner {
            owner
                .internal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&(Arc::as_ptr(&self.entry) as usize));
            owner
                .systems
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|_, process| {
                    let retained = !Arc::ptr_eq(&process.entry, &self.entry);
                    if !retained {
                        process.cancellation.reset();
                    }
                    retained
                });
        }
        // The last deferred plan can retain this entry via a transaction
        // observer. Once the row is unregistered only existing snapshots
        // need its plan. Release it outside the entry lock.
        let plan = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .process_plan_info
            .take();
        drop(plan);
    }
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    /// How many times this thread normalized a statement for its digest.
    pub static STATEMENT_DIGEST_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Go `parser.NormalizeDigest`, the statement digest the process list and
/// the statement summary key on.
pub fn normalize_statement_digest(sql: &str) -> (String, tidb_parser::Digest) {
    #[cfg(any(test, feature = "test-util"))]
    STATEMENT_DIGEST_CALLS.with(|count| count.set(count.get() + 1));
    tidb_parser::normalize_digest(sql)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A change of user opens the new session under the same connection ID.
    /// The session that stays keeps the connection in the process list.
    #[test]
    fn the_session_that_stays_keeps_its_process_entry() {
        let registry = ProcessRegistry::default();
        let open = |user: &str| registry.register(1, user.to_owned(), "%".to_owned(), String::new(), None);
        let users = || registry.snapshot().into_iter().map(|row| row.user).collect::<Vec<_>>();
        let first = open("first");
        // The change fails after its session opened.
        drop(open("refused"));
        assert_eq!(users(), ["first"]);
        // The change succeeds, and the old session closes.
        let second = open("second");
        drop(first);
        assert_eq!(users(), ["second"]);
        drop(second);
        assert!(users().is_empty());
    }

    /// The old session closes while the new one's guard drops. The new guard
    /// must not put the closed session back into the process list.
    #[test]
    fn a_closed_session_stays_out_when_both_guards_drop_at_once() {
        let registry = ProcessRegistry::default();
        let open =
            |user: &str| registry.register(1, user.to_owned(), "%".to_owned(), String::new(), None);
        let first = open("first");
        let second = open("second");
        BEFORE_GUARD_LOCKS_REGISTRY.with(|hook| hook.set(Some(Box::new(move || drop(first)))));
        drop(second);
        let users = registry
            .snapshot()
            .into_iter()
            .map(|row| row.user)
            .collect::<Vec<_>>();
        assert!(users.is_empty(), "closed sessions still listed: {users:?}");
    }

    /// Go `Server.GetConAttrs` and `GetStatusVars`: every client, or the
    /// clients of one user name and peer host.
    #[test]
    fn con_attrs_and_status_vars_by_client() {
        let registry = ProcessRegistry::default();
        let _a = registry.register(1, "alice".to_owned(), "10.0.0.1:4001".to_owned(), String::new(), None);
        let _b = registry.register(2, "alice".to_owned(), "10.0.0.2:4002".to_owned(), String::new(), None);
        registry.set_peer_host(1, "10.0.0.1".to_owned());
        registry.set_peer_host(2, "10.0.0.2".to_owned());
        let _internal = registry.register_internal(3, String::new());
        registry.set_conn_attrs(1, std::collections::BTreeMap::from([("_client_name".to_owned(), "a".to_owned())]));
        registry.set_conn_attrs(2, std::collections::BTreeMap::from([("_client_name".to_owned(), "b".to_owned())]));
        registry.set_tls_status(2, "TLS_AES_128_GCM_SHA256".to_owned(), "TLSv1.3".to_owned());

        let all = registry.get_con_attrs(None);
        assert_eq!(all.keys().copied().collect::<std::collections::BTreeSet<_>>(), [1, 2].into());
        let mine = registry.get_con_attrs(Some(("alice", "10.0.0.2")));
        assert_eq!(mine.len(), 1);
        assert_eq!(mine[&2]["_client_name"], "b");
        assert!(registry.get_con_attrs(Some(("bob", "10.0.0.2"))).is_empty());

        let status = registry.get_status_vars();
        assert_eq!(status.len(), 1);
        assert_eq!(status[&2]["Ssl_version"], "TLSv1.3");
        assert_eq!(status[&2]["Ssl_cipher"], "TLS_AES_128_GCM_SHA256");
    }

    /// A deferred brief plan can reach its process entry through the
    /// statement's transaction observer. Disconnect must break that cycle.
    #[test]
    fn closing_a_process_releases_its_deferred_plan() {
        let registry = ProcessRegistry::default();
        for guard in [
            registry.register(7, "root".to_owned(), "%".to_owned(), String::new(), None),
            registry.register_internal(8, String::new()),
        ] {
            let observer = guard.transaction_observer();
            let source = tidb_stmtctx::BriefPlanSource::from_fn(move || {
                let _ = &observer;
                "plan".to_owned()
            });
            let plan = Arc::new(Mutex::new(tidb_stmtctx::ProcessPlanInfo::default()));
            plan.lock().unwrap().brief_binary_plan = tidb_stmtctx::process_plan::BriefPlan::pending(source);
            let weak = Arc::downgrade(&plan);
            guard.set_process_plan_info(plan);
            let snapshot = guard.registry.process_info(guard.id()).unwrap();
            drop(guard);
            assert!(weak.upgrade().is_none());
            assert_eq!(&*snapshot.brief_binary_plan.get(), "plan");
        }
    }

    /// Go `ProcessInfo.StmtCtx.IsDDLJobInQueue`: the process list shows the
    /// flag the session's statement context sets on its shared cell.
    #[test]
    fn the_process_list_shows_a_queued_ddl_job() {
        let registry = ProcessRegistry::default();
        let guard = registry.register(7, "root".to_owned(), "%".to_owned(), String::new(), None);
        let plan = Arc::new(Mutex::new(tidb_stmtctx::ProcessPlanInfo::default()));
        guard.set_process_plan_info(Arc::clone(&plan));
        let queued = || {
            SessionManager::show_process_list(&registry)
                .iter()
                .find(|info| info.id == 7)
                .expect("registered")
                .is_ddl_job_in_queue
        };
        assert!(!queued());
        plan.lock().unwrap().is_ddl_job_in_queue = true;
        assert!(queued());
        drop(guard);
    }
    /// Go `Server.UpdateProcessCPUTime`: the profiler's TiDB CPU time lands
    /// on the connection's statement only while that statement (`sqlID`) is
    /// the one running, and the process list's TIDB_CPU / TIKV_CPU read the
    /// session's `SQLCPUUsages`.
    #[test]
    fn process_cpu_time_reaches_the_running_statement_only() {
        let registry = ProcessRegistry::default();
        let guard = registry.register(7, "root".to_owned(), "%".to_owned(), String::new(), None);
        let usage = Arc::new(tidb_ppcpuusage::SqlCpuUsages::default());
        guard.set_sql_cpu_usage(Arc::clone(&usage));
        let sql_id = usage.alloc_new_sql_id();
        registry.update_process_cpu_time(7, sql_id, std::time::Duration::from_millis(3));
        registry.update_process_cpu_time(7, sql_id + 1, std::time::Duration::from_millis(50));
        registry.update_process_cpu_time(8, sql_id, std::time::Duration::from_millis(50));
        usage.merge_tikv_cpu_time(5);
        let row = registry.snapshot().into_iter().find(|row| row.id == 7).expect("registered");
        assert_eq!(row.cpu_usages.tidb_cpu_time, 3_000_000);
        assert_eq!(row.cpu_usages.tikv_cpu_time, 5);
        drop(guard);
    }
}
