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

//! Go `pkg/executor/adapter.go`'s statement observation: `LogSlowQuery`,
//! `SummaryStmt`, `updatePrevStmt` and `recordLastQueryInfo`, over the
//! session they reach back into ([`ExecStmtObservation`]). The session opens
//! and closes the observation (Go `session.runStmt`) and logs the statement
//! (`logStmt`); what the statement measured lives in [`StatementObservation`].

use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;

use tidb_execdetails::exec_details::{CopTasksSummary, ExecDetails};
use tidb_stmtsummary::statement_summary::{
    EncodedPlanError, StmtExecFastUpdate, StmtExecInfo, StmtExecLazyInfo, StmtSummaryStmtCtx,
};

/// What Go's `ExecStmt` and `StmtCtx` carry about one statement for its
/// observers (statement summary, slow log, Top SQL, last query info).
pub struct StatementObservation {
    /// The statement's text, normalized form and digest, which everything
    /// that observes the statement shares.
    pub source: Arc<tidb_sessionctx::StatementSource>,
    /// [`restore_stmt_text_for_slow_log_when_empty_sql`] of a statement
    /// that has no text; empty for every other one.
    pub text_when_empty_sql: String,
    /// Go `SensitiveStmtNode.SecureText`, which every consumer of a
    /// password-bearing statement's text reads instead of the text.
    pub secure_text: Option<String>,
    /// When the statement started (Go `ExecStmt.StartTime`'s monotonic clock).
    pub started: tidb_goruntime::time::Instant,
    /// The statement's wall-clock start (Go `SessionVars.StartTime`).
    pub start_time: chrono::DateTime<chrono::Utc>,
    /// Go `GetStmtLabel`: the statement's kind label for metrics.
    pub label: std::borrow::Cow<'static, str>,
    /// Whether the statement is an EXECUTE of a prepared statement.
    pub prepared: bool,
    /// Go `checkPlanReplayerContinuesCaptureValidStmt`: a SELECT, DELETE,
    /// UPDATE, INSERT or EXECUTE.
    pub plan_replayer_continues_capture_valid: bool,
    /// Go `StmtCtx.OriginalTableHints`: the table hints the statement wrote,
    /// after the query-block handler took the view hints out.
    pub original_table_hints: Vec<tidb_ast::Hint>,
    /// Go `ExecStmt.GetBindingSQLAndDigest`.
    pub binding: StatementBinding,
    /// The statement's phase timings, filled in as it runs.
    pub phases: Arc<Mutex<StatementPhases>>,
    /// Go `StmtCtx.KvExecCounter`: Top SQL's per-statement KV request counter.
    pub kv_exec_counter: tidb_topsql_stmtstats::KvExecCounterHandle,
    /// Go `StmtCtx.ExecDetails`: what the statement's coprocessor responses
    /// reported, read back when the summary is recorded.
    pub cop_stats: Arc<tidb_execdetails::exec_details::SyncExecDetails>,
    /// Go `ctx.Value(util.RUDetailsCtxKey)`: the statement's resource units,
    /// created with its ctx (`execdetails.ContextWithInitializedExecDetails`)
    /// and charged by every TiKV/TiFlash RPC it issues.
    pub ru_details: Arc<tikv_client::RuDetails>,
    /// Go `ctx.Value(util.ExecDetailsKey)`: the statement's KV and PD waits,
    /// backoffs and traffic, created with the same ctx.
    pub exec_details: Arc<tikv_client::util::ExecDetails>,
    /// Go `SessionVars.RUV2Metrics`: the statement's TiDB-side RU v2
    /// counters (`RUV2MetricsFromContext`), created with its ctx.
    pub ruv2_metrics: Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>,
    /// Go `recordLastQueryInfo`'s statement test: a `SHOW` other than
    /// `SHOW SESSION_STATES`, an `EXECUTE`, or a DML node.
    pub record_last_query: bool,
    /// Go `logStmt`'s crucial statements (account, privilege and schema
    /// changes), which go to the background log instead of the general log.
    pub crucial: bool,
    /// Go `a.StmtNode.(*ast.SelectStmt)` with `Kind ==
    /// SelectStmtKindSelect`: a plain SELECT, not `TABLE` or `VALUES`.
    pub select_kind_select: bool,
}

/// The per-phase timings and state Go keeps on `ExecStmt` and the session
/// variables while one statement runs.
#[derive(Default)]
pub struct StatementPhases {
    /// Go `SessionVars.DurationParse`.
    pub parse: Duration,
    /// The part of the parse that ran before the statement started.
    pub parse_before_start: Duration,
    /// When compiling began, until it finishes.
    pub compile_started: Option<tidb_goruntime::time::Instant>,
    /// Go `SessionVars.DurationCompile`.
    pub compile: Duration,
    /// Whether compiling finished.
    pub compile_finished: bool,
    /// Whether `compile` holds a measured duration.
    pub compile_measured: bool,
    /// Whether execution began (Go `ExecStmt` reached its executor).
    pub execution_started: bool,
    /// The tables the statement read or wrote, for the statement summary.
    pub tables: Vec<tidb_stmtsummary::statement_summary::TableEntry>,
    /// The statement plans another one (EXPLAIN, TRACE, CREATE BINDING): Go
    /// `buildLogicalPlan` ends with the outer builder's visit infos, which
    /// name no table.
    pub plans_another_statement: bool,
    /// Entries of the statements before this one, whose names the next
    /// entry is written over: a statement on the same table as the last one
    /// copies no name.
    pub spare_tables: Vec<tidb_stmtsummary::statement_summary::TableEntry>,
    /// Go `StmtExecDetails.WriteSQLRespDuration`: the time the server spent
    /// writing this statement's result to the client.
    pub write_sql_resp: Duration,
    /// Go `ExecStmt.retryCount`: the statement's pessimistic re-executions.
    pub exec_retry_count: u64,
    /// Go `ExecStmt.retryStartTime`: when the last re-execution began.
    pub retry_start: Option<tidb_goruntime::time::Instant>,
    /// Go `StmtCtx.IsSQLRegistered`: `ExecuteStmt` registered the SQL text
    /// with Top SQL.
    pub sql_registered: bool,
    /// Go `ExecStmt.phaseBuildDurations` and its fellows.
    pub executor: ExecPhaseDurations,
}

/// Go `ExecStmt`'s `phaseBuildDurations`, `phaseOpenDurations`,
/// `phaseNextDurations` and `phaseLockDurations`: the last attempt's time in
/// each phase, then that of the attempts a lock error replaced.
#[derive(Clone, Copy, Default)]
pub struct ExecPhaseDurations {
    build: [Duration; 2],
    open: [Duration; 2],
    next: [Duration; 2],
    lock: [Duration; 2],
    /// When `buildExecutor` began, until the executor is ready.
    building: Option<tidb_goruntime::time::Instant>,
    /// When the executor was ready, for a statement that runs in one piece
    /// rather than through a record set, until it ran. Its open is within.
    running: Option<tidb_goruntime::time::Instant>,
}

impl ExecPhaseDurations {
    /// `buildExecutor` begins.
    pub fn start_build(&mut self, now: tidb_goruntime::time::Instant) {
        self.building = Some(now);
        self.running = None;
    }

    /// `buildExecutor` returned; the executor opens next.
    pub fn executor_ready(&mut self, now: tidb_goruntime::time::Instant) {
        if let Some(building) = self.building.take() {
            self.build[0] += now.duration_since(building);
        }
        self.running.get_or_insert(now);
    }

    /// The statement's record set opened its executor and read it.
    pub fn record_set_ran(&mut self, open: Duration, next: Duration) {
        self.running = None;
        self.open[0] += open;
        self.next[0] += next;
    }

    /// The statement ran to its end, at `now`, without a record set.
    fn ran(&mut self, now: tidb_goruntime::time::Instant) {
        if let Some(running) = self.running.take() {
            self.next[0] += now.duration_since(running);
        }
    }

    /// The statement ran, and from `started` on its deferred keys were
    /// locked, or failed to.
    pub fn locked(&mut self, started: tidb_goruntime::time::Instant, elapsed: Duration) {
        self.ran(started);
        self.lock[0] += elapsed;
    }

    /// Go `ExecStmt.resetPhaseDurations`, before `handlePessimisticLockError`
    /// builds the executor again.
    pub fn reset_phase_durations(&mut self, now: tidb_goruntime::time::Instant) {
        self.ran(now);
        for phase in [&mut self.build, &mut self.open, &mut self.next, &mut self.lock] {
            let attempt = std::mem::take(&mut phase[0]);
            phase[1] += attempt;
        }
        self.start_build(now);
    }

    /// Go `ExecStmt.observePhaseDurations`.
    fn observe_phase_durations(
        &self,
        internal: bool,
        commit_details: Option<&tidb_execdetails::exec_details::CommitDetails>,
        write_sql_resp: Duration,
    ) {
        use tidb_metrics::executor::{get_phase_duration_observer, ExecPhase};
        let observe = |duration: Duration, phase| {
            if !duration.is_zero() {
                get_phase_duration_observer(phase, internal).observe(duration.as_secs_f64());
            }
        };
        observe(self.build[0], ExecPhase::BuildFinal);
        observe(self.build[1], ExecPhase::BuildLocking);
        observe(self.open[0], ExecPhase::OpenFinal);
        observe(self.open[1], ExecPhase::OpenLocking);
        observe(self.next[0], ExecPhase::NextFinal);
        observe(self.next[1], ExecPhase::NextLocking);
        observe(self.lock[0], ExecPhase::LockFinal);
        observe(self.lock[1], ExecPhase::LockLocking);
        if let Some(commit) = commit_details {
            observe(commit.prewrite_time, ExecPhase::CommitPrewrite);
            observe(commit.commit_time, ExecPhase::CommitCommit);
            observe(commit.get_commit_ts_time, ExecPhase::CommitWaitCommitTs);
            observe(commit.get_latest_ts_time, ExecPhase::CommitWaitLatestTs);
            observe(commit.local_latch_time, ExecPhase::CommitWaitLatch);
            observe(commit.wait_prewrite_binlog_time, ExecPhase::CommitWaitBinlog);
        }
        observe(write_sql_resp, ExecPhase::WriteResponse);
    }
}

impl StatementPhases {
    /// Starts the next statement's phases in this one's place, keeping the
    /// room its table list took (Go resets its cached `StmtCtx`).
    pub fn reset(&mut self, parse: Duration) {
        self.set_tables(std::iter::empty());
        let tables = std::mem::take(&mut self.tables);
        let spare_tables = std::mem::take(&mut self.spare_tables);
        *self = Self { parse, parse_before_start: parse, tables, spare_tables, ..Self::default() };
    }

    /// Go `StmtCtx.Tables = GetDBTableInfo(visitInfo)`: the distinct
    /// `db`.`table` pairs of `names`, a global visit's empty pair left out.
    pub fn set_tables<'a>(&mut self, names: impl IntoIterator<Item = (&'a str, &'a str)>) {
        /// A wide statement's names are not kept for the narrow ones after it.
        const KEPT: usize = 8;
        // Last first, so that the next list takes them in the same order.
        while let Some(entry) = self.tables.pop() {
            self.spare_tables.push(entry);
        }
        if self.plans_another_statement {
            return;
        }
        for (db, table) in names {
            // Go `GetDBTableInfo` makes an entry for a pair its map has not
            // seen.
            if (db.is_empty() && table.is_empty())
                || self.tables.iter().any(|entry| entry.db == db && entry.table == table)
            {
                continue;
            }
            let mut entry = self.spare_tables.pop().unwrap_or_else(|| tidb_stmtsummary::statement_summary::TableEntry {
                db: String::new(),
                table: String::new(),
            });
            for (kept, name) in [(&mut entry.db, db), (&mut entry.table, table)] {
                if kept != name {
                    name.clone_into(kept);
                }
            }
            self.tables.push(entry);
        }
        self.spare_tables.truncate(KEPT);
    }

    /// Go `SetSlowLogItems` / `SummaryStmt`: `ExecRetryTime = TimeTotal -
    /// DurationParse - DurationCompile - time.Since(retryStartTime)`, the
    /// time the failed attempts took; zero without a retry.
    pub fn exec_retry_time(&self, elapsed: Duration) -> Duration {
        match self.retry_start {
            Some(started) if self.exec_retry_count > 0 => elapsed
                .saturating_sub(self.parse)
                .saturating_sub(self.compile)
                .saturating_sub(started.elapsed()),
            _ => Duration::ZERO,
        }
    }
}

/// Go `ExecStmt.isSlowQueryCacheable`: whether this statement may keep its
/// original SQL in the plaintext slow-query cache. Only a directly executed
/// SELECT qualifies. Prepared executions, TABLE, VALUES, and sensitive
/// statements do not.
fn is_slow_query_cacheable(observation: &StatementObservation) -> bool {
    !observation.prepared && observation.secure_text.is_none() && observation.select_kind_select
}

/// Go `variable.PlanCacheParamList` as `StmtExecInfo.SampleParams` holds it:
/// a prepared execution's arguments, `String` rendering them as a log suffix.
struct PlanCacheParams(Arc<[tidb_datatype::Datum]>);

impl std::fmt::Display for PlanCacheParams {
    /// Go `PlanCacheParamList.String`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.is_empty() {
            return Ok(());
        }
        write!(f, " [arguments: {}]", tidb_datatype::datums_to_str_no_err_smart(&self.0))
    }
}

/// Go `ExecStmt.GetBindingSQLAndDigest`: the statement's binding text and
/// digest. Go computes them through `LazyInfo` only when the statement
/// summary starts a record for the digest, so the statement is kept until
/// then (the one PREPARE retained, without a copy per EXECUTE).
#[derive(Clone, Debug, Default)]
pub enum StatementBinding {
    /// Nothing observed (empty text and digest).
    #[default]
    None,
    /// The statement, normalized when the summary asks.
    Deferred {
        /// The statement.
        stmt: Arc<tidb_ast::Stmt>,
    },
}

/// Go `restoreStmtTextForSlowLogWhenEmptySQL`: the text of the internal
/// statement a materialized view's refresh runs, which has none of its own.
pub fn restore_stmt_text_for_slow_log_when_empty_sql(stmt: &tidb_ast::Stmt) -> String {
    match stmt {
        tidb_ast::Stmt::Admin(admin) => match admin.as_ref() {
            tidb_ast::AdminStmt::RefreshMaterializedViewImplement(implement) => {
                format!("IMPLEMENT FOR {} USING TIMESTAMP", implement.refresh_stmt.restore())
            }
            _ => String::new(),
        },
        _ => String::new(),
    }
}

/// Go `TestRestoreRefreshMaterializedViewStmtForSlowLog`.
#[cfg(test)]
#[test]
fn test_restore_refresh_materialized_view_stmt_for_slow_log() {
    let implement = |sql: &str, last_successful_refresh_read_tso| {
        let tidb_ast::Stmt::Admin(mut admin) = tidb_parser::parse(sql).expect("parses") else { panic!("{sql}") };
        let tidb_ast::AdminStmt::RefreshMaterializedView(refresh_stmt) = &*admin else { panic!("{sql}") };
        *admin = tidb_ast::AdminStmt::RefreshMaterializedViewImplement(Box::new(
            tidb_ast::RefreshMaterializedViewImplementStmt {
                refresh_stmt: (**refresh_stmt).clone(),
                last_successful_refresh_read_tso,
                target_refresh_read_tso: 0,
                mlog_retained_lower_tso: 0,
                registered_mlog_ids: Vec::new(),
            },
        ));
        tidb_ast::Stmt::Admin(admin)
    };
    assert_eq!(
        restore_stmt_text_for_slow_log_when_empty_sql(&implement("refresh materialized view mv complete in place", 0)),
        "IMPLEMENT FOR REFRESH MATERIALIZED VIEW `mv` COMPLETE IN PLACE USING TIMESTAMP"
    );
    assert_eq!(
        restore_stmt_text_for_slow_log_when_empty_sql(&implement("refresh materialized view test.mv fast", 123456789)),
        "IMPLEMENT FOR REFRESH MATERIALIZED VIEW `test`.`mv` FAST USING TIMESTAMP"
    );
    let select = tidb_parser::parse("select 1").expect("parses");
    assert_eq!(restore_stmt_text_for_slow_log_when_empty_sql(&select), "");
}

impl StatementBinding {
    /// The binding text and digest. Go `GetBindingSQLAndDigest` restores
    /// the database the session has when the summary asks, `current_db`.
    #[must_use]
    pub fn sql_and_digest(&self, current_db: &str) -> (String, String) {
        match self {
            Self::None => (String::new(), String::new()),
            Self::Deferred { stmt } => tidb_bindinfo::binding::normalize_stmt_for_binding(stmt, current_db),
        }
    }
}

/// Go `ExecStmt.GetTextToLog(false)` of one finished statement: the
/// statement's shared texts and the session state the text depends on,
/// rendered on first read. Go's `PrevStmt` (`FormatSQL(...)`) and the
/// summary's sample (`getLazyStmtText`) are lazy too; the statement path
/// copies no SQL text for them.
#[derive(Debug)]
pub struct StatementLogText {
    mode: &'static str,
    source: Arc<tidb_sessionctx::StatementSource>,
    secure_text: Option<String>,
    params: Option<Arc<[tidb_datatype::Datum]>>,
    rendered: std::sync::OnceLock<String>,
}

impl tidb_variable::vars::StatementText for StatementLogText {
    fn text(&self) -> &str {
        self.rendered.get_or_init(|| {
            if self.mode == "ON" {
                return self.source.normalized.to_string();
            }
            if let Some(secure_text) = &self.secure_text {
                return secure_text.clone();
            }
            let text = match self.params.as_deref() {
                Some(params) if !params.is_empty() => format!("{}{}", self.source.text, plan_cache_params_string(params)),
                _ => self.source.text.to_string(),
            };
            tidb_redact::string_cow(self.mode, text).into_owned()
        })
    }
}

/// Go `PlanCacheParamList.String` of a prepared execution's arguments.
fn plan_cache_params_string(params: &[tidb_datatype::Datum]) -> String {
    format!(" [arguments: {}]", tidb_datatype::datums_to_str_no_err_smart(params))
}

struct LazyStatement<'a> {
    sql: &'a StatementLogText,
    /// The plan's encodings, rendered here once, when the summary first asks
    /// (Go `LazyInfo.GetEncodedPlan` / `GetBinaryPlan`).
    plan_source: Option<crate::PlanSource>,
    rendered_plan: std::sync::OnceLock<(String, String)>,
    /// `tidb_generate_binary_plan` as the statement finished.
    binary_plan_enabled: bool,
    plan_digest: &'a str,
    /// Go `getEncodedPlan`'s hints: the plan's (from `plan_source`), then
    /// the statement's own hints of the kinds it keeps; rendered when the
    /// summary first asks. False: a routed or internal statement, which
    /// records no hints.
    records_hints: bool,
    statement_hints: Vec<tidb_ast::Hint>,
    rendered_plan_hint: std::sync::OnceLock<String>,
    binding: &'a StatementBinding,
    /// The session's current database as the summary records the
    /// statement (Go `GetBindingSQLAndDigest` reads `CurrentDB` then).
    current_db: &'a str,
}
impl LazyStatement<'_> {
    fn rendered(&self) -> &(String, String) {
        self.rendered_plan
            .get_or_init(|| self.plan_source.as_ref().map(crate::PlanSource::render).unwrap_or_default())
    }
}
impl StmtExecLazyInfo for LazyStatement<'_> {
    fn get_original_sql(&self) -> String {
        tidb_variable::vars::StatementText::text(self.sql).to_owned()
    }
    fn encoded_plan(&self) -> Result<(String, String), EncodedPlanError> {
        let plan_hint = self.rendered_plan_hint.get_or_init(|| {
            if !self.records_hints {
                return String::new();
            }
            let mut hints = self.plan_source.as_ref().map(crate::PlanSource::hints).unwrap_or_default();
            hints.extend(self.statement_hints.iter().cloned());
            tidb_hint::restore_optimizer_hints(&hints)
        });
        Ok((self.rendered().0.clone(), plan_hint.clone()))
    }
    fn get_binary_plan(&self) -> String {
        if !self.binary_plan_enabled {
            return String::new();
        }
        self.rendered().1.clone()
    }
    fn get_plan_digest(&self) -> String {
        self.plan_digest.to_string()
    }
    fn get_binding_sql_and_digest(&self) -> (String, String) {
        self.binding.sql_and_digest(self.current_db)
    }
}

/// The session a statement's observation reaches back into: Go `ExecStmt`'s
/// `sctx` as `FinishExecuteStmt`, `LogSlowQuery`, `SummaryStmt`,
/// `updatePrevStmt` and `recordLastQueryInfo` read it.
pub trait ExecStmtObservation: crate::sessionctx::SessionContext {
    /// The session's variables as parsed for the current variable-table
    /// generation ([`crate::stmt_ctx_build::ResetContextOfStmt::statement_var_snapshot`]).
    fn statement_vars(&self) -> Arc<crate::stmt_ctx_build::StatementVarSnapshot>;
    /// Go `ExecStmt.FinishExecuteStmt`: the codec ID when keyspace settings are nonempty.
    fn observed_keyspace_id(&self) -> u32;
    /// Go `keyspace.GetKeyspaceNameBySettings()` for the keyspace the
    /// statement runs in, which a multi-keyspace node does not share between
    /// its tenants.
    fn observed_keyspace_name(&self) -> std::borrow::Cow<'_, str>;
    /// The connection the statement runs on.
    fn observed_connection_id(&self) -> u64;
    /// Go `StmtHints.WriteSlowLog`: the `write_slow_log` hint.
    fn write_slow_log_hint(&self) -> bool;
    /// The session memory tracker's peak.
    fn statement_mem_max(&self) -> i64;
    /// The session disk tracker's peak.
    fn statement_disk_max(&self) -> i64;
    /// Go `stmtCtx.MemTracker.MemArbitration().Seconds()`: the time the
    /// statement waited for the memory arbitrator's grants.
    fn statement_mem_arbitration(&self) -> f64;
    /// Go `SessionVars.DurationOptimizer` / `RewritePhaseInfo` /
    /// `DurationWaitTS`.
    fn session_phase_durations(&self) -> &tidb_variable::phase_durations::SessionPhaseDurations;
    /// Go `StmtCtx.ResourceGroupName`.
    fn observed_resource_group(&self) -> String;
    /// Go `domain.GetDomain(sctx).GetRUVersion()`: the RU version of the
    /// statement's own domain's resource-group controller (its keyspace's).
    fn observed_ru_version(&self) -> tidb_pd_client::rm_client::RuVersion;
    /// Borrowed variant of [`Self::observed_resource_group`] to avoid per-statement allocation.
    fn observed_resource_group_str(&self) -> std::borrow::Cow<'_, str>;
    /// The start timestamp of the transaction the statement ended, if it
    /// ended one.
    fn statement_ended_txn_start_ts(&self) -> Option<u64>;
    /// Whether the statement began a transaction.
    fn statement_began_txn(&self) -> bool;
    /// Go `StmtCtx.WaitLockLeaseTime`.
    fn wait_lock_lease_time(&self) -> std::time::Duration;
    /// Go `TxnCtx.StartTS` and `TxnCtx.GetForUpdateTS()`.
    fn txn_start_and_for_update_ts(&self) -> (u64, u64);
    /// The statement's warnings as the slow log prints them.
    fn slow_log_warnings(&self) -> Vec<tidb_variable::slow_log::JSONSQLWarnForSlowLog>;
    /// Go `StatementContext.WarningCount()`.
    fn warning_count(&self) -> usize;
    /// Go `SQLCPUUsages.GetCPUUsages().TikvCPUTime` of the point readers.
    fn sql_tikv_cpu_time(&self) -> i64;
    /// Go `StmtCtx.PlanCacheUnqualified()`.
    fn plan_cache_unqualified(&self) -> String;
    /// Go `SQLCPUUsages.GetCPUUsages().TidbCPUTime`: what the Top SQL
    /// profiler attributed to the statement so far, in nanoseconds.
    fn sql_tidb_cpu_time(&self) -> i64;
    /// Go `ConnectionInfo.Attributes`.
    fn connection_attributes(&self) -> &std::collections::BTreeMap<String, String>;
    /// Go `PlanCacheParams`: the prepared execution's arguments.
    fn prepared_params(&self) -> Option<&[tidb_datatype::Datum]>;
    /// Go `SessionVars.PrevStmt` / `PrevStmtDigest` as the summary keeps them.
    fn previous_summary_statement(&mut self) -> &mut Option<Arc<StatementLogText>>;
    /// [`Self::prepared_params`] as the session shares them.
    fn prepared_params_shared(&self) -> Option<Arc<[tidb_datatype::Datum]>>;
    /// The user the statement summary records.
    fn summary_user(&self) -> String;
    /// Borrowed variant of [`Self::summary_user`] to avoid per-statement allocation.
    fn summary_user_str(&self) -> std::borrow::Cow<'_, str>;
    /// The statement's published plan (Go `StmtCtx`'s plan fields).
    fn process_plan_info_cell(&self) -> &Arc<Mutex<crate::ProcessPlanInfo>>;

    /// Go `vardef.ProcessGeneralLog` / `cfg.Instance.*`: an instance-scoped
    /// switch read through the session's variable table.
    fn instance_switch_on(&self, name: &str) -> bool {
        self.session_vars()
            .system_value(name)
            .is_ok_and(|value| value == "1" || value.eq_ignore_ascii_case("ON"))
    }

    /// Go `SessionVars.EnableRedactLog`, one of `OFF`, `ON` and `MARKER`.
    fn redact_log_mode(&self) -> &'static str {
        self.redact_mode().as_str()
    }

    /// Go `SessionVars.EnableRedactLog` as a mode.
    fn redact_mode(&self) -> tidb_parser::RedactionMode {
        tidb_parser::RedactionMode::parse(self.session_vars().enable_redact_log())
    }

    /// Go `PlanCacheParamList.String`: the prepared execution's arguments,
    /// empty without any.
    fn plan_cache_params_string(&self) -> String {
        match self.prepared_params() {
            Some(params) if !params.is_empty() => plan_cache_params_string(params),
            _ => String::new(),
        }
    }

    /// [`StatementLogText`] of this statement: `text_to_log(observation,
    /// false)`, rendered when first read.
    fn log_text(&self, observation: &StatementObservation) -> Arc<StatementLogText> {
        Arc::new(StatementLogText {
            mode: self.redact_log_mode(),
            source: Arc::clone(&observation.source),
            secure_text: observation.secure_text.clone(),
            params: self.prepared_params_shared(),
            rendered: std::sync::OnceLock::new(),
        })
    }

    /// Go `ExecStmt.GetTextToLog(keepHint)`: the statement text a log may
    /// carry under `tidb_redact_log`, from `StmtCtx.OriginalSQL` (the
    /// statement's `Text()`, client-decoded, not the raw client bytes).
    fn text_to_log(&self, observation: &StatementObservation, keep_hint: bool) -> String {
        let mode = self.redact_log_mode();
        if mode == "ON" {
            if keep_hint {
                tidb_parser::normalize_keep_hint(&observation.source.text)
            } else {
                observation.source.normalized.to_string()
            }
        } else if let Some(secure_text) = &observation.secure_text {
            secure_text.clone()
        } else {
            tidb_redact::string_cow(
                &mode,
                format!("{}{}", observation.source.text, self.plan_cache_params_string()),
            )
            .into_owned()
        }
    }

    /// Go `vardef.QueryLogMaxLen`, the GLOBAL `tidb_query_log_max_len`.
    /// Go `vardef.QueryLogMaxLen.Load()`.
    fn query_log_max_len(&self) -> i32 {
        tidb_vardef::QUERY_LOG_MAX_LEN.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Go `ExecStmt.LogSlowQuery`: writes the statement's entry through the
    /// slow-query logger when the slow-log rules (or, without rules, the
    /// `tidb_slow_log_threshold`) select it, and lands a selected statement in
    /// the domain's `ADMIN SHOW SLOW` memory.
    fn log_slow_query(
        &mut self,
        observation: &StatementObservation,
        elapsed: Duration,
        succeeded: bool,
        result_rows: i64,
        plan: &crate::ProcessPlanInfo,
        phases: &StatementPhases,
        statement_ru_total: f64,
    ) {
        let conn_id = self.observed_connection_id();
        // Go's triggers, decided before any entry field is gathered: the
        // `write_slow_log` hint writes the entry without selecting it.
        let mut match_rules = false;
        let mut force = false;
        let mut rules = None;
        if !self.write_slow_log_hint() {
            // Go also forces the entry while runtime tracing is on; this node
            // has no runtime tracer.
            force = tidb_logutil::get_level() <= tidb_log::Level::Debug;
            // Go `cfg := config.GetGlobalConfig()`: `cfg.Instance.EnableSlowLog.Load()`.
            let cfg = tidb_config::config_tree::config::get_global_config();
            if !cfg.instance.enable_slow_log.load() && !force {
                return;
            }
            // No rules anywhere is the common case: nothing to parse.
            let session_rules = self.session_vars().slow_log_rules();
            let effective = if session_rules.is_empty()
                && !tidb_variable::slow_log_rules::has_global_slow_log_rules()
            {
                tidb_variable::slow_log_rules::EffectiveSlowLogRules::default()
            } else {
                tidb_variable::slow_log_rules::EffectiveSlowLogRules::new(
                    &session_rules.to_owned(),
                    &tidb_variable::slow_log_rules::global_slow_log_rules(),
                    conn_id,
                )
            };
            if effective.is_empty() {
                // Go `cfg.Instance.SlowThreshold`, stored as
                // `uint64(TidbOptInt64(..))`: a negative one never selects a
                // statement.
                match_rules = elapsed >= Duration::from_millis(cfg.instance.slow_threshold);
                if !match_rules && !force {
                    return;
                }
            } else {
                rules = Some(effective);
            }
        }
        self.write_slow_log(
            observation, elapsed, succeeded, result_rows, plan, phases, statement_ru_total, conn_id, match_rules,
            force, rules,
        );
    }

    /// [`Self::log_slow_query`] past its triggers: gathers and writes the
    /// entry, unless `rules` turn the statement down. Its own function: every
    /// statement asks the triggers, few get here.
    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn write_slow_log(
        &mut self,
        observation: &StatementObservation,
        elapsed: Duration,
        succeeded: bool,
        result_rows: i64,
        plan: &crate::ProcessPlanInfo,
        phases: &StatementPhases,
        statement_ru_total: f64,
        conn_id: u64,
        mut match_rules: bool,
        force: bool,
        rules: Option<tidb_variable::slow_log_rules::EffectiveSlowLogRules>,
    ) {
        let session_alias = self
            .session_vars()
            .session_alias().to_owned();
        let exec_detail = observation.cop_stats.exec_details();
        let cop_tasks = observation.cop_stats.cop_tasks_details();
        // Go `getEncodedPlan` / `getBinaryPlan` as the slow log writes them.
        let (encoded_plan, summary_binary_plan) =
            plan.plan_source.as_ref().map(crate::PlanSource::render).unwrap_or_default();
        let plan_digest = plan.facts().plan_digest.to_string();
        let mem_max = self.statement_mem_max();
        let disk_max = self.statement_disk_max();
        let durations = self.session_phase_durations().snapshot();
        let kv_exec_detail = tidb_variable::slow_log::kv_exec_details(
            &tidb_variable::slow_log::load_tikv_exec_details(&observation.exec_details),
        );
        if let Some(rules) = rules {
            match_rules = rules.should_write_slow_log(&tidb_variable::slow_log_rules::SlowLogRuleValues {
                conn_id,
                session_alias: session_alias.clone(),
                db: self.session_vars().current_db.clone(),
                exec_retry_count: phases.exec_retry_count,
                query_time: elapsed,
                parse_time: phases.parse,
                compile_time: phases.compile,
                rewrite_time: durations.rewrite_phase_info.duration_rewrite,
                optimize_time: durations.duration_optimizer.total,
                wait_ts: durations.duration_wait_ts,
                is_internal: self.session_vars().restricted_sql,
                digest: observation.source.digest.to_string(),
                num_cop_tasks: cop_tasks.as_ref().map(|details| details.num_cop_tasks),
                mem_max,
                disk_max,
                write_sql_response_total: phases.write_sql_resp,
                succ: succeeded,
                resource_group: self.observed_resource_group(),
                kv_exec_detail: Some(kv_exec_detail),
                exec_detail: exec_detail.clone(),
                plan_digest: plan_digest.clone(),
            });
            if !match_rules && !force {
                return;
            }
        }

        if should_skip_slow_log_for_internal_mv_maintenance(self.session_vars(), &observation.label) {
            return;
        }

        if !tidb_variable::slow_log::slow_log_rate_limiter_allow() {
            let max_per_sec = tidb_variable::slow_log::slow_log_max_per_sec();
            slow_log_sample_logger().info(
                "slow log skipped due to rate limiting",
                &[tidb_log::Field::new(
                    "tidb_slow_log_max_per_sec",
                    tidb_log::Value::I64(max_per_sec),
                )],
            );
            return;
        }

        let index_names = {
            // Go's `SetSlowLogItems`: the statement's index names,
            // deduplicated in first-use order.
            let mut seen = std::collections::HashSet::new();
            let names: Vec<&str> =
                plan.facts().index_names.iter().map(String::as_str).filter(|name| seen.insert(*name)).collect();
            if names.is_empty() {
                String::new()
            } else {
                format!("[{}]", names.join(","))
            }
        };
        // Go `FinishExecuteStmt(origTxnCtx.StartTS, ...)`: the transaction
        // context in force when the statement began -- the one a `COMMIT` or
        // `ROLLBACK` ended, and not the one a `BEGIN` opened.
        let txn_ts = match self.statement_ended_txn_start_ts() {
            Some(start_ts) => start_ts,
            None if self.statement_began_txn() => 0,
            None => self.txn_start_and_for_update_ts().0,
        };
        let (storage_kv, storage_mpp) = (plan.facts().is_tikv, plan.facts().is_tiflash);
        let login = self
            .session_vars()
            .user
            .as_deref()
            .map(|user| (user.username.clone(), user.hostname.clone()));
        let keyspace_name = self.observed_keyspace_name();
        let items = tidb_variable::slow_log::SlowQueryLogItems {
            txn_ts,
            keyspace_name: if tidb_keyspace::is_keyspace_name_empty(&keyspace_name) {
                String::new()
            } else {
                keyspace_name.into_owned()
            },
            keyspace_id: self.observed_keyspace_id(),
            sql: {
                let mut text = self.text_to_log(observation, true);
                if text.is_empty() {
                    text.clone_from(&observation.text_when_empty_sql);
                }
                tidb_variable::slow_log::format_sql(&text, self.query_log_max_len())
            },
            digest: observation.source.digest.to_string(),
            time_total: elapsed,
            index_names,
            succ: succeeded,
            // Go `TxnCtx.IsExplicit`, which an ended transaction's context
            // keeps until the next statement replaces it.
            is_explicit_txn: self.in_txn() || self.statement_ended_txn_start_ts().is_some(),
            // Go `stmtCtx.WaitLockLeaseTime > 0`.
            is_write_cache_table: !self.wait_lock_lease_time().is_zero(),
            is_sync_stats_failed: plan.is_sync_stats_failed,
            prepared: observation.prepared,
            plan_from_cache: self.session_vars().found_in_plan_cache,
            plan_from_binding: self.session_vars().found_in_binding,
            has_more_results: false,
            prev_stmt: if observation.label == "Commit" {
                self.session_vars().prev_stmt_text
                    .as_deref()
                    .map(|text| tidb_variable::slow_log::format_sql(text, self.query_log_max_len()))
                    .unwrap_or_default()
            } else {
                String::new()
            },
            plan: if !encoded_plan.is_empty()
                && self.instance_switch_on(tidb_vardef::tidb_vars::TIDB_RECORD_PLAN_IN_SLOW_LOG)
            {
                format!(
                    "{}{}{}",
                    tidb_variable::slow_log::SLOW_LOG_PLAN_PREFIX,
                    encoded_plan,
                    tidb_variable::slow_log::SLOW_LOG_PLAN_SUFFIX
                )
            } else {
                String::new()
            },
            plan_digest,
            binary_plan: if !summary_binary_plan.is_empty()
                && tidb_variable::sysvar::generate_binary_plan()
            {
                format!(
                    "{}{}{}",
                    tidb_variable::slow_log::SLOW_LOG_BINARY_PLAN_PREFIX,
                    summary_binary_plan,
                    tidb_variable::slow_log::SLOW_LOG_PLAN_SUFFIX
                )
            } else {
                String::new()
            },
            cop_tasks,
            // Go `SQLCPUUsages.GetCPUUsages()`: every coprocessor
            // response's process time (`selectResult.updateCopRuntimeStats`)
            // and every point reader's (`PointGetExecutor.Close`).
            cpu_usages: tidb_ppcpuusage::CpuUsages {
                tikv_cpu_time: self.sql_tikv_cpu_time(),
                tidb_cpu_time: self.sql_tidb_cpu_time(),
            },
            storage_kv,
            storage_mpp,
            exec_detail,
            result_rows,
            warnings: self.slow_log_warnings(),
            resource_group_name: self.observed_resource_group(),
            ru_details: Some(ru_details_for_statement_log(&observation.ru_details, &observation.label, statement_ru_total, self.observed_ru_version()).into_owned()),
            mem_max,
            mem_arbitration: self.statement_mem_arbitration(),
            disk_max,
            session_connect_attrs: self.connection_attributes().clone(),
            used_stats: plan.used_stats.snapshot(),
            rewrite_info: durations.rewrite_phase_info,
            kv_exec_detail: Some(kv_exec_detail),
            write_sql_resp_total: phases.write_sql_resp,
            exec_retry_count: phases.exec_retry_count,
            exec_retry_time: phases.exec_retry_time(elapsed),
            ..tidb_variable::slow_log::SlowQueryLogItems::default()
        };
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertSyncStatsFailed").is_some_and(|val| val.bool())
            && !items.is_sync_stats_failed
        {
            panic!("isSyncStatsFailed should be true");
        }
        let vars = tidb_variable::slow_log::SlowLogSessionVars {
            client_ip: login.as_ref().map(|(_, host)| host.clone()),
            user: login,
            connection_id: conn_id,
            session_alias: session_alias.clone(),
            duration_parse: phases.parse,
            duration_compile: phases.compile,
            duration_optimizer: durations.duration_optimizer,
            duration_wait_ts: durations.duration_wait_ts,
            current_db: self.session_vars().current_db.clone(),
            in_restricted_sql: self.session_vars().restricted_sql,
            current_db_changed: self.session_vars().current_db_changed,
            ..tidb_variable::slow_log::SlowLogSessionVars::default()
        };
        // Go `LogSlowQuery`: tidb_redact_log OFF already writes the original
        // SQL to the slow log, so the plaintext cache is skipped. ON and
        // MARKER redact that line; only a non-sensitive SELECT is queued,
        // before the redacted line is written. A full queue drops the cache
        // entry and the disk write still happens.
        if self.redact_log_mode() != "OFF" && is_slow_query_cacheable(observation) {
            crate::slow_query_cache::put_into_global_cache(
                crate::slow_query_cache::slow_query_key_of(
                    items.txn_ts,
                    crate::slow_query_cache::slow_query_time_key(items.time_total),
                    &items.digest,
                )
                .in_keyspace(&items.keyspace_name),
                observation.source.text.to_string(),
            );
        }
        let entry = tidb_variable::slow_log::slow_log_format(&vars, &items);
        // Go `SlowLogFormat` clears `CurrentDBChanged` once it printed `use`.
        self.session_vars_mut().current_db_changed = false;
        tidb_logutil::slow_query_logger().warn(&entry, &[]);
        // Go `CheckFlightRecorderDumpTrigger(a.GoCtx, ..., slowQueryDumpTriggerCheck)`.
        tidb_traceevent::check_client_dump_trigger(
            &tikv_client::trace::current_trace_context(),
            "dump_trigger.suspicious_event",
            |config| {
                config.and_then(|config| config.event.as_ref()).is_some_and(|event| event.kind == "slow_query")
            },
        );

        if !match_rules {
            return;
        }
        // Go's `executor_metrics` slow-query families, pre-bound to the
        // internal/general split (`adapter.go:2014-2027`).
        {
            use tidb_metrics::server as m;
            let label = if self.session_vars().restricted_sql { "internal" } else { "general" };
            let cop = &items.exec_detail.cop_exec_details;
            m::SLOW_QUERY_PROCESS_DURATION.with_label_values(&[label]).observe(items.time_total.as_secs_f64());
            m::SLOW_QUERY_COP_DURATION
                .with_label_values(&[label])
                .observe(cop.time_detail.process_time.as_secs_f64());
            m::SLOW_QUERY_WAIT_DURATION
                .with_label_values(&[label])
                .observe(cop.time_detail.wait_time.as_secs_f64());
            m::SLOW_QUERY_TOTAL.with_label_values(&[label]).inc();
            // Go observes the MVCC ratio for general sessions only.
            if label == "general" {
                if let Some(scan) = cop.scan_detail.as_ref().filter(|scan| scan.processed_keys != 0) {
                    m::SLOW_QUERY_COP_MVCC_RATIO
                        .with_label_values(&[label])
                        .observe(scan.total_keys as f64 / scan.processed_keys as f64);
                }
            }
        }
        let table_ids = if plan.facts().table_ids.is_empty() {
            String::new()
        } else {
            // Go `strings.ReplaceAll(fmt.Sprintf("%v", TableIDs), " ", ",")`.
            format!(
                "[{}]",
                plan.facts().table_ids
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            )
        };
        let remote_read = tidb_execdetails::exec_details::get_ia_remote_read_segment_stats(
            items.exec_detail.cop_exec_details.scan_detail.as_ref(),
        );
        let keyspace = self.observed_keyspace_name();
        tidb_domain::topn_slow_query::log_slow_query(&keyspace, tidb_domain::topn_slow_query::SlowQueryInfo {
            sql: items.sql,
            start: Some(observation.start_time.into()),
            duration: elapsed,
            detail: items.exec_detail.to_string(),
            succ: succeeded,
            conn_id,
            sess_alias: session_alias,
            txn_ts,
            user: self.session_vars().user.as_deref().map(ToString::to_string).unwrap_or_default(),
            db: self.session_vars().current_db.clone(),
            table_ids,
            index_names: items.index_names,
            digest: items.digest,
            internal: self.session_vars().restricted_sql,
            ia_remote_read_segment_count: remote_read.count,
            ia_remote_read_segment_size: remote_read.bytes,
            ia_remote_read_segment_wait_time: remote_read.wait_time,
        });
    }

    /// Go `FinishExecuteStmt`: the statement's commit and lock-keys details
    /// attach to its plan's root operator in its `RuntimeStatsColl`
    /// (`RuntimeStatsWithCommit`), which `EXPLAIN FOR CONNECTION` renders.
    fn register_commit_runtime_stats(&self, exec_detail: &tidb_execdetails::exec_details::ExecDetails) {
        if exec_detail.commit_detail.is_none()
            && exec_detail.lock_keys_detail.is_none()
            && exec_detail.shared_lock_keys_detail.is_none()
        {
            return;
        }
        let cell = self.process_plan_info_cell();
        let cell = cell
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A statement whose own plan is nil (a binary EXECUTE) keeps the last
        // valid plan, whose collector is not this statement's.
        if cell.plan_retained {
            return;
        }
        let plan = cell
            .published
            .plan
            .as_ref()
            .and_then(|plan| plan.get::<tidb_planner_core_operator_physicalop::PhysicalPlan>());
        let coll = cell.published.runtime_stats_coll.as_ref().and_then(|coll| {
            coll.get::<tidb_execdetails::runtime_stats::RuntimeStatsColl>()
        });
        if let (Some(plan), Some(coll)) = (plan, coll) {
            coll.register_stats(
                i64::from(plan.id()),
                Box::new(tidb_execdetails::runtime_stats::RuntimeStatsWithCommit {
                    commit: exec_detail.commit_detail.clone(),
                    lock_keys: exec_detail.lock_keys_detail.clone(),
                    shared_lock_keys: exec_detail.shared_lock_keys_detail.clone(),
                    txn_cnt: 0,
                }),
            );
        }
    }

    /// Go `ExecStmt.recordAffectedRows2Metrics`: the statement's affected
    /// rows under its type's `AffectedRowsCounter` label.
    fn record_affected_rows_2_metrics(&self, stmt_type: &str, affected_rows: u64) {
        if affected_rows == 0 {
            return;
        }
        // Go `shouldSkipAffectedRowsMetricForInternalMVMaintenance`: "Internal
        // MV maintenance DMLs are already rolled up and reported by the outer
        // REFRESH MATERIALIZED VIEW / PURGE MATERIALIZED VIEW LOG statement."
        let dml = matches!(
            stmt_type,
            "Insert" | "Replace" | "Delete" | "Update" | "NTDML-Delete" | "NTDML-Update" | "NTDML-Insert" | "NTDML-Replace"
        );
        if dml && self.session_vars().restricted_sql && self.session_vars().in_mview_maintenance {
            return;
        }
        use tidb_metrics::executor as m;
        let counter = match stmt_type {
            "Insert" => &m::AFFECTED_ROWS_COUNTER_INSERT,
            "Replace" => &m::AFFECTED_ROWS_COUNTER_REPLACE,
            "Delete" => &m::AFFECTED_ROWS_COUNTER_DELETE,
            "Update" => &m::AFFECTED_ROWS_COUNTER_UPDATE,
            "NTDML-Delete" => &m::AFFECTED_ROWS_COUNTER_NTDML_DELETE,
            "NTDML-Update" => &m::AFFECTED_ROWS_COUNTER_NTDML_UPDATE,
            "NTDML-Insert" => &m::AFFECTED_ROWS_COUNTER_NTDML_INSERT,
            "NTDML-Replace" => &m::AFFECTED_ROWS_COUNTER_NTDML_REPLACE,
            "PurgeMaterializedViewLog" => &m::AFFECTED_ROWS_COUNTER_PURGE_MLOG,
            "RefreshMaterializedView" => &m::AFFECTED_ROWS_COUNTER_REFRESH_MV,
            _ => return,
        };
        counter.inc_by(affected_rows as f64);
    }

    /// Go `ExecStmt.updatePrevStmt`: the statement text a later slow
    /// `COMMIT` prints as `Prev_stmt` (`FormatSQL(GetTextToLog(false))`).
    fn update_prev_stmt(&mut self, log_text: &Arc<StatementLogText>) {
        self.session_vars_mut().prev_stmt_text.set_lazy(Arc::clone(log_text) as _);
    }

    /// Go `ExecStmt.recordLastQueryInfo`: after a `SHOW` (but not `SHOW
    /// SESSION_STATES`), an `EXECUTE` or a DML statement, the transaction
    /// timestamps, the statement's read and write RU and its error.
    fn record_last_query_info(
        &mut self,
        observation: &StatementObservation,
        error: Option<String>,
        statement_ru_total: f64,
    ) {
        if !observation.record_last_query {
            return;
        }
        let (start_ts, for_update_ts) = self.txn_start_and_for_update_ts();
        let mut last_ru_consumption = observation.ru_details.read_ru() + observation.ru_details.write_ru();
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockRUConsumption").is_some() {
            last_ru_consumption = observation.source.text.len() as f64;
        }
        // Every field is written (the pattern names them all); the scope's
        // text is kept rather than copied again.
        let tidb_sessionstates::QueryInfo {
            txn_scope,
            start_ts: last_start_ts,
            for_update_ts: last_for_update_ts,
            ru_consumption,
            ru_v2_consumption,
            err_msg,
        } = &mut self.session_vars_mut().last_query_info;
        if txn_scope != "global" {
            *txn_scope = "global".to_owned();
        }
        *last_start_ts = start_ts;
        *last_for_update_ts = for_update_ts;
        *ru_consumption = last_ru_consumption;
        // Go `statementRUTotal`: `finishStatementRU`'s total, which the
        // classic kernel leaves 0 (statement RU is NextGen's).
        *ru_v2_consumption = statement_ru_total;
        *err_msg = error.unwrap_or_default();
    }


    /// Go `ExecStmt.SummaryStmt`: the statement's statement-summary record,
    /// unless the summary admission skips it.
    #[allow(clippy::too_many_arguments)]
    fn summary_stmt(
        &mut self,
        observation: &StatementObservation,
        log_text: &Arc<StatementLogText>,
        phases: &mut StatementPhases,
        elapsed: Duration,
        succeeded: bool,
        affected_rows: u64,
        result_rows: i64,
        statement_ru_total: f64,
    ) {
        use crate::adapter::{
            decide_summary_stmt, SummaryAction, SummaryGate, SummaryStmtKind,
        };
        let summary_enabled = tidb_stmtsummary::v2::stmtsummary::enabled();
        if !summary_enabled {
            *self.previous_summary_statement() = None;
            return;
        }
        let in_restricted_sql = self.session_vars().restricted_sql;
        let summary_internal_enabled = tidb_stmtsummary::v2::stmtsummary::enabled_internal();
        let no_user = self.summary_user_str().is_empty();
        if (in_restricted_sql || no_user) && !summary_internal_enabled {
            *self.previous_summary_statement() = None;
            return;
        }
        let stmt_kind = match &*observation.label {
            "Prepare" => SummaryStmtKind::Prepare,
            "Commit" => SummaryStmtKind::Commit,
            _ => SummaryStmtKind::Other,
        };
        if stmt_kind == SummaryStmtKind::Prepare {
            return;
        }
        // Go `SessionVars.PrevStmt` / `PrevStmtDigest`: this statement replaces
        // them below unless it is skipped.
        let previous = self.previous_summary_statement().take();
        let user = self.summary_user_str();
        let action = decide_summary_stmt(&SummaryGate {
            // Go `sessVars.InRestrictedSQL`: an internal session's statements
            // are internal. EXPLAIN EXPLORE has no runtime consumer here yet.
            in_restricted_sql,
            user_name: &user,
            in_explain_explore: false,
            summary_enabled,
            summary_internal_enabled,
            stmt_kind,
            prev_stmt_digest: previous.as_ref().map_or("", |text| text.source.digest.as_str()),
        });
        let (is_internal, attributed) = match action {
            SummaryAction::ClearPrevDigestAndSkip => return,
            SummaryAction::SkipPrepare | SummaryAction::SkipCommitWithoutPrevDigest => {
                *self.previous_summary_statement() = previous;
                return;
            }
            SummaryAction::Record { is_internal, attributed_prev_digest } => (is_internal, attributed_prev_digest.is_some()),
        };
        // The statement a COMMIT is attributed to.
        let previous = previous.filter(|_| attributed);
        // Go `ExecStmt.getLazyStmtText` (`GetOriginalSQL`, v1's sample) and
        // `updatePrevStmt` (`PrevStmt`, formatted by `formatSQL` when read):
        // the text a log may carry under `tidb_redact_log`.
        *self.previous_summary_statement() = Some(Arc::clone(log_text));
        let plan_facts =
            self.process_plan_info_cell().lock().unwrap_or_else(std::sync::PoisonError::into_inner).plan_facts.clone();
        // Go's `planDigest` of a plan that is no `Point_Get`.
        if let Some(facts) = plan_facts.as_ref().filter(|_| tidb_traceevent::flight_recorder_started()) {
            if !facts.plan_digest.is_empty() {
                tidb_traceevent::check_client_dump_trigger(
                    &tikv_client::trace::current_trace_context(),
                    "dump_trigger.user_command.plan_digest",
                    |config| {
                        config
                            .and_then(|config| config.user_command.as_ref())
                            .is_some_and(|command| command.plan_digest == *facts.plan_digest)
                    },
                );
            }
        }
        let tikv_exec_details = tidb_variable::slow_log::load_tikv_exec_details(&observation.exec_details);
        let ru_details =
            &ru_details_for_statement_log(&observation.ru_details, &observation.label, statement_ru_total, self.observed_ru_version());
        let no_details = ExecDetails::default();
        let fast = StmtExecFastUpdate {
            keyspace_name: &self.observed_keyspace_name(),
            schema_name: &tidb_hack::go_to_lower_cow(&self.session_vars().current_db),
            digest: observation.source.digest.as_str(),
            prev_sql_digest: previous.as_ref().map_or("", |text| text.source.digest.as_str()),
            plan_digest: plan_facts.as_ref().map_or("", |facts| &*facts.plan_digest),
            resource_group_name: &self.observed_resource_group_str(),
            user: &self.summary_user_str(),
            is_internal,
            succeed: succeeded,
            warning_count: i64::from(u32::try_from(self.warning_count()).unwrap_or(u32::MAX)),
            affected_rows,
            total_latency: elapsed,
            parse_latency: phases.parse,
            compile_latency: phases.compile,
            plan_in_cache: self.session_vars().found_in_plan_cache,
            plan_cache_unqualified: &self.plan_cache_unqualified(),
            plan_in_binding: self.session_vars().found_in_binding,
            mem_max: self.statement_mem_max(),
            mem_arbitration: self.statement_mem_arbitration(),
            disk_max: self.statement_disk_max(),
            start_time: observation.start_time,
            exec_retry_count: phases.exec_retry_count,
            exec_retry_time: phases.exec_retry_time(elapsed),
            result_rows,
            tikv_exec_details: Some(&tikv_exec_details),
            write_sql_resp_duration: phases.write_sql_resp,
            ru_detail: Some(&**ru_details),
            // Go `SQLCPUUsages.GetCPUUsages()`.
            cpu_usages: tidb_ppcpuusage::CpuUsages {
                tikv_cpu_time: self.sql_tikv_cpu_time(),
                tidb_cpu_time: self.sql_tidb_cpu_time(),
            },
            storage_kv: plan_facts.as_ref().is_some_and(|facts| facts.is_tikv),
            storage_mpp: plan_facts.as_ref().is_some_and(|facts| facts.is_tiflash),
            // Read from the statement's details, under their lock.
            exec_detail: &no_details,
            cop_tasks: None,
        };
        // Nearly every statement repeats a digest the summary has: it adds to
        // it from borrowed values, and only a new digest pays for its record.
        let updated = observation.cop_stats.with_exec_details_and_cop_summary(|exec_detail, cop_tasks| {
            tidb_stmtsummary::v2::stmtsummary::update(&with_details(
                &fast,
                exec_detail.unwrap_or(&no_details),
                cop_tasks.as_ref(),
            ))
        });
        if !updated {
            let tables = std::mem::take(&mut phases.tables);
            self.summary_new_digest(&fast, observation, log_text, tables, phases.write_sql_resp, previous.as_deref(), ru_details);
        }
    }

    /// The full record of a statement whose digest (or interval) is new to
    /// the summary: Go `SummaryStmt`'s `StmtExecInfo`, with what the summary
    /// keeps of the first statement, its texts and its plan.
    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn summary_new_digest(
        &self,
        fast: &StmtExecFastUpdate<'_>,
        observation: &StatementObservation,
        log_text: &StatementLogText,
        tables: Vec<tidb_stmtsummary::statement_summary::TableEntry>,
        write_sql_resp: Duration,
        prev_text: Option<&StatementLogText>,
        ru_details: &Arc<tikv_client::RuDetails>,
    ) {
        let exec_detail = observation.cop_stats.exec_details();
        let cop_tasks = observation.cop_stats.cop_tasks_summary();
        let fast = with_details(fast, &exec_detail, cop_tasks.as_ref());
        // The plan facts the summary keeps, not a copy of the whole
        // process-row plan (its rendered texts and stats among them).
        let (index_names, plan_source) = {
            let plan = self.process_plan_info_cell().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (Arc::clone(&plan.facts().index_names), plan.plan_source.clone())
        };
        let mut ctx = StmtSummaryStmtCtx::default();
        ctx.original_sql = Arc::clone(&observation.source.text);
        ctx.stmt_type = observation.label.clone();
        ctx.tables = tables;
        ctx.index_names = index_names;
        ctx.is_tikv = fast.storage_kv.into();
        ctx.is_tiflash = fast.storage_mpp.into();
        ctx.add_affected_rows(fast.affected_rows);
        ctx.set_warning_count(u32::try_from(fast.warning_count).unwrap_or(u32::MAX));
        // The variables as parsed for this variable-table generation, not a
        // lookup by name per statement.
        let statement_vars = self.statement_vars();
        tidb_stmtsummary::v2::stmtsummary::add(&StmtExecInfo {
            schema_name: fast.schema_name.into(),
            charset: statement_vars.connection_charset().into(),
            collation: statement_vars.connection_collation().into(),
            normalized_sql: (&*observation.source.normalized).into(),
            sensitive_stmt: observation.secure_text.as_deref().map(Into::into),
            // Go `SummaryStmt`: `SampleParams = sessVars.PlanCacheParams`, the
            // v2 record's unredacted sample suffix.
            sample_params: self
                .prepared_params_shared()
                .filter(|params| !params.is_empty())
                .map(|params| Arc::new(PlanCacheParams(params)) as Arc<dyn std::fmt::Display + Send + Sync>),
            digest: fast.digest.into(),
            prev_sql: prev_text
                .map_or_else(String::new, |text| {
                    tidb_variable::slow_log::format_sql(
                        tidb_variable::vars::StatementText::text(text),
                        self.query_log_max_len(),
                    )
                })
                .into(),
            prev_sql_digest: fast.prev_sql_digest.into(),
            plan_digest: fast.plan_digest.into(),
            user: fast.user.into(),
            total_latency: fast.total_latency,
            parse_latency: fast.parse_latency,
            compile_latency: fast.compile_latency,
            stmt_ctx: Arc::new(ctx),
            cop_tasks: cop_tasks.clone(),
            exec_detail: exec_detail.clone(),
            mem_max: fast.mem_max,
            mem_arbitration: fast.mem_arbitration,
            disk_max: fast.disk_max,
            start_time: fast.start_time,
            is_internal: fast.is_internal,
            succeed: fast.succeed,
            plan_in_cache: fast.plan_in_cache,
            plan_in_binding: fast.plan_in_binding,
            exec_retry_count: fast.exec_retry_count,
            exec_retry_time: fast.exec_retry_time,
            write_sql_resp_duration: write_sql_resp,
            result_rows: fast.result_rows,
            tikv_exec_details: fast.tikv_exec_details.copied(),
            prepared: observation.prepared,
            keyspace_name: fast.keyspace_name.into(),
            keyspace_id: self.observed_keyspace_id(),
            resource_group_name: fast.resource_group_name.into(),
            ru_detail: Some(Arc::clone(ru_details)),
            cpu_usages: fast.cpu_usages,
            plan_cache_unqualified: fast.plan_cache_unqualified.into(),
            lazy_info: &LazyStatement {
                records_hints: !fast.is_internal,
                // Go `getEncodedPlan`: the statement's own hints of these kinds.
                statement_hints: if fast.is_internal {
                    Vec::new()
                } else {
                    observation
                        .original_table_hints
                        .iter()
                        .filter(|hint| {
                            matches!(
                                hint.lower_name().as_str(),
                                "memory_quota"
                                    | "use_toja"
                                    | "no_index_merge"
                                    | "max_execution_time"
                                    | "ignore_index"
                                    | "read_from_storage"
                                    | "merge"
                                    | "semi_join_rewrite"
                                    | "no_decorrelate"
                            )
                        })
                        .cloned()
                        .collect()
                },
                rendered_plan_hint: std::sync::OnceLock::new(),
                binding: &observation.binding,
                current_db: &self.session_vars().current_db,
                sql: log_text,
                plan_digest: fast.plan_digest,
                binary_plan_enabled: tidb_variable::sysvar::generate_binary_plan(),
                plan_source,
                rendered_plan: std::sync::OnceLock::new(),
            },
        });
    }
}

/// `fast` with the statement's execution details.
fn with_details<'a>(
    fast: &StmtExecFastUpdate<'a>,
    exec_detail: &'a ExecDetails,
    cop_tasks: Option<&'a CopTasksSummary>,
) -> StmtExecFastUpdate<'a> {
    StmtExecFastUpdate {
        exec_detail,
        cop_tasks,
        ..*fast
    }
}

/// Go `StmtCtx.IsTiKV` / `IsTiFlash` as the executor builder marks them: a
/// TiKV table reader, an index reader, index lookup or index merge reader, a
/// point or batch point get, or a table sample reads TiKV; a TiFlash table
/// reader reads TiFlash.
pub(crate) fn plan_storage_flags(plan: &tidb_planner_core_operator_physicalop::PhysicalPlan) -> (bool, bool) {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    use tidb_kv::store_type::StoreType;
    let (mut tikv, mut tiflash) = (false, false);
    let mut stack = vec![plan];
    while let Some(node) = stack.pop() {
        match node {
            PhysicalPlan::TableReader(reader) => match reader.store_type {
                StoreType::TiKv => tikv = true,
                StoreType::TiFlash => tiflash = true,
                _ => {}
            },
            PhysicalPlan::IndexReader(_)
            | PhysicalPlan::IndexLookUpReader(_)
            | PhysicalPlan::IndexMergeReader(_)
            | PhysicalPlan::PointGet(_)
            | PhysicalPlan::BatchPointGet(_)
            | PhysicalPlan::TableSample(_) => tikv = true,
            // Go builds these producers' readers too, which set the flags;
            // they are owned fields here, not children.
            PhysicalPlan::CTE(cte) => {
                stack.push(&cte.seed_plan);
                stack.extend(cte.recur_plan.as_ref());
            }
            PhysicalPlan::Dml(dml) => stack.extend(dml.select_plan.as_ref()),
            _ => {}
        }
        stack.extend(node.children());
    }
    (tikv, tiflash)
}

/// Go `shouldSkipSlowLogForInternalMVMaintenance`: `tidb_mlog_log_slow_purge`
/// off keeps PURGE MATERIALIZED VIEW LOG out of the slow log.
fn should_skip_slow_log_for_internal_mv_maintenance(vars: &tidb_variable::SessionVars, stmt_type: &str) -> bool {
    stmt_type == "PurgeMaterializedViewLog"
        && !vars.vardef().m_log_log_slow_purge().load(std::sync::atomic::Ordering::SeqCst)
}

/// Go `executor.sampleLoggerFactory`: one entry per minute, category
/// `slow log`.
fn slow_log_sample_logger() -> tidb_logutil::SampledLogger {
    static LOGGER: std::sync::LazyLock<tidb_logutil::SampledLogger> =
        std::sync::LazyLock::new(|| {
            tidb_logutil::sample_logger_factory(
                Duration::from_secs(60),
                1,
                vec![tidb_log::Field::new(
                    tidb_logutil::LOG_FIELD_CATEGORY,
                    tidb_log::Value::Str("slow log".to_owned()),
                )],
            )()
        });
    LOGGER.clone()
}

/// Go `AddPlanReplayerFinishedTaskKey`'s bound: the session keeps at most
/// this many continuous-capture keys before it starts over.
const PLAN_REPLAYER_SESSION_FINISHED_TASK_KEY_LEN: usize = 128;

/// What Go `ExecStmt.checkPlanReplayerCapture` reaches through `sctx` and
/// its domain's `PlanReplayerHandle`.
pub trait PlanReplayerCapture: crate::sessionctx::SessionContext + crate::plan_replayer::PlanReplayerSession {
    /// Go `GetPlanReplayerHandle().GetTasks()`; `None` without a handle.
    fn plan_replayer_capture_tasks(&self) -> Option<Vec<tidb_replayer::PlanReplayerTaskKey>>;
    /// Go `GetPlanReplayerHandle().SendTask(dumpTask)`.
    fn send_task(&self, task: tidb_domain::plan_replayer::PlanReplayerDumpTask);
    /// Go `sessionBindHandle.GetAllSessionBindings()` as the nine fields
    /// `dumpSessionBindRecords` writes per binding.
    fn session_binding_records(&self) -> Vec<Vec<String>>;

    /// Go `ExecStmt.checkPlanReplayerCapture`, the first step of
    /// `FinishExecuteStmt`: a matching capture task, or the continuous
    /// capture, sends this statement to the dump workers.
    fn check_plan_replayer_capture(
        &mut self,
        observation: &StatementObservation,
        plan: &tidb_stmtctx::ProcessPlanInfo,
        txn_ts: u64,
    ) {
        // A multi-keyspace node writes no dump to the process-wide external
        // storage (PLAN REPLAYER is refused there until phase 3f).
        if tidb_keyspace::is_multi_keyspace_mode() {
            return;
        }
        // Go also skips the statistics request sources; this node's
        // statistics statements all run on restricted sessions.
        let vars = self.session_vars();
        let continues = vars.enable_plan_replayed_continues_capture();
        // Go `IsPlanReplayerCaptureEnabled`.
        if vars.restricted_sql || !(vars.enable_plan_replayer_capture() || continues) {
            return;
        }
        // Go `checkPlanReplayerCaptureTask` returns on no tasks: with no
        // collector holding any, the domain's collector is not reached.
        if !continues && !tidb_domain::plan_replayer::any_capture_tasks() {
            return;
        }
        let Some(tasks) = self.plan_replayer_capture_tasks() else {
            return;
        };
        // Go `checkPlanReplayerCaptureTask` returns on no tasks before it
        // reads the digests.
        if !continues && tasks.is_empty() {
            return;
        }
        let key = tidb_replayer::PlanReplayerTaskKey {
            sql_digest: observation.source.digest.as_str().to_owned(),
            plan_digest: plan.facts().plan_digest.to_string(),
        };
        if continues {
            // Go `checkPlanReplayerContinuesCapture`.
            if !observation.plan_replayer_continues_capture_valid
                || self.session_vars().plan_replayer_finished_task_key.contains(&key)
            {
                return;
            }
            self.send_plan_replayer_dump_task(key.clone(), observation, plan, txn_ts, true);
            // Go `AddPlanReplayerFinishedTaskKey`.
            let finished = &mut self.session_vars_mut().plan_replayer_finished_task_key;
            if finished.len() >= PLAN_REPLAYER_SESSION_FINISHED_TASK_KEY_LEN {
                finished.clear();
            }
            finished.insert(key);
            return;
        }
        // Go `checkPlanReplayerCaptureTask`.
        if tasks.is_empty() || key.sql_digest.is_empty() || key.plan_digest.is_empty() {
            return;
        }
        if tasks
            .iter()
            .any(|task| task.sql_digest == key.sql_digest && (task.plan_digest == "*" || task.plan_digest == key.plan_digest))
        {
            self.send_plan_replayer_dump_task(key, observation, plan, txn_ts, false);
        }
    }

    /// Go `sendPlanReplayerDumpTask`.
    fn send_plan_replayer_dump_task(
        &self,
        key: tidb_replayer::PlanReplayerTaskKey,
        observation: &StatementObservation,
        plan: &tidb_stmtctx::ProcessPlanInfo,
        start_ts: u64,
        is_continues_capture: bool,
    ) {
        // Go `[]ast.StmtNode{stmtNode}`, an EXECUTE's being the prepared
        // statement: the statement's original text either way.
        let exec_stmt = match self.parse_plan_replayer_sql(&observation.source.text.to_string()) {
            Ok(stmt) => stmt,
            Err(error) => {
                tidb_logutil::with_category(&tidb_logutil::bg_logger(), "plan-replayer-capture").warn(
                    "fail to find prepared ast for dumping plan replayer",
                    &[
                        tidb_log::Field::string("sqlDigest", key.sql_digest),
                        tidb_log::Field::string("planDigest", key.plan_digest),
                        tidb_logutil::zap_error(error),
                    ],
                );
                return;
            }
        };
        self.send_task(tidb_domain::plan_replayer::PlanReplayerDumpTask {
            key,
            start_ts,
            session_bindings: self.session_binding_records(),
            session_vars: self.plan_replayer_session_vars(),
            exec_stmts: vec![exec_stmt],
            // Go `getEncodedPlan(stmtCtx, false)`.
            encoded_plan: plan.plan_source.as_ref().map(tidb_stmtctx::PlanSource::render).unwrap_or_default().0,
            analyze: false,
            is_capture: true,
            is_continues_capture,
            ..tidb_domain::plan_replayer::PlanReplayerDumpTask::default()
        });
    }
}

/// Go `hex.DecodeString` of a plan digest's text, the bytes Top SQL keys a
/// plan by (an odd or non-hex tail is dropped).
#[must_use]
pub fn decode_hex_digest(hex: &str) -> Vec<u8> {
    let mut bytes = vec![0; hex.len() / 2];
    let len = tidb_goruntime::go_hex::decode_prefix(&mut bytes, hex);
    bytes.truncate(len);
    bytes
}

#[cfg(test)]
mod decode_hex_digest_tests {
    /// Go `hex.DecodeString` keeps the bytes before its first invalid pair:
    /// `+f` is not hex (`strconv`'s radix parse would read it as 15).
    #[test]
    fn decodes_like_go_hex_decode_string() {
        assert_eq!(super::decode_hex_digest("0aFf10"), [0x0a, 0xff, 0x10]);
        assert_eq!(super::decode_hex_digest("0a+f10"), [0x0a]);
        assert_eq!(super::decode_hex_digest("0ab"), [0x0a]);
        assert_eq!(super::decode_hex_digest(""), Vec::<u8>::new());
        // The buffered form writes the same bytes and reports a full buffer.
        let mut buf = [0u8; 2];
        assert_eq!(tidb_goruntime::go_hex::decode_prefix(&mut buf, "0aFf10"), 2);
        assert_eq!(buf, [0x0a, 0xff]);
        let digest = "ab".repeat(40);
        assert_eq!(super::decode_hex_digest(&digest), vec![0xab; 40]);
    }
}

/// Go `ExecStmt.FinishExecuteStmt` over its session.
pub trait FinishExecuteStmt: ExecStmtObservation + PlanReplayerCapture {
    /// The session's Top SQL statement stats (`sctx.GetStmtStats()`).
    fn statement_stats(&self) -> &Arc<tidb_topsql_stmtstats::StatementStats>;
    /// Go's Top RU user of the session.
    /// What statement RU's terminal reads off the session.
    fn statement_ru_session_facts(&self) -> StatementRuSessionFacts;

    /// Go `ExecStmt.FinishExecuteStmt` for the observed statement:
    /// `observeStmtFinishedForTopProfiling`, the RU v2 metrics' finalization
    /// and, for a statement that compiled, `checkPlanReplayerCapture`,
    /// `LogSlowQuery`, `PrevStmt`, `recordLastQueryInfo` and
    /// `recordAffectedRows2Metrics`; then `SummaryStmt`.
    #[allow(clippy::too_many_arguments)]
    fn finish_execute_stmt(
        &mut self,
        observation: &StatementObservation,
        phases: &mut StatementPhases,
        elapsed: Duration,
        succeeded: bool,
        affected_rows: u64,
        result_rows: i64,
        error: Option<String>,
    ) {
        // Go `finalizeStatementRUV2Metrics`: the raw TiKV RU v2 counters
        // the statement's RPCs left in its `RUDetails`.
        tidb_execdetails::ruv2_metrics::sync_ruv_2_metrics_from_ru_details(
            Some(&observation.ruv2_metrics),
            Some(&observation.ru_details),
        );
        // Go `finishStatementRU`, from `FinishExecuteStmt`, which only a
        // compiled statement reaches; statement RU collection is NextGen's
        // (Go installs the owner only under `kerneltype.IsNextGen()`).
        let statement_ru_total = if (phases.compile_finished || phases.execution_started)
            && tidb_config_kerneltype::is_next_gen()
        {
            self.finish_statement_ru(observation, succeeded && error.is_none())
        } else {
            0.0
        };
        // Go `observeStmtFinishedForTopProfiling`: Top RU alone also records
        // the finish, with the statement's `RUDetails` and user.
        let top_ru = tidb_topsql_state::top_ru_enabled();
        if phases.execution_started && (tidb_topsql_state::top_sql_enabled() || top_ru) {
            self.observe_stmt_finished_for_top_profiling(observation, elapsed, top_ru, statement_ru_total);
        } else {
            self.statement_stats().clear_ru_exec_context();
        }
        // Go runs these from `FinishExecuteStmt`, which only a compiled
        // statement reaches.
        // The statement's log text, shared by `PrevStmt` and the summary.
        let log_text = self.log_text(observation);
        if phases.compile_finished || phases.execution_started {
            // Owned: the plan replayer and slow log below take `&mut self`
            // while the cell is locked.
            let plan_info = Arc::clone(self.process_plan_info_cell());
            let plan = plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let (txn_ts, _) = self.txn_start_and_for_update_ts();
            update_network_traffic_stats_and_metrics(observation, &plan);
            self.check_plan_replayer_capture(observation, &plan, txn_ts);
            self.log_slow_query(observation, elapsed, succeeded, result_rows, &plan, phases, statement_ru_total);
            let is_tiflash = plan.facts().is_tiflash;
            drop(plan);
            if is_tiflash {
                count_tiflash_query(succeeded, error.as_deref());
            }
            self.update_prev_stmt(&log_text);
            self.record_last_query_info(observation, error, statement_ru_total);
            self.record_affected_rows_2_metrics(&observation.label, affected_rows);
            let internal = self.session_vars().restricted_sql;
            phases.executor.ran(tidb_goruntime::time::Instant::now());
            observation.cop_stats.with_exec_details(|details| {
                phases.executor.observe_phase_durations(
                    internal,
                    details.and_then(|details| details.commit_detail.as_ref()),
                    phases.write_sql_resp,
                );
            });
            // Go `GetExecuteDuration`: since the statement started, less its
            // compile.
            let execute_duration = elapsed.saturating_sub(phases.parse).saturating_sub(phases.compile);
            tidb_metrics::session::observe_execute_duration(execute_duration.as_secs_f64(), internal);
            // Go: restricted SQL helpers already record query durations.
            // One sample per user statement, its total cost including
            // parsing, under each of its database labels.
            if !self.session_vars().restricted_sql {
                let sql_type = if observation.label.is_empty() {
                    "general"
                } else {
                    &*observation.label
                };
                let record_db_label =
                    tidb_config::config_tree::config::get_global_config().status.record_db_label;
                let resource_group = self.observed_resource_group_str();
                for db in tidb_metrics::metricsutil::get_db_names(
                    record_db_label,
                    phases.tables.iter().map(|table| table.db.as_str()),
                    &self.session_vars().current_db,
                ) {
                    tidb_metrics::local_series::with_series(
                        &tidb_metrics::server::QUERY_DURATION_HISTOGRAM,
                        &[sql_type, &db, &resource_group],
                        |histogram| histogram.observe(elapsed.as_secs_f64()),
                    );
                }
            }
        }
        self.summary_stmt(observation, &log_text, phases, elapsed, succeeded, affected_rows, result_rows, statement_ru_total);
    }

    /// Go `observeStmtFinishedForTopProfiling` with Top SQL or Top RU on.
    #[cold]
    #[inline(never)]
    fn observe_stmt_finished_for_top_profiling(
        &self,
        observation: &StatementObservation,
        elapsed: Duration,
        top_ru: bool,
        statement_ru_total: f64,
    ) {
        use tidb_topsql_stmtstats::StatementObserver as _;
        // Go `GetPlanDigest(sc)`, as the begin observed it.
        let plan_digest = decode_hex_digest(
            &self
                .process_plan_info_cell()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .facts()
                .plan_digest,
        );
        self.statement_stats().on_execution_finished(
            observation.source.digest.as_bytes(),
            &plan_digest,
            Some(&tidb_topsql_stmtstats::ExecFinishInfo {
                exec_duration_ns: i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX),
                top_ru_enabled: top_ru,
                ru_details: top_ru.then(|| Arc::clone(&observation.ru_details)),
                user: self.session_vars().user.as_deref().filter(|_| top_ru).map(ToString::to_string).unwrap_or_default(),
                total_ru_v2: statement_ru_total,
                ..tidb_topsql_stmtstats::ExecFinishInfo::default()
            }),
        );
    }

    /// [`crate::statement_ru_plan_walk::finish_statement_ru`] over this
    /// statement's evidence.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn finish_statement_ru(&self, observation: &StatementObservation, succeeded: bool) -> f64 {
        let facts = self.statement_ru_session_facts();
        let ttl_job = is_statement_ru_ttl_job(self.session_vars());
        // Go `newStatementRUCalculationSetup`: restricted work (not a TTL
        // job) is outside the user-statement population, with no owner.
        if facts.restricted_sql && !ttl_job {
            return 0.0;
        }
        let plan_info = self.process_plan_info_cell().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let stmt_plan = plan_info.stmt_plan.as_ref();
        let coll = plan_info
            .stmt_runtime_stats_coll
            .as_ref()
            .and_then(crate::StoredPlan::downcast_ref::<tidb_execdetails::runtime_stats::RuntimeStatsColl>);
        let writes = observation.cop_stats.with_exec_details(|details| {
            crate::statement_ru_plan_walk::snapshot_statement_ru_writes(
                details.and_then(|details| details.commit_detail.as_ref()),
            )
        });
        let is_commit = observation.label == "Commit";
        crate::statement_ru_plan_walk::finish_statement_ru(&crate::statement_ru_plan_walk::StatementRuFinish {
            plan: stmt_plan.and_then(crate::StoredPlan::downcast_ref),
            analyze_plan: stmt_plan.and_then(crate::StoredPlan::downcast_ref),
            label: &observation.label,
            runtime_stats_coll: coll,
            metrics: Some(&observation.ruv2_metrics),
            writes,
            found_in_plan_cache: facts.found_in_plan_cache,
            normalized_sql: &observation.source.normalized,
            sql: &observation.source.text,
            // A COMMIT runs no executor: its completion is the statement's.
            root_eof: facts.root_eof || (is_commit && succeeded),
            succeeded,
            ineligible: facts.cursor_exists,
            read_only_or_select: facts.read_only_or_select,
            connection_id: facts.connection_id,
            ttl_job,
        })
    }
}

/// Go `ExecStmt.updateNetworkTrafficStatsAndMetrics`.
/// Go `FinishExecuteStmt`'s `TiFlashQueryTotalCounter`: a failure is counted
/// under its code (`ExecuteErrorToLabel`), which starts the error's text.
#[cold]
fn count_tiflash_query(succeeded: bool, error: Option<&str>) {
    let (label, result) = if succeeded {
        ("", tidb_metrics::server::labels::OK)
    } else {
        let code = error.and_then(|text| text.strip_prefix('[')).and_then(|text| text.split_once(']'));
        (code.map_or("unknown", |(code, _)| code), tidb_metrics::server::labels::ERROR)
    };
    tidb_metrics::server::TIFLASH_QUERY_TOTAL.with_label_values(&[label, result]).inc();
}

fn update_network_traffic_stats_and_metrics(observation: &StatementObservation, plan: &crate::ProcessPlanInfo) {
    use tidb_metrics::executor as metrics;
    let has_mpp_traffic = update_mpp_network_traffic(&observation.exec_details, plan);
    let traffic = tidb_variable::slow_log::load_tikv_exec_details(&observation.exec_details).traffic;
    let bytes = |value: i64| u64::try_from(value).unwrap_or(0);
    metrics::EXECUTOR_NETWORK_TRANSMISSION_SENT_TIKV_TOTAL.inc_by(bytes(traffic.sent_kv_total));
    metrics::EXECUTOR_NETWORK_TRANSMISSION_SENT_TIKV_CROSS_ZONE.inc_by(bytes(traffic.sent_kv_cross_zone));
    metrics::EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIKV_TOTAL.inc_by(bytes(traffic.received_kv_total));
    metrics::EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIKV_CROSS_ZONE.inc_by(bytes(traffic.received_kv_cross_zone));
    if has_mpp_traffic {
        metrics::EXECUTOR_NETWORK_TRANSMISSION_SENT_TIFLASH_TOTAL.inc_by(bytes(traffic.sent_mpp_total));
        metrics::EXECUTOR_NETWORK_TRANSMISSION_SENT_TIFLASH_CROSS_ZONE.inc_by(bytes(traffic.sent_mpp_cross_zone));
        metrics::EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIFLASH_TOTAL.inc_by(bytes(traffic.received_mpp_total));
        metrics::EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIFLASH_CROSS_ZONE.inc_by(bytes(traffic.received_mpp_cross_zone));
    }
}

/// Go `ExecStmt.updateMPPNetworkTraffic`: the traffic the statement's MPP
/// tasks reported joins its `ExecDetails`.
fn update_mpp_network_traffic(details: &tikv_client::util::ExecDetails, plan: &crate::ProcessPlanInfo) -> bool {
    let traffic = plan
        .stmt_runtime_stats_coll
        .as_ref()
        .and_then(crate::StoredPlan::downcast_ref::<tidb_execdetails::runtime_stats::RuntimeStatsColl>)
        .and_then(|coll| coll.get_stmt_cop_runtime_stats().tiflash_network_stats.get());
    let Some(traffic) = traffic else {
        return false;
    };
    traffic
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .update_tikv_exec_details(details);
    true
}

/// The network traffic a statement's MPP tasks report joins its details,
/// which the slow log, the statement summary and the metrics read.
#[cfg(test)]
#[test]
fn a_statement_details_hold_its_mpp_traffic() {
    let details = tikv_client::util::ExecDetails::default();
    let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::default());
    let plan = crate::ProcessPlanInfo {
        stmt_runtime_stats_coll: Some(crate::StoredPlan::new(Arc::clone(&coll))),
        ..crate::ProcessPlanInfo::default()
    };
    assert!(!update_mpp_network_traffic(&details, &plan), "no task reported any");
    let summary = tidb_proto::tipb::ExecutorExecutionSummary {
        tiflash_network_summary: Some(tidb_proto::tipb::TiFlashNetWorkSummary {
            inner_zone_send_bytes: Some(1),
            inter_zone_send_bytes: Some(20),
            inner_zone_receive_bytes: Some(300),
            inter_zone_receive_bytes: Some(4000),
        }),
        ..Default::default()
    };
    coll.record_one_cop_task(1, tidb_kv::store_type::StoreType::TiFlash, &summary);
    assert!(update_mpp_network_traffic(&details, &plan));
    let traffic = tidb_variable::slow_log::load_tikv_exec_details(&details).traffic;
    assert_eq!(
        [traffic.sent_mpp_total, traffic.sent_mpp_cross_zone, traffic.received_mpp_total, traffic.received_mpp_cross_zone],
        [21, 20, 4300, 4000]
    );
}

/// Go `isStatementRUTTLJob`: a TTL job's own scan, delete or commit.
fn is_statement_ru_ttl_job(vars: &tidb_variable::SessionVars) -> bool {
    vars.restricted_sql && vars.request_source_type == tidb_kv::INTERNAL_TXN_TTL && !vars.ttl_job_id.is_empty()
}

/// Go `TestStatementRUTTLJobEligibility`'s cases.
#[cfg(test)]
#[test]
fn test_statement_ru_ttl_job_eligibility() {
    for (restricted, source, job_id, ttl) in [
        (true, tidb_kv::INTERNAL_TXN_TTL, "job-1", true),
        (true, tidb_kv::INTERNAL_TXN_TTL, "", false),
        (true, tidb_kv::INTERNAL_TXN_OTHERS, "job-1", false),
        (false, tidb_kv::INTERNAL_TXN_TTL, "job-1", false),
    ] {
        let mut vars = tidb_variable::SessionVars::default();
        vars.restricted_sql = restricted;
        vars.request_source_type = std::borrow::Cow::Borrowed(source);
        vars.ttl_job_id = job_id.to_owned();
        assert_eq!(is_statement_ru_ttl_job(&vars), ttl, "{restricted} {source} {job_id}");
    }
}

/// What statement RU's terminal reads off the session (Go `SessionVars`
/// and the statement's owner).
#[derive(Clone, Copy, Debug, Default)]
pub struct StatementRuSessionFacts {
    /// Go `statementRUOwner.rootEOF`.
    pub root_eof: bool,
    /// Go `SessionVars.FoundInPlanCache`.
    pub found_in_plan_cache: bool,
    /// Go `SessionVars.InRestrictedSQL`.
    pub restricted_sql: bool,
    /// Go `SessionVars.HasStatusFlag(ServerStatusCursorExists)`.
    pub cursor_exists: bool,
    /// Go `StmtCtx.IsReadOnly || StmtCtx.InSelectStmt`.
    pub read_only_or_select: bool,
    /// Go `SessionVars.ConnectionID`.
    pub connection_id: u64,
}

/// Go `ExecStmt.ruDetailsForStatementLog`: under RU version V2 the slow log
/// and the statement summary show the statement RU, as write units for a
/// write or COMMIT (which accounts for an explicit transaction's payload),
/// read units otherwise.
fn ru_details_for_statement_log<'a>(
    ru_details: &'a Arc<tikv_client::RuDetails>,
    label: &str,
    statement_ru_total: f64,
    ru_version: tidb_pd_client::rm_client::RuVersion,
) -> std::borrow::Cow<'a, Arc<tikv_client::RuDetails>> {
    if ru_version != tidb_pd_client::rm_client::RuVersion::V2 {
        return std::borrow::Cow::Borrowed(ru_details);
    }
    let write = matches!(label, "Insert" | "Replace" | "Update" | "Delete" | "Commit");
    let (read_ru, write_ru) = if write { (0.0, statement_ru_total) } else { (statement_ru_total, 0.0) };
    std::borrow::Cow::Owned(Arc::new(tikv_client::RuDetails::new_with(read_ru, write_ru, ru_details.ru_wait_duration())))
}

/// The statement's plan as Go `observeStmtBeginForTopProfiling` reads it off
/// the statement context: whether it is a fast plan, its normalized text
/// (read only with Top Profiling on, so empty otherwise) and its digest's
/// hex text (empty until the plan is published).
pub struct TopProfilingPlan {
    /// Go `StmtCtx.IsFastPlan`.
    pub is_fast_plan: bool,
    /// The normalized plan text.
    pub normalized_plan: Arc<str>,
    /// The plan digest's hex text.
    pub plan_digest: Arc<str>,
}

/// Go `ExecStmt.observeStmtBeginForTopProfiling`, run once the executor is
/// built: the statement's begin in its Top SQL stats (Top RU with its
/// `RUDetails` and user), and with Top Profiling on, its SQL and plan
/// registered and attached to this thread's labels. A non-fast execution is
/// admitted while profiling is off, so enabling it during the execution
/// still observes the begin.
#[allow(clippy::too_many_arguments)]
pub fn observe_stmt_begin_for_top_profiling(
    top_profiling: bool,
    stats: &Arc<tidb_topsql_stmtstats::StatementStats>,
    kv_exec_counter: &tidb_topsql_stmtstats::KvExecCounterHandle,
    normalized: &str,
    digest: &tidb_parser::Digest,
    restricted_sql: bool,
    sql_registered: bool,
    plan: &TopProfilingPlan,
    ru_details: &Arc<tikv_client::RuDetails>,
    user: Option<&tidb_parser::auth::UserIdentity>,
    ru_version: tidb_pd_client::rm_client::RuVersion,
) {
    use tidb_topsql_stmtstats::StatementObserver as _;
    if plan.is_fast_plan && !top_profiling {
        return;
    }
    // Go `GetPlanDigest`: empty until the plan is published.
    let mut plan_digest_buf = [0u8; 64];
    let plan_digest_len = tidb_goruntime::go_hex::decode_prefix(&mut plan_digest_buf, &*plan.plan_digest);
    let plan_digest_bytes: std::borrow::Cow<'_, [u8]> = if plan_digest_len < plan_digest_buf.len() {
        std::borrow::Cow::Borrowed(&plan_digest_buf[..plan_digest_len])
    } else {
        std::borrow::Cow::Owned(decode_hex_digest(&plan.plan_digest))
    };
    let info = top_profiling_begin_info(ru_details, user, ru_version);
    stats.on_execution_begin(digest.as_bytes(), &plan_digest_bytes, Some(&info));
    if !top_profiling {
        // Go returns `topsql.AttachSQLAndPlanInfo(ctx, ...)` here so a ctx
        // carries the labels if Top SQL turns on mid-statement. This port has
        // no such ctx to return the labels in, and with Top SQL off they are
        // never installed on the thread, so building them would be thrown
        // away (a label-map copy and four strings per statement).
        return;
    }
    let sql_digest = (!normalized.is_empty()).then_some(digest);
    let plan_digest =
        (!plan.plan_digest.is_empty()).then(|| tidb_parser::Digest::new(plan_digest_bytes.to_vec()));
    if tidb_topsql_state::top_sql_enabled() {
        // This is a special logic prepared for TiKV's SQLExecCount.
        kv_exec_counter.initialize(stats, digest.as_bytes(), &plan_digest_bytes);
    }
    if !sql_registered {
        tidb_topsql::register_sql(normalized, sql_digest, restricted_sql);
    }
    if plan.normalized_plan.is_empty() {
        return;
    }
    tidb_topsql::register_plan(&plan.normalized_plan, plan_digest.as_ref());
    tidb_topsql::attach_sql_and_plan_info(
        tidb_cpuprofile::labels::goroutine_labels(),
        sql_digest,
        plan_digest.as_ref(),
    );
}

/// Go `observeStmtBeginForTopProfiling`'s `ExecBeginInfo`: with Top RU on,
/// the statement's `RUDetails`, user and RU version (`ru_version`, its
/// domain's `GetRUVersion`).
#[must_use]
pub fn top_profiling_begin_info(
    ru_details: &Arc<tikv_client::RuDetails>,
    user: Option<&tidb_parser::auth::UserIdentity>,
    ru_version: tidb_pd_client::rm_client::RuVersion,
) -> tidb_topsql_stmtstats::ExecBeginInfo {
    let top_ru = tidb_topsql_state::top_ru_enabled();
    let mut info = tidb_topsql_stmtstats::ExecBeginInfo {
        top_ru_enabled: top_ru,
        ..Default::default()
    };
    if top_ru {
        info.ru_details = Some(Arc::clone(ru_details));
        info.user = user.map(ToString::to_string).unwrap_or_default();
        // Go `stmtstats.NormalizeRUVersion(do.GetRUVersion())`.
        info.ru_version = tidb_topsql_stmtstats::normalize_ru_version(ru_version);
    }
    info
}

#[cfg(test)]
mod keyspace_tests;
