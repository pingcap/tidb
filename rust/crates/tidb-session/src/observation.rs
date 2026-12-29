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

//! Statement completion publication uses the same owner for materialized and
//! streaming results; readers never fabricate execution records.
//! Each statement owns Go's `RUDetails` (`ContextWithInitializedExecDetails`),
//! which its RPCs charge and its summary and Top RU read. Plan digest and
//! RPC/network/CPU measurements are not connected yet; their empty values do
//! not certify those execution-detail contracts.
use crate::session_log::StatementFailure;
use crate::*;
use tidb_executor::exec_stmt_observation::{
    ExecStmtObservation as _, StatementObservation, StatementPhases,
};




/// The exec details [`Session::context_with_initialized_exec_details`] created
/// for the statement the session is about to run, with the digest it
/// computed for them.
pub(crate) struct PendingStatementExecDetails {
    source: Arc<tidb_sessionctx::StatementSource>,
    ctx: crate::user_table::StatementCtxDetails,
}


/// [`Session::statement_text`] of `sql` in the client encoding `client`.
fn statement_text_in(sql: &str, client: tidb_charset::Encoding) -> std::borrow::Cow<'_, str> {
    // Valid UTF-8 without control characters decodes to itself under a utf8,
    // latin1 or binary client and holds no non-printable literal.
    let printable =
        !tidb_hack::raw_bytes::contains_escapes(sql) && !sql.chars().any(char::is_control);
    if printable
        && (sql.is_ascii()
            || matches!(
                client,
                tidb_charset::Encoding::Utf8
                    | tidb_charset::Encoding::Latin1
                    | tidb_charset::Encoding::Binary
            ))
    {
        return std::borrow::Cow::Borrowed(sql);
    }
    let mut text = tidb_ast::NodeText::default();
    text.set_text(
        Some(client),
        tidb_hack::raw_bytes::str_to_bytes(sql).into_owned(),
    );
    std::borrow::Cow::Owned(tidb_hack::raw_bytes::bytes_to_str(text.text()).into_owned())
}

/// Go `StmtCtx.Tables = GetDBTableInfo(visitInfo)`: the distinct `db`.`table`
/// pairs of a statement's visit infos (a global visit names none), into the
/// statement's observed phases.
pub(crate) fn observe_statement_tables_in<'a>(
    phases: &tidb_goruntime::sync::Mutex<StatementPhases>,
    names: impl IntoIterator<Item = (&'a str, &'a str)>,
) {
    phases.lock().unwrap_or_else(std::sync::PoisonError::into_inner).set_tables(names);
}

impl Session {
    /// Go `stmtNode.Text()` for SQL text this session runs. Go publishes it
    /// wherever a statement's text leaves the session: the process list
    /// (`SetProcessInfo`) and `StmtCtx.OriginalSQL`, which the slow log, the
    /// statement summary's sample text and its digest text read. `Text()`
    /// decodes the client's bytes with `@@character_set_client` and spells a
    /// non-printable string literal as a hex literal
    /// (`convertBinaryStringLiterals`): `SELECT '\xE9'` from a latin1 client
    /// is `SELECT 0xe9`, and from any client `'a<TAB>b'` is `0x610962`. The
    /// text carries the client's bytes as `raw_bytes` escapes, and so does
    /// the result where the decode keeps a byte that is not UTF-8.
    #[must_use]
    pub fn statement_text<'a>(&self, sql: &'a str) -> std::borrow::Cow<'a, str> {
        // ASCII without control characters is the common case: it decodes to
        // itself under every client and holds no non-printable literal.
        if is_printable_ascii(sql.as_bytes()) {
            return std::borrow::Cow::Borrowed(sql);
        }
        statement_text_in(sql, self.vars.build_parser_config().charset_client)
    }

    pub(crate) fn record_observation_parse(&mut self, sql: &str, duration: Duration) {
        if let Some(observation) = self.statement_observation.as_ref().filter(|o| &*o.source.sql == sql) {
            // run() opened the clock before parsing; do not add it twice.
            observation
                .phases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .parse = duration;
        } else {
            // The wire frontend parsed before opening ExecuteStmt.
            self.pending_observation_parse = Some((sql.to_owned(), duration));
        }
    }

    /// Go `clientConn.writeChunks` / `writeResultSet`:
    /// `StmtExecDetails.WriteSQLRespDuration += ...`, the server's time
    /// encoding and writing the running statement's result packets.
    pub fn add_write_sql_resp_duration(&mut self, duration: Duration) {
        if let Some(observation) = &self.statement_observation {
            observation
                .phases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .write_sql_resp += duration;
        }
    }

    /// The plan the running statement's root executor runs and the runtime
    /// stats it collects (Go `e.RuntimeStats()`), when it does.
    pub(crate) fn with_running_plan_stats(
        &self,
        record: impl FnOnce(
            &tidb_planner_core_operator_physicalop::PhysicalPlan,
            &tidb_execdetails::runtime_stats::RuntimeStatsColl,
        ),
    ) {
        use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
        if let Some(write) = &self.pending_explain_analyze {
            if let Some((plan, stats)) = write.plan_and_runtime_stats() {
                record(plan, stats);
            }
            return;
        }
        let cell = self.process_plan_info_cell().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let plan = cell.stmt_plan.as_ref().and_then(tidb_stmtctx::StoredPlan::downcast_ref);
        let stats = cell.stmt_runtime_stats_coll.as_ref().and_then(tidb_stmtctx::StoredPlan::downcast_ref);
        if let (Some(plan), Some(stats)) = (plan, stats) {
            record(plan, stats);
        }
    }

    /// Go `StatementContext.GetResultRowsCount`: the rows the statement's
    /// plan produced. An EXPLAIN's plan is its `Explain`, which has none.
    fn result_rows_count(&self) -> i64 {
        let cell = self.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if cell.in_explain {
            return 0;
        }
        let plan: Option<&tidb_planner_core_operator_physicalop::PhysicalPlan> =
            cell.stmt_plan.as_ref().and_then(tidb_stmtctx::StoredPlan::downcast_ref);
        let stats: Option<&tidb_execdetails::runtime_stats::RuntimeStatsColl> =
            cell.stmt_runtime_stats_coll.as_ref().and_then(tidb_stmtctx::StoredPlan::downcast_ref);
        match (plan, stats) {
            (Some(plan), Some(stats)) => stats.get_plan_act_rows(i64::from(plan.id())),
            _ => 0,
        }
    }

    /// Go `ExecStmt.FinishExecuteStmt` of a TRACE reports the `Trace` plan,
    /// which renders nothing, while the process info keeps the plan of the
    /// statement it ran. With autocommit that statement's transaction context
    /// is gone too, and with it the start timestamp.
    pub(crate) fn forget_traced_statement(&mut self) {
        self.statement_txn_start_ts = 0;
        let mut cell = self.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cell.stmt_plan = None;
        cell.plan_source = None;
        cell.plan_facts = None;
        cell.stmt_runtime_stats_coll = None;
    }

    /// The running statement's `ExecStmt.phase*Durations`.
    pub(crate) fn with_executor_phases(
        &self,
        record: impl FnOnce(&mut tidb_executor::exec_stmt_observation::ExecPhaseDurations),
    ) {
        if let Some(observation) = &self.statement_observation {
            record(&mut observation.phases.lock().unwrap_or_else(std::sync::PoisonError::into_inner).executor);
        }
    }

    /// Go `ExecStmt.handlePessimisticLockError`: `retryCount++` and
    /// `retryStartTime = time.Now()` before the running statement is
    /// executed again at a newer for-update timestamp.
    pub fn record_statement_retry(&mut self) {
        self.retrying_statement = true;
        self.pessimistic_retry = true;
        self.retry_info.write().reset_offset();
        if let Some(observation) = &self.statement_observation {
            let mut phases = observation
                .phases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = tidb_goruntime::time::Instant::now();
            phases.exec_retry_count += 1;
            phases.retry_start = Some(now);
            phases.executor.reset_phase_durations(now);
        }
    }

    pub(crate) fn start_observation_compile(&self) {
        if let Some(observation) = &self.statement_observation {
            let mut phases = observation
                .phases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Named EXECUTE re-enters compilation; retain the outer start.
            phases
                .compile_started
                .get_or_insert_with(tidb_goruntime::time::Instant::now);
        }
    }

    /// The running statement compiled and its executor runs: a later error is
    /// the run's.
    pub(crate) fn end_compile(&self) {
        if let Some(hooks) = self.statement_hooks() {
            hooks.phase(tidb_sessionctx::StatementPhase::ExecutorReady);
        }
    }

    pub(crate) fn observed_compile_duration(&self) -> Option<Duration> {
        let observation = self.statement_observation.as_ref()?;
        let phases = observation
            .phases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        phases.compile_measured.then_some(phases.compile)
    }

    pub(crate) fn observe_privilege_tables(
        &self,
        requests: &[tidb_executor::table_privilege::TablePrivilegeRequest],
    ) {
        self.observe_statement_tables(
            requests
                .iter()
                .map(|request| (request.database.as_str(), request.table.as_str())),
        );
    }

    /// Go `StmtCtx.Tables`: the `db`.`table` pairs the statement reads,
    /// which its summary reports.
    pub(crate) fn observe_statement_tables<'a>(
        &self,
        names: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) {
        let Some(observation) = &self.statement_observation else {
            return;
        };
        observe_statement_tables_in(&observation.phases, names);
    }



    /// The kept hooks let go of the ended statement's phases, so the session
    /// alone holds them and the next statement resets them in place.
    fn release_statement_hooks_phases(&mut self) {
        self.statement_handles.release_decision_phases();
        let slot = self.statement_handles.statement_hooks.get_mut();
        match slot.as_mut().map(Arc::get_mut) {
            Some(Some(hooks)) => hooks.phases = None,
            // Still shared (a statement context holds them): the session lets
            // go of its copy instead.
            Some(None) => *slot = None,
            None => {}
        }
    }

    pub(crate) fn statement_hooks(&self) -> Option<Arc<dyn tidb_sessionctx::StatementHooks>> {
        let observation = self.statement_observation.as_ref()?;
        // Go's `ExecStmt` reads its statement's state in place: the previous
        // statement's hooks are reset in place when nothing holds them.
        let mut slot = self.statement_handles.statement_hooks.borrow_mut();
        if let Some(hooks) = slot.as_mut().and_then(Arc::get_mut) {
            if !hooks.phases.as_ref().is_some_and(|phases| Arc::ptr_eq(phases, &observation.phases)) {
                hooks.phases = Some(Arc::clone(&observation.phases));
            }
            keep_arc(&mut hooks.stats, &self.statement_stats);
            if hooks.kv_exec_counter != observation.kv_exec_counter {
                hooks.kv_exec_counter = observation.kv_exec_counter.clone();
            }
            if !std::ptr::eq(hooks.plan.as_ptr(), Arc::as_ptr(&self.process_plan_info)) {
                hooks.plan = Arc::downgrade(&self.process_plan_info);
            }
            keep_arc(&mut hooks.source, &observation.source);
            hooks.restricted_sql = self.vars.restricted_sql;
            hooks.ru_version = self.domain_ru_version();
            hooks.statement_started = observation.started;
            keep_arc(&mut hooks.ru_details, &observation.ru_details);
            // Compared before it is cloned: the kept user is usually this one.
            let user = self.vars.user.as_ref();
            match (&hooks.user, user) {
                (Some(current), Some(user)) if Arc::ptr_eq(current, user) => {}
                _ => hooks.user = user.cloned(),
            }
            match (&hooks.process, &self.process) {
                (Some(updater), Some(process)) if process.updates(updater) => {}
                _ => hooks.process = self.process.as_ref().map(tidb_sessmgr::ProcessGuard::statement_state_updater),
            }
            hooks.autocommit = self.is_autocommit();
            hooks.in_trans_after_build = self.server_status_in_trans_after_build();
            *hooks.top_profiling_registered.get_mut() = false;
        } else {
            *slot = Some(Arc::new(SessionStatementHooks {
                phases: Some(Arc::clone(&observation.phases)),
                stats: Arc::clone(&self.statement_stats),
                kv_exec_counter: observation.kv_exec_counter.clone(),
                // The session owns its plan cell; a hook that outlives the
                // statement (a plan context kept for deferred rendering) must
                // not keep it.
                plan: Arc::downgrade(&self.process_plan_info),
                source: Arc::clone(&observation.source),
                restricted_sql: self.vars.restricted_sql,
                statement_started: observation.started,
                ru_details: Arc::clone(&observation.ru_details),
                user: self.vars.user.clone(),
                ru_version: self.domain_ru_version(),
                // Go `ExecStmt.Exec`'s `SetProcessInfo` after `buildExecutor`:
                // the process row's `State` is the status the build left.
                process: self
                    .process
                    .as_ref()
                    .map(tidb_sessmgr::ProcessGuard::statement_state_updater),
                autocommit: self.is_autocommit(),
                in_trans_after_build: self.server_status_in_trans_after_build(),
                top_profiling_registered: std::sync::atomic::AtomicBool::new(false),
            }));
        }
        slot.clone().map(|hooks| hooks as Arc<dyn tidb_sessionctx::StatementHooks>)
    }

    pub(crate) fn current_statement_observation_identity(
        &self,
        sql: &str,
    ) -> Option<(&str, &tidb_parser::Digest)> {
        self.statement_observation
            .as_ref()
            .filter(|observation| &*observation.source.sql == sql)
            .map(|observation| (&*observation.source.normalized, &observation.source.digest))
    }

    /// Go `vardef.EnableResourceControl.Load() && rm != nil`: the deriver of
    /// this statement's runaway checker over its original SQL, SQL digest and
    /// start time.
    fn runaway_deriver(
        &self,
        start_time: chrono::DateTime<chrono::Utc>,
    ) -> Option<tidb_sessionctx::RunawayDeriver> {
        if !tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        let manager = match self.statement_handles.runaway_manager.get() {
            Some(manager) => Arc::clone(manager),
            None => {
                let node = self.domain_services()?.domain.upgrade()?.runaway_manager()?;
                let manager: Arc<dyn tidb_kv::RunawayCheckerDeriver> = Arc::new(SessionRunawayManager(node));
                let _ = self.statement_handles.runaway_manager.set(Arc::clone(&manager));
                manager
            }
        };
        Some(tidb_sessionctx::RunawayDeriver {
            manager,
            start_time: start_time.into(),
        })
    }

    pub(crate) fn begin_statement_observation(&mut self, sql: &str) {
        if self.routed_statement_observation_depth != 0 {
            return;
        }
        // The source and details the server's door initialized for this
        // statement, or Go `execdetails.ContextWithInitializedExecDetails`'s
        // fresh ones.
        let pending = self
            .pending_statement_exec_details
            .take()
            .filter(|pending| &*pending.source.sql == sql);
        if pending.is_none() {
            // `begin_statement` has counted this statement.
            self.reset_stmt_trace_id(self.txn_statement_count.get().saturating_sub(1));
        }
        let PendingStatementExecDetails { source, ctx } = pending.unwrap_or_else(|| PendingStatementExecDetails {
            ctx: self.ctx_exec_details.take().unwrap_or_default(),
            source: self.statement_source(sql.into()),
        });
        let crate::user_table::StatementCtxDetails { exec_details, ru_details, ruv2_metrics, write_retry_usage } = ctx;
        let parse = self
            .pending_observation_parse
            .take()
            .filter(|(parsed_sql, _)| parsed_sql == sql)
            .map_or(Duration::ZERO, |(_, duration)| duration);
        self.statement_txn_start_ts = 0;
        // Go `executeStmtImpl`: `sessVars.RUV2Metrics` is the statement ctx's,
        // its bypass decided (`shouldBypass`: no internal source type here).
        let ruv2_metrics =
            ruv2_metrics.unwrap_or_else(|| Arc::new(tidb_execdetails::ruv2_metrics::RUV2Metrics::new()));
        ruv2_metrics.set_bypass(false);
        // Go `ResetContextOfStmt`: `vars.DurationWaitTS = 0`.
        self.phase_durations.reset_context_of_stmt();
        // Go `clientConn.dispatch`: `SQLCPUUsages.ResetCPUTimes()`.
        self.sql_cpu_usages.reset_cpu_times();
        // Go `ResetContextOfStmt`: `vars.MemTracker.ResetMaxConsumed()` and
        // `vars.DiskTracker.ResetMaxConsumed()`, so `Mem_max`/`Disk_max` are
        // this statement's peaks over what the session still holds.
        self.session_memory.session_tracker().reset_max_consumed();
        self.session_memory
            .session_disk_tracker()
            .reset_max_consumed();
        self.statement_ended_txn_start_ts = None;
        self.statement_began_txn = false;
        self.statement_committed_txn = false;
        *self
            .statement_commit_details
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        // Go `ExecStmt.Exec`'s `rm.DeriveChecker(...)` inputs, bound now; the
        // statement's group and plan digest complete them once it is planned.
        // Go `SessionVars.StartTime`, which `DeriveChecker` receives too.
        let start_time = chrono::Utc::now();
        let runaway = tidb_sessionctx::StatementRunaway::new(
            Arc::clone(&source),
            self.runaway_deriver(start_time),
            write_retry_usage,
        );
        match std::sync::Arc::get_mut(&mut self.statement_runaway) {
            Some(slot) => *slot = runaway,
            None => self.statement_runaway = Arc::new(runaway),
        }
        // The previous statement's per-statement state, reset in place where
        // nothing else holds it any more.
        self.release_statement_hooks_phases();
        let (mut spent_cop_stats, mut phases) = self
            .statement_handles
            .spent_observation
            .take()
            .map(|spent| (spent.cop_stats, spent.phases))
            .unwrap_or_default();
        self.statement_handles.compile_failed = false;
        self.statement_handles.ends_by_rollback = false;
        self.statement_handles.extra_warnings.clear();
        self.statement_observation = Some(StatementObservation {
            source,
            text_when_empty_sql: String::new(),
            secure_text: None,
            started: tidb_goruntime::time::Instant::now(),
            start_time,
            label: std::borrow::Cow::Borrowed(""),
            prepared: false,
            plan_replayer_continues_capture_valid: false,
            original_table_hints: Vec::new(),
            binding: Default::default(),
            kv_exec_counter: Default::default(),
            cop_stats: {
                match std::sync::Arc::get_mut(&mut spent_cop_stats) {
                    Some(slot) => slot.reset(),
                    None => spent_cop_stats = Arc::default(),
                }
                spent_cop_stats
            },
            ru_details,
            exec_details,
            ruv2_metrics,
            record_last_query: false,
            crucial: false,
            select_kind_select: false,
            phases: {
                match std::sync::Arc::get_mut(&mut phases) {
                    Some(slot) => slot.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner).reset(parse),
                    None => {
                        let mut fresh = StatementPhases::default();
                        fresh.reset(parse);
                        phases = Arc::new(Mutex::new(fresh));
                    }
                }
                phases
            },
        });
        self.publish_statement_kv_context();
        self.attach_and_register_top_sql_info();
    }

    fn attach_and_register_top_sql_info(&self) {
        if !tidb_topsql_state::top_profiling_enabled() {
            return;
        }
        let Some(observation) = &self.statement_observation else {
            return;
        };
        observation.phases.lock().unwrap_or_else(std::sync::PoisonError::into_inner).sql_registered = true;
        self.register_top_sql(&observation.source);
    }

    fn register_top_sql(&self, source: &tidb_sessionctx::StatementSource) {
        tidb_topsql::attach_and_register_sql_info(
            tidb_cpuprofile::labels::goroutine_labels(),
            &source.normalized,
            Some(&source.digest),
            self.vars.restricted_sql,
        );
    }

    /// Go `handleStmtFetch`, for the statement whose rows it sends: Top SQL's
    /// labels and the process list's entry.
    pub fn enter_fetched_statement(
        &self,
        statement: &crate::domain::session_api::PreparedGeneral,
    ) -> Option<crate::process::ProcessStatementGuard> {
        if tidb_topsql_state::top_profiling_enabled() {
            self.register_top_sql(statement.source());
        }
        self.retain_process_statement_with_digest(statement.sql(), statement.digest())
    }

    /// Publishes the running statement's ctx values to the transactions,
    /// snapshots and requests it reaches: its `RUDetails` and Go's
    /// `StmtCtx.GetResourceGroupTagger` (`pkg/sessionctx/stmtctx`) and
    /// `newLockCtx`'s `lockCtx.ResourceGroupTagger` (`pkg/executor/select.go`).
    /// Both taggers read the statement's plan digest when they tag, as Go's
    /// read `StmtCtx` when they run.
    fn publish_statement_kv_context(&self) {
        let Some(observation) = &self.statement_observation else {
            return;
        };
        self.publish_kv_context(
            &observation.ru_details,
            &observation.exec_details,
            &observation.source.normalized,
            &observation.source.digest,
            Some(&self.process_plan_info),
        );
    }

    /// Publishes `ru_details`, `exec_details` and the taggers of the
    /// statement with this normalized text and digest. `plan` is where its plan digest will be
    /// read; `None` before the statement is planned, whose tags then carry
    /// no plan digest (Go's nil `StmtCtx` plan digest).
    fn publish_kv_context(
        &self,
        ru_details: &Arc<tikv_client::RuDetails>,
        exec_details: &Arc<tikv_client::util::ExecDetails>,
        normalized: &str,
        digest: &tidb_parser::Digest,
        plan: Option<&Arc<Mutex<tidb_stmtctx::ProcessPlanInfo>>>,
    ) {
        // Go `StatementContext.SQLDigest`: a statement with no normalized text tags
        // no SQL digest.
        // Shared: the digest is one reference, not a copy per tagger.
        let sql_digest = (!normalized.is_empty()).then_some(digest);
        // A bound session keeps its domain's Arc. An unbound session reads
        // the settings each time: wrapping them in a fresh Arc here would
        // make every tagger lookup miss, even for identical settings.
        let unbound = self.keyspace.is_none().then(tidb_keyspace::KeyspaceContext::unbound);
        // Go `StatementContext.GetPlanDigest`: empty until the plan is published.
        // Held weakly: the session owns its plan cell, and the tagger lives in
        // the KV context its transactions and plan contexts share.
        // A tagger holds nothing but these values (the plan digest is read
        // from the session's cell when a request is tagged), so the one the
        // previous statement with the same digest published serves again.
        // The ring keeps each tagger also as the KV context's handle type,
        // which the context borrows: no count is taken unless it changes.
        let mut taggers = self.statement_handles.statement_taggers.borrow_mut();
        let (tagger, keyspace) = {
            // More than the distinct statements an application's
            // transaction cycles through.
            const KEPT: usize = 16;
            let kept = &mut taggers[usize::from(plan.is_some())];
            // Each kept tagger is filed under its digest's leading bytes, so
            // a miss is decided without following the tagger's pointer.
            let prefix = sql_digest.map_or(0, |digest| {
                let bytes = digest.as_bytes();
                let mut head = [0u8; 8];
                let n = bytes.len().min(8);
                head[..n].copy_from_slice(&bytes[..n]);
                u64::from_ne_bytes(head)
            });
            let index = match kept.iter().rposition(|(kept_prefix, tagger, _)| {
                *kept_prefix == prefix
                    && match &self.keyspace {
                        Some(bound) => Arc::ptr_eq(&tagger.keyspace, bound),
                        None => Some(tagger.keyspace.as_ref()) == unbound.as_ref(),
                    }
                    && tagger.sql_digest.as_ref() == sql_digest
                    && tagger.plan.as_ref().map(std::sync::Weak::as_ptr) == plan.map(Arc::as_ptr)
            }) {
                Some(index) => index,
                None => {
                    let tagger = Arc::new(SessionStatementTagger {
                        keyspace: match &self.keyspace {
                            Some(bound) => Arc::clone(bound),
                            None => Arc::new(unbound.expect("unbound session read its keyspace settings")),
                        },
                        sql_digest: sql_digest.cloned(),
                        plan: plan.map(Arc::downgrade),
                    });
                    if kept.len() == KEPT {
                        kept.remove(0);
                    }
                    let shared = tidb_kv::StatementTaggers::shared(Arc::clone(&tagger) as Arc<dyn tidb_kv::StatementTagger>);
                    kept.push((prefix, tagger, shared));
                    kept.len() - 1
                }
            };
            (&kept[index].2, &kept[index].1.keyspace)
        };
        // Go `setRequestSource` sets the open transaction's type for a user
        // session only; an internal one's reaches its own transactions at
        // activation.
        let source_type = &self.vars.request_source_type;
        let user_source = !self.vars.restricted_sql && !source_type.is_empty();
        // Go `newLockCtx`: `seVars.EnableSharedLockUpgrade`.
        let allow_shared_lock_upgrade = self.vars.enable_shared_lock_upgrade();
        let killed = &self.sql_killer().signal;
        let lock_expired = self.txn_ctx.as_ref().map(|ctx| &ctx.lock_expire);
        let mut caller_context = tikv_client::trace::current_trace_context();
        caller_context.set_trace_id(self.stmt_trace_ids.current.clone());
        // Every field is the statement's own, assigned in place: a handle
        // the previous statement already published is kept, not recounted.
        self.statement_kv_context.reset_lock_state();
        self.statement_kv_context.update(|context| {
            let tidb_kv::StatementKvContext {
                caller_context: context_caller,
                session_id,
                killed: context_killed,
                lock_expired: context_lock_expired,
                max_execution_deadline,
                ru_details: context_ru,
                exec_details: context_exec,
                txn_start_ts,
                resource_group_tagger,
                pessimistic_lock_resource_group_tagger,
                commit_details,
                request_source_type,
                txn_priority,
                // The session sets its transaction's group per statement
                // itself (`SessionTransaction::set_resource_group_name`).
                resource_group_name,
                keyspace_name,
                allow_shared_lock_upgrade: context_shared_lock_upgrade,
                write_runaway,
            } = context;
            *context_caller = Some(caller_context);
            *session_id = self.vars.connection_id;
            keep_or_set(context_killed, Some(killed));
            keep_or_set(context_lock_expired, lock_expired);
            *max_execution_deadline = None;
            keep_or_set(context_ru, Some(ru_details));
            keep_or_set(context_exec, Some(exec_details));
            *txn_start_ts = None;
            keep_or_set(resource_group_tagger, Some(tagger));
            keep_or_set(pessimistic_lock_resource_group_tagger, Some(tagger));
            keep_or_set(commit_details, Some(&self.statement_commit_details));
            match (user_source, request_source_type.as_ref()) {
                (true, Some(current)) if current == source_type => {}
                (true, _) => *request_source_type = Some(source_type.clone()),
                (false, _) => *request_source_type = None,
            }
            *txn_priority = None;
            *resource_group_name = None;
            if keyspace_name != keyspace.name() {
                keyspace.name().clone_into(keyspace_name);
            }
            *context_shared_lock_upgrade = allow_shared_lock_upgrade;
            *write_runaway = None;
        });
    }

    /// Go `kv.WithInternalSourceType(ctx, source)` around an internal
    /// session's work: the source `setRequestSource` gives its statements.
    pub fn set_internal_request_source(&mut self, source: &str) {
        self.vars.request_source_type = std::borrow::Cow::Owned(source.to_owned());
        if let Some(process) = &self.process {
            process.set_request_source(source);
        }
    }

    /// Go `session.setRequestSource`: a user statement's requests carry its
    /// label (the prepared statement's, for an EXECUTE), on the session and
    /// on its open transaction; an internal session keeps the source its
    /// caller gave it.
    fn set_request_source(&mut self, stmt: &Stmt) {
        if self.vars.restricted_sql {
            return;
        }
        self.vars.request_source_type = std::borrow::Cow::Borrowed(stmt.label());
        let source = &self.vars.request_source_type;
        self.statement_kv_context.update(|context| context.request_source_type = Some(source.clone()));
    }

    /// Go `execdetails.ContextWithInitializedExecDetails` at the server's
    /// statement door (`clientConn.handleStmt`, `executePlanCacheStmt`): the
    /// statement's `RUDetails` exist before any of its storage work, so a
    /// pessimistic lock the server takes before the session runs the
    /// statement (Go `PointGetExecutor.getAndLock`'s fold) is charged and
    /// tagged as the statement's own. The statement's observation adopts
    /// these details when it starts.
    pub fn context_with_initialized_exec_details(&mut self, sql: &str) {
        self.context_with_initialized_exec_details_of(self.statement_source(sql.into()));
    }

    /// Like [`Self::context_with_initialized_exec_details`], for a prepared
    /// statement's PREPARE-time source (Go `PlanCacheStmt.NormalizedSQL` /
    /// `SQLDigest`), which serves as long as this client's encoding reads the
    /// text as it was sent.
    pub fn context_with_initialized_exec_details_with_source(&mut self, prepared: &Arc<tidb_sessionctx::StatementSource>) {
        let source = if *self.statement_text(&prepared.sql) == *prepared.text {
            Arc::clone(prepared)
        } else {
            self.statement_source(Arc::clone(&prepared.sql))
        };
        self.context_with_initialized_exec_details_of(source);
    }

    /// The source of `sql` as this session's client sent it.
    fn statement_source(&self, sql: Arc<str>) -> Arc<tidb_sessionctx::StatementSource> {
        let text: Arc<str> = match self.statement_text(&sql) {
            std::borrow::Cow::Borrowed(_) => Arc::clone(&sql),
            std::borrow::Cow::Owned(decoded) => decoded.into(),
        };
        let (normalized, digest) = self.statement_handles.recent_digests.borrow_mut().digest(&text);
        Arc::new(tidb_sessionctx::StatementSource { sql, text, normalized, digest })
    }

    fn context_with_initialized_exec_details_of(&mut self, source: Arc<tidb_sessionctx::StatementSource>) {
        if self.routed_statement_observation_depth != 0 {
            return;
        }
        // A caller that hands `ExecuteStmt` its own ctx, past no server door
        // (`ExecuteInternal(ctx, sql)`, Go testkit's `MustQueryWithContext`),
        // hands the details it carries too.
        let ctx = self.ctx_exec_details.take().unwrap_or_default();
        self.reset_stmt_trace_id(self.txn_statement_count.get());
        self.publish_kv_context(&ctx.ru_details, &ctx.exec_details, &source.normalized, &source.digest, None);
        self.pending_statement_exec_details = Some(PendingStatementExecDetails { source, ctx });
    }

    /// Go testkit `context.WithValue(ctx, util.ExecDetailsKey, details)` for
    /// the next statement this session runs.
    #[doc(hidden)]
    pub fn set_ctx_exec_details_for_test(&mut self, details: Arc<tikv_client::util::ExecDetails>) {
        self.ctx_exec_details =
            Some(crate::user_table::StatementCtxDetails { exec_details: details, ..Default::default() });
    }

    /// Go `executor.WithWriteRetryUsage` before the server's next attempt at
    /// the statement that failed: that attempt counts the work of this one.
    /// `same_ctx` is whether both run under one ctx, whose details the caller
    /// initialized once (`executePlanCacheStmt`).
    pub fn with_write_retry_usage(&mut self, same_ctx: bool) {
        let Some(attempt) = &self.statement_handles.spent_observation else {
            return;
        };
        let keys = self.statement_runaway.checker().and_then(|checker| checker.processed_keys()).unwrap_or(0);
        let write_retry_usage =
            Some(tidb_sessionctx::WriteRetryUsage { ru: Arc::clone(&attempt.ctx.ru_details), keys });
        self.ctx_exec_details = Some(if same_ctx {
            let ruv2_metrics = self.last_ruv2_metrics.clone();
            crate::user_table::StatementCtxDetails { ruv2_metrics, write_retry_usage, ..attempt.ctx.clone() }
        } else {
            crate::user_table::StatementCtxDetails { write_retry_usage, ..Default::default() }
        });
    }

    /// The end of the ctx [`Self::with_write_retry_usage`] made.
    pub fn clear_write_retry_usage(&mut self) {
        self.ctx_exec_details = None;
    }

    /// The details the running statement's ctx carries, for internal SQL
    /// run under that ctx.
    pub(crate) fn statement_ctx_details(&self) -> Option<crate::user_table::StatementCtxDetails> {
        self.statement_observation.as_ref().map(|observation| crate::user_table::StatementCtxDetails {
            exec_details: Arc::clone(&observation.exec_details),
            ru_details: Arc::clone(&observation.ru_details),
            ruv2_metrics: None,
            write_retry_usage: None,
        })
    }

    /// Go `ExecuteInternal(ctx, sql)`: the next statement charges the
    /// details its caller's ctx carries.
    pub(crate) fn enter_statement_ctx(&mut self, details: crate::user_table::StatementCtxDetails) {
        self.ctx_exec_details = Some(details);
    }

    /// The digest [`Self::context_with_initialized_exec_details`] computed for
    /// the statement about to run, so its process info reuses it.
    pub(crate) fn pending_statement_digest(&self, sql: &str) -> Option<Arc<str>> {
        self.pending_statement_exec_details
            .as_ref()
            .filter(|pending| &*pending.source.sql == sql)
            .map(|pending| Arc::clone(pending.source.digest.shared_str()))
    }

    /// The session's statement ctx values, shared with the transactions and
    /// snapshots its statements use; see [`tidb_kv::StatementKvContextCell`].
    #[must_use]
    pub fn statement_kv_context_cell(&self) -> tidb_kv::StatementKvContextCell {
        self.statement_kv_context.clone()
    }

    /// [`Self::statement_kv_context_cell`], lent.
    pub(crate) fn statement_kv_context_ref(&self) -> &tidb_kv::StatementKvContextCell {
        &self.statement_kv_context
    }

    // SQL-level EXECUTE and the retained body share a result lifecycle. Replace
    // attribution with the retained SQL while keeping the command's clock.
    pub(crate) fn retarget_prepared_statement_observation_with_digest(
        &mut self,
        sql: &str,
        prepared_normalized: &str,
        prepared_digest: &tidb_parser::Digest,
    ) {
        if self.routed_statement_observation_depth != 0
            && self
                .statement_observation
                .as_ref()
                .is_none_or(|observation| observation.label != "Execute")
        {
            return;
        }
        // The SQL `PREPARE` parsed this text with the scanner's default client
        // (Go `PrepareExec`, `needReset` false), whose `Text()` it is.
        let text = statement_text_in(sql, tidb_parser::ParserConfig::default().charset_client)
            .into_owned();
        if let Some(observation) = &mut self.statement_observation {
            let (normalized, digest) = if text == sql {
                (prepared_normalized.to_owned(), prepared_digest.clone())
            } else {
                normalize_statement_digest(&text)
            };
            if self.statement_normalized_sql.is_some() {
                self.statement_normalized_sql = Some(normalized.clone());
            }
            observation.source = Arc::new(tidb_sessionctx::StatementSource {
                sql: sql.into(),
                text: text.into(),
                normalized: normalized.into(),
                digest,
            });
            self.statement_runaway = Arc::new(self.statement_runaway.retarget(Arc::clone(&observation.source)));
            observation.label = std::borrow::Cow::Borrowed("");
            observation.prepared = true;
            if let Some(guard) = &self.process {
                guard.retarget_statement_digest(observation.source.digest.shared_str());
            }
        }
        self.publish_statement_kv_context();
        self.attach_and_register_top_sql_info();
    }

    pub(crate) fn observe_statement_node(&mut self, stmt: &Stmt, prepared: bool) {
        self.observe_statement_node_retained(stmt, prepared, None);
    }

    /// [`Self::observe_statement_node`]; `retained` is the statement PREPARE
    /// kept when `stmt` is it, whose binding text the summary normalizes
    /// when it asks (Go `LazyInfo`).
    pub(crate) fn observe_statement_node_retained(
        &mut self,
        stmt: &Stmt,
        prepared: bool,
        retained: Option<&Arc<Stmt>>,
    ) {
        self.set_request_source(stmt);
        if self.routed_statement_observation_depth != 0
            && self
                .statement_observation
                .as_ref()
                .is_none_or(|observation| !observation.label.is_empty())
        {
            return;
        }
        let ru_version = self.domain_ru_version();
        let mut started = false;
        if let Some(observation) = &mut self.statement_observation {
            started = observation.label.is_empty();
            if observation.label.is_empty()
                && stmt.label() != "Execute"
                && !matches!(stmt, Stmt::Dml(_) | Stmt::Query(_))
                // DO is planned, and begins, as the projection it is.
                && !matches!(stmt, Stmt::Admin(admin) if matches!(&**admin, tidb_ast::AdminStmt::Do(_)))
            {
                observe_control_statement_begin(
                    observation,
                    stmt,
                    &self.statement_stats,
                    self.vars.restricted_sql,
                    self.vars.user.as_deref(),
                    ru_version,
                );
            }
            observation.label = std::borrow::Cow::Borrowed(stmt.label());
            if matches!(&*observation.label, "ExplainSQL" | "ExplainAnalyzeSQL" | "Trace" | "CreateBinding") {
                let mut phases = observation.phases.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                phases.plans_another_statement = true;
                phases.set_tables(std::iter::empty());
            }
            if tidb_stmtsummary::v2::stmtsummary::enabled() {
                // Go reads these off the statement node when it records the
                // summary, after the node has been consumed.
                if !tidb_hint::extract_table_hints_from_stmt_node(stmt).0.is_empty() {
                    observation.original_table_hints = handled_table_hints(stmt);
                }
                // Go normalizes through `LazyInfo` only when the summary
                // starts a record for the digest, against the database
                // current then: a statement not retained is kept for it.
                let stmt = match retained {
                    Some(retained) if std::ptr::eq(retained.as_ref(), stmt) => Arc::clone(retained),
                    _ => Arc::new(stmt.clone()),
                };
                observation.binding = tidb_executor::exec_stmt_observation::StatementBinding::Deferred { stmt };
            }
            observation.prepared |= prepared;
            observation.plan_replayer_continues_capture_valid = observation.prepared
                || match stmt {
                    Stmt::Query(query) => matches!(&**query, tidb_ast::QueryStmt::Select(_)),
                    Stmt::Dml(dml) => matches!(
                        &**dml,
                        tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
                    ),
                    Stmt::Session(session) => matches!(&**session, tidb_ast::SessionStmt::Execute { .. }),
                    _ => false,
                };
            // Go's ExecuteStmt node records whatever it executes.
            observation.record_last_query = observation.prepared || records_last_query_info(stmt);
            observation.crucial = is_crucial_stmt(stmt);
            observation.select_kind_select = matches!(stmt, Stmt::Query(query)
                if matches!(&**query, tidb_ast::QueryStmt::Select(select)
                    if select.kind == tidb_ast::SelectStatementKind::Select));
            // Go `getSQLForProcessInfo`: the process list shows a sensitive
            // statement's secure text once its node is known.
            observation.secure_text = statement_secure_text(stmt, &observation.source.text);
            if observation.source.text.is_empty() {
                observation.text_when_empty_sql =
                    tidb_executor::exec_stmt_observation::restore_stmt_text_for_slow_log_when_empty_sql(stmt);
            }
            if let (Some(text), Some(process)) = (&observation.secure_text, &self.process) {
                process.redact_statement_info(text);
            }
        }
        if started {
            self.trace_stmt_start();
        }
    }

    pub(crate) fn finish_statement_observation(
        &mut self,
        result: &Result<StatementCompletion, DriverError>,
        reading_rows: bool,
    ) {
        if self.routed_statement_observation_depth != 0 {
            return;
        }
        let affected_rows = match result {
            Ok(StatementCompletion::Affected(rows)) => *rows,
            _ => 0,
        };
        let result_rows = match (result, &self.statement_observation) {
            // A query's plan returned what its reader took.
            (Ok(StatementCompletion::Rows(Some(rows))), Some(observation)) if observation.label == "Select" => {
                i64::try_from(*rows).unwrap_or(i64::MAX)
            }
            _ => self.result_rows_count(),
        };
        let failure = result
            .as_ref()
            .err()
            .map(|error| StatementFailure { after_execute_stmt: reading_rows, ..error.into() });
        self.publish_statement_observation(result.is_ok(), affected_rows, result_rows, failure);
    }

    /// Starts observation when durable completion belongs outside Session.
    pub fn begin_routed_statement_observation(&mut self, sql: &str, stmt: &Stmt) {
        self.begin_routed_statement_observation_retained(sql, stmt, None);
    }

    /// [`Self::begin_routed_statement_observation`]; `retained` is the
    /// statement PREPARE kept when `stmt` is it (see
    /// [`Self::observe_statement_node_retained`]).
    fn begin_routed_statement_observation_retained(&mut self, sql: &str, stmt: &Stmt, retained: Option<&Arc<Stmt>>) {
        self.begin_statement_observation(sql);
        // Go `inheritContextFromExecuteStmt`: an EXECUTE's body is prepared,
        // whichever protocol carried it.
        self.observe_statement_node_retained(stmt, self.binary_prepared_execution || self.in_prepare, retained);
        // The outer routed execution owns one LazyTxn.onStmtStart, including
        // transaction control and SET. Its inner executor only republishes.
        if self.routed_statement_observation_depth == 0 {
            // A binary EXECUTE opened its boundary before its plan-cache
            // lookup.
            if !self.context_of_stmt_reset {
                self.promote_plan_origin();
            }
            self.begin_process_plan_info();
            // Go `ResetContextOfStmt` classifies the statement an EXECUTE runs.
            self.routed_statement_kind = Some(crate::classify::statement_kind_of(self.execute_target(stmt)));
            if let Some(guard) = &self.process {
                let digest = self
                    .statement_observation
                    .as_ref()
                    .map(|o| o.source.digest.shared_str());
                guard.record_statement_started_with_digest(
                    &self.statement_text(sql),
                    digest,
                    self.server_status_2_str_static(),
                );
            }
        }
        self.routed_statement_observation_depth += 1;
    }

    fn begin_prepared_routed_statement_observation_retained(
        &mut self,
        sql: &str,
        stmt: &Stmt,
        retained: Option<&Arc<Stmt>>,
    ) {
        self.begin_routed_statement_observation_retained(sql, stmt, retained);
        if let Some(observation) = &mut self.statement_observation {
            observation.prepared = true;
        }
    }

    /// Starts the outer durable scope for a binary prepared write, with its
    /// PREPARE-time source.
    pub fn begin_prepared_routed_statement_observation_with_source(
        &mut self,
        source: &Arc<tidb_sessionctx::StatementSource>,
        stmt: &Stmt,
        retained: Option<&Arc<Stmt>>,
    ) {
        self.context_with_initialized_exec_details_with_source(source);
        self.begin_prepared_routed_statement_observation_retained(&source.sql, stmt, retained);
    }

    /// Publishes one routed completion through the same summary/counter owner.
    pub fn finish_routed_statement_observation(&mut self, succeeded: bool, affected_rows: u64) {
        self.finish_routed_statement_observation_with_error(succeeded, affected_rows, None);
    }

    /// [`Self::finish_routed_statement_observation`] with the failed
    /// statement's error, which Go logs and `recordLastQueryInfo` records.
    pub fn finish_routed_statement_observation_with_error(
        &mut self,
        succeeded: bool,
        affected_rows: u64,
        failure: Option<StatementFailure>,
    ) {
        if self.routed_statement_observation_depth == 0 {
            return;
        }
        self.routed_statement_observation_depth -= 1;
        if self.routed_statement_observation_depth == 0 {
            // Go `ResetContextOfStmt`: after SET, DDL or transaction control
            // the next `ROW_COUNT()` reads 0 (captured: after SET).
            if self.routed_statement_kind.take() == Some(crate::classify::StatementKind::Other)
                && !self.vars.in_set_session_states_stmt
            {
                self.vars.prev_row_count = 0;
            }
            self.finish_routed_statement_warnings(succeeded);
            // Go files the statement's error with its warnings after
            // `FinishExecuteStmt`.
            let error_row = self.warnings.pop_if(|row| {
                row.warning_level() == tidb_context::WarningLevel::Error
                    && failure.as_ref().is_some_and(|failure| failure.text.ends_with(row.message()))
            });
            self.publish_statement_observation(succeeded, affected_rows, self.result_rows_count(), failure);
            self.warnings.extend(error_row);
            self.mark_planless_statement(succeeded);
            self.refresh_process_status();
        }
    }


    fn publish_statement_observation(
        &mut self,
        succeeded: bool,
        affected_rows: u64,
        result_rows: i64,
        failure: Option<StatementFailure>,
    ) {
        // Go reads `StmtCtx.AffectedRows()`, where a failed statement keeps
        // the rows it counted before its error.
        let affected_rows = if succeeded { affected_rows } else { self.statement_affected_rows };
        self.publish_statement_observation_inner(succeeded, affected_rows, result_rows, failure);
        // Go `LazyInfo` renders the plan's encodings only while the
        // statement finishes (the summary, the slow log and the statement's
        // RU, just published), and the `ExecStmt` holding the plan goes with
        // it: what remains is the process row's plan (`SetProcessInfo`'s,
        // none for a binary EXECUTE). The statement's own references go now,
        // freed once the response is written, so they neither keep the
        // statement's context (and its cached slot) for two more statements
        // nor share a cached plan the next execution rebuilds in place (Go
        // `RebuildPlan4CachedPlan`), which would copy it.
        // The source goes now (the next statement resets its pooled context
        // in place only once no renderer shares it); the plan and runtime
        // statistics, possibly the last references to a tree, are freed
        // once the response is written.
        let (plan, runtime_stats) = {
            let mut cell = self
                .process_plan_info
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cell.plan_source = None;
            (cell.stmt_plan.take(), cell.stmt_runtime_stats_coll.take())
        };
        self.statement_handles.deferred_plans.push(plan);
        self.statement_handles.deferred_plans.push(runtime_stats);
    }

    fn publish_statement_observation_inner(
        &mut self,
        succeeded: bool,
        affected_rows: u64,
        result_rows: i64,
        failure: Option<StatementFailure>,
    ) {
        let detached = std::mem::take(&mut self.statement_detached);
        let Some(observation) = self.statement_observation.take() else {
            return;
        };
        let sql_digest = if observation.source.normalized.is_empty() { "" } else { observation.source.digest.as_str() };
        self.trace_stmt_finish(sql_digest, &observation.label, succeeded, failure.as_ref().map(|failure| failure.text.as_str()));
        self.publish_observation_records(&observation, detached, succeeded, affected_rows, result_rows, failure);
        // The statement is over: its privilege check's slot lets go of its
        // phases, and the next statement resets them in place once nothing
        // else holds them (Go resets its cached `StmtCtx`).
        *self
            .privilege_extras
            .statement_phases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.release_statement_hooks_phases();
        // The statement's RU v2 metrics stay the session's last ones (moved,
        // not counted: the observation ends here).
        self.last_ruv2_metrics = Some(observation.ruv2_metrics);
        self.statement_handles.spent_observation = Some(crate::SpentObservation {
            phases: observation.phases,
            cop_stats: observation.cop_stats,
            ctx: crate::user_table::StatementCtxDetails {
                exec_details: observation.exec_details,
                ru_details: observation.ru_details,
                ruv2_metrics: None,
                write_retry_usage: None,
            },
        });
    }

    /// The last statement's database labels (Go `metricsutil.GetDBNames`)
    /// and details (Go `StmtCtx.GetExecDetails`), which its connection
    /// records with the command.
    pub fn with_statement_metrics(
        &self,
        observe: &mut dyn FnMut(tidb_metrics::metricsutil::DbNames<'_>, Option<&tidb_execdetails::exec_details::ExecDetails>),
    ) {
        let record_db_label = tidb_config::config_tree::config::get_global_config().status.record_db_label;
        use tidb_executor::sessionctx::SessionContext as _;
        let mut labels = |phases: Option<&tidb_executor::exec_stmt_observation::StatementPhases>, details: Option<&_>| {
            let tables = phases.into_iter().flat_map(|phases| phases.tables.iter().map(|table| table.db.as_str()));
            observe(
                tidb_metrics::metricsutil::get_db_names(record_db_label, tables, &self.session_vars().current_db),
                details,
            );
        };
        let Some(spent) = &self.statement_handles.spent_observation else {
            return labels(None, None);
        };
        let phases = spent.phases.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        spent.cop_stats.with_exec_details(|details| labels(Some(&phases), details));
    }

    fn publish_observation_records(
        &mut self,
        observation: &StatementObservation,
        detached: bool,
        succeeded: bool,
        affected_rows: u64,
        result_rows: i64,
        failure: Option<StatementFailure>,
    ) {
        if self.session_extensions.has_stmt_event_listeners() {
            self.extension_statement = Some(crate::extension::StatementFacts::from_observation(
                observation,
                self.prepared_params.as_deref().unwrap_or_default(),
                affected_rows,
            ));
        }
        // Go `doCommit`: `StmtCtx.MergeExecDetails(nil, commitDetail)` once
        // the commit (with its retries) returned.
        if let Some(commit_details) = self
            .statement_commit_details
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            observation.cop_stats.merge_owned_commit_details(commit_details);
        }
        if let Some(details) = self.statement_kv_context.take_lock_details() {
            // Go `StmtCtx.MergeLockKeysExecDetails` and
            // `MergeSharedLockKeysExecDetails`.
            observation.cop_stats.merge_lock_keys_exec_details(details.exclusive);
            observation.cop_stats.merge_shared_lock_keys_exec_details(details.shared);
        }
        observation.cop_stats.with_exec_details(|details| match details {
            Some(details) => {
                tidb_executor::exec_stmt_observation::ExecStmtObservation::register_commit_runtime_stats(self, details)
            }
            None => tidb_executor::exec_stmt_observation::ExecStmtObservation::register_commit_runtime_stats(
                self,
                &tidb_execdetails::exec_details::ExecDetails::default(),
            ),
        });
        // Go observes compiled statements, not a parser failure without an AST.
        if observation.label.is_empty() {
            return;
        }
        // Go `finishStmt` -> `autoCommitAfterStmt`: a statement that
        // succeeded outside a transaction ends with `CommitTxn`, unless it
        // already committed one itself.
        if succeeded && !self.statement_committed_txn && !self.in_transaction() {
            self.set_txn_isolation_level_one_shot_state_for_next_txn();
        }
        // Go `execStmtResult.TryDetach` runs `finishStmt` alone: the abandoned
        // record set's `Close` never reaches `FinishExecuteStmt`, so a detached
        // statement is not summarized, slow-logged or counted.
        if detached {
            self.count_resource_group_query();
            return;
        }
        let mut phases = observation
            .phases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let duration_compile = std::mem::take(&mut self.statement_handles.duration_compile);
        if !phases.compile_measured {
            phases.compile = duration_compile;
        }
        // Go GetTotalCostDuration includes parsing before ExecuteStmt.
        let elapsed = observation.started.elapsed() + phases.parse_before_start;
        // Go `ExecuteStmt` returns a failed `Compile`'s error before there is
        // an `ExecStmt` to finish.
        if !succeeded
            && (self.statement_handles.compile_failed || !phases.compile_finished && !phases.execution_started)
        {
            self.statement_handles.compile_failed = true;
            self.statement_stats.clear_ru_exec_context();
            drop(phases);
            if let Some(failure) = &failure {
                self.log_compile_failure(&observation.source.text, failure);
            }
            return;
        }
        self.count_resource_group_query();
        let compiled = phases.compile_finished || phases.execution_started;
        tidb_executor::exec_stmt_observation::FinishExecuteStmt::finish_execute_stmt(
            self,
            observation,
            &mut phases,
            elapsed,
            succeeded,
            affected_rows,
            result_rows,
            failure.as_ref().map(|failure| failure.text.clone()),
        );
        drop(phases);
        // Go `runStmt`'s `logStmt`, which only a compiled statement reaches.
        if compiled {
            self.log_stmt(observation);
        }
        if let Some(failure) = &failure {
            self.log_run_failure(failure);
        }
    }
}

/// The slow-log, general-log and last-query-info halves of Go
/// `ExecStmt.FinishExecuteStmt` (`pkg/executor/adapter.go`) and of
/// `session.logStmt` (`pkg/session/session.go`).
impl Session {


    /// Go `parser.Normalize(sql, EnableRedactLog)` then
    /// `executor.FormatSQL(sql).String()`: the statement text the connection's
    /// dispatch-failure log carries (`getLastStmtInConn` for `COM_QUERY` /
    /// `COM_STMT_PREPARE`).
    #[must_use]
    pub fn dispatch_failure_sql(&self, sql: &str) -> String {
        self.format_sql(&tidb_parser::normalize(sql, self.redact_mode()))
    }

    /// Go `getLastStmtInConn.PProfLabel`'s statement text: a query's
    /// `parser.Normalize(executor.FormatSQL(sql).String(),
    /// errors.RedactLogEnable)` -- `RedactLogEnable` is pingcap/errors'
    /// constant `"ON"`, so the literals are always replaced -- a prepared
    /// statement's `executor.FormatSQL(text).String()`.
    #[must_use]
    pub fn pprof_label_sql(&self, sql: &str, prepared: bool) -> String {
        let sql = self.format_sql(sql);
        if prepared {
            return sql;
        }
        tidb_parser::normalize(&sql, tidb_parser::RedactMode::Enabled)
    }

    /// Go `executor.FormatSQL`.
    #[must_use]
    pub fn format_sql(&self, sql: &str) -> String {
        tidb_variable::slow_log::format_sql(sql, self.query_log_max_len())
    }

    /// The session's part of the connection's function of this name: the
    /// prepared text normalized, plus the execution's arguments unless
    /// redaction is fully on.
    #[must_use]
    pub fn prepared_stmt_2_string(&self, sql: &str) -> String {
        let mode = self.redact_log_mode();
        let mut text = tidb_parser::normalize(sql, self.redact_mode());
        if mode != "ON" {
            text.push_str(&tidb_redact::string_cow(
                &mode,
                self.plan_cache_params_string(),
            ));
        }
        text
    }

    /// Go `SessionVars.GetReadableTxnMode`: `@@tidb_txn_mode`, `OPTIMISTIC`
    /// when empty.
    #[must_use]
    pub fn get_readable_txn_mode(&self) -> String {
        // Go `TxnMode` holds the upper-cased value, `ast.Optimistic` when empty.
        self.vars.txn_mode().as_str().to_ascii_uppercase()
    }

    /// The `timestamp` of the dispatch-failure log: `TxnCtx.StartTS`.
    #[must_use]
    pub fn dispatch_failure_timestamp(&self) -> u64 {
        self.txn_start_and_for_update_ts().0
    }

    /// Go `errStrForLog`: with log redaction on, a parse error is replaced by
    /// a fixed sentence because its text may carry secrets; otherwise the
    /// error's `Error()` text. (Go appends the stack for every error but
    /// `ErrKeyExists` / `ErrParse` / `ErrTableNotExists`; this tier has no
    /// error stacks to append.)
    #[must_use]
    pub fn err_str_for_log(
        &self,
        error_string: &str,
        identity: Option<tidb_terror::TerrorIdentity>,
    ) -> String {
        if self.redact_log_mode() != "OFF"
            && identity == Some(tidb_parser::parser_errors::ERR_PARSE.identity())
        {
            return "fail to parse SQL, and must redact the whole error when enable log redaction"
                .to_owned();
        }
        error_string.to_owned()
    }








    /// Go `handlePessimisticLockError` replaces the statement's error before
    /// `recordLastQueryInfo` reads it: the storage error a lock raised is the
    /// statement owner's to consume, and what is recorded is the lock's
    /// outcome. This tier recorded the storage error already, so the owner
    /// rewrites the recorded `error` once it knows the outcome.
    pub(crate) fn rerecord_last_query_error(&mut self, error: &str) {
        let info = &mut self.vars.last_query_info;
        if !info.err_msg.is_empty() {
            info.err_msg = error.to_owned();
        }
    }


    /// Go `session.logStmt`: a crucial statement goes to the background log
    /// as `CRUCIAL OPERATION`; any other goes to the general log
    /// (`logGeneralQuery`) while `tidb_general_log` is on.
    fn log_stmt(&self, observation: &StatementObservation) {
        if observation.crucial {
            let schema_version = self.cluster_schema_version_now();
            let mut fields = vec![
                tidb_log::Field::new("conn", tidb_log::Value::U64(self.connection_id())),
                tidb_log::Field::new("schemaVersion", tidb_log::Value::I64(schema_version)),
            ];
            if let Some(secure_text) = &observation.secure_text {
                fields.push(tidb_log::Field::new(
                    "secure text",
                    tidb_log::Value::Str(secure_text.clone()),
                ));
            } else {
                fields.push(tidb_log::Field::new(
                    "cur_db",
                    tidb_log::Value::Str(self.vars.current_db.clone()),
                ));
                // Go `logStmt`: `zap.String("sql", stmt.Text())`.
                fields.push(tidb_log::Field::new(
                    "sql",
                    tidb_log::Value::Str(observation.source.text.to_string()),
                ));
            }
            fields.push(tidb_log::Field::new("user", tidb_log::Value::Str(self.session_user_for_log())));
            tidb_logutil::bg_logger().info("CRUCIAL OPERATION", &fields);
            return;
        }
        self.log_general_query(observation);
    }

    /// Go `logGeneralQuery`: one `GENERAL_LOG` entry per user statement.
    fn log_general_query(&self, observation: &StatementObservation) {
        // Go `vardef.ProcessGeneralLog.Load()`.
        if !tidb_vardef::PROCESS_GENERAL_LOG.load(std::sync::atomic::Ordering::SeqCst) || self.vars.restricted_sql
        {
            return;
        }
        let schema_version = self.cluster_schema_version_now();
        let mut query = tidb_variable::slow_log::query_replacer(&self.text_to_log(observation, false));
        let mode = self.redact_log_mode();
        if mode != "ON" {
            query.push_str(&tidb_redact::string_cow(
                &mode,
                self.plan_cache_params_string(),
            ));
        }
        let (start_ts, for_update_ts) = self.txn_start_and_for_update_ts();
        let txn_mode = self.get_readable_txn_mode();
        let fields = [
            tidb_log::Field::new("conn", tidb_log::Value::U64(self.connection_id())),
            tidb_log::Field::new(
                "session_alias",
                tidb_log::Value::Str(
                    self.vars
                        .session_alias().to_owned(),
                ),
            ),
            tidb_log::Field::new(
                "user",
                tidb_log::Value::Str(self.vars.user.as_deref().map(|user| user.login_string()).unwrap_or_default()),
            ),
            tidb_log::Field::new("schemaVersion", tidb_log::Value::I64(schema_version)),
            tidb_log::Field::new("txnStartTS", tidb_log::Value::U64(start_ts)),
            tidb_log::Field::new("forUpdateTS", tidb_log::Value::U64(for_update_ts)),
            tidb_log::Field::new(
                "isReadConsistency",
                tidb_log::Value::Bool(self.is_read_committed()),
            ),
            tidb_log::Field::new("currentDB", tidb_log::Value::Str(self.vars.current_db.clone())),
            tidb_log::Field::new(
                "isPessimistic",
                tidb_log::Value::Bool(self.txn_mode() == Some(SessionTxnMode::Pessimistic)),
            ),
            tidb_log::Field::new(
                "sessionTxnMode",
                tidb_log::Value::Str(if txn_mode.is_empty() {
                    "OPTIMISTIC".to_owned()
                } else {
                    txn_mode
                }),
            ),
            tidb_log::Field::new("sql", tidb_log::Value::Str(query)),
        ];
        // Go adds the statement's original bytes, `strconv.Quote`d, when they
        // differ from its `Text()` (a literal spelled in hex, a decoded
        // client charset).
        let mut fields = fields.to_vec();
        let origin = tidb_hack::raw_bytes::str_to_bytes(&observation.source.sql);
        if *origin != *observation.source.text.as_bytes() {
            fields.push(tidb_log::Field::new(
                "originText",
                tidb_log::Value::Str(tidb_go_strconv::quote_bytes(&origin)),
            ));
        }
        tidb_logutil::general_logger().info("GENERAL_LOG", &fields);
    }
}


/// Go `observeStmtBeginForTopProfiling` for a statement that plans nothing
/// (`BEGIN`, `COMMIT`, `SET`): a plan with no digest or normalized text.
#[inline(never)]
fn observe_control_statement_begin(
    observation: &StatementObservation,
    stmt: &Stmt,
    stats: &Arc<tidb_topsql_stmtstats::StatementStats>,
    restricted_sql: bool,
    user: Option<&tidb_parser::auth::UserIdentity>,
    ru_version: tidb_pd_client::rm_client::RuVersion,
) {
    let mut phases = observation
        .phases
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    tidb_executor::exec_stmt_observation::observe_stmt_begin_for_top_profiling(
        tidb_topsql_state::top_profiling_enabled(),
        stats,
        &observation.kv_exec_counter,
        &observation.source.normalized,
        &observation.source.digest,
        restricted_sql,
        phases.sql_registered,
        &tidb_executor::exec_stmt_observation::TopProfilingPlan {
            // SET is the administrative fast plan in Go's IsFastPlan.
            is_fast_plan: matches!(stmt, Stmt::Session(session)
                if matches!(&**session, tidb_ast::SessionStmt::Set(_))),
            normalized_plan: Arc::default(),
            plan_digest: Arc::default(),
        },
        &observation.ru_details,
        user,
        ru_version,
    );
    phases.execution_started = true;
    phases.executor.executor_ready(tidb_goruntime::time::Instant::now());
}

/// The table hints of a statement that has some, after Go `QBHintHandler`
/// handled its query blocks'.
#[cold]
#[inline(never)]
fn handled_table_hints(stmt: &Stmt) -> Vec<tidb_ast::Hint> {
    let mut handled = stmt.clone();
    let _ = tidb_hint::QBHintHandler::build(&mut handled);
    tidb_hint::extract_table_hints_from_stmt_node(&handled).0
}

/// Go `recordLastQueryInfo`'s node test: `*ast.ShowStmt` other than `SHOW
/// SESSION_STATES`, `*ast.ExecuteStmt`, or an `ast.DMLNode` (SELECT, set
/// operations, INSERT/REPLACE, UPDATE, DELETE, LOAD DATA, IMPORT INTO, CALL,
/// non-transactional DML, DISTRIBUTE TABLE and SPLIT REGION).
fn records_last_query_info(stmt: &Stmt) -> bool {
    match stmt {
        Stmt::Query(_) | Stmt::Dml(_) => true,
        Stmt::Session(session) => matches!(&**session, tidb_ast::SessionStmt::Execute { .. }),
        Stmt::Admin(admin) => match &**admin {
            tidb_ast::AdminStmt::SplitRegion(_) => true,
            tidb_ast::AdminStmt::Show(show) => show.tp != tidb_ast::ShowStmtType::SessionStates,
            _ => false,
        },
        Stmt::Ddl(_) => false,
    }
}

/// Go `logStmt`'s crucial statements: index changes other than hypothetical
/// ones, and the account, privilege, binding, BRIE and schema statements.
fn is_crucial_stmt(stmt: &Stmt) -> bool {
    match stmt {
        Stmt::Ddl(ddl) => match &**ddl {
            tidb_ast::DdlStmt::DropIndex(drop) => !drop.is_hypo,
            tidb_ast::DdlStmt::CreateIndex(create) => {
                create.options.index_type != Some(tidb_ast::IndexType::HYPO)
            }
            tidb_ast::DdlStmt::AlterTable(_)
            | tidb_ast::DdlStmt::AlterDatabase { .. }
            | tidb_ast::DdlStmt::CreateDatabase { .. }
            | tidb_ast::DdlStmt::CreateTable(_)
            | tidb_ast::DdlStmt::DropDatabase { .. }
            | tidb_ast::DdlStmt::DropTable(_)
            | tidb_ast::DdlStmt::DropView { .. }
            | tidb_ast::DdlStmt::RenameTable(_)
            | tidb_ast::DdlStmt::TruncateTable(_) => true,
            _ => false,
        },
        Stmt::Session(session) => matches!(&**session, tidb_ast::SessionStmt::SetPassword(_)),
        Stmt::Admin(admin) => matches!(
            &**admin,
            tidb_ast::AdminStmt::CreateUser { .. }
                | tidb_ast::AdminStmt::DropUser { .. }
                | tidb_ast::AdminStmt::AlterUser(_)
                | tidb_ast::AdminStmt::RenameUser { .. }
                | tidb_ast::AdminStmt::Grant(_)
                | tidb_ast::AdminStmt::Revoke(_)
                | tidb_ast::AdminStmt::CreateBinding(_)
                | tidb_ast::AdminStmt::DropBinding(_)
                | tidb_ast::AdminStmt::SetBinding(_)
                | tidb_ast::AdminStmt::Brie(_)
        ),
        Stmt::Query(_) | Stmt::Dml(_) => false,
    }
}


/// The bytes of a digest held as its lowercase hex text (Go
/// `parser.Digest.Bytes` of `Digest.String`); empty for no digest.
use tidb_executor::exec_stmt_observation::decode_hex_digest;

/// Go `ast.SensitiveStmtNode.SecureText` for the statements that implement
/// it; `None` for every other statement, whose text is safe to show.
fn statement_secure_text(stmt: &Stmt, sql: &str) -> Option<String> {
    // Go `GrantStmt.SecureText` / `GrantRoleStmt.SecureText`: the statement
    // text cut before its first `identified`.
    let cut_identified = || {
        // Searched in the text itself: lower-casing it can change its length.
        const WORD: &[u8] = b"identified";
        match sql.as_bytes().windows(WORD.len()).position(|text| text.eq_ignore_ascii_case(WORD)) {
            Some(index) if index > 0 => sql[..index].to_owned(),
            _ => sql.to_owned(),
        }
    };
    match stmt {
        Stmt::Ddl(_) => None,
        Stmt::Session(session) => match session.as_ref() {
            tidb_ast::SessionStmt::SetPassword(set_password) => Some(set_password.secure_text()),
            tidb_ast::SessionStmt::Set(set) => Some(set.secure_text()),
            _ => None,
        },
        Stmt::Admin(admin) => match admin.as_ref() {
            tidb_ast::AdminStmt::CreateUser { users, .. } => {
                Some(tidb_ast::create_user_secure_text(users))
            }
            tidb_ast::AdminStmt::AlterUser(alter) => Some(alter.secure_text()),
            tidb_ast::AdminStmt::Grant(_) | tidb_ast::AdminStmt::GrantRole(_) => {
                Some(cut_identified())
            }
            tidb_ast::AdminStmt::Brie(brie) => Some(brie.secure_text()),
            tidb_ast::AdminStmt::Traffic(traffic) => Some(traffic.secure_text()),
            _ => None,
        },
        Stmt::Dml(dml) => match dml.as_ref() {
            tidb_ast::DmlStmt::ImportInto(import) => Some(import.secure_text()),
            _ => None,
        },
        Stmt::Query(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `GrantStmt.SecureText` cuts the text before `identified`. A letter
    /// whose lower case has another length (`İ`, `Ⱥ`) before it must not move
    /// the cut into the password or off a character.
    #[test]
    fn a_grants_secure_text_never_holds_the_password() {
        for name in ["u", "\u{130}\u{130}\u{130}", "\u{23a}\u{23a}\u{23a}\u{23a}\u{23a}\u{23a}\u{23a}\u{23a}", "\u{212a}\u{212a}\u{4e2d}"] {
            let head = format!("grant select on *.* to '{name}'@'%' ");
            let sql = format!("{head}IDENTIFIED by 'pass\u{4e2d}word'");
            let stmt = tidb_parser::parse(&sql).unwrap();
            assert_eq!(statement_secure_text(&stmt, &sql).as_deref(), Some(head.as_str()));
        }
    }

    /// Go `ExecRetryTime = TimeTotal - DurationParse - DurationCompile -
    /// time.Since(retryStartTime)`: the failed attempts' share of the
    /// statement, and zero for a statement that never retried.
    #[test]
    fn exec_retry_time_is_the_failed_attempts_share() {
        let mut phases = StatementPhases {
            parse: Duration::from_millis(1),
            compile: Duration::from_millis(2),
            ..StatementPhases::default()
        };
        assert_eq!(
            phases.exec_retry_time(Duration::from_secs(1)),
            Duration::ZERO
        );
        phases.exec_retry_count = 2;
        phases.retry_start = Some(tidb_goruntime::time::Instant::now());
        let retry = phases.exec_retry_time(Duration::from_millis(100));
        // The last attempt began just now, so nearly all of the 97ms left
        // after parsing and compiling belongs to the failed attempts.
        assert!(retry <= Duration::from_millis(97), "{retry:?}");
        assert!(retry >= Duration::from_millis(90), "{retry:?}");
        // A clock that ran past the total saturates at zero.
        assert_eq!(
            phases.exec_retry_time(Duration::from_millis(2)),
            Duration::ZERO
        );
    }
}

/// Go `ExecStmt`'s `sctx`, as the statement's observation reads it.
impl tidb_executor::exec_stmt_observation::ExecStmtObservation for Session {
    /// Go `ExecStmt.FinishExecuteStmt`: use the session's store codec, not global identity.
    fn observed_keyspace_id(&self) -> u32 {
        if tidb_keyspace::is_keyspace_name_empty(self.keyspace_context().name()) {
            0
        } else {
            self.store_keyspace_id
        }
    }

    fn observed_keyspace_name(&self) -> std::borrow::Cow<'_, str> {
        match &self.keyspace {
            Some(keyspace) => std::borrow::Cow::Borrowed(keyspace.name()),
            None => std::borrow::Cow::Owned(self.keyspace_context().name().to_owned()),
        }
    }

    fn observed_connection_id(&self) -> u64 {
        self.connection_id()
    }

    fn write_slow_log_hint(&self) -> bool {
        self.stmt_hints.write_slow_log
    }

    fn statement_mem_max(&self) -> i64 {
        self.session_memory.session_tracker().max_consumed()
    }

    fn statement_mem_arbitration(&self) -> f64 {
        self.statement_result_authority.borrow().as_ref().map_or(0.0, |authority| {
            authority.statement_memory().stmt_tracker().mem_arbitration().as_secs_f64()
        })
    }

    fn statement_disk_max(&self) -> i64 {
        self.session_memory.session_disk_tracker().max_consumed()
    }

    fn session_phase_durations(&self) -> &tidb_variable::phase_durations::SessionPhaseDurations {
        &self.phase_durations
    }

    fn observed_resource_group(&self) -> String {
        self.active_resource_group.clone()
    }

    fn observed_ru_version(&self) -> tidb_pd_client::rm_client::RuVersion {
        self.domain_ru_version()
    }

    fn observed_resource_group_str(&self) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(self.active_resource_group.as_str())
    }

    fn wait_lock_lease_time(&self) -> std::time::Duration {
        Session::wait_lock_lease_time(self)
    }

    fn statement_ended_txn_start_ts(&self) -> Option<u64> {
        self.statement_ended_txn_start_ts
    }

    fn statement_began_txn(&self) -> bool {
        self.statement_began_txn
    }

    /// Go `TxnCtx.StartTS` and `TxnCtx.GetForUpdateTS()`: the for-update
    /// timestamp when it is newer than the start, else the start.
    fn txn_start_and_for_update_ts(&self) -> (u64, u64) {
        let start_ts = match u64::try_from(self.vars.current_tso.value()).unwrap_or(0) {
            0 => self.statement_txn_start_ts,
            start_ts => start_ts,
        };
        let for_update_ts = u64::try_from(self.current_for_update_ts.value()).unwrap_or(0);
        (start_ts, for_update_ts.max(start_ts))
    }

    fn slow_log_warnings(&self) -> Vec<tidb_variable::slow_log::JSONSQLWarnForSlowLog> {
        let reported = self.warnings.iter().map(|warning| (warning, false));
        let extra = self.statement_handles.extra_warnings.iter().map(|warning| (warning, true));
        reported
            .chain(extra)
            .map(|(warning, is_extra)| tidb_variable::slow_log::JSONSQLWarnForSlowLog {
                level: warning.level.to_string(),
                message: warning.message().to_owned(),
                is_extra,
            })
            .collect()
    }

    fn statement_warning_count(&self) -> usize {
        self.warnings.len()
    }

    fn sql_tidb_cpu_time(&self) -> i64 {
        self.sql_cpu_usages.get_cpu_usages().tidb_cpu_time
    }

    fn plan_cache_unqualified(&self) -> String {
        self.statement_plan_cache_unqualified
            .read()
            .clone()
    }

    fn sql_tikv_cpu_time(&self) -> i64 {
        self.sql_cpu_usages.get_cpu_usages().tikv_cpu_time
    }

    fn connection_attributes(&self) -> &std::collections::BTreeMap<String, String> {
        &self.connection_attributes
    }

    fn prepared_params(&self) -> Option<&[Datum]> {
        self.prepared_params.as_deref()
    }

    fn statement_vars(&self) -> Arc<tidb_executor::stmt_ctx_build::StatementVarSnapshot> {
        tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_var_snapshot(self)
    }

    fn previous_summary_statement(
        &mut self,
    ) -> &mut Option<Arc<tidb_executor::exec_stmt_observation::StatementLogText>> {
        &mut self.previous_summary_statement
    }

    fn prepared_params_shared(&self) -> Option<Arc<[Datum]>> {
        self.prepared_params.clone()
    }

    fn summary_user(&self) -> String {
        self.current_identity()
            .map_or("", |(user, _)| user)
            .to_owned()
    }

    fn summary_user_str(&self) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(self.current_identity().map_or("", |(user, _)| user))
    }

    fn process_plan_info_cell(&self) -> &Arc<tidb_goruntime::sync::Mutex<tidb_stmtctx::ProcessPlanInfo>> {
        &self.process_plan_info
    }
}

#[cfg(test)]
mod plan_cell_lifetime_tests {
    /// A dropped session frees its process-plan cell. The statement hooks
    /// (phase observer, Top SQL registration, KV resource-group taggers) hold
    /// it weakly: the plan context kept for deferred plan rendering carries
    /// those hooks, and a strong capture made cell -> plan -> context -> hook
    /// -> cell a cycle that leaked one catalog image and its planner views per
    /// dropped session (the binding reload opens one every lease).
    #[test]
    fn a_dropped_session_frees_its_process_plan_cell() {
        use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
        let mut session = crate::Session::new();
        session.run("create table plan_cell (a int, b int)").unwrap();
        session.run("select a from plan_cell where b > 1 order by a").unwrap();
        let cell = std::sync::Arc::downgrade(session.process_plan_info_cell());
        drop(session);
        assert!(cell.upgrade().is_none(), "the dropped session's plan cell is still referenced");
    }
}

impl tidb_executor::exec_stmt_observation::FinishExecuteStmt for Session {
    fn statement_stats(&self) -> &Arc<tidb_topsql_stmtstats::StatementStats> {
        &self.statement_stats
    }

    fn statement_ru_session_facts(&self) -> tidb_executor::exec_stmt_observation::StatementRuSessionFacts {
        tidb_executor::exec_stmt_observation::StatementRuSessionFacts {
            root_eof: self.stmt_ctx_shared.statement_ru_root_eof(),
            found_in_plan_cache: self.vars.found_in_plan_cache,
            restricted_sql: self.vars.restricted_sql,
            // Go's `ServerStatusCursorExists`: the server's cursor fetches
            // carry it on the connection, which this session does not see;
            // a cursor statement here is never a finished one.
            cursor_exists: false,
            read_only_or_select: self.statement_read_only || self.statement_in_select,
            connection_id: self.connection_id(),
        }
    }
}


/// One statement's observation hooks ([`Session::statement_hooks`]).
pub(crate) struct SessionStatementHooks {
    /// The statement's phases; `None` once the statement has ended and its
    /// hooks wait for the next statement, so the session alone holds the
    /// spent phases and resets them in place.
    phases: Option<Arc<tidb_goruntime::sync::Mutex<tidb_executor::exec_stmt_observation::StatementPhases>>>,
    stats: Arc<tidb_topsql_stmtstats::StatementStats>,
    kv_exec_counter: tidb_topsql_stmtstats::KvExecCounterHandle,
    plan: std::sync::Weak<tidb_goruntime::sync::Mutex<tidb_stmtctx::ProcessPlanInfo>>,
    source: Arc<tidb_sessionctx::StatementSource>,
    restricted_sql: bool,
    statement_started: tidb_goruntime::time::Instant,
    ru_details: Arc<tikv_client::RuDetails>,
    user: Option<Arc<tidb_parser::auth::UserIdentity>>,
    ru_version: tidb_pd_client::rm_client::RuVersion,
    process: Option<tidb_sessmgr::StatementStateUpdater>,
    autocommit: bool,
    in_trans_after_build: crate::txn::InTransAfterBuild,
    /// The once-only latch of [`Self::register_top_profiling`].
    top_profiling_registered: std::sync::atomic::AtomicBool,
}

impl tidb_sessionctx::StatementHooks for SessionStatementHooks {
    fn phase(&self, phase: tidb_sessionctx::StatementPhase) {
        let Some(phases) = &self.phases else {
            return;
        };
        let mut phases = phases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match phase {
            tidb_sessionctx::StatementPhase::PlanReady => {
                let now = tidb_goruntime::time::Instant::now();
                phases.executor.start_build(now);
                if phases.compile_finished {
                    return;
                }
                phases.compile_finished = true;
                phases.compile_measured = true;
                phases.compile = match phases.compile_started {
                    Some(started) => now.duration_since(started),
                    // Retained prepared plans bypass the compile wrapper.
                    None => self
                        .statement_started
                        .elapsed()
                        .saturating_sub(phases.parse.saturating_sub(phases.parse_before_start)),
                };
                return;
            }
            tidb_sessionctx::StatementPhase::ExecutorReady => {
                phases.executor.executor_ready(tidb_goruntime::time::Instant::now());
                if phases.execution_started {
                    return;
                }
                phases.execution_started = true;
                // External pre-lock and EXPLAIN paths may execute before
                // a physical plan-ready notification. Do not fabricate a
                // compile duration from work that has already executed.
                phases.compile_finished = true;
                if let Some(update_state) = &self.process {
                    update_state.update(crate::txn::server_status_2_str_static(
                        self.in_trans_after_build.get(),
                        self.autocommit,
                    ));
                }
            }
        }
        // Go `observeStmtBeginForTopProfiling`.
        let Some(plan) = self.plan.upgrade() else {
            return;
        };
        // Read once: the plan text is copied only when Top Profiling
        // reads it, and a fast plan reads nothing with it off.
        let top_profiling = tidb_topsql_state::top_profiling_enabled();
        let plan = {
            let plan = plan.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if plan.is_fast_plan && !top_profiling {
                return;
            }
            tidb_executor::exec_stmt_observation::TopProfilingPlan {
                is_fast_plan: plan.is_fast_plan,
                normalized_plan: if top_profiling { Arc::clone(&plan.facts().normalized_plan) } else { tidb_hack::shared::empty_str() },
                plan_digest: Arc::clone(&plan.facts().plan_digest),
            }
        };
        tidb_executor::exec_stmt_observation::observe_stmt_begin_for_top_profiling(
            top_profiling,
            &self.stats,
            &self.kv_exec_counter,
            &self.source.normalized,
            &self.source.digest,
            self.restricted_sql,
            phases.sql_registered,
            &plan,
            &self.ru_details,
            self.user.as_deref(),
            self.ru_version,
        );
    }

    /// Go `RegisterSQLAndPlanInExecForTopProfiling`: the statement's
    /// executors register its SQL and plan with Top SQL once, when Top
    /// profiling is on as they run (so a statement that began before Top SQL
    /// was enabled still names its text).
    fn register_top_profiling(&self) {
        if !tidb_topsql_state::top_profiling_enabled()
            || self
                .top_profiling_registered
                .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        tidb_topsql::register_sql(
            &self.source.normalized,
            (!self.source.normalized.is_empty()).then_some(&self.source.digest),
            self.restricted_sql,
        );
        let Some(plan) = self.plan.upgrade() else {
            return;
        };
        let (normalized_plan, plan_digest) = {
            let plan = plan.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (plan.facts().normalized_plan.clone(), plan.facts().plan_digest.clone())
        };
        if !normalized_plan.is_empty() {
            tidb_topsql::register_plan(
                &normalized_plan,
                Some(&tidb_parser::Digest::new(decode_hex_digest(&plan_digest))),
            );
        }
    }
}


/// One statement's resource-group tags ([`tidb_kv::StatementTagger`]): its
/// keyspace, SQL digest and plan digest.
pub(crate) struct SessionStatementTagger {
    /// The session's keyspace (Go `GetKeyspaceNameBytesBySettings`), which a
    /// multi-keyspace node does not share between its tenants.
    keyspace: Arc<tidb_keyspace::KeyspaceContext>,
    /// Go `StatementContext.SQLDigest`: none for a statement with no
    /// normalized text.
    sql_digest: Option<tidb_parser::Digest>,
    /// Go `StatementContext.GetPlanDigest`: empty until the plan is
    /// published. Held weakly: the session owns its plan cell, and the tagger
    /// lives in the KV context its transactions and plan contexts share.
    plan: Option<std::sync::Weak<Mutex<tidb_stmtctx::ProcessPlanInfo>>>,
}

impl SessionStatementTagger {
    /// The plan digest's bytes, decoded into `buf`: every tagged request
    /// reads them, none keeps them.
    fn plan_digest(&self, buf: &mut [u8; 64]) -> usize {
        self.plan.as_ref().and_then(std::sync::Weak::upgrade).map_or(0, |plan| {
            let plan = plan.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            tidb_goruntime::go_hex::decode_prefix(buf, &*plan.facts().plan_digest)
        })
    }
}

impl tidb_kv::StatementTagger for SessionStatementTagger {
    fn tag_builder(&self) -> tidb_kv::ResourceGroupTagBuilder {
        let mut tagger = tidb_kv::ResourceGroupTagBuilder::new(self.keyspace.name_bytes());
        let mut digest = [0u8; 64];
        let len = self.plan_digest(&mut digest);
        tagger.set_plan_digest(&digest[..len]);
        if let Some(sql_digest) = &self.sql_digest {
            tagger.set_sql_digest(sql_digest.as_bytes());
        }
        tagger
    }

    fn pessimistic_lock_tag(&self, key: &[u8]) -> Vec<u8> {
        let Some(sql_digest) = &self.sql_digest else {
            return Vec::new();
        };
        let mut tagger = tidb_kv::ResourceGroupTagBuilder::new(self.keyspace.name_bytes());
        let mut digest = [0u8; 64];
        let len = self.plan_digest(&mut digest);
        tagger.set_plan_digest(&digest[..len]).set_sql_digest(sql_digest.as_bytes());
        tagger.encode_tag_with_key(key)
    }
}

/// Sets `slot` to `value`, keeping the handle it holds when it is the same
/// one.
/// `slot` pointing at `value`, its count untouched when it already does.
fn keep_arc<T: ?Sized>(slot: &mut Arc<T>, value: &Arc<T>) {
    if !Arc::ptr_eq(slot, value) {
        *slot = Arc::clone(value);
    }
}

fn keep_or_set<T: ?Sized>(slot: &mut Option<Arc<T>>, value: Option<&Arc<T>>) {
    match (slot.as_ref(), value) {
        (Some(current), Some(value)) if Arc::ptr_eq(current, value) => {}
        _ => *slot = value.map(Arc::clone),
    }
}

/// Whether every byte is printable ASCII (`0x20..0x7F`). Each 16-byte block
/// is checked without a branch per byte, so the check vectorizes: a
/// statement's text is scanned several times per statement.
fn is_printable_ascii(bytes: &[u8]) -> bool {
    let printable = |byte: u8| byte.wrapping_sub(0x20) < 0x5F;
    let mut blocks = bytes.chunks_exact(16);
    for block in &mut blocks {
        if !block.iter().fold(true, |all, &byte| all & printable(byte)) {
            return false;
        }
    }
    blocks.remainder().iter().all(|&byte| printable(byte))
}

#[cfg(test)]
mod printable_ascii_tests {
    #[test]
    fn printable_ascii_is_0x20_through_0x7e() {
        for byte in 0..=u8::MAX {
            let expected = (0x20..0x7F).contains(&byte);
            for len in [1, 15, 16, 17, 40] {
                for at in [0, len - 1] {
                    let mut text = vec![b'a'; len];
                    text[at] = byte;
                    assert_eq!(super::is_printable_ascii(&text), expected, "byte {byte:#x} at {at} of {len}");
                }
            }
        }
        assert!(super::is_printable_ascii(b""));
    }
}

/// The node's runaway manager as one session holds it: the per-statement
/// deriver clones this handle (a line the session owns), and the checker
/// is derived through the node's manager.
struct SessionRunawayManager(Arc<tidb_resourcegroup_runaway::Manager>);

impl tidb_kv::RunawayCheckerDeriver for SessionRunawayManager {
    fn derive_checker(
        &self,
        resource_group_name: &str,
        original_sql: &str,
        sql_digest: &str,
        plan_digest: &str,
        start_time: std::time::SystemTime,
    ) -> Option<Arc<dyn tidb_kv::RunawayChecker>> {
        tidb_kv::RunawayCheckerDeriver::derive_checker(
            &*self.0,
            resource_group_name,
            original_sql,
            sql_digest,
            plan_digest,
            start_time,
        )
    }

    fn derive_write_checker(
        &self,
        resource_group_name: &str,
        original_sql: &str,
        normalized_sql: &str,
        sql_digest: &str,
        plan_digest: &str,
        start_time: std::time::SystemTime,
        buffered: bool,
    ) -> Option<Arc<dyn tidb_kv::DmlRunawayChecker>> {
        tidb_kv::RunawayCheckerDeriver::derive_write_checker(
            &*self.0,
            resource_group_name,
            original_sql,
            normalized_sql,
            sql_digest,
            plan_digest,
            start_time,
            buffered,
        )
    }
}
