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

//! Go `ddl/job_worker.go`: one transition of a job, and the step that a job
//! and the sub-jobs of a multi-schema change share.

use super::add_index::{AddIndexReorg, ReorgOutcome};
use super::step_savepoint::{resolve_step_outcome, restore_job, RunStepResult, StepFinishAction, StepOutcome};
use super::*;
use crate::job_txn::StepSession;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// What Go's `runOneJobStep` reads from its `*worker` and `*jobContext`.
#[derive(Clone, Copy)]
pub(super) struct JobContext<'a> {
    /// Go `jobCtx.infoCache`'s schema at the step's version.
    pub(super) catalog: &'a SessionExtendedInfoSchema,
    /// Go `jobCtx.metaMut.StartTS`.
    pub(super) start_ts: u64,
    /// The reorganizations this step waited for before it runs again.
    pub(super) reorg_outcomes: &'a [ReorgOutcome],
    pub(super) worker: &'a DdlStepWorker,
    /// Go `loadGlobalVars(vardef.TiDBDDLErrorCountLimit)`.
    pub(super) load_error_count_limit: &'a dyn Fn() -> i64,
    /// Go `jobCtx.inInnerRunOneJobStep`: the step is a sub-job's.
    pub(super) in_inner_run_one_job_step: bool,
    /// When the step began.
    pub(super) started: std::time::Instant,
}

/// What [`run_one_job_step`] leaves: the writes Go's step makes in its
/// transaction, and Go's `runStepResult`.
pub(super) struct OneJobStep {
    pub(super) write: DdlWrite,
    /// The reorganization the step waits for; the step runs again after it.
    pub(super) reorg: Option<AddIndexReorg>,
    pub(super) res: RunStepResult,
}

impl OneJobStep {
    /// A step that wrote nothing.
    fn unwritten(job: &Job, update_raw_args: bool, err: Option<DdlPlanError>) -> Self {
        Self::written(super::job_control_step(job), update_raw_args, err)
    }

    fn written(step: PersistedDdlActionStep, update_raw_args: bool, err: Option<DdlPlanError>) -> Self {
        Self {
            res: RunStepResult { ver: step.write.schema_version, update_raw_args, panicked: false, err, outcome: None },
            write: step.write,
            reorg: step.reorg,
        }
    }
}

/// The step's session (Go `w.sess`) from the worker's pool and the step's
/// buffer.
fn step_session(worker: &DdlStepWorker) -> StepSession {
    StepSession {
        keyspace: worker.keyspace,
        pool: std::sync::Arc::clone(&worker.sess_pool),
        buffer: worker.step_buffer.clone(),
        sql: std::sync::Arc::clone(&worker.step_sql),
        start_mode: worker.start_mode,
        step_ctx: std::sync::Arc::clone(&worker.step_ctx),
        schema_ver: std::sync::Arc::clone(&worker.schema_ver),
        seq_allocator: std::sync::Arc::clone(&worker.seq_allocator),
        check_owner: std::sync::Arc::clone(&worker.check_owner),
    }
}

/// Runs `handler` in the step's transaction over `snapshot`. What it writes
/// through its `meta.Mutator` leads the step's mutations; a failed handler
/// leaves none (Go's `transitOneJobStep` discards them).
fn run_in_job_txn(
    snapshot: &mut dyn MetaSnapshot,
    ctx: &JobContext<'_>,
    handler: impl FnOnce(&mut JobTxn<'_>) -> Result<PersistedDdlActionStep, DdlPlanError>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut txn = JobTxn::new(snapshot, ctx.start_ts, step_session(ctx.worker))
        .with_region_store(ctx.worker.region_store.clone());
    let mut step = handler(&mut txn)?;
    let mut mutations = txn.into_mutations()?;
    mutations.append(&mut step.write.mutations);
    step.write.mutations = mutations;
    Ok(step)
}

/// Go `worker.runOneJobStep`: one step of a job, or of a sub-job as its proxy
/// job, under its own recover.
pub(super) fn run_one_job_step(
    snapshot: &mut dyn MetaSnapshot,
    active: &mut ActiveDdlJob,
    ctx: &JobContext<'_>,
) -> OneJobStep {
    let take_outcome =
        || ctx.worker.step_ctx.step_outcome.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
    let prev_step_outcome = take_outcome();
    let entry_state = active.job.state;
    let previous_schema_version = active.job.last_schema_version;
    let mut step = recover(|| run_recoverable_job_step(snapshot, active, ctx)).unwrap_or_else(|()| {
        // An interrupted step has no completed write set.
        active.job.last_schema_version = previous_schema_version;
        // A sub-job's panic is its step's result, and the parent job counts it.
        if !ctx.in_inner_run_one_job_step {
            count_for_panic(&mut active.job, entry_state, ctx.load_error_count_limit);
        }
        let mut step = OneJobStep::unwritten(&active.job, false, None);
        step.res.panicked = true;
        step
    });
    step.res.outcome = take_outcome();
    *ctx.worker.step_ctx.step_outcome.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = prev_step_outcome;
    if step.reorg.is_none() {
        let result = if step.res.err.is_some() { "err" } else { "ok" };
        tidb_metrics::ddl::observe_ddl_worker_operation(
            "run_one_step",
            &active.job.type_.to_string(),
            result,
            ctx.started,
        );
    }
    step
}

/// The part of Go's `runOneJobStep` under its recover.
fn run_recoverable_job_step(
    snapshot: &mut dyn MetaSnapshot,
    active: &mut ActiveDdlJob,
    ctx: &JobContext<'_>,
) -> OneJobStep {
    // Mock for run ddl job panic.
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob");
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", &mut ());
    if active.job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
        // A step that runs again after its reorganization logged itself when
        // it began.
        if ctx.reorg_outcomes.is_empty() {
            job_logger(active.job.id)
                .info("run one job step", &[tidb_log::Field::string("job", active.job.to_string())]);
        }
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", &mut ());
    }
    if active.job.real_start_ts == 0 {
        active.job.real_start_ts = ctx.start_ts;
    }

    if active.job.is_cancelling() {
        job_logger(active.job.id)
            .debug("cancel DDL job", &[tidb_log::Field::string("job", active.job.to_string())]);
        let (step, err) = convert_job_2_rollback_job(snapshot, active, ctx);
        // The rollback logic of a job turned to its rollback may change its
        // arguments, so the caller persists the new ones.
        return OneJobStep::written(step, active.job.is_rollingback(), err);
    }

    let (is_runnable, err) = process_job_pausing_request(&mut active.job);
    if !is_runnable {
        if !ctx.in_inner_run_one_job_step {
            *ctx.worker.step_ctx.step_outcome.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some(StepOutcome {
                    discard_writes: true,
                    restore_entry_job: false,
                    panicked: false,
                    finish: StepFinishAction::UpdateJob,
                    schema_ver: 0,
                    update_raw_args: false,
                    err: err.clone(),
                    apply_job_delta: None,
                });
        }
        return OneJobStep::unwritten(&active.job, false, err);
    }

    if !active.job.is_rollingback() {
        active.job.state = JobState::RUNNING;
        if active.job.check_schema_read_only {
            let job = active.job.clone();
            let checked = run_in_job_txn(snapshot, ctx, |txn| {
                schema::check_schema_read_only_before_job(txn, ctx.catalog, &job)?;
                Ok(super::job_control_step(&job))
            });
            if let Err(error) = checked {
                if error.mysql_error_code() == Some(tidb_errno::errcode::ErrSchemaInReadOnlyMode) {
                    active.job.state = JobState::CANCELLED;
                }
                let err = count_for_error(&mut active.job, error, ctx.load_error_count_limit);
                return OneJobStep::unwritten(&active.job, false, err);
            }
            active.job.check_schema_read_only = false;
        }
        // Go `jobCtx.shouldPollDDLJob()`: Go starts the checker of a cancelled
        // job here; this port starts it around a reorganization
        // (`run_add_index_reorg`), the only work it interrupts.
        if !ctx.in_inner_run_one_job_step {
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforePollDDLJob", &mut ());
        }
    }

    let prev_state = active.job.state;
    if tidb_traceevent::is_enabled(tidb_tracing::TraceCategory::DDL_JOB) {
        tidb_traceevent::trace_client_event(
            &tikv_client::trace::current_trace_context(),
            tidb_tracing::TraceCategory::DDL_JOB,
            "runDDLJob callback",
            vec![tidb_log::Field::new("ActionType", tidb_log::Value::Str(active.job.type_.to_string()))],
        );
    }
    let delivered = (STEP_PD_WRITES.with(std::cell::Cell::get) == StepPdWrites::Refuse)
        .then(|| active.job.clone());
    let result = run_in_job_txn(snapshot, ctx, |txn| action_spec::run_step(txn, active, ctx));
    if let (Some(job), Err(error)) = (delivered, &result) {
        if is_multi_keyspace_refusal(error) {
            active.job = job;
            active.job.state = JobState::CANCELLING;
        }
    }
    let (step, err) = split_error(result, &active.job);
    if step.reorg.is_some() {
        return OneJobStep::written(step, false, None);
    }
    active.job.last_schema_version = step.write.diff.version;

    // A job that turned from running to rolling back may have changed its
    // arguments; otherwise the action says whether it did.
    let update_raw_args = step.update_raw_args || (prev_state == JobState::RUNNING && active.job.is_rollingback());
    // Save errors in job if any, so that others can know errors happened.
    let err = err.and_then(|error| count_for_error(&mut active.job, error, ctx.load_error_count_limit));
    OneJobStep::written(step, update_raw_args, err)
}

/// A step's writes and its error: a rollback conversion returns both.
fn split_error(
    step: Result<PersistedDdlActionStep, DdlPlanError>,
    job: &Job,
) -> (PersistedDdlActionStep, Option<DdlPlanError>) {
    match step {
        Ok(mut step) => {
            let error = step.run_error.take();
            (step, error)
        }
        Err(error) => (super::job_control_step(job), Some(error)),
    }
}

/// Go `worker.processJobPausingRequest`: whether the job goes on, and the
/// error of one that does not.
fn process_job_pausing_request(job: &mut Job) -> (bool, Option<DdlPlanError>) {
    if job.is_paused() {
        job_logger(job.id).debug("paused DDL job ", &[tidb_log::Field::string("job", job.to_string())]);
        let error = tidb_dbterror::ERR_PAUSED_DDL_JOB.gen_with_stack_by_args(&[job.id.into()]);
        return (false, Some(error.into()));
    }
    if job.is_pausing() {
        job_logger(job.id).debug("pausing DDL job ", &[tidb_log::Field::string("job", job.to_string())]);
        job.state = JobState::PAUSED;
        return (false, None);
    }
    (true, None)
}

/// Go `convertJob2RollbackJob` (`rollingback.go`).
fn convert_job_2_rollback_job(
    snapshot: &mut dyn MetaSnapshot,
    active: &mut ActiveDdlJob,
    ctx: &JobContext<'_>,
) -> (PersistedDdlActionStep, Option<DdlPlanError>) {
    let (step, err) = split_error(
        run_in_job_txn(snapshot, ctx, |txn| action_spec::run_cancel_step(txn, active, ctx)),
        &active.job,
    );
    let Some(error) = err else { return (step, None) };
    let job = &mut active.job;
    if job.error.is_none() {
        job.error = Some(GoShared::new(error.to_job_error()));
    }
    job.error_count += 1;
    let logger = job_logger(job.id);
    if error.equal(&tidb_dbterror::ERR_CANCELLED_DDL_JOB) {
        // The job is normally cancelled.
        let original = job.error.as_ref().unwrap().read().clone();
        if !tidb_dbterror::ERR_CANCELLED_DDL_JOB.equal(Some(&original)) {
            // generate retains a source identity and also preserves old Rust
            // history without an RFC code; synthesizing class zero invents one.
            job.error = Some(GoShared::new(
                original.generate(format!("DDL job rollback, error msg: {}", original.message())),
            ));
        }
    } else {
        // Once this meets an error, the job cannot be set rolling back, since
        // its state and arguments may not be correctly overwritten. It runs
        // again in the cancelling state, so its error count is checked here.
        let limit = (ctx.load_error_count_limit)();
        // Once the read-only flag was published, recovery must finish before
        // the job can enter a terminal state, even after repeated failures.
        if job.error_count > limit && !rollingback::needs_schema_read_only_rollback(job) {
            logger.warn(
                "rollback DDL job error count exceed the limit, cancelled it now",
                &[tidb_log::Field::new("errorCountLimit", tidb_log::Value::I64(limit))],
            );
            job.error = Some(GoShared::new(unknown_ddl_job_error(format!(
                "rollback DDL job error count exceed the limit {limit}, cancelled it now"
            ))));
            job.state = JobState::CANCELLED;
        }
    }
    let fields = [tidb_log::Field::string("job", job.to_string()), tidb_logutil::zap_error(&error)];
    if matches!(job.state, JobState::ROLLINGBACK | JobState::CANCELLED) {
        logger.info("the DDL job is cancelled normally", &fields);
        // If job is cancelled, we shouldn't return an error.
        return (step, None);
    }
    logger.error("run DDL job failed", &fields);
    (step, Some(error))
}

/// Go `worker.countForError`: the job carries the error; a cancelled job
/// returns none.
fn count_for_error(job: &mut Job, error: DdlPlanError, load_limit: &dyn Fn() -> i64) -> Option<DdlPlanError> {
    job.error = Some(GoShared::new(error.to_job_error()));
    // Refresh lock contention is an expected wait for an already-started MLog
    // ADD COLUMN, including its multi-schema parent.
    if add_column::is_mlog_add_column_refresh_lock_wait(job, &error) {
        return Some(error);
    }
    job.error_count += 1;

    let logger = job_logger(job.id);
    // If job is cancelled, we shouldn't return an error and shouldn't load
    // DDL variables.
    if job.is_cancelled() {
        logger.info("DDL job is cancelled normally", &[tidb_logutil::zap_error(&error)]);
        return None;
    }
    logger.warn("run DDL job error", &[tidb_logutil::zap_error(&error)]);
    let limit = load_limit();
    // Check error limit to avoid falling into an infinite loop.
    if job.error_count > limit && job.is_running() && job.is_rollbackable() {
        logger.warn(
            "DDL job error count exceed the limit, cancelling it now",
            &[tidb_log::Field::new("errorCountLimit", tidb_log::Value::I64(limit))],
        );
        job.state = JobState::CANCELLING;
    }
    Some(error)
}

/// Go `worker.countForPanic`: below the limit the job keeps its earlier error
/// (or none), and counts every panic once.
///
/// A job whose rollback is already saved goes on rolling back, so that one
/// panic does not leave a half-made schema object behind. A step that only
/// turned the job to its rollback in memory returns to its entry, and the job
/// is cancelled again.
pub(super) fn count_for_panic(job: &mut Job, entry_state: JobState, load_limit: &dyn Fn() -> i64) {
    job.state =
        if entry_state == JobState::ROLLINGBACK { JobState::ROLLINGBACK } else { JobState::CANCELLING };
    job.error_count += 1;
    let limit = load_limit();
    if job.error_count > limit && !rollingback::needs_schema_read_only_rollback(job) {
        let message = format!("panic in handling DDL logic and error count beyond the limitation {limit}, cancelled");
        job_logger(job.id).warn(&message, &[]);
        job.error = Some(GoShared::new(unknown_ddl_job_error(message)));
        job.state = JobState::CANCELLED;
    }
}

/// Go `tidbutil.Recover(metrics.LabelDDLWorker, fmt.Sprintf("%s runOneJobStep",
/// w), ...)`. Rust runs jobs on no numbered worker, so `funcInfo` names the
/// step without Go's `worker N, tp T` prefix.
///
/// Only the step's action is recoverable here: transaction setup, queue and
/// history I/O and the commit are their caller's. An action's writes are
/// staged until its complete result returns, and unwinding drops its guards,
/// which is why asserting unwind safety for the borrowed snapshot is sound.
fn recover<T>(action: impl FnOnce() -> T) -> Result<T, ()> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(action))
        .map_err(|panic| tidb_util::misc::recover("ddl-worker", "runOneJobStep", panic))
}

/// Go `*worker` with the job it runs, for one transition: `transitOneJobStep`
/// and the methods it calls.
struct Worker<'a, S> {
    snapshot: &'a mut S,
    active: ActiveDdlJob,
    start_ts: u64,
    schema_state: &'a DdlJobSchemaState,
    session: StepSession,
    load_error_count_limit: &'a dyn Fn() -> i64,
}

/// Go `worker.transitOneJobStep`: recover the selected schema barrier,
/// execute one action, then move a completed job to history after
/// synchronization. A restarted owner supplies a fresh schema state and
/// recovers the barrier.
///
/// # Errors
///
/// What keeps the step from being saved; an action's own error is in the plan.
pub fn transit_one_job_step<S: MetaSnapshot>(
    snapshot: &mut S,
    start_ts: u64,
    schema_state: &DdlJobSchemaState,
    load_error_count_limit: &dyn Fn() -> i64,
) -> Result<PersistedDdlJobPlan, DdlPlanError> {
    let delivered_job = schema_state.delivered_job.job.as_ref().expect("delivered job");
    // The schema from `jobCtx.infoCache` at the step's version. The handlers
    // read the job's own objects through `jobCtx.metaMut`, and others through
    // Go's V2 lookups, so the step runs against the cached image itself rather
    // than a materialized copy.
    let catalog = match &schema_state.info_cache {
        Some(cache) => cache.load_with_ts(snapshot, cache.capacity())?,
        None => std::sync::Arc::new(load_info_schema(snapshot)?),
    };
    let active = ActiveDdlJob::from_job(delivered_job.read().clone());
    let session = step_session(&schema_state.worker);
    let mut worker = Worker { snapshot, active, start_ts, schema_state, session, load_error_count_limit };
    let plan = worker.transit_one_job_step(&catalog);
    *delivered_job.write() = worker.active.job;
    plan
}

impl<S: MetaSnapshot> Worker<'_, S> {
    fn transit_one_job_step(&mut self, catalog: &SessionExtendedInfoSchema) -> Result<PersistedDdlJobPlan, DdlPlanError> {
        let schema_state = self.schema_state;
        self.check_job_meta_unchanged()?;
        self.prepare_txn();

        if matches!(self.active.job.state, JobState::DONE | JobState::ROLLBACK_DONE | JobState::CANCELLED) {
            if self.active.job.state == JobState::DONE {
                match self.active.job.type_ {
                    ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER => {
                        materialized_view::cleanup_mview_out_of_place_cutover_after_commit(
                            &self.active.job,
                            &self.session,
                            self.start_ts,
                        );
                    }
                    ActionType::ACTION_ALTER_TABLE_AFFINITY => {
                        alter_table::cleanup_alter_table_affinity_groups_after_commit(
                            &self.session.keyspace,
                            &mut self.active.job,
                        );
                    }
                    _ => {}
                }
                crate::ddl_affinity::cleanup_retired_affinity_groups_for_mixed_cluster(
                    &self.session.keyspace,
                    &mut self.active.job,
                );
                self.active.job.state = JobState::SYNCED;
            }
            // Inject the failpoint to prevent the progress of index creation.
            let mut stuck = Ok(());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/create-index-stuck-before-ddlhistory", |val| {
                if self.active.job.type_ == ActionType::ACTION_ADD_INDEX {
                    stuck = add_index::stuck_until_sig_file(&val);
                }
            });
            stuck?;
            return self.finish_ddl_job(true);
        }
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", &mut self.active.job);

        let entry_job_bytes = self.capture_step_savepoint()?;
        schema_state.step_panicked.store(false, std::sync::atomic::Ordering::Relaxed);
        let was_paused = self.active.job.is_paused();
        // Set the PD policy around the full step, including rollback and
        // sub-jobs. run_one_job_step catches a panic before we restore it.
        let multi = tidb_keyspace::is_multi_keyspace_mode();
        let cancelling = self.active.job.is_cancelling();
        let can_cancel = !cancelling && !self.active.job.is_rollingback() && self.active.job.is_rollbackable();
        let policy = match (multi, can_cancel) {
            (false, _) => StepPdWrites::Allow,
            (true, true) => StepPdWrites::Refuse,
            (true, false) => StepPdWrites::Skip,
        };
        let previous = STEP_PD_WRITES.with(|cell| cell.replace(policy));
        let mut step = run_one_job_step(
            self.snapshot,
            &mut self.active,
            &JobContext {
                catalog,
                start_ts: self.start_ts,
                reorg_outcomes: &schema_state.reorg,
                worker: &schema_state.worker,
                load_error_count_limit: self.load_error_count_limit,
                in_inner_run_one_job_step: false,
                started: schema_state.step_started,
            },
        );
        STEP_PD_WRITES.with(|cell| cell.set(previous));
        if let Some(reorg) = step.reorg {
            return Ok(PersistedDdlJobPlan::Reorg(reorg));
        }
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", &mut self.active.job);
        if was_paused {
            // Go saves the unchanged job and its scheduler takes it up again;
            // this owner releases its worker until the job is resumed.
            return Ok(PersistedDdlJobPlan::Paused);
        }
        if schema_state.step_kv_context.is_some() {
            let id = schema_state.worker.sess_pool.keyspace_id();
            if let Some(reason) = crate::real_tikv_ddl::external_delivery::refusal(self.snapshot, id, &step.write) {
                // Never commit the step's statements when its PD journal
                // has no baseline. Cancel from the delivered job.
                if !cancelling && !self.active.job.is_rollingback() {
                    self.active.job = restore_job(&entry_job_bytes, &self.active.job, None, false, None)?;
                    self.active.job.state = JobState::RUNNING;
                }
                let refusal = DdlPlanError::Encode(reason);
                step.res.outcome = Some(step_savepoint::discard_step_outcome(Some(refusal.clone()), None));
                step.res.err = count_for_error(&mut self.active.job, refusal, &|| 0);
            }
        }
        let outcome = resolve_step_outcome(&self.active.job, step.res);
        self.apply_step_outcome(step.write, &entry_job_bytes, outcome)
    }

    /// Go `worker.checkJobMetaUnchanged`: compare the exact bytes on `w.sess`,
    /// but execute the delivered object, never a decoded transaction row.
    fn check_job_meta_unchanged(&self) -> Result<(), DdlPlanError> {
        let sql = format!("select job_meta from mysql.tidb_ddl_job where job_id = {}", self.active.job.id);
        let rows =
            self.session.execute(self.start_ts, &sql, "get-job-by-id", &[]).map_err(DdlPlanError::from_mysql_error)?;
        let bytes = rows
            .first()
            .and_then(|row| row.first())
            .ok_or_else(|| DdlPlanError::Encode("not found".to_owned()))?;
        if bytes.go_bytes() != self.schema_state.delivered_job.bytes.snapshot() {
            return Err(DdlPlanError::Encode("job meta changed by others".to_owned()));
        }
        Ok(())
    }

    /// Go `worker.prepareTxn`: every step, finishing ones included, runs under
    /// the job's SQL, request source and resource group.
    fn prepare_txn(&self) {
        let job = &self.active.job;
        let job_key = self.schema_state.worker.job_key(job.id);
        crate::job_ctx::attach_top_profiling_info(job_key, &job.query.to_utf8_lossy_go());
        let Some(step_kv_context) = &self.schema_state.step_kv_context else { return };
        let source_type = crate::job_ctx::set_ddl_source_for_diagnosis(job_key, job.type_);
        step_kv_context.publish(tidb_kv::StatementKvContext {
            resource_group_tagger: crate::job_ctx::get_resource_group_tagger_for_top_sql(
                job_key,
                self.schema_state.keyspace.as_ref(),
            ),
            request_source_type: Some(source_type.into()),
            resource_group_name: Some(crate::job_ctx::job_resource_group_name(
                job_key,
                job.reorg_meta.as_ref().map(|meta| meta.read().resource_group_name.to_utf8_lossy_go()).as_deref(),
            )),
            ..tidb_kv::StatementKvContext::default()
        });
    }

    /// Go `captureStepSavepoint`: the immutable entry job bytes, the durable
    /// ones when the job came from storage.
    fn capture_step_savepoint(&self) -> Result<Vec<u8>, DdlPlanError> {
        let bytes = self.schema_state.delivered_job.bytes.snapshot();
        // In tests, failpoint hooks such as beforeRunOneJobStep may mutate the
        // job in place (for example rewriting RawArgs to simulate an older DDL
        // owner) without rewriting its bytes. Re-encoding captures that
        // effective entry baseline.
        if bytes.is_empty() || tidb_intest::in_test() {
            return self
                .active
                .job
                .clone()
                .encode(false)
                .map_err(|error| DdlPlanError::Encode(error.to_string()));
        }
        Ok(bytes)
    }

    /// Go `worker.applyStepOutcome`.
    fn apply_step_outcome(
        &mut self,
        mut write: DdlWrite,
        entry_job_bytes: &[u8],
        outcome: StepOutcome,
    ) -> Result<PersistedDdlJobPlan, DdlPlanError> {
        self.schema_state.step_panicked.store(outcome.panicked, std::sync::atomic::Ordering::Relaxed);
        if outcome.discard_writes {
            write = self.discard_writes();
        }
        let mut update_raw_args = outcome.update_raw_args;
        if outcome.restore_entry_job {
            self.active.job = restore_job(
                entry_job_bytes,
                &self.active.job,
                outcome.err.as_ref(),
                outcome.panicked,
                outcome.apply_job_delta,
            )?;
            // Restored baseline jobs only carry RawArgs, so updating or
            // recovering must not serialize nil args over RawArgs.
            update_raw_args = false;
        }
        if outcome.discard_writes {
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint",
                &mut self.active.job,
            );
        }
        match outcome.finish {
            StepFinishAction::FinalizeJob => {
                if self.active.job.is_cancelled() {
                    // The PD groups go before the cancellation commits; if the
                    // commit fails, the job runs again and repeats this
                    // idempotent cleanup.
                    self.delete_affinity_groups_of_cancelled_job(None);
                }
                self.finish_ddl_job(!outcome.restore_entry_job)
            }
            StepFinishAction::UpdateJob => self.commit_active_job_step(write, update_raw_args, outcome.err),
        }
    }

    /// Go `stepSavepoint.discardWrites`.
    fn discard_writes(&self) -> DdlWrite {
        self.schema_state.worker.step_buffer.restore(self.schema_state.worker.step_start);
        job_only_write(self.active.job.id, Vec::new())
    }

    /// Go `deleteAffinityGroupsOfCancelledJob` for the worker's job, or for
    /// the one that holds its original arguments.
    fn delete_affinity_groups_of_cancelled_job(&mut self, cleanup_job: Option<Job>) {
        let mut txn = JobTxn::new(self.snapshot, self.start_ts, step_session(&self.schema_state.worker));
        let mut cleanup_job = cleanup_job;
        rollingback::delete_affinity_groups_of_cancelled_job(
            &mut txn,
            cleanup_job.as_mut().unwrap_or(&mut self.active.job),
        );
    }

    /// Go `worker.commitActiveJobStep`, up to its commit.
    fn commit_active_job_step(
        &mut self,
        mut write: DdlWrite,
        update_raw_args: bool,
        run_job_err: Option<DdlPlanError>,
    ) -> Result<PersistedDdlJobPlan, DdlPlanError> {
        let raw_args_before_update = matches!(
            self.active.job.type_,
            ActionType::ACTION_TRUNCATE_TABLE | ActionType::ACTION_TRUNCATE_TABLE_PARTITION
        )
        .then(|| self.active.job.raw_args.clone());
        let mut update_err = self.update_ddl_job(update_raw_args).err();
        tidb_failpoint::inject_call_ref::<AfterUpdateJobToTable>(
            "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable",
            |f| f(&self.active.job, &mut update_err),
        );
        if let Some(error) = update_err {
            return self.handle_update_job_error(raw_args_before_update, error, update_raw_args);
        }
        // Go `registerMDLInfo`. Only a new diff publishes a schema version;
        // cancellation is not a publication of whatever catalog version
        // happened to be read.
        write.schema_version = write.diff.version;
        if write.schema_version != 0 {
            write.mdl_info_update = self.schema_state.mdl_info_update(&self.active.job);
        }
        Ok(PersistedDdlJobPlan::Step(PersistedDdlJobStep {
            job: Box::new(self.active.job.clone()),
            write,
            terminal: false,
            run_error: run_job_err,
            error_count: self.active.job.error_count,
        }))
    }

    /// Go `worker.updateDDLJob`.
    fn update_ddl_job(&mut self, update_raw_args: bool) -> Result<(), DdlPlanError> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockErrEntrySizeTooLarge").is_some_and(|val| val.bool())
        {
            return Err(DdlPlanError::Source(tidb_kv::kv_errors::ERR_ENTRY_TOO_LARGE.clone()));
        }
        let job = &mut self.active.job;
        if !update_raw_args {
            job_logger(job.id).info(
                "meet something wrong before update DDL job, shouldn't update raw args",
                &[tidb_log::Field::string("job", job.to_string())],
            );
        }
        let se = self.session.sess(self.start_ts).map_err(DdlPlanError::from_mysql_error)?;
        crate::ddl_job_scheduler::update_ddl_job_2_table(&se, job, update_raw_args)
            .map_err(DdlPlanError::from_mysql_error)
    }

    /// Go `worker.handleUpdateJobError`: a job too large to save is cancelled,
    /// its step discarded, and moved to history with that error.
    fn handle_update_job_error(
        &mut self,
        raw_args_before_update: Option<Option<tidb_model::PersistedRawJson>>,
        error: DdlPlanError,
        update_raw_args: bool,
    ) -> Result<PersistedDdlJobPlan, DdlPlanError> {
        if !error.equal(&tidb_kv::kv_errors::ERR_ENTRY_TOO_LARGE) {
            return Err(error);
        }
        job_logger(self.active.job.id).warn(
            "update DDL job failed",
            &[tidb_log::Field::string("job", self.active.job.to_string()), tidb_logutil::zap_error(&error)],
        );
        self.discard_writes();
        let job = &mut self.active.job;
        // Discard rolled-back schema metadata and reduce the history entry
        // size.
        if let Some(binlog) = job.binlog_info.as_ref() {
            binlog.write().clean();
        }
        job.last_schema_version = 0;
        job.error = Some(GoShared::new(error.to_job_error()));
        job.error_count += 1;
        job.schema_state = SchemaState::NONE;
        job.state = JobState::CANCELLED;
        // Decode the original arguments for cleanup without growing the
        // history entry.
        let cleanup_job = raw_args_before_update.map(|raw_args| {
            let mut cleanup_job = Job::default();
            cleanup_job.id = job.id;
            cleanup_job.type_ = job.type_;
            cleanup_job.schema_id = job.schema_id;
            cleanup_job.table_id = job.table_id;
            cleanup_job.version = job.version;
            cleanup_job.raw_args = raw_args;
            cleanup_job
        });
        self.delete_affinity_groups_of_cancelled_job(cleanup_job);
        self.finish_ddl_job(update_raw_args)
    }

    /// Go `worker.finishDDLJob`: a cancelled job reaches it in the step that
    /// cancels it, a finished one only after its schema barrier. No action
    /// handler writes history itself. With `update_raw_args` the history entry
    /// keeps only the arguments decoded since the job was read: a finished
    /// CREATE TABLE stores none.
    fn finish_ddl_job(&mut self, mut update_raw_args: bool) -> Result<PersistedDdlJobPlan, DdlPlanError> {
        let (session, start_ts) = (&self.session, self.start_ts);
        let job = &mut self.active.job;
        // Go `addDelRangeJob`: the keys the job left behind, recorded before
        // it moves to history, on a pooled session in their own transactions.
        if job_need_gc(job) {
            crate::ddl_delete_range::add_del_range_job(session.pool.as_ref(), job)?;
        }
        match job.type_ {
            ActionType::ACTION_RECOVER_TABLE | ActionType::ACTION_RECOVER_SCHEMA => {
                recover_table::finish_recover(job, &self.schema_state.worker)?;
            }
            ActionType::ACTION_FLASHBACK_CLUSTER => {
                flashback_cluster::finish_flashback_cluster(job, &self.schema_state.worker)?;
            }
            ActionType::ACTION_CREATE_TABLES if job.is_cancelled() => {
                // It may be too large to be added to the history queue, so
                // delete its arguments.
                job.clear_decoded_args();
                update_raw_args = true;
            }
            ActionType::ACTION_ALTER_NO_CACHE_TABLE if !job.is_cancelled() => {
                let sql = format!("delete from mysql.table_cache_meta where tid = {}", job.table_id);
                session
                    .execute(start_ts, &sql, "alter_table_nocache_cleanup", &[])
                    .map_err(DdlPlanError::from_mysql_error)?;
            }
            _ => {}
        }
        // Go `deleteDDLJob`.
        let sql = format!("delete from mysql.tidb_ddl_job where job_id = {}", job.id);
        session.execute(start_ts, &sql, "delete_job", &[]).map_err(DdlPlanError::from_mysql_error)?;

        if let Some(binlog) = job.binlog_info.as_ref() {
            binlog.write().finished_ts = start_ts;
        }
        job_logger(job.id).info("finish DDL job", &[tidb_log::Field::string("job", job.to_string())]);
        if job.type_ == ActionType::ACTION_ADD_PRIMARY_KEY && !job.is_cancelled() {
            // ADD PRIMARY KEY reads the job's warnings from its arguments
            // (warnings support the non-strict mode).
            update_raw_args = false;
        }
        job.sequence_number = session.seq_allocator.fetch_add(1, Ordering::SeqCst) + 1;
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterFinishDDLJob", job);
        let mut mutations = Vec::new();
        crate::ddl_history::add_history_ddl_job(session, start_ts, job, update_raw_args, &mut mutations)?;
        Ok(PersistedDdlJobPlan::Step(PersistedDdlJobStep {
            job: Box::new(job.clone()),
            write: job_only_write(job.id, mutations),
            terminal: true,
            run_error: None,
            error_count: job.error_count,
        }))
    }
}

/// Go `JobNeedGC`: whether a finished job left keys to delete.
pub fn job_need_gc(job: &mut Job) -> bool {
    let Some(gc) = action_spec::action_gc(job.type_) else { return false };
    // A field or key that did not exist left nothing behind.
    let nothing_dropped = job.warning.as_ref().is_some_and(|warning| {
        tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.equal(Some(&*warning.read()))
    });
    if !job.is_cancelled() && nothing_dropped {
        return false;
    }
    (gc.need_gc)(job)
}
