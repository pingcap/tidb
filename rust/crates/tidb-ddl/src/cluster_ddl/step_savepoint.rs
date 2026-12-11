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

//! Go `pkg/ddl/step_savepoint.go` (2098c6222d2): the unified step savepoint
//! and outcome contract. A step's outcome says whether its writes are
//! discarded, whether the job goes back to its entry baseline (keeping the
//! step's diagnostics), and whether the job is updated or finalized.
//!
//! Go captures a MemDB checkpoint, the `TransactionContext` savepoint and
//! the entry job bytes. Here a step's metadata writes are its planned
//! mutation set and its session's statement buffer, both of which the
//! transit discards together ([`super::job_only_write`] and the step
//! buffer's restore), so the savepoint is the entry job bytes.

use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_model::{reorg::analyze_state, GoShared, Job, JobState};

/// Go `stepFinishAction`: how `transitOneJobStep` concludes after applying
/// write discard and job baseline restoration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepFinishAction {
    /// Go `stepFinishUpdateJob`.
    UpdateJob,
    /// Go `stepFinishFinalizeJob`.
    FinalizeJob,
}

/// Go `stepOutcome`'s `applyJobDelta`: changes the post-step job carries
/// over onto the restored entry baseline.
pub(crate) type ApplyJobDelta = Box<dyn FnOnce(&mut Job, &Job) + Send>;

/// Go `stepOutcome`.
pub(crate) struct StepOutcome {
    pub(crate) discard_writes: bool,
    pub(crate) restore_entry_job: bool,
    pub(crate) panicked: bool,
    pub(crate) finish: StepFinishAction,
    pub(crate) schema_ver: i64,
    pub(crate) update_raw_args: bool,
    pub(crate) err: Option<DdlPlanError>,
    pub(crate) apply_job_delta: Option<ApplyJobDelta>,
}

impl std::fmt::Debug for StepOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StepOutcome")
            .field("discard_writes", &self.discard_writes)
            .field("restore_entry_job", &self.restore_entry_job)
            .field("panicked", &self.panicked)
            .field("finish", &self.finish)
            .field("schema_ver", &self.schema_ver)
            .field("update_raw_args", &self.update_raw_args)
            .field("err", &self.err)
            .field("apply_job_delta", &self.apply_job_delta.is_some())
            .finish()
    }
}

/// Go `keepStepOutcome`.
pub(crate) fn keep_step_outcome(
    schema_ver: i64,
    update_raw_args: bool,
    err: Option<DdlPlanError>,
) -> StepOutcome {
    StepOutcome {
        discard_writes: false,
        restore_entry_job: false,
        panicked: false,
        finish: StepFinishAction::UpdateJob,
        schema_ver,
        update_raw_args,
        err,
        apply_job_delta: None,
    }
}

/// Go `keepRollbackTransition`: a step that has intentionally published
/// rollback metadata and a schema version before returning its trigger
/// error keeps those writes and syncs `schema_ver`.
pub(crate) fn keep_rollback_transition(txn: &crate::job_txn::JobTxn<'_>, schema_ver: i64) {
    set_step_outcome(txn, keep_step_outcome(schema_ver, true, None));
}

/// Go `jobCtx.stepOutcome = outcome`.
pub(crate) fn set_step_outcome(txn: &crate::job_txn::JobTxn<'_>, outcome: StepOutcome) {
    *txn.session()
        .step_ctx
        .step_outcome
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(outcome);
}

/// Go `discardStepOutcome`.
pub(crate) fn discard_step_outcome(
    err: Option<DdlPlanError>,
    apply_delta: Option<ApplyJobDelta>,
) -> StepOutcome {
    StepOutcome {
        discard_writes: true,
        restore_entry_job: true,
        panicked: false,
        finish: StepFinishAction::UpdateJob,
        schema_ver: 0,
        update_raw_args: false,
        err,
        apply_job_delta: apply_delta,
    }
}

/// Go `runStepResult`.
#[derive(Debug)]
pub(crate) struct RunStepResult {
    pub(crate) ver: i64,
    pub(crate) update_raw_args: bool,
    pub(crate) panicked: bool,
    pub(crate) err: Option<DdlPlanError>,
    /// The step's explicit outcome (Go `jobCtx.stepOutcome` as
    /// `runOneJobStep` captured it).
    pub(crate) outcome: Option<StepOutcome>,
}

/// Go `stepSavepoint.restoreJob`: the entry job decoded from its bytes, with
/// the post-step diagnostics and the outcome's delta applied.
pub(crate) fn restore_job(
    entry_job_bytes: &[u8],
    post_step: &Job,
    run_job_err: Option<&DdlPlanError>,
    panicked: bool,
    apply_delta: Option<ApplyJobDelta>,
) -> Result<Job, DdlPlanError> {
    if entry_job_bytes.is_empty() {
        return Ok(post_step.clone());
    }
    let mut restored = Job::default();
    restored
        .decode(entry_job_bytes)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    apply_aborted_step_diagnostics(&mut restored, post_step, run_job_err, panicked);
    if let Some(apply_delta) = apply_delta {
        apply_delta(&mut restored, post_step);
    }
    Ok(restored)
}

/// Go `isTerminalAnalyzeState`.
pub(crate) fn is_terminal_analyze_state(state: i8) -> bool {
    matches!(
        state,
        analyze_state::SKIPPED
            | analyze_state::DONE
            | analyze_state::TIMEOUT
            | analyze_state::FAILED
    )
}

/// Go `applyAbortedStepDiagnostics`: transfers the post-step error
/// accounting and durable runtime choices from `post_step` onto the decoded
/// entry baseline.
pub(crate) fn apply_aborted_step_diagnostics(
    restored: &mut Job,
    post_step: &Job,
    run_job_err: Option<&DdlPlanError>,
    panicked: bool,
) {
    restored.error = post_step.error.clone();
    restored.error_count = post_step.error_count;
    restored.real_start_ts = post_step.real_start_ts;
    restored.last_schema_version = 0;
    fn ensure_reorg_meta(restored: &mut Job) -> GoShared<tidb_model::DDLReorgMeta> {
        restored
            .reorg_meta
            .get_or_insert_with(|| GoShared::new(tidb_model::DDLReorgMeta::default()))
            .clone()
    }
    if let Some(post_meta) = &post_step.reorg_meta {
        let post_meta = post_meta.read();
        if post_meta.use_cloud_storage {
            ensure_reorg_meta(restored).write().use_cloud_storage = true;
        }
        let restored_terminal = restored
            .reorg_meta
            .as_ref()
            .is_some_and(|meta| is_terminal_analyze_state(meta.read().analyze_state));
        if !restored_terminal && is_terminal_analyze_state(post_meta.analyze_state) {
            ensure_reorg_meta(restored).write().analyze_state = post_meta.analyze_state;
        }
    }
    if !panicked
        && !post_step.is_rollingback()
        && !post_step.is_cancelling()
        && !post_step.is_cancelled()
    {
        if post_step.get_row_count() > restored.get_row_count() {
            // Preserve standalone reorg row counts already recorded by
            // runReorgJob after out-of-transaction checkpoints (such as
            // completed partitions).
            restored.set_row_count(post_step.get_row_count());
        }
        if let Some(post_meta) = &post_step.reorg_meta {
            let post_meta = post_meta.read();
            let has_warnings = post_meta
                .warnings
                .as_ref()
                .is_some_and(|warnings| !warnings.read().is_empty());
            let has_counts = post_meta
                .warnings_count
                .as_ref()
                .is_some_and(|counts| !counts.read().is_empty());
            if restored.reorg_meta.is_some() || has_warnings || has_counts {
                let reorg_meta = ensure_reorg_meta(restored);
                let mut reorg_meta = reorg_meta.write();
                if let Some(warnings) = &post_meta.warnings {
                    reorg_meta.warnings = Some(GoShared::new(warnings.read().clone()));
                }
                if let Some(counts) = &post_meta.warnings_count {
                    reorg_meta.warnings_count = Some(GoShared::new(counts.read().clone()));
                }
            }
        }
    }
    let reorg_element_not_exist = matches!(
        run_job_err,
        Some(DdlPlanError::Source(error))
            if tidb_meta::meta_errors::ERR_DDL_REORG_ELEMENT_NOT_EXIST.equal(Some(error))
    );
    if !panicked
        && reorg_element_not_exist
        && restored.snapshot_version != 0
        && post_step.snapshot_version == 0
    {
        // Keep the recovery reset from getReorgInfo so the next step
        // recreates the missing reorg handle instead of looping on
        // ErrDDLReorgElementNotExist.
        restored.snapshot_version = 0;
    }
    if restored.type_ == tidb_model::ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY
        && post_step.schema_state == tidb_model::SchemaState::PENDING_READ_ONLY
        && !post_step.is_cancelled()
    {
        // ALTER SCHEMA READ ONLY records the attempted change in SchemaState
        // so cancellation runs rollbackModifySchemaReadOnly even after a
        // failed or panicked step.
        restored.schema_state = tidb_model::SchemaState::PENDING_READ_ONLY;
    }
    if post_step.is_cancelling() || post_step.is_cancelled() {
        restored.state = post_step.state;
        restored.admin_operator = post_step.admin_operator;
    } else if !panicked && post_step.is_rollingback() {
        restored.state = JobState::ROLLINGBACK;
    } else if (restored.is_queueing() || restored.state == JobState::NONE)
        && !post_step.is_queueing()
        && post_step.state != JobState::NONE
        && !post_step.is_paused()
        && !post_step.is_pausing()
    {
        // Preserve runOneJobStep's entry Queueing/None -> Running transition
        // (for example, right after ADMIN RESUME DDL JOBS) when a step retries.
        restored.state = JobState::RUNNING;
    }
    if restored.is_cancelled() && restored.error.is_none() {
        restored.error = Some(GoShared::new(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone()));
    }
}

/// Go `resolveStepOutcome`: the outcome every step concludes with.
pub(crate) fn resolve_step_outcome(job: &Job, res: RunStepResult) -> StepOutcome {
    if res.panicked {
        let mut outcome = discard_step_outcome(res.err, None);
        outcome.panicked = true;
        if job.is_cancelled() {
            outcome.finish = StepFinishAction::FinalizeJob;
        }
        return outcome;
    }
    if let Some(mut outcome) = res.outcome {
        if job.is_cancelled()
            && outcome.finish == StepFinishAction::UpdateJob
            && outcome.discard_writes
        {
            outcome.finish = StepFinishAction::FinalizeJob;
        }
        return outcome;
    }
    if job.is_cancelled() {
        let mut outcome = discard_step_outcome(None, None);
        outcome.finish = StepFinishAction::FinalizeJob;
        return outcome;
    }
    if res.err.is_some() {
        return discard_step_outcome(res.err, None);
    }
    keep_step_outcome(res.ver, res.update_raw_args, None)
}

#[cfg(test)]
#[path = "step_savepoint_tests.rs"]
mod tests;
