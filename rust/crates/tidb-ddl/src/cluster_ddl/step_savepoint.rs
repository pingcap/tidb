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
            .field("finish", &self.finish)
            .field("schema_ver", &self.schema_ver)
            .field("update_raw_args", &self.update_raw_args)
            .field("err", &self.err)
            .field("apply_job_delta", &self.apply_job_delta.is_some())
            .finish()
    }
}

/// Go `keepStepOutcome`.
pub(crate) fn keep_step_outcome(schema_ver: i64, update_raw_args: bool, err: Option<DdlPlanError>) -> StepOutcome {
    StepOutcome {
        discard_writes: false,
        restore_entry_job: false,
        finish: StepFinishAction::UpdateJob,
        schema_ver,
        update_raw_args,
        err,
        apply_job_delta: None,
    }
}

/// Go `discardStepOutcome`.
pub(crate) fn discard_step_outcome(err: Option<DdlPlanError>, apply_delta: Option<ApplyJobDelta>) -> StepOutcome {
    StepOutcome {
        discard_writes: true,
        restore_entry_job: true,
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
}

/// Go `stepSavepoint.restoreJob`: the entry job decoded from its bytes, with
/// the post-step diagnostics and the outcome's delta applied.
pub(crate) fn restore_job(entry_job_bytes: &[u8], post_step: &Job, apply_delta: Option<ApplyJobDelta>) -> Result<Job, DdlPlanError> {
    if entry_job_bytes.is_empty() {
        return Ok(post_step.clone());
    }
    let mut restored = Job::default();
    restored.decode(entry_job_bytes).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    apply_aborted_step_diagnostics(&mut restored, post_step);
    if let Some(apply_delta) = apply_delta {
        apply_delta(&mut restored, post_step);
    }
    Ok(restored)
}

/// Go `isTerminalAnalyzeState`.
pub(crate) fn is_terminal_analyze_state(state: i8) -> bool {
    matches!(state, analyze_state::SKIPPED | analyze_state::DONE | analyze_state::TIMEOUT | analyze_state::FAILED)
}

/// Go `applyAbortedStepDiagnostics`: transfers the post-step error
/// accounting and durable runtime choices from `post_step` onto the decoded
/// entry baseline.
pub(crate) fn apply_aborted_step_diagnostics(restored: &mut Job, post_step: &Job) {
    restored.error = post_step.error.clone();
    restored.error_count = post_step.error_count;
    restored.real_start_ts = post_step.real_start_ts;
    restored.last_schema_version = 0;
    if let (Some(restored_meta), Some(post_meta)) = (&restored.reorg_meta, &post_step.reorg_meta) {
        let post_meta = post_meta.read();
        let mut restored_meta = restored_meta.write();
        if post_meta.use_cloud_storage {
            restored_meta.use_cloud_storage = true;
        }
        if !is_terminal_analyze_state(restored_meta.analyze_state) && is_terminal_analyze_state(post_meta.analyze_state) {
            restored_meta.analyze_state = post_meta.analyze_state;
        }
    }
    if post_step.is_cancelling() || post_step.is_cancelled() {
        restored.state = post_step.state;
        restored.admin_operator = post_step.admin_operator;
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

/// Go `usesStepOutcomeContract`: the actions whose default outcome follows
/// the step's result.
pub(crate) fn uses_step_outcome_contract(job: &Job) -> bool {
    job.type_ == tidb_model::ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE
        || job.type_ == tidb_model::ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL
        || job.type_ == tidb_model::ActionType::ACTION_MULTI_SCHEMA_CHANGE
}

/// Go `resolveStepOutcome`: the outcome the step concludes with, `None` for
/// the legacy path.
pub(crate) fn resolve_step_outcome(job: &Job, explicit: Option<StepOutcome>, res: RunStepResult) -> Option<StepOutcome> {
    if res.panicked {
        let mut outcome = discard_step_outcome(res.err, None);
        if job.is_cancelled() {
            outcome.finish = StepFinishAction::FinalizeJob;
        }
        return Some(outcome);
    }
    if let Some(mut outcome) = explicit {
        if job.is_cancelled() && outcome.finish == StepFinishAction::UpdateJob && outcome.discard_writes {
            outcome.finish = StepFinishAction::FinalizeJob;
        }
        return Some(outcome);
    }
    if !uses_step_outcome_contract(job) {
        return None;
    }
    if job.is_cancelled() {
        let mut outcome = discard_step_outcome(None, None);
        outcome.finish = StepFinishAction::FinalizeJob;
        return Some(outcome);
    }
    if res.err.is_some() {
        return Some(discard_step_outcome(res.err, None));
    }
    Some(keep_step_outcome(res.ver, res.update_raw_args, None))
}

#[cfg(test)]
#[path = "step_savepoint_tests.rs"]
mod tests;
