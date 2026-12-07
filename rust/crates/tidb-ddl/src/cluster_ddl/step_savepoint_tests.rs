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

//! Go `step_savepoint_test.go`'s `TestStepSavepointRestoreJobPreservesDiagnostics`
//! and `TestResolveStepOutcomeContracts`.

use super::*;
use tidb_model::{ActionType, AdminCommandOperator, GoField, JobVersion, SchemaState};

fn engine_attribute_args(value: &str) -> GoShared<tidb_model::ModifyTableEngineAttributeArgs> {
    GoShared::new(tidb_model::ModifyTableEngineAttributeArgs { engine_attribute: GoField::new(value.into()) })
}

fn reorg_meta_with_analyze(state: i8) -> tidb_model::DDLReorgMeta {
    let mut meta = tidb_model::DDLReorgMeta::default();
    meta.analyze_state = state;
    meta
}

fn plain(message: &str) -> DdlPlanError {
    DdlPlanError::plain_refusal(message)
}

/// Go `TestStepSavepointRestoreJobPreservesDiagnostics`.
#[test]
fn test_step_savepoint_restore_job_preserves_diagnostics() {
    let mut entry_job = Job::default();
    entry_job.id = 201;
    entry_job.version = JobVersion::V2;
    entry_job.type_ = ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE;
    entry_job.state = JobState::RUNNING;
    entry_job.schema_state = SchemaState::PUBLIC;
    entry_job.last_schema_version = 42;
    entry_job.reorg_meta = Some(GoShared::new(tidb_model::DDLReorgMeta::default()));
    entry_job.fill_args(Some(engine_attribute_args(r#"{"storage_class":"IA"}"#)));
    // Go `captureStepSavepoint` without durable bytes: `Encode(false)`.
    let entry_bytes = entry_job.encode(true).and_then(|_| entry_job.encode(false)).unwrap();

    let mut job = entry_job.clone();
    job.reorg_meta = Some(GoShared::new(tidb_model::DDLReorgMeta::default()));
    job.fill_args(Some(engine_attribute_args(r#"{"storage_class":"STANDARD"}"#)));
    job.state = JobState::CANCELLED;
    job.admin_operator = AdminCommandOperator::BY_END_USER;
    job.schema_state = SchemaState::DELETE_ONLY;
    job.error = None;
    job.error_count = 3;
    job.real_start_ts = 777;
    job.last_schema_version = 99;
    job.reorg_meta.as_ref().unwrap().write().use_cloud_storage = true;

    let mut restored = restore_job(
        &entry_bytes,
        &job,
        Some(Box::new(|restored: &mut Job, _: &Job| {
            restored.warning = Some(GoShared::new(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone()));
        })),
    )
    .unwrap();
    // The post-step job stays as it was.
    assert_eq!(job.schema_state, SchemaState::DELETE_ONLY);
    assert_eq!(job.last_schema_version, 99);

    assert_eq!(restored.state, JobState::CANCELLED);
    assert_eq!(restored.admin_operator, AdminCommandOperator::BY_END_USER);
    let restored_error = restored.error.as_ref().map(|error| error.read().clone());
    assert!(tidb_dbterror::ERR_CANCELLED_DDL_JOB.equal(restored_error.as_ref().map(|error| error as &(dyn std::error::Error + 'static))));
    assert_eq!(restored.error_count, 3);
    assert_eq!(restored.real_start_ts, 777);
    assert_eq!(restored.last_schema_version, 0);
    assert!(restored.reorg_meta.as_ref().unwrap().read().use_cloud_storage);
    assert_eq!(restored.schema_state, SchemaState::PUBLIC);
    assert!(restored.warning.is_some());
    let args = tidb_model::get_modify_table_engine_attribute_args(&mut restored).unwrap().unwrap();
    assert_eq!(args.read().engine_attribute.get().to_string(), r#"{"storage_class":"IA"}"#);

    // The entry Queueing -> Running transition survives a retry (including a
    // single-step Done rollback); Queueing -> Queueing stays.
    for (name, post_state, want_state) in [
        ("queueing to running", JobState::RUNNING, JobState::RUNNING),
        ("queueing to done", JobState::DONE, JobState::RUNNING),
        ("queueing stays queueing", JobState::QUEUEING, JobState::QUEUEING),
    ] {
        let mut queued = Job::default();
        queued.id = 202;
        queued.version = JobVersion::V2;
        queued.type_ = ActionType::ACTION_MULTI_SCHEMA_CHANGE;
        queued.state = JobState::QUEUEING;
        let queued_bytes = queued.encode(true).unwrap();
        let mut post = queued.clone();
        post.state = post_state;
        assert_eq!(restore_job(&queued_bytes, &post, None).unwrap().state, want_state, "{name}");
    }

    // Terminal ReorgMeta.AnalyzeState transitions survive; non-terminal ones
    // revert, and a terminal entry state stays.
    for (name, entry_analyze, post_analyze, want) in [
        ("running to timeout", analyze_state::RUNNING, analyze_state::TIMEOUT, analyze_state::TIMEOUT),
        ("running to done", analyze_state::RUNNING, analyze_state::DONE, analyze_state::DONE),
        ("running to failed", analyze_state::RUNNING, analyze_state::FAILED, analyze_state::FAILED),
        ("none to skipped", analyze_state::NONE, analyze_state::SKIPPED, analyze_state::SKIPPED),
        ("none to running reverts", analyze_state::NONE, analyze_state::RUNNING, analyze_state::NONE),
        ("terminal state not overwritten", analyze_state::TIMEOUT, analyze_state::DONE, analyze_state::TIMEOUT),
    ] {
        let mut analyze_job = Job::default();
        analyze_job.id = 203;
        analyze_job.version = JobVersion::V2;
        analyze_job.type_ = ActionType::ACTION_MULTI_SCHEMA_CHANGE;
        analyze_job.state = JobState::RUNNING;
        analyze_job.reorg_meta = Some(GoShared::new(reorg_meta_with_analyze(entry_analyze)));
        let analyze_bytes = analyze_job.encode(true).unwrap();
        let mut post = analyze_job.clone();
        post.reorg_meta = Some(GoShared::new(reorg_meta_with_analyze(post_analyze)));
        let got = restore_job(&analyze_bytes, &post, None).unwrap();
        assert_eq!(got.reorg_meta.unwrap().read().analyze_state, want, "{name}");
    }
}

fn job(type_: ActionType, state: JobState) -> Job {
    let mut job = Job::default();
    job.type_ = type_;
    job.state = state;
    job
}

fn result(ver: i64, update_raw_args: bool, panicked: bool, err: Option<DdlPlanError>) -> RunStepResult {
    RunStepResult { ver, update_raw_args, panicked, err }
}

/// Go `TestResolveStepOutcomeContracts`.
#[test]
fn test_resolve_step_outcome_contracts() {
    // panic on an unmigrated action uses the step savepoint
    let mut create = job(ActionType::ACTION_CREATE_TABLE, JobState::CANCELLING);
    let outcome = resolve_step_outcome(&create, None, result(15, true, true, None)).unwrap();
    assert!(outcome.discard_writes);
    assert!(outcome.restore_entry_job);
    assert_eq!(outcome.finish, StepFinishAction::UpdateJob);
    assert_eq!(outcome.schema_ver, 0);
    assert!(!outcome.update_raw_args);
    create.state = JobState::CANCELLED;
    let outcome = resolve_step_outcome(&create, None, result(15, true, true, None)).unwrap();
    assert_eq!(outcome.finish, StepFinishAction::FinalizeJob);

    // an explicit outcome upgrades a cancelled discard to finalize
    let cancelled = job(ActionType::ACTION_MULTI_SCHEMA_CHANGE, JobState::CANCELLED);
    let outcome =
        resolve_step_outcome(&cancelled, Some(discard_step_outcome(Some(plain("boom")), None)), result(0, false, false, None)).unwrap();
    assert_eq!(outcome.finish, StepFinishAction::FinalizeJob);

    // an explicit outcome keeps a pausing-to-paused transition with ErrPausedDDLJob
    let paused = job(ActionType::ACTION_MULTI_SCHEMA_CHANGE, JobState::PAUSED);
    let paused_error = || DdlPlanError::Source(tidb_dbterror::ERR_PAUSED_DDL_JOB.clone());
    let explicit = StepOutcome {
        discard_writes: true,
        restore_entry_job: false,
        finish: StepFinishAction::UpdateJob,
        schema_ver: 0,
        update_raw_args: false,
        err: Some(paused_error()),
        apply_job_delta: None,
    };
    let outcome = resolve_step_outcome(&paused, Some(explicit), result(0, false, false, Some(paused_error()))).unwrap();
    assert!(outcome.discard_writes);
    assert!(!outcome.restore_entry_job);
    assert_eq!(outcome.finish, StepFinishAction::UpdateJob);
    assert!(matches!(&outcome.err, Some(DdlPlanError::Source(error)) if tidb_dbterror::ERR_PAUSED_DDL_JOB.equal(Some(error as &(dyn std::error::Error + 'static)))));

    // migrated actions default by result
    for type_ in [
        ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE,
        ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL,
        ActionType::ACTION_MULTI_SCHEMA_CHANGE,
    ] {
        let mut migrated = job(type_, JobState::RUNNING);
        let out = resolve_step_outcome(&migrated, None, result(8, true, false, None)).unwrap();
        assert!(!out.discard_writes);
        assert!(!out.restore_entry_job);
        assert_eq!(out.finish, StepFinishAction::UpdateJob);
        assert_eq!(out.schema_ver, 8);
        assert!(out.update_raw_args);

        let out = resolve_step_outcome(&migrated, None, result(8, false, false, Some(plain("fail")))).unwrap();
        assert!(out.discard_writes);
        assert!(out.restore_entry_job);
        assert_eq!(out.finish, StepFinishAction::UpdateJob);
        assert_eq!(out.schema_ver, 0);

        migrated.state = JobState::CANCELLED;
        let out = resolve_step_outcome(&migrated, None, result(0, false, false, None)).unwrap();
        assert!(out.discard_writes);
        assert!(out.restore_entry_job);
        assert_eq!(out.finish, StepFinishAction::FinalizeJob);
    }

    // an unmigrated action without a panic falls back to the legacy path
    assert!(resolve_step_outcome(&job(ActionType::ACTION_CREATE_TABLE, JobState::RUNNING), None, result(0, false, false, None)).is_none());
}
