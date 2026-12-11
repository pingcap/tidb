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
    GoShared::new(tidb_model::ModifyTableEngineAttributeArgs {
        engine_attribute: GoField::new(value.into()),
    })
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
    let entry_bytes = entry_job
        .encode(true)
        .and_then(|_| entry_job.encode(false))
        .unwrap();

    let mut job = entry_job.clone();
    job.reorg_meta = Some(GoShared::new(tidb_model::DDLReorgMeta::default()));
    job.fill_args(Some(engine_attribute_args(
        r#"{"storage_class":"STANDARD"}"#,
    )));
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
        None,
        false,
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
    assert!(tidb_dbterror::ERR_CANCELLED_DDL_JOB.equal(
        restored_error
            .as_ref()
            .map(|error| error as &(dyn std::error::Error + 'static))
    ));
    assert_eq!(restored.error_count, 3);
    assert_eq!(restored.real_start_ts, 777);
    assert_eq!(restored.last_schema_version, 0);
    assert!(
        restored
            .reorg_meta
            .as_ref()
            .unwrap()
            .read()
            .use_cloud_storage
    );
    assert_eq!(restored.schema_state, SchemaState::PUBLIC);
    assert!(restored.warning.is_some());
    let args = tidb_model::get_modify_table_engine_attribute_args(&mut restored)
        .unwrap()
        .unwrap();
    assert_eq!(
        args.read().engine_attribute.get().to_string(),
        r#"{"storage_class":"IA"}"#
    );

    // The entry Queueing -> Running transition survives a retry (including a
    // single-step Done rollback); Queueing -> Queueing stays.
    for (name, post_state, want_state) in [
        ("queueing to running", JobState::RUNNING, JobState::RUNNING),
        ("queueing to done", JobState::DONE, JobState::RUNNING),
        (
            "queueing stays queueing",
            JobState::QUEUEING,
            JobState::QUEUEING,
        ),
    ] {
        let mut queued = Job::default();
        queued.id = 202;
        queued.version = JobVersion::V2;
        queued.type_ = ActionType::ACTION_MULTI_SCHEMA_CHANGE;
        queued.state = JobState::QUEUEING;
        let queued_bytes = queued.encode(true).unwrap();
        let mut post = queued.clone();
        post.state = post_state;
        assert_eq!(
            restore_job(&queued_bytes, &post, None, false, None)
                .unwrap()
                .state,
            want_state,
            "{name}"
        );
    }

    // Terminal ReorgMeta.AnalyzeState transitions survive; non-terminal ones
    // revert, and a terminal entry state stays.
    for (name, entry_analyze, post_analyze, want) in [
        (
            "running to timeout",
            analyze_state::RUNNING,
            analyze_state::TIMEOUT,
            analyze_state::TIMEOUT,
        ),
        (
            "running to done",
            analyze_state::RUNNING,
            analyze_state::DONE,
            analyze_state::DONE,
        ),
        (
            "running to failed",
            analyze_state::RUNNING,
            analyze_state::FAILED,
            analyze_state::FAILED,
        ),
        (
            "none to skipped",
            analyze_state::NONE,
            analyze_state::SKIPPED,
            analyze_state::SKIPPED,
        ),
        (
            "none to running reverts",
            analyze_state::NONE,
            analyze_state::RUNNING,
            analyze_state::NONE,
        ),
        (
            "terminal state not overwritten",
            analyze_state::TIMEOUT,
            analyze_state::DONE,
            analyze_state::TIMEOUT,
        ),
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
        let got = restore_job(&analyze_bytes, &post, None, false, None).unwrap();
        assert_eq!(got.reorg_meta.unwrap().read().analyze_state, want, "{name}");
    }

    // modify schema read only retains StatePendingReadOnly on error and panic
    for (name, job_type, post_state, panicked, want) in [
        (
            "read only retryable error",
            ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY,
            JobState::RUNNING,
            false,
            SchemaState::PENDING_READ_ONLY,
        ),
        (
            "read only panic cancelling",
            ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY,
            JobState::CANCELLING,
            true,
            SchemaState::PENDING_READ_ONLY,
        ),
        (
            "read only cancelled reverts",
            ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY,
            JobState::CANCELLED,
            false,
            SchemaState::NONE,
        ),
        (
            "other action reverts",
            ActionType::ACTION_CREATE_TABLE,
            JobState::RUNNING,
            false,
            SchemaState::NONE,
        ),
    ] {
        let mut base = base_job(204, job_type, JobState::RUNNING);
        let raw = base.encode(true).unwrap();
        let mut post = base.clone();
        post.state = post_state;
        post.schema_state = SchemaState::PENDING_READ_ONLY;
        let got = restore_job(&raw, &post, Some(&plain("boom")), panicked, None).unwrap();
        assert_eq!(got.schema_state, want, "{name}");
    }

    // snapshotVer zeroing survives only non-panicked ErrDDLReorgElementNotExist
    let reorg_element_not_exist =
        || DdlPlanError::Source(tidb_meta::meta_errors::ERR_DDL_REORG_ELEMENT_NOT_EXIST.clone());
    for (name, run_err, panicked, want_ver) in [
        (
            "reorg element not exist keeps zero",
            reorg_element_not_exist(),
            false,
            0,
        ),
        (
            "other error reverts snapshotVer",
            plain("update version failed"),
            false,
            12345,
        ),
        (
            "panic reverts snapshotVer",
            reorg_element_not_exist(),
            true,
            12345,
        ),
    ] {
        let mut base = base_job(205, ActionType::ACTION_ADD_INDEX, JobState::RUNNING);
        base.snapshot_version = 12345;
        let raw = base.encode(true).unwrap();
        let mut post = base.clone();
        post.snapshot_version = 0;
        let got = restore_job(&raw, &post, Some(&run_err), panicked, None).unwrap();
        assert_eq!(got.snapshot_version, want_ver, "{name}");
    }

    // non-panicked rollback transition survives while mid-rollback done reverts
    let mut running = base_job(206, ActionType::ACTION_MODIFY_COLUMN, JobState::RUNNING);
    let raw = running.encode(true).unwrap();
    let mut post_rb = running.clone();
    post_rb.state = JobState::ROLLINGBACK;
    assert_eq!(
        restore_job(&raw, &post_rb, Some(&plain("fail")), false, None)
            .unwrap()
            .state,
        JobState::ROLLINGBACK
    );
    assert_eq!(
        restore_job(&raw, &post_rb, None, true, None).unwrap().state,
        JobState::RUNNING
    );
    let mut rollingback = base_job(
        207,
        ActionType::ACTION_ADD_CHECK_CONSTRAINT,
        JobState::ROLLINGBACK,
    );
    let rb_raw = rollingback.encode(true).unwrap();
    let mut post_done = rollingback.clone();
    post_done.state = JobState::ROLLBACK_DONE;
    assert_eq!(
        restore_job(
            &rb_raw,
            &post_done,
            Some(&plain("update version failed")),
            false,
            None
        )
        .unwrap()
        .state,
        JobState::ROLLINGBACK
    );

    // reorg warnings and standalone rowCount survive retryable error only
    let warnings = || {
        let mut map = tidb_model::reorg::DDLWarningMap::new();
        map.insert(
            "w1".into(),
            Some(GoShared::new(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone())),
        );
        map
    };
    let counts = |n: i64| {
        let mut map = tidb_model::reorg::DDLWarningCountMap::new();
        map.insert("w1".into(), n);
        map
    };
    for (name, post_state, panicked, want_kept) in [
        ("retryable running error", JobState::RUNNING, false, true),
        ("panicked step", JobState::RUNNING, true, false),
        ("rollingback step", JobState::ROLLINGBACK, false, false),
        ("cancelling step", JobState::CANCELLING, false, false),
    ] {
        let mut base = base_job(208, ActionType::ACTION_ADD_INDEX, JobState::RUNNING);
        base.set_row_count(3);
        base.reorg_meta = Some(GoShared::new(tidb_model::DDLReorgMeta::default()));
        let raw = base.encode(true).unwrap();
        let mut post = base.clone();
        post.reorg_meta = Some(GoShared::new(tidb_model::DDLReorgMeta::default()));
        post.state = post_state;
        post.set_row_count(10);
        post.reorg_meta.as_ref().unwrap().write().warnings = Some(GoShared::new(warnings()));
        post.reorg_meta.as_ref().unwrap().write().warnings_count = Some(GoShared::new(counts(2)));
        let got = restore_job(&raw, &post, Some(&plain("retry")), panicked, None).unwrap();
        let meta = got.reorg_meta.as_ref().unwrap().read();
        let got_warnings = meta
            .warnings
            .as_ref()
            .map(|w| w.read().clone())
            .unwrap_or_default();
        let got_counts = meta
            .warnings_count
            .as_ref()
            .map(|w| w.read().clone())
            .unwrap_or_default();
        if want_kept {
            assert_eq!(got.get_row_count(), 10, "{name}");
            assert_eq!(got_warnings.len(), 1, "{name}");
            assert_eq!(got_counts, counts(2), "{name}");
        } else {
            assert_eq!(got.get_row_count(), 3, "{name}");
            assert!(got_warnings.is_empty(), "{name}");
            assert!(got_counts.is_empty(), "{name}");
        }
    }

    // nil entry ReorgMeta preserves non-empty warnings without mutating empty attempts
    let mut base = base_job(210, ActionType::ACTION_ADD_INDEX, JobState::RUNNING);
    let raw = base.encode(true).unwrap();
    let mut empty_post = base.clone();
    empty_post.reorg_meta = Some(GoShared::new(tidb_model::DDLReorgMeta::default()));
    assert!(
        restore_job(&raw, &empty_post, Some(&plain("retry")), false, None)
            .unwrap()
            .reorg_meta
            .is_none()
    );
    let mut warn_post = base.clone();
    let mut warn_meta = tidb_model::DDLReorgMeta::default();
    warn_meta.warnings = Some(GoShared::new(warnings()));
    warn_meta.warnings_count = Some(GoShared::new(counts(2)));
    warn_post.reorg_meta = Some(GoShared::new(warn_meta));
    let got = restore_job(&raw, &warn_post, Some(&plain("retry")), false, None).unwrap();
    let meta = got
        .reorg_meta
        .as_ref()
        .expect("the warnings' reorg meta")
        .read();
    assert_eq!(meta.warnings.as_ref().unwrap().read().len(), 1);
    assert_eq!(*meta.warnings_count.as_ref().unwrap().read(), counts(2));
    let mut cloud_post = base.clone();
    let mut cloud_meta = tidb_model::DDLReorgMeta::default();
    cloud_meta.use_cloud_storage = true;
    cloud_meta.warnings = Some(GoShared::new(warnings()));
    cloud_meta.warnings_count = Some(GoShared::new(counts(1)));
    cloud_post.reorg_meta = Some(GoShared::new(cloud_meta));
    let got = restore_job(&raw, &cloud_post, Some(&plain("retry")), false, None).unwrap();
    let meta = got
        .reorg_meta
        .as_ref()
        .expect("the cloud reorg meta")
        .read();
    assert!(meta.use_cloud_storage);
    assert_eq!(*meta.warnings_count.as_ref().unwrap().read(), counts(1));
}

fn base_job(id: i64, type_: ActionType, state: JobState) -> Job {
    let mut job = Job::default();
    job.id = id;
    job.version = JobVersion::V2;
    job.type_ = type_;
    job.state = state;
    job
}

fn job(type_: ActionType, state: JobState) -> Job {
    let mut job = Job::default();
    job.type_ = type_;
    job.state = state;
    job
}

fn result(
    ver: i64,
    update_raw_args: bool,
    panicked: bool,
    err: Option<DdlPlanError>,
) -> RunStepResult {
    RunStepResult {
        ver,
        update_raw_args,
        panicked,
        err,
        outcome: None,
    }
}

/// Go `TestResolveStepOutcomeContracts`.
#[test]
fn test_resolve_step_outcome_contracts() {
    // panic overrides an explicit outcome and finalizes when cancelled
    let mut create = job(ActionType::ACTION_CREATE_TABLE, JobState::CANCELLING);
    let panicked = || RunStepResult {
        outcome: Some(keep_step_outcome(15, true, None)),
        ..result(15, true, true, None)
    };
    let outcome = resolve_step_outcome(&create, panicked());
    assert!(outcome.discard_writes);
    assert!(outcome.restore_entry_job);
    assert!(outcome.panicked);
    assert_eq!(outcome.finish, StepFinishAction::UpdateJob);
    assert_eq!(outcome.schema_ver, 0);
    assert!(!outcome.update_raw_args);
    create.state = JobState::CANCELLED;
    assert_eq!(
        resolve_step_outcome(&create, panicked()).finish,
        StepFinishAction::FinalizeJob
    );

    // keepRollbackTransition keeps schemaVer and args on an errored rollback conversion
    let rollback = job(ActionType::ACTION_ADD_PRIMARY_KEY, JobState::ROLLINGBACK);
    let outcome = resolve_step_outcome(
        &rollback,
        RunStepResult {
            outcome: Some(keep_step_outcome(27, true, None)),
            ..result(27, true, false, Some(plain("invalid use of null")))
        },
    );
    assert!(!outcome.discard_writes);
    assert!(!outcome.restore_entry_job);
    assert_eq!(outcome.finish, StepFinishAction::UpdateJob);
    assert_eq!(outcome.schema_ver, 27);
    assert!(outcome.update_raw_args);
    assert!(outcome.err.is_none());

    // an explicit outcome upgrades a cancelled discard to finalize
    let cancelled = job(ActionType::ACTION_MULTI_SCHEMA_CHANGE, JobState::CANCELLED);
    let outcome = resolve_step_outcome(
        &cancelled,
        RunStepResult {
            outcome: Some(discard_step_outcome(Some(plain("boom")), None)),
            ..result(0, false, false, None)
        },
    );
    assert_eq!(outcome.finish, StepFinishAction::FinalizeJob);

    // an explicit outcome keeps a pausing-to-paused transition with ErrPausedDDLJob
    let paused = job(ActionType::ACTION_MULTI_SCHEMA_CHANGE, JobState::PAUSED);
    let paused_error = || DdlPlanError::Source(tidb_dbterror::ERR_PAUSED_DDL_JOB.clone());
    let explicit = StepOutcome {
        discard_writes: true,
        restore_entry_job: false,
        panicked: false,
        finish: StepFinishAction::UpdateJob,
        schema_ver: 0,
        update_raw_args: false,
        err: Some(paused_error()),
        apply_job_delta: None,
    };
    let outcome = resolve_step_outcome(
        &paused,
        RunStepResult {
            outcome: Some(explicit),
            ..result(0, false, false, Some(paused_error()))
        },
    );
    assert!(outcome.discard_writes);
    assert!(!outcome.restore_entry_job);
    assert_eq!(outcome.finish, StepFinishAction::UpdateJob);
    assert!(
        matches!(&outcome.err, Some(DdlPlanError::Source(error)) if tidb_dbterror::ERR_PAUSED_DDL_JOB.equal(Some(error as &(dyn std::error::Error + 'static))))
    );

    // all actions default by result
    for type_ in [
        ActionType::ACTION_CREATE_TABLE,
        ActionType::ACTION_ADD_INDEX,
        ActionType::ACTION_MODIFY_COLUMN,
        ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY,
        ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE,
        ActionType::ACTION_MULTI_SCHEMA_CHANGE,
    ] {
        let mut any = job(type_, JobState::RUNNING);
        let out = resolve_step_outcome(&any, result(8, true, false, None));
        assert!(!out.discard_writes);
        assert!(!out.restore_entry_job);
        assert_eq!(out.finish, StepFinishAction::UpdateJob);
        assert_eq!(out.schema_ver, 8);
        assert!(out.update_raw_args);

        let out = resolve_step_outcome(&any, result(8, false, false, Some(plain("fail"))));
        assert!(out.discard_writes);
        assert!(out.restore_entry_job);
        assert_eq!(out.finish, StepFinishAction::UpdateJob);
        assert_eq!(out.schema_ver, 0);

        any.state = JobState::CANCELLED;
        let out = resolve_step_outcome(&any, result(0, false, false, None));
        assert!(out.discard_writes);
        assert!(out.restore_entry_job);
        assert_eq!(out.finish, StepFinishAction::FinalizeJob);
    }
}
