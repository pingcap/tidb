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

//! A multi-schema ALTER as Go runs it: the planner
//! ([`super::multi_schema_change_planner`]) orders the specifications, their
//! builders' jobs are collected as sub-jobs and `submitMultiSchemaChange`
//! queues one `ActionMultiSchemaChange` job. The owner's `onMultiSchemaChange` steps
//! each sub-job, run as a proxy job through its own action handler, to its
//! revertible point; then steps them all past it at once under one schema
//! version; then finishes them one by one. A sub-job that fails before that
//! point rolls every sub-job back in reverse order.

use super::add_index::action_step;
use super::multi_schema_change_planner::MultiSchemaBuildCtx;
use super::job_worker::{run_one_job_step, JobContext, OneJobStep};
use super::table::update_version_and_table_info;
use super::*;
use tidb_model::{GoAny, JobArgs, MultiSchemaInfo, SubJob};

impl<E: crate::executor::ExecutorStore> super::StatementRun<'_, E> {
    /// Go `executor.submitMultiSchemaChange` of the collected sub-jobs, if a
    /// multi-schema change is being built.
    pub(super) fn submit_multi_schema_change(
        &mut self,
        ident: &tidb_model::Ident,
    ) -> super::executor_alter::ExecutorResult {
        let Some(MultiSchemaBuildCtx { mut planner, info, .. }) = self.bctx.take() else {
            return Ok(());
        };
        if info.sub_jobs.is_empty() {
            return Ok(());
        }
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let stored = table.read();
        let (schema_id, schema_name) = {
            let schema = schema.read();
            (schema.id, schema.name.clone())
        };
        let catalog = self.info_schema()?;
        let mut involving = Vec::new();
        for sub in info.sub_jobs.iter_deref() {
            append_involving_schema_info(&mut involving, sub.read().involving_schema_info.snapshot());
        }
        append_involving_schema_info(
            &mut involving,
            super::materialized_view::materialized_view_log_base_involving_schema_info(
                &catalog,
                schema_name.lowercase(),
                &stored,
            ),
        );
        if !involving.is_empty() {
            append_involving_schema_info(
                &mut involving,
                vec![tidb_model::InvolvingSchemaInfo {
                    database: schema_name.lowercase().to_owned().into(),
                    table: stored.name.lowercase().to_owned().into(),
                    ..tidb_model::InvolvingSchemaInfo::default()
                }],
            );
        }
        let mut job = table_job(
            self.context,
            ActionType::ACTION_MULTI_SCHEMA_CHANGE,
            schema_id,
            schema_name.original(),
            &stored,
        );
        if !involving.is_empty() {
            job.involving_schema_info = GoSharedSlice::from_vec(involving);
        }
        let info = GoShared::new(info);
        job.multi_schema_info = Some(info.clone());
        self.init_job_reorg_meta_from_variables(&mut job, &stored)?;
        add_ddl_analyze_vars(&mut job, self.context);
        planner.validate(&info.read(), &catalog, self.context, schema_name.original(), &stored)?;
        merge_add_index(&mut info.write());
        drop(stored);
        self.do_ddl_job_wrapper(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: tidb_model::EmptyArgs::into_job_args_value(Some(GoShared::new(tidb_model::EmptyArgs::default()))),
            id_allocated: true,
        })
    }
}

/// Go `collectSubJob`.
pub(super) fn collect_sub_job(info: &mut MultiSchemaInfo, spec: tidb_ddl_jobsubmit::JobSpec) {
    let mut sub = SubJob::default();
    sub.type_ = spec.job.type_;
    sub.job_args = GoAny::new(spec.args);
    sub.raw_args = spec.job.raw_args.clone();
    sub.schema_state = spec.job.schema_state;
    sub.snapshot_version = spec.job.snapshot_version;
    sub.revertible = true;
    sub.need_reorg = spec.job.need_reorg;
    sub.reorg_type = spec.job.reorg_meta.as_ref().map(|meta| meta.read().reorg_type).unwrap_or_default();
    sub.involving_schema_info = spec.job.involving_schema_info.clone();
    info.sub_jobs.push_go(sub);
}

/// Go `appendInvolvingSchemaInfo`: adds each object not already listed; a
/// listed shared object that is involved exclusively becomes exclusive.
fn append_involving_schema_info(
    dst: &mut Vec<tidb_model::InvolvingSchemaInfo>,
    src: Vec<tidb_model::InvolvingSchemaInfo>,
) {
    for info in src {
        let found = dst.iter_mut().find(|existing| {
            existing.database == info.database
                && existing.table == info.table
                && existing.policy == info.policy
                && existing.resource_group == info.resource_group
        });
        match found {
            Some(existing) => {
                if existing.mode == tidb_model::InvolvingSchemaInfoMode::SHARED
                    && info.mode == tidb_model::InvolvingSchemaInfoMode::EXCLUSIVE
                {
                    existing.mode = tidb_model::InvolvingSchemaInfoMode::EXCLUSIVE;
                }
            }
            None => dst.push(info),
        }
    }
}

/// Go `checkMViewMinMaxIndexes`: every materialized view with MIN/MAX over
/// `base` keeps an index for it in `effective`, the table `info` leaves.
pub(super) fn check_mview_min_max_indexes(
    catalog: &SessionExtendedInfoSchema,
    context: &dyn DdlSessionContext,
    schema: &str,
    base: &TableInfo,
    effective: &TableInfo,
    info: &MultiSchemaInfo,
) -> Result<(), DdlPlanError> {
    if base.materialized_view_base.as_ref().is_none_or(|info| info.read().mview_ids.is_empty()) {
        return Ok(());
    }
    let check = |index_name: &str, op: &str| {
        crate::worker::executor_mview::check_base_table_dependent_mview_min_max_index_constraints_with_effective_table(
            Some(context),
            &|id| catalog.table_info_by_id(id).map(|table| table.read().clone_like_go()),
            schema,
            base,
            effective,
            "",
            index_name,
            op,
        )
        .map_err(DdlPlanError::from_mysql_error)
    };
    for sub in info.sub_jobs.iter_deref() {
        let sub = sub.read();
        match (sub.type_, sub.job_args_value()) {
            (ActionType::ACTION_DROP_INDEX | ActionType::ACTION_DROP_PRIMARY_KEY, Some(JobArgsValue::ModifyIndex(Some(args)))) => {
                for arg in args.read().index_args.iter_deref() {
                    check(arg.read().index_name.original(), "DROP INDEX")?;
                }
            }
            (ActionType::ACTION_ALTER_INDEX_VISIBILITY, Some(JobArgsValue::AlterIndexVisibility(Some(args)))) => {
                let args = args.read();
                if args.invisible.get() {
                    check(args.index_name.get().original(), "ALTER INDEX INVISIBLE")?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Go `mergeAddIndex`: more than one ADD INDEX become one sub-job, unless a
/// foreign key needs the order kept.
fn merge_add_index(info: &mut MultiSchemaInfo) {
    let count = |action| info.sub_jobs.iter_deref().filter(|sub| sub.read().type_ == action).count();
    // Foreign key requires the order of adding indexes is unchanged.
    if count(ActionType::ACTION_ADD_FOREIGN_KEY) > 0 {
        return;
    }
    let mut merge_count = count(ActionType::ACTION_ADD_INDEX);
    if merge_count <= 1 {
        return;
    }
    let args = GoShared::new(tidb_model::ModifyIndexArgs {
        op_type: tidb_model::IndexOp::ADD_INDEX,
        ..tidb_model::ModifyIndexArgs::default()
    });
    let mut merged = info
        .sub_jobs
        .iter_deref()
        .find(|sub| sub.read().type_ == ActionType::ACTION_ADD_INDEX)
        .map(|first| {
            let mut merged = first.read().clone_without_args();
            merged.raw_args = None;
            merged.job_args = GoAny::new(JobArgsValue::ModifyIndex(Some(args.clone())));
            GoShared::new(merged)
        });
    let mut sub_jobs = Vec::with_capacity(info.sub_jobs.len() - merge_count + 1);
    for sub in info.sub_jobs.iter_deref() {
        let type_ = sub.read().type_;
        if type_ == ActionType::ACTION_ADD_INDEX {
            if let Some(JobArgsValue::ModifyIndex(Some(own))) = sub.read().job_args_value() {
                for arg in own.read().index_args.iter_handles() {
                    args.write().index_args.push_handle_go(arg);
                }
            }
            merge_count -= 1;
            continue;
        }
        // Keep the merged index last unless a dependent rename must follow
        // it.
        if merge_count == 0 && type_ == ActionType::ACTION_MODIFY_COLUMN {
            sub_jobs.extend(merged.take());
        }
        sub_jobs.push(sub);
    }
    sub_jobs.extend(merged);
    info.sub_jobs = GoSharedPointerSlice::from_handles(sub_jobs.into_iter().map(Some).collect());
}

/// What one sub-job's step came to (Go `runOneJobStep` on its proxy job).
struct SubJobStep {
    proxy: tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    step: PersistedDdlActionStep,
    /// `runOneJobStep`'s returned error.
    run_error: Option<DdlPlanError>,
    /// Go `runStepResult.panicked`: the proxy's step panicked, which the
    /// inner `runOneJobStep` recovers without counting it on the job.
    panicked: bool,
    /// Go `runStepResult.outcome`: the outcome the proxy's step set, which
    /// the inner `runOneJobStep` captures and clears for the parent.
    outcome: Option<super::step_savepoint::StepOutcome>,
}

/// Go `updateParentJobFromProxy`: what a proxy job's step found that belongs
/// to the parent rather than the sub-job. `ToProxyJob` gives each proxy a
/// copy of the parent's `ReorgMeta`, and `FromProxyJob` does not copy
/// `UseCloudStorage` back, so later proxies would revert to local sort.
fn update_parent_job_from_proxy(parent: &tidb_model::Job, proxy: &tidb_model::Job) {
    if let (Some(parent_meta), Some(proxy_meta)) = (&parent.reorg_meta, &proxy.reorg_meta) {
        if proxy_meta.read().use_cloud_storage {
            parent_meta.write().use_cloud_storage = true;
        }
    }
}

/// Go `runOneJobStep` on a sub-job's proxy job.
fn run_sub_job_step(
    txn: &mut JobTxn<'_>,
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sub: &GoShared<SubJob>,
    seq: usize,
    skip_version: bool,
    ctx: &JobContext<'_>,
) -> SubJobStep {
    let proxy_job = sub.read().to_proxy_job(&active.job, seq as i64);
    if skip_version {
        if let Some(info) = &proxy_job.multi_schema_info {
            info.write().skip_version = true;
        }
    }
    let mut proxy = active.with_job(proxy_job);
    // The owner's reorganization outcomes belong to the sub-job that asked for
    // them.
    let reorg_outcomes = ctx
        .reorg_outcomes
        .iter()
        .rev()
        .find(|outcome| outcome.sub_job == Some(seq as i32))
        .map(std::slice::from_ref)
        .unwrap_or_default();
    let OneJobStep { write, reorg, res } = run_one_job_step(
        txn,
        &mut proxy,
        &JobContext {
            reorg_outcomes,
            in_inner_run_one_job_step: true,
            started: std::time::Instant::now(),
            ..*ctx
        },
    );
    SubJobStep {
        proxy,
        step: PersistedDdlActionStep { write, update_raw_args: res.update_raw_args, run_error: None, reorg },
        run_error: res.err,
        panicked: res.panicked,
        outcome: res.outcome,
    }
}

/// Go `handleRevertibleException`: a sub-job that turned to rolling back
/// rolls the whole job back.
fn handle_revertible_exception(
    job: &mut Job,
    sub_jobs: &[GoShared<SubJob>],
    sub: &GoShared<SubJob>,
    error: Option<GoShared<TerrorError>>,
) {
    if sub.read().is_normal() {
        return;
    }
    job.state = JobState::ROLLINGBACK;
    job.error = error;
    flush_cancelling(sub_jobs);
}

/// Go `promoteProxyKVDiskFullPause`: a proxy job the system paused for full
/// TiKV disks pauses the parent job, and the sub-job keeps the state it had
/// before the step so the resumed proxy is not recreated pausing.
fn promote_proxy_kv_disk_full_pause(
    parent_job: &mut Job,
    sub_job: &mut SubJob,
    prev_sub_state: JobState,
    proxy_job: &Job,
) -> bool {
    if !proxy_job.is_pausing_or_paused_by_system_for_kv_disk_full() {
        return false;
    }
    sub_job.state = prev_sub_state;
    parent_job.state = proxy_job.state;
    parent_job.admin_operator = proxy_job.admin_operator;
    parent_job.clear_resume_reason();
    parent_job.pause_reason = proxy_job
        .pause_reason
        .as_ref()
        .map(|reason| GoShared::new(reason.read().clone()));
    parent_job.error = proxy_job.error.clone().or_else(|| {
        let message = parent_job
            .pause_reason
            .as_ref()
            .map_or_else(String::new, |reason| reason.read().message.to_string());
        Some(GoShared::new(
            tidb_dbterror::ERR_DDL_AUTO_PAUSED_BY_KV_DISK_FULL
                .fast_gen_by_args(&[parent_job.id.into(), message.into()]),
        ))
    });
    true
}

/// Running sub-jobs turn cancelling and queued ones cancelled.
fn flush_cancelling(sub_jobs: &[GoShared<SubJob>]) {
    for sub in sub_jobs {
        let mut sub = sub.write();
        match sub.state {
            JobState::RUNNING => sub.state = JobState::CANCELLING,
            JobState::NONE | JobState::QUEUEING => sub.state = JobState::CANCELLED,
            _ => {}
        }
    }
}

/// Go `resolvePanickedSubJobErr`: a panicked sub-job's error, else the
/// first recorded fallback, else `default_err`.
fn resolve_panicked_sub_job_err(
    run_err: Option<DdlPlanError>,
    default_err: DdlPlanError,
    fallback_errs: &[Option<GoShared<TerrorError>>],
) -> DdlPlanError {
    if let Some(run_err) = run_err {
        return run_err;
    }
    fallback_errs
        .iter()
        .flatten()
        .next()
        .map_or(default_err, |error| DdlPlanError::from(error.read().clone()))
}

/// Go `jobCtx.stepOutcome = outcome`.
use super::step_savepoint::set_step_outcome;

/// Go `discardStepOutcome(err, nil)` with `outcome.panicked = true`.
fn panicked_step_outcome(err: DdlPlanError) -> super::step_savepoint::StepOutcome {
    let mut outcome = super::step_savepoint::discard_step_outcome(Some(err), None);
    outcome.panicked = true;
    outcome
}

/// Go `preserveRetryableSubJobProgress`.
fn preserve_retryable_sub_job_progress(
    restored: &mut Job,
    sub_idx: usize,
    prev_snapshot_ver: u64,
    post_sub: &SubJob,
    run_job_err: Option<&DdlPlanError>,
) {
    let Some(dst_sub) = restored
        .multi_schema_info
        .as_ref()
        .and_then(|info| info.read().sub_jobs.handles().get(sub_idx).cloned().flatten())
    else {
        return;
    };
    let reorg_element_not_exist = matches!(
        run_job_err,
        Some(DdlPlanError::Source(error))
            if tidb_meta::meta_errors::ERR_DDL_REORG_ELEMENT_NOT_EXIST.equal(Some(error))
    );
    if reorg_element_not_exist && prev_snapshot_ver != 0 && post_sub.snapshot_version == 0 {
        // getReorgInfo clears SnapshotVer when the reorg handle must be rebuilt.
        dst_sub.write().snapshot_version = 0;
    }
}

/// The sub-jobs of `job`'s own multi-schema info.
fn sub_jobs_of(job: &Job) -> Vec<GoShared<SubJob>> {
    job.multi_schema_info
        .as_ref()
        .map(|info| info.read().sub_jobs.handles().into_iter().flatten().collect())
        .unwrap_or_default()
}

/// Go `discardRevertibleSubJobFailure`: the failed revertible sub-job's
/// state still decides whether the parent rolls back, while the step's
/// writes go and the job returns to its entry baseline, keeping the
/// retryable sub-job progress.
#[allow(clippy::too_many_arguments)]
fn discard_revertible_sub_job_failure(
    txn: &JobTxn<'_>,
    job: &mut Job,
    sub_jobs: &[GoShared<SubJob>],
    sub_idx: usize,
    prev_snapshot_ver: u64,
    sub: &GoShared<SubJob>,
    proxy_job: &Job,
    run_error: Option<DdlPlanError>,
    panicked: bool,
) -> DdlPlanError {
    let run_error_for_delta = run_error.clone();
    let err = if panicked {
        // A panic in a revertible sub-job transitions the parent to rollback.
        sub.write().state = JobState::CANCELLING;
        resolve_panicked_sub_job_err(
            run_error,
            DdlPlanError::Source(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone()),
            &[proxy_job.error.clone()],
        )
    } else {
        run_error.unwrap_or_else(|| {
            DdlPlanError::from(proxy_job.error.as_ref().expect("a failed proxy job").read().clone())
        })
    };
    let failed_sub_err = proxy_job.error.clone().unwrap_or_else(|| GoShared::new(err.to_job_error()));
    let post_sub = sub.read().clone();
    handle_revertible_exception(job, sub_jobs, sub, Some(failed_sub_err.clone()));
    let res_err = run_error_for_delta;
    let mut outcome = super::step_savepoint::discard_step_outcome(
            Some(err.clone()),
            Some(Box::new(move |restored: &mut Job, _post_step: &Job| {
                if !panicked {
                    preserve_retryable_sub_job_progress(restored, sub_idx, prev_snapshot_ver, &post_sub, res_err.as_ref());
                }
                if !post_sub.is_normal() && restored.multi_schema_info.is_some() {
                    let restored_subs = sub_jobs_of(restored);
                    let mut failed = SubJob::default();
                    failed.state = post_sub.state;
                    let failed = GoShared::new(failed);
                    handle_revertible_exception(restored, &restored_subs, &failed, Some(failed_sub_err));
                }
            })),
        );
    outcome.panicked = panicked;
    set_step_outcome(txn, outcome);
    err
}

/// The step's deferred storage-class operations, empty before and after a
/// multi-schema change's step.
struct StorageClassTransitionBatch(crate::job_txn::JobStepContextRef);

impl StorageClassTransitionBatch {
    fn new(step_ctx: &crate::job_txn::JobStepContextRef) -> Self {
        let batch = Self(std::sync::Arc::clone(step_ctx));
        *batch.lock() = Default::default();
        batch
    }

    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, crate::job_txn::PendingStorageClassTransitions> {
        self.0.storage_class_transitions.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Drop for StorageClassTransitionBatch {
    fn drop(&mut self) {
        *self.lock() = Default::default();
    }
}

/// Go `onMultiSchemaChange`.
pub(super) fn on_multi_schema_change(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    ctx: &JobContext<'_>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let JobContext { catalog, start_ts, .. } = *ctx;
    let Some(info) = active.job.multi_schema_info.clone() else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::Encode("multi-schema change has no MultiSchemaInfo".to_owned()),
        ));
    };
    let sub_jobs = sub_jobs_of(&active.job);
    let revertible = info.read().revertible;
    let storage_class_transitions = StorageClassTransitionBatch::new(&txn.session().step_ctx);
    if revertible {
        if active.job.is_rollingback() {
            // Roll back or cancel the sub-jobs in reverse order.
            for (seq, sub) in sub_jobs.iter().enumerate().rev() {
                if sub.read().is_finished() {
                    continue;
                }
                let SubJobStep {
                    proxy,
                    mut step,
                    run_error,
                    panicked,
                    ..
                } = run_sub_job_step(txn, active, sub, seq, false, ctx);
                update_parent_job_from_proxy(&active.job, &proxy.job);
                if panicked {
                    // Keep pending rollback/cancelling work intact even past
                    // the error limit so durable non-public schema changes
                    // are never abandoned.
                    let err = resolve_panicked_sub_job_err(
                        run_error,
                        DdlPlanError::Source(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone()),
                        &[proxy.job.error.clone(), active.job.error.clone()],
                    );
                    set_step_outcome(txn, panicked_step_outcome(err.clone()));
                    return Err(err);
                }
                if step.reorg.is_some() {
                    return Ok(step);
                }
                // Go `handleRollbackException`.
                let error = run_error.or_else(|| {
                    proxy
                        .job
                        .error
                        .as_ref()
                        .filter(|error| {
                            !tidb_dbterror::ERR_CANCELLED_DDL_JOB.equal(Some(&*error.read()))
                        })
                        .map(|error| DdlPlanError::from(error.read().clone()))
                });
                if let Some(error) = error {
                    step.run_error = Some(error);
                    step.update_raw_args = false;
                    return Ok(step);
                }
                sub.write()
                    .from_proxy_job(&proxy.job, step.write.schema_version);
                active.job.resume_reason = proxy.job.resume_reason.clone();
                step.update_raw_args = true;
                return Ok(step);
            }
            // The last rolling-back sub-job is done.
            active.job.state = JobState::ROLLBACK_DONE;
            return Ok(super::add_index::waiting_step(&active.job));
        }

        // Run the first sub-job that has not reached its revertible point.
        for (seq, sub) in sub_jobs.iter().enumerate() {
            {
                let sub = sub.read();
                if !sub.revertible || sub.is_finished() {
                    continue;
                }
            }
            let prev_sub_state = sub.read().state;
            let prev_snapshot_ver = sub.read().snapshot_version;
            let SubJobStep {
                proxy,
                mut step,
                run_error,
                panicked,
                outcome: sub_outcome,
            } = run_sub_job_step(txn, active, sub, seq, false, ctx);
            let sub_kept_rollback = sub_outcome.as_ref().is_some_and(|outcome| !outcome.discard_writes);
            update_parent_job_from_proxy(&active.job, &proxy.job);
            if step.reorg.is_some() {
                return Ok(step);
            }
            let ver = step.write.schema_version;
            sub.write().from_proxy_job(&proxy.job, ver);
            active.job.resume_reason = proxy.job.resume_reason.clone();
            if panicked {
                return Err(discard_revertible_sub_job_failure(
                    txn, &mut active.job, &sub_jobs, seq, prev_snapshot_ver, sub, &proxy.job, run_error, true,
                ));
            }
            if promote_proxy_kv_disk_full_pause(
                &mut active.job,
                &mut sub.write(),
                prev_sub_state,
                &proxy.job,
            ) {
                set_step_outcome(txn, super::step_savepoint::keep_step_outcome(ver, true, None));
                step.update_raw_args = true;
                return Ok(step);
            }
            handle_revertible_exception(&mut active.job, &sub_jobs, sub, proxy.job.error.clone());
            let sub_normal = sub.read().is_normal();
            let sub_cancelled = sub.read().state == JobState::CANCELLED;
            let sub_rollingback = sub.read().state == JobState::ROLLINGBACK;
            if run_error.is_none()
                && !active.job.is_cancelled()
                && !(proxy.job.error.is_some() && sub_cancelled)
            {
                let update_raw_args = step.update_raw_args || !sub_normal;
                set_step_outcome(txn, super::step_savepoint::keep_step_outcome(ver, update_raw_args, None));
                step.update_raw_args = update_raw_args;
                return Ok(step);
            }
            if run_error.is_some() && sub_rollingback && sub_kept_rollback {
                set_step_outcome(txn, super::step_savepoint::keep_step_outcome(ver, true, None));
                step.update_raw_args = true;
                step.run_error = run_error;
                return Ok(step);
            }
            return Err(discard_revertible_sub_job_failure(
                txn, &mut active.job, &sub_jobs, seq, prev_snapshot_ver, sub, &proxy.job, run_error, false,
            ));
        }

        // Save the table and the sub-jobs for rolling back.
        let mut saved_info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
        let finished = super::analyze::do_analyze_without_reorg(txn, &active.job, &saved_info);
        if !finished {
            let write = update_version_and_table_info(txn, active, &mut saved_info, true)?;
            return Ok(action_step(write));
        }
        // "Save every sub-job, including finished no-ops, before running the
        // batch."
        let saved: Vec<SubJob> = sub_jobs.iter().map(|sub| sub.read().clone()).collect();
        // Go master: the batch's diff starts from the involving tables, and
        // "execution can discover related tables absent from the submitted
        // involving set. Collect updates even from sub-jobs that skip schema
        // version generation" (`jobCtx.multiSchemaDiff`).
        let involving_infos = collect_affected_table_infos_from_involving(catalog, &active.job);
        let step_ctx = std::sync::Arc::clone(&txn.session().step_ctx);
        *step_ctx.multi_schema_diff.lock().unwrap() = Some(Vec::new());
        let take_multi_schema_infos = || step_ctx.multi_schema_diff.lock().unwrap().take().unwrap_or_default();
        storage_class_transitions.lock().defer_staging = true;
        // Step every sub-job past its revertible point at once, under the
        // one schema version the first of them publishes.
        let mut merged = job_only_write(active.job.id, Vec::new());
        let mut version = 0;
        let mut action_types = Vec::new();
        // The sub-jobs' writes, which reach the step only when every one of
        // them stepped (a failed one restores the table alone).
        let session = txn.session();
        let region_store = txn.region_store();
        let mut subs = JobTxn::new(txn, start_ts, session).with_region_store(region_store);
        for (seq, sub) in sub_jobs.iter().enumerate() {
            if sub.read().is_finished() {
                continue;
            }
            let prev_sub_state = sub.read().state;
            let prev_snapshot_ver = sub.read().snapshot_version;
            let SubJobStep {
                mut proxy,
                step,
                run_error,
                panicked,
                ..
            } = run_sub_job_step(&mut subs, active, sub, seq, version != 0, ctx);
            // Go's `(job, &proxyJob)`: the callback may change the proxy.
            let mut jobs = (active.job.clone(), proxy.job.clone());
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate",
                &mut jobs,
            );
            proxy.job = jobs.1;
            update_parent_job_from_proxy(&active.job, &proxy.job);
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/ddl/afterBatchedMultiSchemaParentJobUpdate",
                &mut (active.job.clone(), proxy.job.clone()),
            );
            if step.reorg.is_some() {
                // Go `onMultiSchemaChange` keeps this loop and its metadata
                // transaction alive while runOneJobStep waits for reorg.
                // Our reorg request unwinds the planner and discards `subs`;
                // restore the earlier sub-jobs too, so the retry replays their
                // writes instead of skipping a now-finished delivered sub-job.
                // The requesting proxy has not been copied back yet.
                for (earlier, saved) in sub_jobs.iter().zip(&saved).take(seq) {
                    *earlier.write() = saved.clone();
                }
                take_multi_schema_infos();
                return Ok(step);
            }
            let proxy_version = step.write.schema_version;
            if version == 0 && proxy_version != 0 {
                version = proxy_version;
                storage_class_transitions.lock().shared_multi_schema_version = proxy_version;
            }
            sub.write().from_proxy_job(&proxy.job, proxy_version);
            active.job.resume_reason = proxy.job.resume_reason.clone();
            if proxy.job.is_pausing_or_paused_by_system_for_kv_disk_full() {
                // Promoting the pause commits changes made by preceding
                // sub-jobs, so their deferred history and shared multi-table
                // diff must be committed with them.
                if let Err(error) = subs.session().flush_pending_storage_class_transitions(start_ts) {
                    let error = DdlPlanError::from_mysql_error(error);
                    take_multi_schema_infos();
                    set_step_outcome(txn, super::step_savepoint::discard_step_outcome(Some(error.clone()), None));
                    return Err(error);
                }
                if action_types.len() > 1 && version != 0 {
                    let mut diff = SchemaDiff {
                        version,
                        action_type: active.job.type_,
                        table_id: active.job.table_id,
                        schema_id: active.job.schema_id,
                        sub_action_types: action_types.clone().into(),
                        ..SchemaDiff::default()
                    };
                    set_schema_diff_for_multi_infos(&mut diff, &involving_infos);
                    set_schema_diff_for_multi_infos(
                        &mut diff,
                        &step_ctx.multi_schema_diff.lock().unwrap().clone().unwrap_or_default(),
                    );
                    let meta = subs.meta();
                    if let Err(error) = meta.set_schema_diff(&diff) {
                        let error = job_meta_error(&meta, error);
                        take_multi_schema_infos();
                        set_step_outcome(txn, super::step_savepoint::discard_step_outcome(Some(error.clone()), None));
                        return Err(error);
                    }
                    merged.diff = diff;
                }
            }
            if promote_proxy_kv_disk_full_pause(
                &mut active.job,
                &mut sub.write(),
                prev_sub_state,
                &proxy.job,
            ) {
                if version != 0 || !action_types.is_empty() {
                    // Earlier batch sub-jobs already committed irreversible
                    // metadata changes; do not leave the parent marked
                    // revertible across the pause.
                    active.job.mark_non_revertible();
                }
                // The step keeps what the sub-jobs wrote so far, under the
                // version the first of them published.
                subs.stage(&step.write.mutations);
                merge_write(&mut merged, step.write);
                let written = subs.into_mutations()?;
                txn.stage(&written);
                merged.schema_version = version;
                take_multi_schema_infos();
                set_step_outcome(txn, super::step_savepoint::keep_step_outcome(version, true, None));
                let mut step = action_step(merged);
                step.update_raw_args = true;
                return Ok(step);
            }
            if run_error.is_some() || proxy.job.error.is_some() || panicked {
                take_multi_schema_infos();
                drop(subs);
                return Err(discard_revertible_sub_job_failure(
                    txn, &mut active.job, &sub_jobs, seq, prev_snapshot_ver, sub, &proxy.job, run_error, panicked,
                ));
            }
            // Go's sub-jobs share the step's transaction: the next one reads
            // the metadata this one wrote.
            subs.stage(&step.write.mutations);
            merge_write(&mut merged, step.write);
            action_types.push(sub.read().type_);
        }
        let written = subs.into_mutations()?;
        txn.stage(&written);
        let collected_infos = take_multi_schema_infos();
        if action_types.len() > 1 {
            // "Publish every related table updated under the shared schema
            // version."
            let mut diff = SchemaDiff {
                version,
                action_type: active.job.type_,
                table_id: active.job.table_id,
                schema_id: active.job.schema_id,
                sub_action_types: action_types.into(),
                ..SchemaDiff::default()
            };
            set_schema_diff_for_multi_infos(&mut diff, &involving_infos);
            set_schema_diff_for_multi_infos(&mut diff, &collected_infos);
            // Go `InjectCall("beforeSetMultiSchemaDiff", job, &err)`.
            let mut call = (active.job.clone(), None::<DdlPlanError>);
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeSetMultiSchemaDiff", &mut call);
            let injected = call.1;
            let meta = txn.meta();
            let set = match injected {
                Some(error) => Err(error),
                None => meta.set_schema_diff(&diff).map_err(|error| job_meta_error(&meta, error)),
            };
            if let Err(error) = set {
                // The outer step savepoint rolls the transaction and job
                // state back so the whole batch retries cleanly.
                set_step_outcome(txn, super::step_savepoint::discard_step_outcome(Some(error.clone()), None));
                return Err(error);
            }
            merged.diff = diff;
        }
        if let Err(error) = txn.session().flush_pending_storage_class_transitions(start_ts) {
            // Staging is part of the same transaction as the table changes:
            // the whole batch retries cleanly.
            let error = DdlPlanError::from_mysql_error(error);
            set_step_outcome(txn, super::step_savepoint::discard_step_outcome(Some(error.clone()), None));
            return Err(error);
        }
        merged.schema_version = version;
        active.job.mark_non_revertible();
        return Ok(action_step(merged));
    }

    // Run the rest of the non-revertible sub-jobs one by one.
    for (seq, sub) in sub_jobs.iter().enumerate() {
        if sub.read().is_finished() {
            continue;
        }
        let prev_sub_state = sub.read().state;
        let SubJobStep {
            proxy,
            mut step,
            run_error,
            panicked,
            ..
        } = run_sub_job_step(txn, active, sub, seq, false, ctx);
        update_parent_job_from_proxy(&active.job, &proxy.job);
        if step.reorg.is_some() {
            return Ok(step);
        }
        let ver = step.write.schema_version;
        sub.write().from_proxy_job(&proxy.job, ver);
        active.job.resume_reason = proxy.job.resume_reason.clone();
        if panicked {
            // Keep irreversible roll-forward work intact even past the error
            // limit so already-committed non-public metadata is never left
            // behind.
            let err = resolve_panicked_sub_job_err(
                run_error,
                DdlPlanError::plain_refusal("panic in handling DDL logic"),
                &[proxy.job.error.clone()],
            );
            set_step_outcome(txn, panicked_step_outcome(err.clone()));
            return Err(err);
        }
        if promote_proxy_kv_disk_full_pause(
            &mut active.job,
            &mut sub.write(),
            prev_sub_state,
            &proxy.job,
        ) {
            set_step_outcome(txn, super::step_savepoint::keep_step_outcome(ver, true, None));
            step.update_raw_args = true;
            return Ok(step);
        }
        step.update_raw_args = run_error.is_none();
        step.run_error = run_error;
        return Ok(step);
    }
    finish_multi_schema_job(txn, active, &sub_jobs)
}

/// One sub-job's write joined to the step's; its mutations are already the
/// step transaction's (Go's sub-jobs write into the step's one transaction).
fn merge_write(merged: &mut DdlWrite, write: DdlWrite) {
    if merged.diff.version == 0 {
        merged.diff = write.diff;
    }
    merged.label_rules.extend(write.label_rules);
    merged.warnings.extend(write.warnings);
    merged.placement_bundles.extend(write.placement_bundles);
}

/// Go `finishMultiSchemaJob`: done under the newest sub-job version,
/// publishing nothing new.
fn finish_multi_schema_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sub_jobs: &[GoShared<SubJob>],
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let version = sub_jobs
        .iter()
        .map(|sub| sub.read().schema_version)
        .max()
        .unwrap_or(0);
    let info = check_table_exist_and_cancel_non_exist_job(txn, active.job.schema_id, active)?;
    super::modify_column::finish_table_job_with_mview_changes(
        &mut active.job,
        SchemaState::NONE,
        version,
        info,
        Vec::new(),
    );
    Ok(super::add_index::waiting_step(&active.job))
}

/// Go `rollingBackMultiSchemaChange`: past the revertible point the job runs
/// on; before it, every sub-job turns cancelling.
pub(super) fn rolling_back_multi_schema_change(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let Some(info) = active.job.multi_schema_info.clone() else {
        return Err(cancelled_ddl_job(active));
    };
    if !info.read().revertible {
        active.job.state = JobState::RUNNING;
        return Ok(super::job_control_step(&active.job));
    }
    let sub_jobs = sub_jobs_of(&active.job);
    flush_cancelling(&sub_jobs);
    active.job.state = JobState::ROLLINGBACK;
    Err(DdlPlanError::from(
        tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone(),
    ))
}

/// Go `MultiSchemaInfo.SkipVersion`: a sub-job stepped after the one that
/// published this step's schema version.
pub(super) fn skips_version(job: &Job) -> bool {
    job.multi_schema_info
        .as_ref()
        .is_some_and(|info| info.read().skip_version)
}

#[cfg(test)]
mod promote_proxy_kv_disk_full_pause_tests {
    use super::*;
    use tidb_model::job::{JOB_PAUSE_REASON_KV_DISK_FULL, JOB_RESUME_REASON_KV_DISK_FULL};
    use tidb_model::AdminCommandOperator;

    fn job(id: i64, state: JobState) -> Job {
        let mut job = Job::default();
        job.id = id;
        job.state = state;
        job
    }

    fn sub_job(state: JobState) -> SubJob {
        let mut sub = SubJob::default();
        sub.state = state;
        sub
    }

    fn paused_proxy(state: JobState) -> Job {
        let mut proxy = job(7, state);
        proxy.admin_operator = AdminCommandOperator::BY_SYSTEM;
        proxy.set_pause_reason(JOB_PAUSE_REASON_KV_DISK_FULL, "store 1 disk full");
        proxy
    }

    /// Go `promoteProxyKVDiskFullPause` (pkg/ddl/multi_schema_change.go): the
    /// parent takes the proxy's state, operator, pause reason and error, drops
    /// its resume reason, and the sub-job returns to its pre-step state.
    #[test]
    fn a_kv_disk_full_paused_proxy_pauses_the_parent_like_go() {
        for state in [JobState::PAUSING, JobState::PAUSED] {
            let proxy = paused_proxy(state);
            let mut parent = job(42, JobState::RUNNING);
            parent.set_resume_reason(JOB_RESUME_REASON_KV_DISK_FULL);
            let mut sub = sub_job(state);
            assert!(promote_proxy_kv_disk_full_pause(
                &mut parent,
                &mut sub,
                JobState::RUNNING,
                &proxy
            ));
            assert_eq!(sub.state, JobState::RUNNING);
            assert_eq!(parent.state, state);
            assert_eq!(parent.admin_operator, AdminCommandOperator::BY_SYSTEM);
            assert!(parent.resume_reason.is_none());
            assert!(parent.has_pause_reason(JOB_PAUSE_REASON_KV_DISK_FULL));
            // No proxy error: `ErrDDLAutoPausedByKVDiskFull` over the parent's
            // id and the pause message.
            let error = parent.error.as_ref().unwrap().read().clone();
            assert!(tidb_dbterror::ERR_DDL_AUTO_PAUSED_BY_KV_DISK_FULL.equal(Some(&error)));
            assert_eq!(
                error.to_string(),
                "[ddl:8276]Job [42] has been paused by TiDB because a storage node does not have enough disk space: store 1 disk full"
            );
        }
    }

    #[test]
    fn the_proxys_own_error_is_the_parents_like_go() {
        let mut proxy = paused_proxy(JobState::PAUSED);
        let own = GoShared::new(tidb_dbterror::ERR_CANCELLED_DDL_JOB.fast_gen_by_args(&[]));
        proxy.error = Some(own.clone());
        let mut parent = Job::default();
        let mut sub = SubJob::default();
        assert!(promote_proxy_kv_disk_full_pause(
            &mut parent,
            &mut sub,
            JobState::QUEUEING,
            &proxy
        ));
        assert_eq!(*parent.error.unwrap().read(), *own.read());
        assert_eq!(sub.state, JobState::QUEUEING);
    }

    /// Any other proxy leaves the parent and the sub-job alone.
    #[test]
    fn another_pause_or_state_is_not_promoted_like_go() {
        let mut by_user = paused_proxy(JobState::PAUSED);
        by_user.admin_operator = AdminCommandOperator::BY_END_USER;
        let mut no_reason = paused_proxy(JobState::PAUSED);
        no_reason.clear_pause_reason();
        let running = paused_proxy(JobState::RUNNING);
        for proxy in [by_user, no_reason, running] {
            let mut parent = job(42, JobState::RUNNING);
            let mut sub = sub_job(JobState::DONE);
            assert!(!promote_proxy_kv_disk_full_pause(
                &mut parent,
                &mut sub,
                JobState::RUNNING,
                &proxy
            ));
            assert_eq!(parent.state, JobState::RUNNING);
            assert_eq!(sub.state, JobState::DONE);
            assert!(parent.error.is_none() && parent.pause_reason.is_none());
        }
    }
}

/// Go master `collectAffectedTableInfosFromInvolving`: the tables the job's
/// involving objects name (other than its own), from the latest schema.
fn collect_affected_table_infos_from_involving(catalog: &SessionExtendedInfoSchema, job: &tidb_model::Job) -> Vec<(i64, i64)> {
    let mut seen = vec![job.table_id];
    let mut infos = Vec::new();
    for involving in job.get_involving_schema_info().snapshot() {
        let (database, table) = (involving.database.to_string(), involving.table.to_string());
        if database.is_empty() || table.is_empty() || table == tidb_model::job::INVOLVING_ALL {
            continue;
        }
        let Some((schema, table)) = catalog.table_info_by_name(&database, &table) else {
            continue;
        };
        let table_id = table.read().id;
        if seen.contains(&table_id) {
            continue;
        }
        seen.push(table_id);
        infos.push((schema.read().id, table_id));
    }
    infos
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_model::{ActionType, JobVersion};

    fn sub_job(type_: ActionType, state: JobState, schema_state: SchemaState, revertible: bool) -> SubJob {
        let mut sub = SubJob::default();
        (sub.type_, sub.state, sub.schema_state, sub.revertible) = (type_, state, schema_state, revertible);
        sub
    }

    /// Go `TestApplyStepOutcomeGuards`, `discardRevertibleSubJobFailure uses
    /// committed sub-job state on restore`.
    #[test]
    fn a_discarded_failure_restores_the_committed_sub_job_state() {
        for (name, sub, failed, want) in [
            (
                "foreign key in write only",
                sub_job(ActionType::ACTION_ADD_FOREIGN_KEY, JobState::RUNNING, SchemaState::WRITE_ONLY, true),
                JobState::ROLLINGBACK,
                JobState::CANCELLING,
            ),
            (
                "rolling back modify column",
                sub_job(ActionType::ACTION_MODIFY_COLUMN, JobState::RUNNING, SchemaState::NONE, false),
                JobState::ROLLINGBACK,
                JobState::CANCELLING,
            ),
            (
                // Even at StateNone, `rollingback_modify_column` may need to clear
                // PreventNullInsertFlag or ChangingFieldType from a prior step.
                "cancelled modify column",
                sub_job(ActionType::ACTION_MODIFY_COLUMN, JobState::RUNNING, SchemaState::NONE, false),
                JobState::CANCELLED,
                JobState::CANCELLING,
            ),
            (
                "never started modify column",
                sub_job(ActionType::ACTION_MODIFY_COLUMN, JobState::NONE, SchemaState::NONE, false),
                JobState::CANCELLED,
                JobState::CANCELLED,
            ),
        ] {
            let mut job = Job::default();
            job.id = 31;
            job.version = JobVersion::V2;
            job.type_ = ActionType::ACTION_MULTI_SCHEMA_CHANGE;
            job.state = JobState::RUNNING;
            job.multi_schema_info = Some(GoShared::new(tidb_model::MultiSchemaInfo {
                revertible: true,
                sub_jobs: vec![
                    sub_job(ActionType::ACTION_ADD_INDEX, JobState::RUNNING, SchemaState::WRITE_REORGANIZATION, false),
                    sub,
                    sub_job(ActionType::ACTION_ADD_COLUMN, JobState::QUEUEING, SchemaState::NONE, true),
                ]
                .into(),
                ..Default::default()
            }));
            let entry_bytes = job.encode(true).unwrap();

            let sub_jobs = sub_jobs_of(&job);
            sub_jobs[1].write().state = failed;
            let error = DdlPlanError::plain_refusal("mock sub-job failure");
            let mut proxy = Job::default();
            proxy.error = Some(GoShared::new(error.to_job_error()));
            let mut store = crate::job_txn::EmptySnapshot;
            let txn = JobTxn::new(&mut store, 1, crate::job_txn::unused_step_session(crate::StartMode::Normal));
            discard_revertible_sub_job_failure(
                &txn, &mut job, &sub_jobs, 1, 0, &sub_jobs[1], &proxy, Some(error), false,
            );
            let outcome = txn.session().step_ctx.step_outcome.lock().unwrap().take().expect("an outcome");
            assert!(outcome.discard_writes && outcome.restore_entry_job, "{name}");
            let restored = super::super::step_savepoint::restore_job(
                &entry_bytes, &job, outcome.err.as_ref(), outcome.panicked, outcome.apply_job_delta,
            )
            .unwrap();
            assert_eq!(restored.state, JobState::ROLLINGBACK, "{name}");
            let states: Vec<_> = sub_jobs_of(&restored).iter().map(|sub| sub.read().state).collect();
            assert_eq!(states, [JobState::CANCELLING, want, JobState::CANCELLED], "{name}");
        }
    }
}
