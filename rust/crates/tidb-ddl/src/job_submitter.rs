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

//! Go `pkg/ddl/job_submitter.go`: the jobs a node's sessions submit go
//! through one channel; one loop takes whatever is queued as a batch, merges
//! CREATE TABLE jobs under `tidb_enable_fast_create_table`, and inserts the
//! batch into the job table in one transaction.

use std::sync::Arc;
use std::time::Duration;

use tidb_ddl_jobsubmit::JobSpec;
use tidb_model::{ActionType, GoField, GoShared, InvolvingSchemaInfo, JobArgsValue};
use tidb_store_driver_txn::transaction::{RealOptimisticTransactionOpener, StoreClient};

use crate::real_tikv_ddl::{ClusterDdlError, DdlJobDoneChMap};

/// Go `jobSubmitResult`: the submitted job's id, and the table id a merged
/// CREATE TABLE gave this session's table.
#[derive(Clone, Debug)]
pub(crate) struct JobSubmitResult {
    pub(crate) job_id: i64,
    pub(crate) action: ActionType,
    /// The id of the table this submission created, when its CREATE TABLE
    /// was merged into a CREATE TABLES job.
    pub(crate) merged_table_id: Option<i64>,
}

type ResultCh = crossbeam_channel::Sender<Result<JobSubmitResult, ClusterDdlError>>;

/// Go `JobWrapper`: one job and the result channels of every submission it
/// carries (several once merged).
struct JobWrapper {
    spec: JobSpec,
    result_ch: Vec<ResultCh>,
}

impl JobWrapper {
    /// Go `JobWrapper.NotifyResult`.
    fn notify_result(&self, result: &Result<(), ClusterDdlError>) {
        let merged = self.result_ch.len() > 1;
        for (position, result_ch) in self.result_ch.iter().enumerate() {
            let answer = match result {
                Ok(()) => Ok(JobSubmitResult {
                    job_id: self.spec.job.id,
                    action: self.spec.job.type_,
                    merged_table_id: merged
                        .then(|| merged_table_id(&self.spec, position))
                        .flatten(),
                }),
                Err(error) => Err(error.clone()),
            };
            let _ = result_ch.send(answer);
        }
    }
}

/// The table id the `position`-th submission of a merged job got.
fn merged_table_id(spec: &JobSpec, position: usize) -> Option<i64> {
    let JobArgsValue::BatchCreateTable(Some(args)) = &spec.args else {
        return None;
    };
    let tables = args.read().tables.get().handles();
    let table = tables.get(position)?.as_ref()?;
    let info = table.read().table_info.get()?;
    let id = info.read().id;
    Some(id)
}

/// Go `batchAddingJobs`: the submit channel's capacity.
const BATCH_ADDING_JOBS: usize = 100;

/// Go `JobSubmitter.limitJobCh` as its submit loop reads it: the
/// `afterGetJobFromLimitCh` callback's argument.
pub struct LimitJobCh(crossbeam_channel::Receiver<JobWrapper>);

impl LimitJobCh {
    /// Go `len(ch)`: the jobs queued behind the one just taken.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no job is queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Go `JobSubmitter`: the node's channel into its submit loop.
#[derive(Clone)]
pub(crate) struct JobSubmitter {
    limit_job_ch: crossbeam_channel::Sender<JobWrapper>,
}

impl JobSubmitter {
    /// Go `JobSubmitter.submitLoop`, started with the DDL.
    pub(crate) fn start<S>(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
        timeout: Duration,
        ddl_job_done_ch_map: Arc<DdlJobDoneChMap>,
        server_state: Arc<dyn tidb_ddl_serverstate::Syncer>,
    ) -> Self
    where
        S: StoreClient + Send + Sync + 'static,
    {
        let (limit_job_ch, receiver) = crossbeam_channel::bounded(BATCH_ADDING_JOBS);
        std::thread::Builder::new()
            .name("ddl-job-submitter".to_owned())
            .spawn(move || {
                submit_loop(
                    receiver,
                    &opener,
                    sess_pool.as_ref(),
                    timeout,
                    &ddl_job_done_ch_map,
                    server_state.as_ref(),
                )
            })
            .expect("the DDL job submitter thread starts");
        Self { limit_job_ch }
    }

    /// Go `executor.deliveryJob` and the wait on its result channel.
    pub(crate) fn delivery_job(&self, spec: JobSpec) -> Result<JobSubmitResult, ClusterDdlError> {
        let (result_ch, result) = crossbeam_channel::bounded(1);
        self.limit_job_ch
            .send(JobWrapper {
                spec,
                result_ch: vec![result_ch],
            })
            .map_err(|_| {
                ClusterDdlError::NotCommitted("the DDL job submitter is stopped".to_owned())
            })?;
        result.recv().map_err(|_| {
            ClusterDdlError::NotCommitted("the DDL job submitter is stopped".to_owned())
        })?
    }
}

/// Go `executor.submitJobWithoutWaiting` (74567244061): writes a job to the
/// DDL job table and returns its ID and done signal without waiting for it to
/// run. The caller owns the done signal and removes it with
/// [`DdlJobDoneChMap::delete`]. If `ctx` ends after the job was handed to the
/// submitter, a thread waits for the late acknowledgement and removes the done
/// signal, so a retiring owner does not leave it behind.
pub(crate) fn submit_job_without_waiting(
    submitter: &JobSubmitter,
    ctx: &tidb_gocontext::Context,
    executor_ctx: &tidb_gocontext::Context,
    ddl_job_done_ch_map: &Arc<DdlJobDoneChMap>,
    spec: JobSpec,
) -> Result<(i64, Arc<crate::real_tikv_ddl::JobDoneCh>), ClusterDdlError> {
    let stopped = || ClusterDdlError::NotCommitted("the DDL job submitter is stopped".to_owned());
    let ctx_err = |ctx: &tidb_gocontext::Context| {
        ClusterDdlError::NotCommitted(
            ctx.err()
                .map_or_else(|| "context canceled".to_owned(), |error| error.to_string()),
        )
    };
    // Buffered, so the submitter never blocks on a caller that left.
    let (result_ch, result) = crossbeam_channel::bounded(1);
    let job_w = JobWrapper {
        spec,
        result_ch: vec![result_ch],
    };
    crossbeam_channel::select! {
        send(submitter.limit_job_ch, job_w) -> sent => sent.map_err(|_| stopped())?,
        recv(ctx.done()) -> _ => return Err(ctx_err(ctx)),
    }
    crossbeam_channel::select! {
        recv(result) -> answer => {
            let answer = answer.map_err(|_| stopped())??;
            let done = ddl_job_done_ch_map.load(answer.job_id).ok_or_else(|| {
                ClusterDdlError::NotCommitted(format!(
                    "done channel of DDL job {} is not registered",
                    answer.job_id
                ))
            })?;
            Ok((answer.job_id, done))
        }
        recv(ctx.done()) -> _ => {
            let ddl_job_done_ch_map = Arc::clone(ddl_job_done_ch_map);
            let executor_ctx = executor_ctx.clone();
            std::thread::spawn(move || {
                crossbeam_channel::select! {
                    recv(result) -> answer => {
                        if let Ok(Ok(answer)) = answer {
                            ddl_job_done_ch_map.delete(answer.job_id);
                        }
                    }
                    recv(executor_ctx.done()) -> _ => {}
                }
            });
            Err(ctx_err(ctx))
        }
    }
}

/// Go `submitLoop`: a job, and every job queued behind it, are one batch.
fn submit_loop<S: StoreClient>(
    receiver: crossbeam_channel::Receiver<JobWrapper>,
    opener: &Arc<RealOptimisticTransactionOpener<S>>,
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    timeout: Duration,
    ddl_job_done_ch_map: &DdlJobDoneChMap,
    server_state: &dyn tidb_ddl_serverstate::Syncer,
) {
    let mut ch = LimitJobCh(receiver);
    while let Ok(job_w) = ch.0.recv() {
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh",
            &mut ch,
        );
        let job_len = ch.len();
        let mut job_ws = Vec::with_capacity(job_len + 1);
        job_ws.push(job_w);
        for _ in 0..job_len {
            match ch.0.recv() {
                Ok(job_w) => job_ws.push(job_w),
                Err(_) => break,
            }
        }
        add_batch_ddl_jobs(
            job_ws,
            opener,
            sess_pool,
            timeout,
            ddl_job_done_ch_map,
            server_state,
        );
    }
}

/// Go `addBatchDDLJobs`.
fn add_batch_ddl_jobs<S: StoreClient>(
    mut job_ws: Vec<JobWrapper>,
    opener: &Arc<RealOptimisticTransactionOpener<S>>,
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    timeout: Duration,
    ddl_job_done_ch_map: &DdlJobDoneChMap,
    server_state: &dyn tidb_ddl_serverstate::Syncer,
) {
    // BDR denies storage class interval recalculation, and a denied job fails
    // its whole batch, so these background jobs are submitted apart from user
    // DDL.
    let (recalc_job_ws, other_job_ws) = split_storage_class_interval_recalc_jobs(job_ws);
    if !recalc_job_ws.is_empty() && !other_job_ws.is_empty() {
        add_batch_ddl_jobs(
            other_job_ws,
            opener,
            sess_pool,
            timeout,
            ddl_job_done_ch_map,
            server_state,
        );
        add_batch_ddl_jobs(
            recalc_job_ws,
            opener,
            sess_pool,
            timeout,
            ddl_job_done_ch_map,
            server_state,
        );
        return;
    }
    if !recalc_job_ws.is_empty() {
        // Go `SubmitBatch` admits every job the submitter writes. Rust's DDL
        // builders admit theirs before delivering them; the recalculator's
        // jobs, built on the owner, are admitted here.
        let mut job_ws = recalc_job_ws;
        if let Err(error) = admit_recalc_jobs(opener, timeout, server_state, &mut job_ws) {
            for job_w in &job_ws {
                job_w.notify_result(&Err(error.clone()));
            }
            return;
        }
        insert_ddl_jobs(job_ws, opener, sess_pool, timeout, ddl_job_done_ch_map);
        return;
    }
    job_ws = other_job_ws;
    let fast_create =
        tidb_vardef::ENABLE_FAST_CREATE_TABLE.load(std::sync::atomic::Ordering::SeqCst);
    if fast_create {
        match merge_create_table_jobs(job_ws) {
            Ok(merged) => job_ws = merged,
            Err((error, unmerged)) => {
                tidb_ddl_logutil::ddl_logger().warn(
                    "failed to merge create table jobs",
                    &[tidb_log::Field::new(
                        "error",
                        tidb_log::Value::Str(format!("{error:?}")),
                    )],
                );
                job_ws = unmerged;
            }
        }
    }
    insert_ddl_jobs(job_ws, opener, sess_pool, timeout, ddl_job_done_ch_map);
}

/// Go `addBatchDDLJobs2Table`'s write of an admitted batch.
fn insert_ddl_jobs<S: StoreClient>(
    mut job_ws: Vec<JobWrapper>,
    opener: &Arc<RealOptimisticTransactionOpener<S>>,
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    timeout: Duration,
    ddl_job_done_ch_map: &DdlJobDoneChMap,
) {
    let mut specs: Vec<JobSpec> = job_ws.iter_mut().map(|job_w| job_w.spec.clone()).collect();
    let result = crate::real_tikv_ddl::gen_gid_and_insert_jobs_with_retry(
        Arc::clone(opener),
        sess_pool,
        &mut specs,
        timeout,
        |specs| Some(ddl_job_done_ch_map.register_job_done_channels(specs)),
    );
    for (job_w, spec) in job_ws.iter_mut().zip(specs) {
        job_w.spec = spec;
        job_w.notify_result(&result);
    }
}

/// Go `SubmitBatch`'s per-job admission (`prepare_submit_batch`) for the
/// storage class interval recalculation jobs, over a snapshot of the current
/// metadata: a BDR primary denies them with ErrBDRRestrictedDDL.
fn admit_recalc_jobs<S: StoreClient>(
    opener: &Arc<RealOptimisticTransactionOpener<S>>,
    timeout: Duration,
    server_state: &dyn tidb_ddl_serverstate::Syncer,
    job_ws: &mut [JobWrapper],
) -> Result<(), ClusterDdlError> {
    use tidb_infoschema_issyncer::real_tikv_catalog::SnapshotMetaSnapshot;
    use tidb_store_driver_txn::cluster_table_storage::SessionTransaction;
    let preparation = SessionTransaction::begin(
        Arc::clone(opener),
        timeout,
        crate::real_tikv_ddl::ddl_transaction_options(),
    )?;
    let admitted = (|| {
        let mut snapshot = SnapshotMetaSnapshot::new(
            preparation
                .snapshot()
                .map_err(|error| ClusterDdlError::NotCommitted(error.to_string()))?,
        );
        let mut specs: Vec<JobSpec> = job_ws.iter().map(|job_w| job_w.spec.clone()).collect();
        tidb_ddl_jobsubmit::prepare_submit_batch(
            &mut snapshot,
            &mut specs,
            preparation.start_ts(),
            server_state.is_upgrading_state(),
        )?;
        for (job_w, spec) in job_ws.iter_mut().zip(specs) {
            job_w.spec = spec;
        }
        Ok(())
    })();
    let _ = preparation.rollback();
    admitted
}

/// Go `splitStorageClassIntervalRecalcJobs`.
fn split_storage_class_interval_recalc_jobs(
    job_ws: Vec<JobWrapper>,
) -> (Vec<JobWrapper>, Vec<JobWrapper>) {
    job_ws.into_iter().partition(|job_w| {
        job_w.spec.job.type_ == ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL
    })
}

/// Go `mergeCreateTableJobs`: the CREATE TABLE jobs of one schema, without
/// pre-allocated ids or foreign keys, go as CREATE TABLES jobs of up to eight
/// tables. On error the batch is answered as submitted.
fn merge_create_table_jobs(
    job_ws: Vec<JobWrapper>,
) -> Result<Vec<JobWrapper>, (ClusterDdlError, Vec<JobWrapper>)> {
    if job_ws.len() <= 1 {
        return Ok(job_ws);
    }
    let mut res_job_ws = Vec::with_capacity(job_ws.len());
    // Go `mergeKey`: the merged job keeps the first job's
    // `CheckSchemaReadOnly` and `SessionVars`, so both must describe every
    // CREATE in the batch.
    let mut mergeable: Vec<((String, bool, Option<String>), Vec<JobWrapper>)> = Vec::new();
    for job_w in job_ws {
        // Jobs with pre-allocated ids are not merged.
        if job_w.spec.job.type_ != ActionType::ACTION_CREATE_TABLE || job_w.spec.id_allocated {
            res_job_ws.push(job_w);
            continue;
        }
        // ActionCreateTables does not support foreign keys.
        if create_table_has_foreign_keys(&job_w.spec) {
            res_job_ws.push(job_w);
            continue;
        }
        // CreateTables only takes tables of one schema.
        let key = (
            job_w.spec.job.schema_name.to_string(),
            job_w.spec.job.check_schema_read_only,
            job_w
                .spec
                .job
                .get_system_var(tidb_vardef::sysvar::DEFAULT_WEEK_FORMAT)
                .map(|mode| mode.to_string()),
        );
        match mergeable.iter_mut().find(|(other, _)| *other == key) {
            Some((_, jobs)) => jobs.push(job_w),
            None => mergeable.push((key, vec![job_w])),
        }
    }
    const MAX_BATCH_SIZE: usize = 8;
    let mut failure = None;
    for ((schema, _, _), jobs) in mergeable {
        let total = jobs.len();
        if total <= 1 {
            res_job_ws.extend(jobs);
            continue;
        }
        let mut jobs = jobs.into_iter().peekable();
        while jobs.peek().is_some() {
            let batch: Vec<JobWrapper> = jobs.by_ref().take(MAX_BATCH_SIZE).collect();
            let batch_size = batch.len();
            match merge_create_table_jobs_of_same_schema(batch) {
                Ok(merged) => {
                    tidb_ddl_logutil::ddl_logger().info(
                        "merge create table jobs",
                        &[
                            tidb_log::Field::new("schema", tidb_log::Value::Str(schema.clone())),
                            tidb_log::Field::new("total", tidb_log::Value::I64(total as i64)),
                            tidb_log::Field::new(
                                "batch_size",
                                tidb_log::Value::I64(batch_size as i64),
                            ),
                        ],
                    );
                    res_job_ws.push(merged);
                }
                Err((error, batch)) => {
                    failure.get_or_insert(error);
                    res_job_ws.extend(batch);
                }
            }
        }
    }
    match failure {
        Some(error) => Err((error, res_job_ws)),
        None => Ok(res_job_ws),
    }
}

fn create_table_has_foreign_keys(spec: &JobSpec) -> bool {
    let JobArgsValue::CreateTable(Some(args)) = &spec.args else {
        return false;
    };
    args.read()
        .table_info
        .get()
        .is_some_and(|info| !info.read().foreign_keys.is_empty())
}

/// Go `buildQueryStringFromJobs`: each query trimmed and ended by `;`,
/// joined by a space.
fn build_query_string_from_jobs(jobs: &[JobWrapper]) -> String {
    jobs.iter()
        .map(|job| {
            let query = job.spec.job.query.to_string();
            let query = query.trim();
            if query.ends_with(';') {
                query.to_owned()
            } else {
                format!("{query};")
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Go `mergeCreateTableJobsOfSameSchema`.
fn merge_create_table_jobs_of_same_schema(
    mut job_ws: Vec<JobWrapper>,
) -> Result<JobWrapper, (ClusterDdlError, Vec<JobWrapper>)> {
    let Some(mut combined_job) = job_ws
        .first_mut()
        .and_then(|first| first.spec.job.deep_clone())
    else {
        return Err((
            ClusterDdlError::NotCommitted("expect non-empty jobs".to_owned()),
            job_ws,
        ));
    };
    combined_job.type_ = ActionType::ACTION_CREATE_TABLES;
    let mut tables = Vec::with_capacity(job_ws.len());
    let mut involving_schema_info = Vec::with_capacity(job_ws.len());
    let mut duplication = std::collections::HashSet::new();
    for job in &job_ws {
        let JobArgsValue::CreateTable(Some(args)) = &job.spec.args else {
            return Err((
                ClusterDdlError::NotCommitted(
                    "a CREATE TABLE job without its arguments".to_owned(),
                ),
                job_ws,
            ));
        };
        let args = args.read().clone();
        let name = args
            .table_info
            .get()
            .map(|info| info.read().name.lowercase().to_owned())
            .unwrap_or_default();
        if !duplication.insert(name.clone()) {
            // An error even under CREATE TABLE IF NOT EXISTS.
            return Err((
                ClusterDdlError::Plan(tidb_ddl_build::plan_error::DdlPlanError::from(
                    tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                        .fast_gen_by_args(&["can not batch create tables with same name".into()]),
                )),
                job_ws,
            ));
        }
        involving_schema_info.push(InvolvingSchemaInfo {
            database: job.spec.job.schema_name.clone(),
            table: name.into(),
            ..InvolvingSchemaInfo::default()
        });
        tables.push(args);
    }
    combined_job.involving_schema_info = involving_schema_info.into();
    combined_job.query = build_query_string_from_jobs(&job_ws).into();
    let result_ch = job_ws
        .iter_mut()
        .flat_map(|job| std::mem::take(&mut job.result_ch))
        .collect();
    Ok(JobWrapper {
        spec: JobSpec {
            job: combined_job,
            args: JobArgsValue::BatchCreateTable(Some(GoShared::new(
                tidb_model::BatchCreateTableArgs {
                    tables: GoField::new(tables.into()),
                },
            ))),
            id_allocated: false,
        },
        result_ch,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_model::{CreateTableArgs, Job, TableInfo};

    fn create_table(
        schema: &str,
        table: &str,
        query: &str,
        foreign_key: bool,
    ) -> (
        JobWrapper,
        crossbeam_channel::Receiver<Result<JobSubmitResult, ClusterDdlError>>,
    ) {
        let mut info = TableInfo {
            name: tidb_ast::CiString::new(table),
            ..TableInfo::default()
        };
        if foreign_key {
            info.foreign_keys = vec![tidb_model::table::FKInfo::default()].into();
        }
        let mut job = Job::default();
        job.type_ = ActionType::ACTION_CREATE_TABLE;
        job.schema_name = schema.into();
        job.query = query.into();
        let (result_ch, result) = crossbeam_channel::bounded(1);
        (
            JobWrapper {
                spec: JobSpec {
                    job,
                    args: JobArgsValue::CreateTable(Some(GoShared::new(CreateTableArgs {
                        table_info: GoField::new(Some(GoShared::new(info))),
                        ..CreateTableArgs::default()
                    }))),
                    id_allocated: false,
                },
                result_ch: vec![result_ch],
            },
            result,
        )
    }

    fn summary(job_ws: &[JobWrapper]) -> Vec<(String, String, usize)> {
        job_ws
            .iter()
            .map(|job_w| {
                (
                    job_w.spec.job.type_.to_string(),
                    job_w.spec.job.query.to_string(),
                    job_w.result_ch.len(),
                )
            })
            .collect()
    }

    /// Go `TestMergeCreateTableJobs`'s rules: CREATE TABLE jobs of one schema
    /// merge (queries joined, every result channel kept); a table with a
    /// foreign key, a pre-allocated job, a lone job of its schema and any
    /// other action stay as they are.
    #[test]
    fn create_table_jobs_of_one_schema_merge_as_go() {
        let mut job_ws = Vec::new();
        let mut results = Vec::new();
        for (schema, table, query, fk) in [
            ("db", "t1", "create table t1(a int)", false),
            ("db", "t2", " create table t2(a int); ", false),
            ("db", "fk", "create table fk(a int)", true),
            ("other", "t3", "create table t3(a int)", false),
        ] {
            let (job_w, result) = create_table(schema, table, query, fk);
            job_ws.push(job_w);
            results.push(result);
        }
        let (mut allocated, _allocated_result) =
            create_table("db", "t4", "create table t4(a int)", false);
        allocated.spec.id_allocated = true;
        job_ws.push(allocated);
        let merged = merge_create_table_jobs(job_ws)
            .map_err(|(error, _)| error)
            .unwrap();
        let mut summary = summary(&merged);
        summary.sort();
        assert_eq!(
            summary,
            [
                (
                    "create table".to_owned(),
                    "create table fk(a int)".to_owned(),
                    1
                ),
                (
                    "create table".to_owned(),
                    "create table t3(a int)".to_owned(),
                    1
                ),
                (
                    "create table".to_owned(),
                    "create table t4(a int)".to_owned(),
                    1
                ),
                (
                    "create tables".to_owned(),
                    "create table t1(a int); create table t2(a int);".to_owned(),
                    2
                ),
            ]
        );
        let batch = merged
            .iter()
            .find(|job_w| job_w.spec.job.type_ == ActionType::ACTION_CREATE_TABLES)
            .unwrap();
        assert_eq!(
            batch
                .spec
                .job
                .involving_schema_info
                .snapshot()
                .iter()
                .map(|info| (info.database.to_string(), info.table.to_string()))
                .collect::<Vec<_>>(),
            [
                ("db".to_owned(), "t1".to_owned()),
                ("db".to_owned(), "t2".to_owned())
            ]
        );
    }

    fn merged_groups<K: Ord>(
        merged: &[JobWrapper],
        key: impl Fn(&Job) -> K,
    ) -> std::collections::BTreeMap<K, Vec<String>> {
        let mut groups = std::collections::BTreeMap::<K, Vec<String>>::new();
        for job_w in merged {
            let names: Vec<String> = match &job_w.spec.args {
                JobArgsValue::BatchCreateTable(Some(args)) => args
                    .read()
                    .tables
                    .get()
                    .iter_deref()
                    .map(|arg| {
                        arg.read()
                            .table_info
                            .get()
                            .unwrap()
                            .read()
                            .name
                            .lowercase()
                            .to_owned()
                    })
                    .collect(),
                JobArgsValue::CreateTable(Some(args)) => {
                    vec![args
                        .read()
                        .table_info
                        .get()
                        .unwrap()
                        .read()
                        .name
                        .lowercase()
                        .to_owned()]
                }
                _ => unreachable!(),
            };
            let mut names = names;
            names.sort();
            groups
                .entry(key(&job_w.spec.job))
                .or_default()
                .extend(names);
        }
        groups
    }

    /// Go `TestMergeCreateTableJobs` "week mode is part of the merge key":
    /// the merged job keeps the first job's `SessionVars`.
    #[test]
    fn week_mode_is_part_of_the_merge_key() {
        let mut job_ws = Vec::new();
        for (i, mode) in ["", "0", "3", "3"].into_iter().enumerate() {
            let (mut job_w, _) = create_table("db", &format!("t{i}"), "create table", false);
            if !mode.is_empty() {
                job_w.spec.job.session_vars =
                    Some(GoShared::new(std::collections::BTreeMap::from([(
                        "default_week_format".to_owned(),
                        mode.into(),
                    )])));
            }
            job_ws.push(job_w);
        }
        let merged = merge_create_table_jobs(job_ws)
            .map_err(|(error, _)| error)
            .unwrap();
        assert_eq!(merged.len(), 3);
        let groups = merged_groups(&merged, |job| {
            job.get_system_var("default_week_format")
                .map(|mode| mode.to_string())
                .unwrap_or_default()
        });
        assert_eq!(groups[""], ["t0"]);
        assert_eq!(groups["0"], ["t1"]);
        assert_eq!(groups["3"], ["t2", "t3"]);
    }

    /// Go `TestMergeCreateTableJobs` "replica writer bypass is not shared
    /// across jobs".
    #[test]
    fn replica_writer_bypass_is_not_shared_across_jobs() {
        let mut job_ws = Vec::new();
        for (i, check) in [false, true, true].into_iter().enumerate() {
            let (mut job_w, _) = create_table("db", &format!("t{i}"), "create table", false);
            job_w.spec.job.check_schema_read_only = check;
            job_ws.push(job_w);
        }
        let merged = merge_create_table_jobs(job_ws)
            .map_err(|(error, _)| error)
            .unwrap();
        assert_eq!(merged.len(), 2);
        for job_w in &merged {
            let want = if job_w.spec.job.check_schema_read_only {
                ActionType::ACTION_CREATE_TABLES
            } else {
                ActionType::ACTION_CREATE_TABLE
            };
            assert_eq!(job_w.spec.job.type_, want);
        }
        let groups = merged_groups(&merged, |job| job.check_schema_read_only);
        assert_eq!(groups[&false], ["t0"]);
        assert_eq!(groups[&true], ["t1", "t2"]);
    }

    /// Go `mergeCreateTableJobsOfSameSchema`: two tables of one name refuse
    /// the merge, and the batch is submitted as it came.
    #[test]
    fn a_duplicated_table_name_leaves_the_batch_unmerged() {
        let (first, _first_result) = create_table("db", "t", "create table t(a int)", false);
        let (second, _second_result) = create_table("db", "T", "create table T(a int)", false);
        let Err((error, unmerged)) = merge_create_table_jobs(vec![first, second]) else {
            panic!("the merge is refused");
        };
        assert!(
            format!("{error:?}").contains("can not batch create tables with same name"),
            "{error:?}"
        );
        assert_eq!(summary(&unmerged).len(), 2);
    }

    /// Go `NotifyResult`: every submission a merged job carries gets the
    /// job's id, and here the id its own table was given.
    #[test]
    fn a_merged_job_answers_each_submission_with_its_table() {
        let (first, first_result) = create_table("db", "t1", "create table t1(a int)", false);
        let (second, second_result) = create_table("db", "t2", "create table t2(a int)", false);
        let mut merged = merge_create_table_jobs(vec![first, second])
            .map_err(|(error, _)| error)
            .unwrap();
        let batch = merged.pop().unwrap();
        let JobArgsValue::BatchCreateTable(Some(args)) = &batch.spec.args else {
            panic!("a CREATE TABLES job");
        };
        for (position, table) in args.read().tables.get().handles().into_iter().enumerate() {
            table.unwrap().read().table_info.get().unwrap().write().id = 100 + position as i64;
        }
        let mut batch = batch;
        batch.spec.job.id = 7;
        batch.notify_result(&Ok(()));
        let first = first_result.recv().unwrap().unwrap();
        let second = second_result.recv().unwrap().unwrap();
        assert_eq!((first.job_id, first.merged_table_id), (7, Some(100)));
        assert_eq!((second.job_id, second.merged_table_id), (7, Some(101)));
        assert_eq!(first.action, ActionType::ACTION_CREATE_TABLES);
    }

    fn recalc_spec(id: i64) -> JobSpec {
        let mut job = Job::default();
        job.id = id;
        job.type_ = ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL;
        JobSpec {
            job,
            args: JobArgsValue::ModifyTableEngineAttribute(Some(GoShared::new(
                tidb_model::ModifyTableEngineAttributeArgs::default(),
            ))),
            id_allocated: false,
        }
    }

    /// Go `TestSubmitJobWithoutWaitingCleansUpLateAcknowledgement`: a caller
    /// that leaves after its job was handed to the submitter does not leave
    /// the job's done signal behind.
    #[test]
    fn submit_job_without_waiting_cleans_up_late_acknowledgement() {
        let (limit_job_ch, receiver) = crossbeam_channel::bounded(1);
        let submitter = JobSubmitter { limit_job_ch };
        let done_map = Arc::new(DdlJobDoneChMap::default());
        let (executor_ctx, _cancel_executor) =
            tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        let (ctx, cancel) =
            tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        let submitted = std::thread::spawn({
            let done_map = Arc::clone(&done_map);
            move || {
                submit_job_without_waiting(
                    &submitter,
                    &ctx,
                    &executor_ctx,
                    &done_map,
                    recalc_spec(0),
                )
                .err()
            }
        });
        let job_w = receiver.recv().unwrap();
        cancel.cancel();
        assert!(
            submitted.join().unwrap().is_some(),
            "the cancelled caller gets an error"
        );
        // The submitter writes the job and registers its done signal afterwards.
        let _keep = done_map.register_job_done_channels(&[recalc_spec(1)]);
        job_w.result_ch[0]
            .send(Ok(JobSubmitResult {
                job_id: 1,
                action: ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL,
                merged_table_id: None,
            }))
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while done_map.load(1).is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "the late acknowledgement removes the done signal"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Go master `splitStorageClassIntervalRecalcJobs` (74567244061): BDR
    /// denies the recalculation jobs, so they are split from user DDL in
    /// submission order.
    #[test]
    fn storage_class_interval_recalc_jobs_split_from_user_ddl() {
        let (create, _create_result) = create_table("db", "t1", "create table t1(a int)", false);
        let (recalc_ch, _recalc_result) = crossbeam_channel::bounded(1);
        let recalc = JobWrapper {
            spec: recalc_spec(0),
            result_ch: vec![recalc_ch],
        };
        let (recalc_jobs, other_jobs) =
            split_storage_class_interval_recalc_jobs(vec![recalc, create]);
        assert_eq!(recalc_jobs.len(), 1);
        assert_eq!(
            recalc_jobs[0].spec.job.type_,
            ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL
        );
        assert_eq!(other_jobs.len(), 1);
        assert_eq!(
            other_jobs[0].spec.job.type_,
            ActionType::ACTION_CREATE_TABLE
        );
    }
}
