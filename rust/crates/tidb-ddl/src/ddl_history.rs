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

//! Go `ddl_history.go`: the cluster's running and historical DDL jobs.

use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_ddl_jobsubmit::wrap_key_2_string;
use tidb_kv::transaction::BufferMutation;
use tidb_meta::key;
use tidb_model::Job;

/// The cluster's DDL jobs, Go's `mysql.tidb_ddl_job` and meta
/// `DDLJobHistory`, where a front end keeps them in a shared store rather
/// than in its own catalog.
pub trait DdlJobHistoryStore: Send + Sync {
    /// Go `IterAllDDLJobs`' order: the running jobs (`GetAllDDLJobs`, by job
    /// ID), then the meta history newest first
    /// (`GetLastHistoryDDLJobsIterator`).
    fn all_ddl_jobs(&self) -> Result<(Vec<tidb_model::Job>, Vec<tidb_model::Job>), String>;

    /// Go `DDLJobRetriever.initial`'s reads (5f929142dfb): the running jobs
    /// unless `filter.skip_running_jobs`, then -- unless
    /// `filter.skip_history_jobs` -- the history newest first through
    /// `GetLastHistoryDDLJobsIteratorWithFilter`. The reader's Selection
    /// still filters every row, so a store may answer with every job.
    fn ddl_jobs_with_filter(
        &self,
        filter: &DdlJobsFilter,
    ) -> Result<(Vec<tidb_model::Job>, Vec<tidb_model::Job>), String> {
        let _ = filter;
        self.all_ddl_jobs()
    }

    /// Go `ScanHistoryDDLJobs` over a fresh transaction's meta: the history
    /// newest first -- from `start_job_id` down when it is set -- up to
    /// `limit` jobs.
    fn scan_history_ddl_jobs(&self, start_job_id: i64, limit: i32) -> Result<Vec<tidb_model::Job>, String>;

    /// Go `GetDDLInfoWithNewTxn`: in a new transaction, the first general
    /// and the first reorganization job of `mysql.tidb_ddl_job`
    /// (`get2JobsFromTable`) and the schema version with a non-empty diff.
    fn get_ddl_info(&self) -> Result<DdlInfo, String>;
}

/// Go `DDLJobRetriever.initial`'s use of `InfoSchemaDDLExtractor`: which
/// job sets to read, and the history iterator's filter.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DdlJobsFilter {
    /// No `state` predicate names a running state.
    pub skip_running_jobs: bool,
    /// No `state` predicate names `cancelled` or `synced`.
    pub skip_history_jobs: bool,
    /// `ColPredicates["db_name"]`.
    pub schema_names: std::collections::BTreeSet<String>,
    /// `ColPredicates["table_name"]`.
    pub table_names: std::collections::BTreeSet<String>,
    /// `MinJobID`: the history's lower bound, zero for none.
    pub min_job_id: i64,
}

impl DdlJobsFilter {
    /// The retriever's state rule: a `state` predicate reads the history
    /// only for `cancelled` / `synced`, and the running jobs only for any
    /// other state.
    #[must_use]
    pub fn new(
        states: Option<&std::collections::BTreeSet<String>>,
        schema_names: std::collections::BTreeSet<String>,
        table_names: std::collections::BTreeSet<String>,
        min_job_id: i64,
    ) -> Self {
        let (mut skip_running_jobs, mut skip_history_jobs) = (false, false);
        if let Some(states) = states {
            skip_running_jobs = true;
            skip_history_jobs = true;
            for state in states {
                let state = state.to_lowercase();
                if state == "cancelled" || state == "synced" {
                    skip_history_jobs = false;
                } else {
                    skip_running_jobs = false;
                }
            }
        }
        Self { skip_running_jobs, skip_history_jobs, schema_names, table_names, min_job_id }
    }
}

/// Go `get2JobsFromTable` over `mysql.tidb_ddl_job`'s rows in job order:
/// the first job that needs no reorganization (`not reorg order by job_id
/// limit 1`), then the first that may (`reorg order by job_id limit 1`).
#[must_use]
pub fn get_2_jobs_from_table(jobs: &[tidb_model::Job]) -> Vec<tidb_model::Job> {
    let general = jobs.iter().find(|job| !job.may_need_reorg());
    let reorg = jobs.iter().find(|job| job.may_need_reorg());
    general.into_iter().chain(reorg).cloned().collect()
}

/// Runs `read` on a session of the DDL's pool (Go `sess.NewSession` over a
/// pooled context). An unavailable pool is an error, as with Go Pool.Get.
pub fn with_pool_session<T>(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    read: impl FnOnce(&tidb_ddl_systable::DdlSession) -> Result<T, String>,
) -> Result<T, String> {
    let pool = sess_pool.sess_pool().ok_or_else(|| "the DDL session pool has no sessions".to_owned())?;
    pool.get().map_err(|error| error.to_string()).and_then(|sess_ctx| {
        let result = read(&tidb_ddl_session::Session::new(std::sync::Arc::clone(&sess_ctx)));
        pool.put(sess_ctx);
        result
    })
}

/// Go `ddl.Info`, as `ADMIN SHOW DDL` reads it.
#[derive(Debug, Default)]
pub struct DdlInfo {
    /// Go `Info.SchemaVer`.
    pub schema_ver: i64,
    /// Go `Info.Jobs`: the general job, then the reorganization job.
    pub jobs: Vec<tidb_model::Job>,
}

/// Go `DefNumGetDDLHistoryJobs`.
pub const DEF_NUM_GET_DDL_HISTORY_JOBS: i32 = 2048;

/// Go `DefNumHistoryJobs`: the default number of history jobs.
pub const DEF_NUM_HISTORY_JOBS: usize = 10;

/// Go `ScanHistoryDDLJobs`: without a start, the last `limit` (default
/// [`DEF_NUM_GET_DDL_HISTORY_JOBS`]) history jobs; with one, a limit is
/// required and the jobs run down from `start_job_id`.
pub fn scan_history_ddl_jobs<T: tidb_meta::transaction::MetaTransaction>(
    m: &tidb_meta::transaction::Mutator<T>,
    start_job_id: i64,
    mut limit: i32,
) -> Result<Vec<tidb_model::Job>, String> {
    let mut iterator = if start_job_id == 0 {
        if limit == 0 {
            limit = DEF_NUM_GET_DDL_HISTORY_JOBS;
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/history-ddl-jobs-limit", |val| {
                if let Some(inject_limit) = val.as_int() {
                    limit = i32::try_from(inject_limit).unwrap_or(limit);
                }
            });
        }
        m.get_last_history_ddl_jobs_iterator::<tidb_model::Job>()
    } else {
        if limit == 0 {
            return Err("when 'start_job_id' is specified, it must work with a 'limit'".to_owned());
        }
        m.get_history_ddl_jobs_iterator::<tidb_model::Job>(start_job_id)
    }
    .map_err(|error| error.to_string())?;
    let mut jobs = Vec::new();
    iterator.get_last_jobs(limit, &mut jobs).map_err(|error| error.to_string())?;
    Ok(jobs)
}

/// Go `compactCancelledJobArgsForHistory`: drops the arguments of a
/// cancelled job whose history entry is too large (keeping a refresh
/// cutover's `NewMLogID`, which deferred placement GC and the DDL sanity
/// checks still read); false when the job's arguments cannot be compacted.
pub fn compact_cancelled_job_args_for_history(job: &mut tidb_model::Job) -> bool {
    if job.type_ == tidb_model::ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER {
        if job.version != tidb_model::JobVersion::V1 && job.version != tidb_model::JobVersion::V2 {
            return false;
        }
        let new_mlog_id = match tidb_model::get_refresh_materialized_view_complete_out_of_place_cutover_args(job) {
            Ok(Some(args)) => args.read().new_mlog_id,
            _ => return false,
        };
        job.clear_decoded_args();
        job.raw_args = None;
        job.fill_args(Some(tidb_model::GoShared::new(tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs {
            new_mlog_id,
            ..Default::default()
        })));
        return true;
    }
    job.clear_decoded_args();
    job.raw_args = None;
    if let Some(info) = job.multi_schema_info.as_ref() {
        let sub_jobs = &info.read().sub_jobs;
        for (i, sub) in sub_jobs.handles().into_iter().enumerate() {
            if let Some(sub) = sub {
                let mut cloned = sub.read().clone();
                cloned.raw_args = None;
                sub_jobs.set(i, Some(tidb_model::GoShared::new(cloned)));
            }
        }
    }
    true
}

fn is_entry_too_large(error: &tidb_terror::MysqlError) -> bool {
    error.code == tidb_errno::errcode::ErrEntryTooLarge
}

/// Go `ddl.AddHistoryDDLJob` on the step's session: `addHistoryDDLJob2Table`'s
/// `insert ignore` (whose failure Go only logs), then the meta
/// `DDLJobHistory` entry. A cancelled job too large for either is retried
/// once with compacted arguments.
pub(crate) fn add_history_ddl_job(
    session: &crate::job_txn::StepSession,
    start_ts: u64,
    job: &mut Job,
    update_raw_args: bool,
    writes: &mut Vec<BufferMutation>,
) -> Result<(), DdlPlanError> {
    let encoded = job.encode(update_raw_args).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    let table_err = add_history_ddl_job_2_table(session, start_ts, job, &encoded).err();
    if let Some(error) = &table_err {
        if job.is_cancelled() && is_entry_too_large(error) && compact_cancelled_job_args_for_history(job) {
            return add_history_ddl_job_once(session, start_ts, job, writes);
        }
        log_history_table_failure(error);
    }
    // We always add the history DDL job to the job list at this moment.
    let meta_err = add_meta_history_ddl_job(job, encoded, writes);
    if let Err(error) = &meta_err {
        if job.is_cancelled()
            && error.equal(&tidb_kv::kv_errors::ERR_ENTRY_TOO_LARGE)
            && compact_cancelled_job_args_for_history(job)
        {
            if table_err.is_some() {
                return add_history_ddl_job_once(session, start_ts, job, writes);
            }
            let encoded = job.encode(true).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
            return add_meta_history_ddl_job(job, encoded, writes);
        }
    }
    meta_err
}

/// Go `addHistoryDDLJobOnce`, with `updateRawArgs`.
fn add_history_ddl_job_once(
    session: &crate::job_txn::StepSession,
    start_ts: u64,
    job: &mut Job,
    writes: &mut Vec<BufferMutation>,
) -> Result<(), DdlPlanError> {
    let encoded = job.encode(true).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    if let Err(error) = add_history_ddl_job_2_table(session, start_ts, job, &encoded) {
        log_history_table_failure(&error);
    }
    add_meta_history_ddl_job(job, encoded, writes)
}

fn log_history_table_failure(error: &tidb_terror::MysqlError) {
    tidb_ddl_logutil::ddl_logger().info(
        "failed to add DDL job to history table",
        &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
    );
}

/// Go `addHistoryDDLJob2Table`.
fn add_history_ddl_job_2_table(
    session: &crate::job_txn::StepSession,
    start_ts: u64,
    job: &Job,
    encoded: &[u8],
) -> Result<(), tidb_terror::MysqlError> {
    let quote = |text: &str| tidb_go_strconv::quote_bytes(text.as_bytes());
    let sql = format!(
        "insert ignore into mysql.tidb_ddl_history(job_id, job_meta, db_name, table_name, schema_ids, table_ids, create_time) values ({}, {}, {}, {}, {}, {}, {})",
        job.id,
        wrap_key_2_string(encoded),
        quote(&job.schema_name.to_string()),
        quote(&job.table_name.to_string()),
        quote(&job.schema_id.to_string()),
        quote(&job.table_id.to_string()),
        // Go `model.TSConvert2Time(job.StartTS).String()`.
        quote(&tidb_go_time_layout::go_unix_milli_string(
            tidb_model::GoTime::from_tso(job.start_ts).unix_milli(),
        )),
    );
    session.execute(start_ts, &sql, "insert_history", &[]).map(|_| ())
}

/// Go `Mutator.AddHistoryDDLJob`: the meta `DDLJobHistory` entry, refused
/// like the memory buffer's `Set` when the entry is larger than
/// `txn-entry-size-limit` (the write itself is buffered until the step
/// commits).
fn add_meta_history_ddl_job(job: &Job, encoded: Vec<u8>, writes: &mut Vec<BufferMutation>) -> Result<(), DdlPlanError> {
    let key = key::ddl_job_history_kv_key(job.id);
    let size = (key.len() + encoded.len()) as u64;
    let limit = tidb_kv::txn_entry_size_limit();
    if size > limit {
        return Err(DdlPlanError::Source(
            tidb_kv::kv_errors::ERR_ENTRY_TOO_LARGE.gen_with_stack_by_args(&[(limit as i64).into(), (size as i64).into()]),
        ));
    }
    writes.push(BufferMutation::set(key, encoded)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `get2JobsFromTable`: the first general job and the first job that
    /// may reorganize, each the lowest job ID of its kind, general first.
    #[test]
    fn get_2_jobs_from_table_takes_the_first_of_each_kind() {
        use tidb_model::ActionType;
        let job = |id, type_| {
            let mut job = tidb_model::Job::default();
            job.id = id;
            job.type_ = type_;
            job
        };
        let jobs = [
            job(3, ActionType::ACTION_ADD_INDEX),
            job(4, ActionType::ACTION_CREATE_TABLE),
            job(5, ActionType::ACTION_ADD_PRIMARY_KEY),
            job(6, ActionType::ACTION_DROP_TABLE),
        ];
        let ids: Vec<i64> = get_2_jobs_from_table(&jobs).iter().map(|job| job.id).collect();
        assert_eq!(ids, [4, 3]);
        let ids: Vec<i64> = get_2_jobs_from_table(&jobs[1..2]).iter().map(|job| job.id).collect();
        assert_eq!(ids, [4]);
        assert!(get_2_jobs_from_table(&[]).is_empty());
    }

    /// Go `ScanHistoryDDLJobs`: without a start, the newest `limit` jobs
    /// (2048 by default); from a start, a limit is required and the scan
    /// runs down from it inclusively.
    #[test]
    fn scan_history_ddl_jobs_follows_gos_start_and_limit_rules() {
        let meta = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::MemoryTransaction::default());
        for id in 1..=5 {
            let mut job = tidb_model::Job::default();
            job.id = id;
            meta.add_history_ddl_job(&mut job, false).unwrap();
        }
        let ids = |jobs: Vec<tidb_model::Job>| jobs.into_iter().map(|job| job.id).collect::<Vec<_>>();
        assert_eq!(ids(scan_history_ddl_jobs(&meta, 0, 0).unwrap()), [5, 4, 3, 2, 1]);
        assert_eq!(ids(scan_history_ddl_jobs(&meta, 0, 2).unwrap()), [5, 4]);
        assert_eq!(ids(scan_history_ddl_jobs(&meta, 3, 2).unwrap()), [3, 2]);
        assert_eq!(
            scan_history_ddl_jobs(&meta, 3, 0).unwrap_err(),
            "when 'start_job_id' is specified, it must work with a 'limit'"
        );
        // Go `TestDDLHistoryBasic`'s `history-ddl-jobs-limit`: the injected
        // default limit.
        let _limit = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/history-ddl-jobs-limit", "return(3)");
        assert_eq!(ids(scan_history_ddl_jobs(&meta, 0, 0).unwrap()), [5, 4, 3]);
        assert_eq!(ids(scan_history_ddl_jobs(&meta, 0, 2).unwrap()), [5, 4]);
    }

    /// Go `TestDDLHistoryBasic`'s compaction cases: a cancelled multi-schema
    /// change loses its and its sub-jobs' raw arguments; a cancelled refresh
    /// cutover keeps only `NewMLogID`, for job versions 1 and 2 alone.
    #[test]
    fn compact_cancelled_job_args_follows_go() {
        use tidb_model::{ActionType, GoShared, Job, JobState, JobVersion};
        let large = tidb_model::PersistedRawJson::from_string(format!(r#"{{"pad":"{}"}}"#, "a".repeat(5000))).unwrap();
        let mut multi = Job::default();
        multi.id = 3;
        multi.version = JobVersion::V2;
        multi.type_ = ActionType::ACTION_MULTI_SCHEMA_CHANGE;
        multi.state = JobState::CANCELLED;
        multi.raw_args = Some(large.clone());
        let mut sub = tidb_model::SubJob::default();
        sub.type_ = ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE;
        sub.raw_args = Some(large);
        let info = tidb_model::MultiSchemaInfo {
            sub_jobs: tidb_model::GoSharedPointerSlice::from_handles(vec![Some(GoShared::new(sub))]),
            ..Default::default()
        };
        multi.multi_schema_info = Some(GoShared::new(info));
        assert!(compact_cancelled_job_args_for_history(&mut multi));
        let encoded = String::from_utf8(multi.encode(true).unwrap()).unwrap();
        assert!(!encoded.contains("pad"), "{encoded}");
        assert!(encoded.contains(r#""raw_args":null"#), "{encoded}");

        for (version, compacted) in [(JobVersion::V2, true), (JobVersion::V1, true), (JobVersion(3), false)] {
            let mut cutover = Job::default();
            cutover.version = version;
            cutover.type_ = ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER;
            cutover.state = JobState::CANCELLED;
            if version == JobVersion(3) {
                cutover.raw_args = Some(tidb_model::PersistedRawJson::from_string(r#"{"new_mlog_id":50}"#.to_owned()).unwrap());
                assert_eq!(compact_cancelled_job_args_for_history(&mut cutover), compacted);
                continue;
            }
            cutover.fill_args(Some(GoShared::new(tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs {
                old_mview_id: 20,
                shadow_table_id: 30,
                old_mlog_id: 40,
                new_mlog_id: 50,
                build_sources: Some(
                    (0..200)
                        .map(|i| tidb_model::MViewRefreshSource { table_id: 1000 + i, mlog_id: 2000 + i })
                        .collect(),
                ),
                ..Default::default()
            })));
            cutover.encode(true).unwrap();
            cutover.clear_decoded_args();
            assert_eq!(compact_cancelled_job_args_for_history(&mut cutover), compacted, "{version:?}");
            let encoded = cutover.encode(true).unwrap();
            let mut decoded = Job::default();
            decoded.decode(&encoded).unwrap();
            let args = tidb_model::get_refresh_materialized_view_complete_out_of_place_cutover_args(&mut decoded)
                .unwrap()
                .unwrap();
            assert_eq!(args.read().new_mlog_id, 50);
            assert!(args.read().build_sources.as_ref().is_none_or(Vec::is_empty));
            assert_eq!(args.read().old_mview_id, 0);
        }
    }
}


#[cfg(test)]
mod ddl_jobs_filter_tests {
    use super::DdlJobsFilter;
    use std::collections::BTreeSet;

    /// Go `DDLJobRetriever.initial`: `cancelled` / `synced` keep the history,
    /// any other state keeps the running jobs, and no `state` keeps both.
    #[test]
    fn state_predicates_choose_the_job_sets_like_go() {
        let skips = |states: Option<&[&str]>| {
            let states = states.map(|states| states.iter().map(|state| (*state).to_owned()).collect::<BTreeSet<_>>());
            let filter = DdlJobsFilter::new(states.as_ref(), BTreeSet::new(), BTreeSet::new(), 0);
            (filter.skip_running_jobs, filter.skip_history_jobs)
        };
        assert_eq!(skips(None), (false, false));
        assert_eq!(skips(Some(&["synced"])), (true, false));
        assert_eq!(skips(Some(&["Cancelled"])), (true, false));
        assert_eq!(skips(Some(&["running"])), (false, true));
        assert_eq!(skips(Some(&["queueing", "synced"])), (false, false));
        assert_eq!(skips(Some(&[])), (true, true));
    }
}
