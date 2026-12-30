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

//! The `mysql.analyze_jobs` writers of Go `autoanalyze.go`: `InsertAnalyzeJob`,
//! `StartAnalyzeJob`, `UpdateAnalyzeJobProgress`, `FinishAnalyzeJob`,
//! `DeleteAnalyzeJobs` and the corrupted-job cleanups, plus the
//! `dataForAnalyzeStatusHelper` read.

use tidb_logutil::zap_error;
use tidb_stats::analyze_jobs::{AnalyzeJob, JobType, ANALYZE_FAILED, ANALYZE_FINISHED, ANALYZE_PENDING, ANALYZE_RUNNING};

/// Pinned Go `BatchUpdateAnalyzeJobSQL`'s failure reason.
pub const CORRUPTED_ANALYZE_JOB_FAILURE: &str =
    "The TiDB Server has either shut down or the analyze query was terminated during the analyze job execution";

/// Storage-backed reader used by pinned Go `SHOW ANALYZE STATUS`.
pub trait AnalyzeStatusProvider: Send + Sync {
    /// Runs Go's fresh restricted read of the thirty newest persisted jobs.
    fn load_analyze_status(&self) -> Result<Vec<tidb_stats::AnalyzeStatusJob>, String>;

    /// Go `GlobalPDHelper.GetApproximateTableCountFromStorage`. Errors and a
    /// backend without PD both produce zero, as its caller ignores `hasPD`.
    fn approximate_table_count(
        &self,
        ctx: &tidb_gocontext::Context,
        physical_id: i64,
        database: &str,
        table: &str,
        partition: &str,
    ) -> i64;
}

/// Go's `textMaxLength` for `job_info` and `fail_reason`.
const TEXT_MAX_LENGTH: usize = 65535;

/// Go `time.UTC().Format(types.TimeFormat)`.
fn time_format(time: chrono::DateTime<chrono::Utc>) -> String {
    time.format("%Y-%m-%d %H:%M:%S").to_string()
}

/// Go `analyzeJobRecorder`: each statement on the
/// statistics handle's session pool (`util.CallWithSCtx(sa.statsHandle.SPool(),
/// ...)`), in its own autocommit transaction, recording the running instance
/// and process.
pub struct AnalyzeJobRecorder<C: ?Sized + 'static> {
    pool: Option<std::sync::Arc<dyn tidb_syssession::Pool<C>>>,
    instance: String,
    process_id: u64,
}

impl<C: ?Sized + 'static> AnalyzeJobRecorder<C> {
    /// The recorder over `pool` (absent once the node's domain closed) for
    /// the statement of `process_id` on `instance`.
    #[must_use]
    pub fn new(
        pool: Option<std::sync::Arc<dyn tidb_syssession::Pool<C>>>,
        instance: String,
        process_id: u64,
    ) -> Self {
        Self { pool, instance, process_id }
    }
}

impl<C> AnalyzeJobRecorder<C>
where
    C: tidb_stats_handle_util::StatsSessionContext + ?Sized + 'static,
{
    /// Go `statsutil.CallWithSCtx(pool, f)` without a wrapping transaction.
    fn call_with_sctx(&self, f: impl FnOnce(&C) -> Result<(), tidb_sqlexec::SqlExecError>) -> Result<(), String> {
        let pool = self.pool.as_ref().ok_or_else(|| "the node's domain is closed".to_owned())?;
        tidb_stats_handle_util::call_with_sctx(pool.as_ref(), f, &[]).map_err(|error| error.to_string())
    }
}

/// Go `FailUnfinishedAnalyzeJobs`: fails the pending and running jobs of the
/// table that have `proc_id` as their process. Call it only after the ANALYZE
/// statement of these jobs has stopped.
///
/// # Errors
/// The statement failed.
pub fn fail_unfinished_analyze_jobs(
    sctx: &dyn tidb_stats_handle_util::StatsSessionContext,
    schema: &str,
    table: &str,
    proc_id: u64,
) -> Result<(), tidb_sqlexec::SqlExecError> {
    use tidb_sqlescape::SqlArg;
    tidb_stats_handle_util::exec_rows(
        sctx,
        "UPDATE mysql.analyze_jobs SET state = 'failed', fail_reason = %?, process_id = NULL \
         WHERE table_schema = %? AND table_name = %? AND state IN ('pending', 'running') AND process_id = %?",
        &[
            SqlArg::from("The auto analyze task stopped before the job ended"),
            SqlArg::from(schema),
            SqlArg::from(table),
            SqlArg::Unsigned(proc_id),
        ],
    )
    .map(drop)
}

/// Go `failpoint.Inject("DebugAnalyzeJobOperations", ...)`: logs the job
/// operation when the failpoint's value is true.
fn debug_analyze_job_operation(message: &str, fields: impl FnOnce() -> Vec<tidb_log::Field>) {
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/DebugAnalyzeJobOperations", |value| {
        if value.bool() {
            tidb_logutil::bg_logger().info(message, &fields());
        }
    });
}

fn log_update_analyze_job_failed(logger: &tidb_logutil::Logger, update: String, error: impl std::fmt::Display) {
    logger.warn(
        "failed to update analyze job",
        &[tidb_log::Field::new("update", tidb_log::Value::Str(update)), zap_error(error)],
    );
}

impl<C> tidb_stats_handle_types::analyze_jobs::AnalyzeJobRecorder for AnalyzeJobRecorder<C>
where
    C: tidb_stats_handle_util::StatsSessionContext + ?Sized + 'static,
{
    /// Go `InsertAnalyzeJob` / `insertAnalyzeJob`.
    fn insert_analyze_job(&self, job: &mut AnalyzeJob) -> Result<(), String> {
        self.call_with_sctx(|sctx| {
            use tidb_sqlescape::SqlArg;
            let job_info = job.job_info.as_bytes();
            let job_info = &job_info[..job_info.len().min(TEXT_MAX_LENGTH)];
            tidb_stats_handle_util::exec_rows(
                sctx,
                "INSERT INTO mysql.analyze_jobs (table_schema, table_name, partition_name, job_info, state, instance, process_id) VALUES (%?, %?, %?, %?, %?, %?, %?)",
                &[
                    SqlArg::from(job.db_name.as_str()),
                    SqlArg::from(job.table_name.as_str()),
                    SqlArg::from(job.partition_name.as_str()),
                    SqlArg::string(job_info),
                    SqlArg::from(ANALYZE_PENDING),
                    SqlArg::from(self.instance.as_str()),
                    SqlArg::Unsigned(self.process_id),
                ],
            )?;
            let (rows, _) = tidb_stats_handle_util::exec_rows(sctx, "SELECT LAST_INSERT_ID()", &[])?;
            job.id = Some(rows.first().and_then(|row| row.first()).map_or(0, tidb_datatype::Datum::get_uint64));
            Ok(())
        })?;
        debug_analyze_job_operation("InsertAnalyzeJob", || {
            let job_info = &job.job_info.as_bytes()[..job.job_info.len().min(TEXT_MAX_LENGTH)];
            vec![
                tidb_log::Field::string("table_schema", &job.db_name),
                tidb_log::Field::string("table_name", &job.table_name),
                tidb_log::Field::string("partition_name", &job.partition_name),
                tidb_log::Field::string("job_info", String::from_utf8_lossy(job_info)),
                tidb_log::Field::new("job_id", tidb_log::Value::U64(job.id.unwrap_or_default())),
            ]
        });
        Ok(())
    }

    /// Go `StartAnalyzeJob` / `startAnalyzeJob`.
    fn start_analyze_job(&self, job: &AnalyzeJob) {
        let Some(job_id) = job.id else { return };
        let start_time = time_format(job.start());
        let result = self.call_with_sctx(|sctx| {
            use tidb_sqlescape::SqlArg;
            tidb_stats_handle_util::exec_rows(
                sctx,
                "UPDATE mysql.analyze_jobs SET start_time = CONVERT_TZ(%?, '+00:00', @@TIME_ZONE), state = %? WHERE id = %?",
                &[SqlArg::from(start_time.as_str()), SqlArg::from(ANALYZE_RUNNING), SqlArg::Unsigned(job_id)],
            )?;
            Ok(())
        });
        if let Err(error) = result {
            log_update_analyze_job_failed(
                &tidb_stats_handle_logutil::stats_logger(),
                format!("{ANALYZE_PENDING}->{ANALYZE_RUNNING}"),
                error,
            );
        }
        debug_analyze_job_operation("StartAnalyzeJob", || {
            vec![tidb_log::Field::string("start_time", &start_time), tidb_log::Field::new("job id", tidb_log::Value::U64(job_id))]
        });
    }

    /// Go `UpdateAnalyzeJobProgress` / `updateAnalyzeJobProgress`.
    fn update_analyze_job_progress(&self, job: &AnalyzeJob, row_count: i64) {
        let Some(job_id) = job.id else { return };
        let delta = job.progress.update(row_count);
        if delta == 0 {
            return;
        }
        let result = self.call_with_sctx(|sctx| {
            use tidb_sqlescape::SqlArg;
            tidb_stats_handle_util::exec_rows(
                sctx,
                "UPDATE mysql.analyze_jobs SET processed_rows = processed_rows + %? WHERE id = %?",
                &[SqlArg::Signed(delta), SqlArg::Unsigned(job_id)],
            )?;
            Ok(())
        });
        if let Err(error) = result {
            log_update_analyze_job_failed(
                &tidb_stats_handle_logutil::stats_logger(),
                format!("process {delta} rows"),
                error,
            );
        }
        debug_analyze_job_operation("UpdateAnalyzeJobProgress", || {
            vec![
                tidb_log::Field::new("increase processed_rows", tidb_log::Value::I64(delta)),
                tidb_log::Field::new("job id", tidb_log::Value::U64(job_id)),
            ]
        });
    }

    /// Go `FinishAnalyzeJob` / `finishAnalyzeJob`.
    fn finish_analyze_job(&self, job: &AnalyzeJob, failure: Option<&str>, analyze_type: JobType) {
        let Some(job_id) = job.id else { return };
        let end_time = time_format(job.end());
        let processed_rows = job.progress.get_delta_count();
        let result = self.call_with_sctx(|sctx| {
            use tidb_sqlescape::SqlArg;
            let fail_reason = failure.map(|reason| {
                let reason = reason.as_bytes();
                &reason[..reason.len().min(TEXT_MAX_LENGTH)]
            });
            // NULL clears the reason of a cleanup that marked the job failed while its save still ran.
            let (state, fail_reason) = match fail_reason {
                Some(reason) => (ANALYZE_FAILED, SqlArg::string(reason)),
                None => (ANALYZE_FINISHED, SqlArg::Null),
            };
            // process_id is NULL once the job ended, so that `KILL` cannot hit another process.
            let mut args = vec![SqlArg::from(end_time.as_str()), SqlArg::from(state), fail_reason, SqlArg::Unsigned(job_id)];
            let sql = if analyze_type == JobType::TableAnalysisJob {
                args.insert(0, SqlArg::Signed(processed_rows));
                "UPDATE mysql.analyze_jobs SET processed_rows = processed_rows + %?, end_time = CONVERT_TZ(%?, '+00:00', @@TIME_ZONE), state = %?, fail_reason = %?, process_id = NULL WHERE id = %?"
            } else {
                "UPDATE mysql.analyze_jobs SET end_time = CONVERT_TZ(%?, '+00:00', @@TIME_ZONE), state = %?, fail_reason = %?, process_id = NULL WHERE id = %?"
            };
            tidb_stats_handle_util::exec_rows(sctx, sql, &args)?;
            Ok(())
        });
        if let Err(error) = result {
            // Go `finishAnalyzeJob`, through the plain logger.
            let state = if failure.is_some() { ANALYZE_FAILED } else { ANALYZE_FINISHED };
            log_update_analyze_job_failed(&tidb_logutil::bg_logger(), format!("{ANALYZE_RUNNING}->{state}"), error);
        }
        debug_analyze_job_operation("FinishAnalyzeJob", || {
            let mut fields =
                vec![tidb_log::Field::string("end_time", &end_time), tidb_log::Field::new("job id", tidb_log::Value::U64(job_id))];
            if analyze_type == JobType::TableAnalysisJob {
                fields.push(tidb_log::Field::new("increase processed_rows", tidb_log::Value::I64(processed_rows)));
            }
            if let Some(failure) = failure {
                fields.push(zap_error(failure));
            }
            fields
        });
    }
}
