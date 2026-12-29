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

//! Go master `executor.RefreshMaterializedViewExec`
//! (`pkg/executor/mview_refresh.go`): REFRESH MATERIALIZED VIEW on a system
//! session of the domain, its refresh-info row locked in a pessimistic
//! transaction, its history row in `mysql.tidb_mview_refresh_hist` and its
//! advisory lock held throughout.
//!
//! COMPLETE OUT OF PLACE builds a shadow table on a session of its own and
//! swaps it in by a DDL job.

use std::time::Duration;

use tidb_goruntime::time::Instant;
use tidb_log::{Field, Value};

use super::mv_refresh_observability::MvRefreshObservabilityExec as _;
use tidb_ast::{RefreshMaterializedViewMode, RefreshMaterializedViewObserveType, RefreshMaterializedViewStmt};
use tidb_datatype::Datum;
use tidb_driver_error::DriverError;
use crate::sessionctx::StmtOutput;
use tidb_sqlescape::SqlArg;
use tidb_terror::MysqlError;

use super::mview_task::{read_hist_cancel_request, start_mv_task_monitor, MvTaskCancelController, MvTaskMonitor, MvTaskWatch};
use super::MvSession;


/// Go master `mvRefreshAdvisoryLockTimeoutSec`.
const MV_REFRESH_ADVISORY_LOCK_TIMEOUT_SEC: i64 = 1;
/// Go `refreshImplementOptions`: the window of logs a FAST refresh merges.
#[derive(Default)]
pub struct RefreshImplementOptions {
    last_successful_refresh_read_tso: u64,
    target_refresh_read_tso: u64,
    mlog_retained_lower_tso: u64,
    registered_mlog_ids: Vec<i64>,
}

/// What the refresh session answers for once the data changes ran, read before
/// the bookkeeping statements reset it.
pub struct MvRefreshDataChanges {
    stmt_result: MvRefreshStmtResult,
    read_tso: u64,
    confirmed_sources: Vec<tidb_model::MViewRefreshSource>,
    refresh_rows: Option<i64>,
}

/// Go `mvRefreshStmtResult`: the data changes' result, which becomes the
/// REFRESH statement's.
pub struct MvRefreshStmtResult {
    affected_rows: u64,
    message: String,
    warnings: Vec<tidb_context::SqlWarn>,
}

impl MvRefreshStmtResult {
    /// Go `newMVRefreshStmtResultFromWriteCounts`.
    fn from_write_counts(insert_rows: i64, update_rows: i64, delete_rows: i64) -> Self {
        Self {
            affected_rows: u64::try_from(insert_rows + update_rows + delete_rows).unwrap_or_default(),
            message: format!("Rows inserted: {insert_rows}  Updated: {update_rows}  Deleted: {delete_rows}"),
            warnings: Vec::new(),
        }
    }

    /// Go `captureMVRefreshStmtResult` of an implement statement: "Keep
    /// expression warnings across bookkeeping statements, without exposing
    /// optimizer hints from the internally generated refresh plan."
    fn capture<S: MvSession>(refresh: &S, affected_rows: u64) -> Self {
        let warnings = refresh.statement_warnings().iter().filter(|warning| {
            matches!(
                tidb_errctx::err_group_for_code(isize::try_from(warning.code()).unwrap_or(0)),
                Some(tidb_errctx::ErrGroup::Truncate | tidb_errctx::ErrGroup::DividedByZero)
            )
        });
        Self {
            affected_rows,
            message: refresh.statement_message().to_owned(),
            warnings: warnings.cloned().collect(),
        }
    }

    /// Go `applyMVRefreshStmtResult`.
    fn apply<S: MvSession>(self, session: &mut S) -> StmtOutput {
        session.set_statement_message(self.message);
        for warning in self.warnings {
            session.append_sql_warning(warning);
        }
        StmtOutput::Affected(self.affected_rows)
    }
}

/// Go master `refreshHistStatusRunning` / `Success` / `Failed`.
const REFRESH_HIST_STATUS_RUNNING: &str = "running";
const REFRESH_HIST_STATUS_SUCCESS: &str = "success";
const REFRESH_HIST_STATUS_FAILED: &str = "failed";

/// Go master `mvRefreshShadowTablePrefix`.
const MV_REFRESH_SHADOW_TABLE_PREFIX: &str = tidb_mviewutil::SHADOW_TABLE_PREFIX;
/// Go master `mvRefreshImportIntoStoreName`.
pub(super) const MV_REFRESH_IMPORT_INTO_STORE_NAME: &str = "TiKV";

/// An unknown-code error carrying `message`.
pub fn plain(message: impl Into<String>) -> DriverError {
    DriverError::Mysql(MysqlError::unknown(message.into()))
}

/// Go `errors.Annotate(cause, message)`: `Error()` reads `message: cause`,
/// while the client and `SHOW WARNINGS` see the cause (`errors.Cause`).
pub fn annotate(error: &DriverError, message: &str) -> DriverError {
    DriverError::Mysql(error.clone().to_mysql_error().annotate(message))
}

/// Go `err.Error()`.
pub fn driver_message(error: &DriverError) -> String {
    match error {
        DriverError::Mysql(error) => error.error_string(),
        other => other.to_string(),
    }
}

/// Go `StatementContext.AppendWarning(err)` as `SHOW WARNINGS` reads it: the cause's
/// code and message (`errors.Cause`).
pub fn append_cause_warning<S: MvSession>(session: &mut S, error: &DriverError) {
    let cause = error.clone().to_mysql_error();
    session.append_warning(tidb_context::WarningLevel::Warning, cause.code, cause.message);
}

/// Whether `error` is Go `infoschema.ErrTableNotExists`.
pub fn is_table_not_exists(error: &DriverError) -> bool {
    matches!(error, DriverError::Mysql(error) if error.equal(&tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS))
}

/// `datum` as an unsigned integer, when it is a non-negative integer.
pub fn datum_u64(datum: &Datum) -> Option<u64> {
    match datum {
        Datum::UInt(value) => Some(*value),
        Datum::Int(value) => u64::try_from(*value).ok(),
        _ => None,
    }
}

/// `datum` as a signed integer, when it is an integer in range.
pub fn datum_i64(datum: &Datum) -> Option<i64> {
    match datum {
        Datum::Int(value) => Some(*value),
        Datum::UInt(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

/// One statement on a system session (Go `sqlExec.ExecuteInternal`).
pub fn sys_sql<S: MvSession>(session: &mut S, sql: &str, arguments: &[SqlArg<'_>]) -> Result<Vec<Vec<Datum>>, DriverError> {
    sys_sql_under(session, &tidb_sqlexec::BackgroundContext, sql, arguments)
}

/// [`sys_sql`] under the caller's context (Go `ExecuteInternal(ctx, ...)`):
/// a canceled context fails the statement with its error.
pub fn sys_sql_ctx<S: MvSession>(
    session: &mut S,
    ctx: &tidb_gocontext::Context,
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, DriverError> {
    sys_sql_under(session, ctx, sql, arguments)
}

fn sys_sql_under<S: MvSession>(
    session: &mut S,
    context: &dyn tidb_sqlexec::ExecutionContext,
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let sql = tidb_sqlexec::sql_with_params(sql, arguments)
        .map_err(|error| plain(error.to_string()))?;
    session.execute_internal_under(context, &sql)
        .map(|(rows, _)| rows)
        .map_err(tidb_driver_error::sql_exec_driver_error)
}

/// Go master `refreshInfoSnapshot`.
#[derive(Clone, Copy, Default)]
pub struct RefreshInfoSnapshot {
    /// Go `lastSuccessReadTSO`.
    pub last_success_read_tso: u64,
    /// Go `lastSuccessReadTSONull`.
    pub last_success_read_tso_null: bool,
    /// Go `lastSuccessRefreshEndUnixSeconds` (`None` for its NULL).
    pub last_success_refresh_end_unix_seconds: Option<i64>,
}

impl RefreshInfoSnapshot {
    /// Go `refreshInfoSnapshot.previousSuccessTime`.
    fn previous_success_time(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        if let Some(seconds) = self.last_success_refresh_end_unix_seconds {
            return chrono::DateTime::from_timestamp(seconds, 0);
        }
        if !self.last_success_read_tso_null && self.last_success_read_tso > 0 {
            return chrono::DateTime::from_timestamp_millis((self.last_success_read_tso >> 18) as i64);
        }
        None
    }
}

/// Go master `buildRefreshScheduleDuration`: for an internal (scheduled)
/// refresh, its start less the previous success.
fn build_refresh_schedule_duration(
    is_internal_sql: bool,
    refresh_start: chrono::DateTime<chrono::Local>,
    info: &RefreshInfoSnapshot,
) -> Option<std::time::Duration> {
    if !is_internal_sql {
        return None;
    }
    let previous = info.previous_success_time()?;
    // "Defined as current success time - previous success time - current
    // refresh duration, which is equivalent to current refresh start time -
    // previous success time."
    (refresh_start.with_timezone(&chrono::Utc) - previous).to_std().ok()
}

/// Go master `observeMVRefreshScheduleDuration`.
fn observe_mv_refresh_schedule_duration(duration: Option<std::time::Duration>) {
    if let Some(duration) = duration {
        tidb_metrics::materialized_view::MV_SERVICE_REFRESH_SCHEDULE_DURATION_HISTOGRAM.observe(duration.as_secs_f64());
    }
}

/// Go master `deriveRuntimeMaterializedScheduleNextUnixSeconds`: an internal
/// refresh re-derives NEXT_REFRESH_UNIX_SECONDS from the view's NEXT
/// expression; a manual one keeps the schedule.
fn derive_runtime_materialized_schedule_next_unix_seconds(
    schema: &str,
    name: &str,
    mview: &tidb_model::table::MaterializedViewInfo,
    is_internal_sql: bool,
) -> Result<(Option<i64>, bool), DriverError> {
    if !is_internal_sql {
        return Ok((None, false));
    }
    tidb_ddl_build::materialized_view::derive_materialized_schedule_next_unix_seconds(
        "",
        &mview.refresh_next,
        mview.refresh_schedule_sql_mode,
        chrono::Utc::now(),
        &|_, _, next| log_runtime_materialized_view_refresh_next_unix_seconds_update_null(schema, name, next),
    )
    .map_err(DriverError::Mysql)
}

/// Go master `logRuntimeMaterializedViewRefreshNextUnixSecondsUpdateNull`.
fn log_runtime_materialized_view_refresh_next_unix_seconds_update_null(schema: &str, name: &str, next_expr: &str) {
    if next_expr.trim().is_empty() {
        return;
    }
    tidb_logutil::bg_logger().error(
        "refresh materialized view: automatic refresh schedule disabled because NEXT expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL",
        &[
            Field::string("schemaName", schema),
            Field::string("tableName", name),
            Field::string("refreshNext", next_expr),
        ],
    );
}

/// What a refresh leaves for its failed-history fallback and its slow log
/// (the variables Go's deferred closures read).
#[derive(Default)]
pub struct RefreshProgress {
    mview_id: i64,
    refresh_job_id: u64,
    hist_running_inserted: bool,
    lock_refresh_info_row: Duration,
    execute_data_changes: Duration,
    transaction_total: Duration,
}

/// The steps an out-of-place refresh's slow log lists.
#[derive(Default)]
pub struct OutOfPlaceDurations {
    create_shadow: Duration,
    load_shadow: Duration,
    cutover: Duration,
    cleanup_shadow: Duration,
}

/// Runs `step`, storing how long it took.
fn timed<T>(taken: &mut Duration, step: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = step();
    *taken = start.elapsed();
    result
}

/// Go master `slowRefreshOverheadThreshold`.
const SLOW_REFRESH_OVERHEAD_THRESHOLD: Duration = Duration::from_secs(5);

/// Go's deferred slow log of a refresh, whose data execution has slow query
/// entries of its own: the fields it starts with when the rest took long.
fn slow_refresh_fields(start: Instant, execution: &mut Duration) -> Option<Vec<Field>> {
    let mut durations = (start.elapsed(), *execution);
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewSlowLogDurations", &mut durations);
    let total = durations.0;
    *execution = durations.1;
    let overhead = total.saturating_sub(*execution);
    (overhead >= SLOW_REFRESH_OVERHEAD_THRESHOLD).then(|| {
        vec![
            Field::duration("total", total),
            Field::duration("overhead", overhead),
            Field::duration("slowOverheadThreshold", SLOW_REFRESH_OVERHEAD_THRESHOLD),
        ]
    })
}

/// Go master `refreshHistReadTSOOnFailure`: a failed AS OF refresh records
/// its target.
fn refresh_hist_read_tso_on_failure(s: &RefreshMaterializedViewStmt, target_refresh_read_tso: u64) -> Option<u64> {
    (s.as_of.is_some() && target_refresh_read_tso != 0).then_some(target_refresh_read_tso)
}

/// Go master `decodeRefreshInfoSnapshot` (the read TSO column).
fn decode_refresh_info_snapshot(row: &[Datum], read_tso_idx: usize) -> RefreshInfoSnapshot {
    let last_success_refresh_end_unix_seconds = row.get(read_tso_idx + 1).and_then(datum_i64);
    match row.get(read_tso_idx).and_then(datum_u64) {
        Some(read_tso) => RefreshInfoSnapshot {
            last_success_read_tso: read_tso,
            last_success_read_tso_null: false,
            last_success_refresh_end_unix_seconds,
        },
        None => RefreshInfoSnapshot { last_success_read_tso: 0, last_success_read_tso_null: true, last_success_refresh_end_unix_seconds },
    }
}

fn refresh_info_missing_table() -> DriverError {
    plain("refresh materialized view: required system table mysql.tidb_mview_refresh_info does not exist")
}

/// Go master `lockRefreshInfoRow`.
fn lock_refresh_info_row<S: MvSession>(session: &mut S, mview_id: i64) -> Result<RefreshInfoSnapshot, DriverError> {
    let rows = sys_sql(
        session,
        "SELECT MVIEW_ID, LAST_SUCCESS_READ_TSO, LAST_SUCCESS_REFRESH_END_UNIX_SECONDS FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID = %? FOR UPDATE NOWAIT",
        &[SqlArg::Signed(mview_id)],
    )
    .map_err(|error| if is_table_not_exists(&error) { refresh_info_missing_table() } else { error })?;
    let Some(row) = rows.first() else {
        return Err(plain("refresh materialized view: refresh info row missing in mysql.tidb_mview_refresh_info"));
    };
    Ok(decode_refresh_info_snapshot(row, 1))
}

/// Go master `readRefreshInfoSnapshot`.
pub fn read_refresh_info_snapshot<S: MvSession>(session: &mut S, mview_id: i64) -> Result<RefreshInfoSnapshot, DriverError> {
    let rows = sys_sql(
        session,
        "SELECT LAST_SUCCESS_READ_TSO, LAST_SUCCESS_REFRESH_END_UNIX_SECONDS FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID = %?",
        &[SqlArg::Signed(mview_id)],
    )
    .map_err(|error| if is_table_not_exists(&error) { refresh_info_missing_table() } else { error })?;
    let Some(row) = rows.first() else {
        return Err(plain("refresh materialized view: refresh info row missing in mysql.tidb_mview_refresh_info"));
    };
    Ok(decode_refresh_info_snapshot(row, 0))
}

/// Go master `persistRefreshSuccess`: an internal refresh also moves the
/// schedule.
fn persist_refresh_success<S: MvSession>(
    session: &mut S,
    mview_id: i64,
    locked: RefreshInfoSnapshot,
    refresh_read_tso: u64,
    last_success_refresh_end_unix_seconds: i64,
    (next_refresh_unix_seconds, should_update_next_refresh_unix_seconds): (Option<i64>, bool),
) -> Result<(), DriverError> {
    let locked_read_tso = if locked.last_success_read_tso_null {
        SqlArg::Null
    } else {
        SqlArg::Unsigned(locked.last_success_read_tso)
    };
    let mut set_clauses = vec!["LAST_SUCCESS_READ_TSO = %?", "LAST_SUCCESS_REFRESH_END_UNIX_SECONDS = %?"];
    let mut args = vec![SqlArg::Unsigned(refresh_read_tso), SqlArg::Signed(last_success_refresh_end_unix_seconds)];
    if should_update_next_refresh_unix_seconds {
        set_clauses.push("NEXT_REFRESH_UNIX_SECONDS = %?");
        args.push(next_refresh_unix_seconds.map_or(SqlArg::Null, SqlArg::Signed));
    }
    args.push(SqlArg::Signed(mview_id));
    args.push(locked_read_tso);
    sys_sql(
        session,
        &format!(
            "UPDATE mysql.tidb_mview_refresh_info\nSET\n\t{}\nWHERE MVIEW_ID = %? AND LAST_SUCCESS_READ_TSO <=> %?",
            set_clauses.join(",\n\t")
        ),
        &args,
    )
    .map_err(|error| if is_table_not_exists(&error) { refresh_info_missing_table() } else { error })?;
    let persisted = read_refresh_info_snapshot(session, mview_id)?;
    if persisted.last_success_read_tso_null || persisted.last_success_read_tso != refresh_read_tso {
        return Err(plain("refresh materialized view: inconsistent LAST_SUCCESS_READ_TSO after success update"));
    }
    Ok(())
}

fn refresh_hist_missing_table() -> DriverError {
    plain("refresh materialized view: required system table mysql.tidb_mview_refresh_hist does not exist")
}

#[cfg(test)]
mod history_time_tests;

/// Go master `histTime`: a time in the history session's zone, to the
/// microsecond.
pub fn hist_time(at: chrono::DateTime<chrono::Local>) -> String {
    at.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}

/// Go master `formatDurationSecondsBetween`.
pub fn format_duration_seconds_between(start: chrono::DateTime<chrono::Local>, end: chrono::DateTime<chrono::Local>) -> String {
    // Go passes histTime(start) and histTime(end) to the history writer.
    // Truncate each timestamp before subtracting, as TIMESTAMPDIFF does
    // on the two stored values.
    let micros = (end.timestamp_micros() - start.timestamp_micros()).max(0);
    format!("{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

/// Go master `insertRefreshHistRunning`.
#[allow(clippy::too_many_arguments)]
fn insert_refresh_hist_running<S: MvSession>(
    session: &mut S,
    refresh_job_id: u64,
    mview_id: i64,
    schema: &str,
    name: &str,
    method: &str,
    start: &str,
) -> Result<(), DriverError> {
    sys_sql(
        session,
        "INSERT INTO mysql.tidb_mview_refresh_hist (\n\tREFRESH_JOB_ID,\n\tMVIEW_ID,\n\tMVIEW_SCHEMA,\n\tMVIEW_NAME,\n\tREFRESH_METHOD,\n\tREFRESH_START_TIME,\n\tREFRESH_STATUS,\n\tLAST_HEARTBEAT_TIME\n) VALUES (\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?\n)",
        &[
            SqlArg::Unsigned(refresh_job_id),
            SqlArg::Signed(mview_id),
            SqlArg::String(schema.as_bytes()),
            SqlArg::String(name.as_bytes()),
            SqlArg::String(method.as_bytes()),
            SqlArg::String(start.as_bytes()),
            SqlArg::String(REFRESH_HIST_STATUS_RUNNING.as_bytes()),
            SqlArg::String(start.as_bytes()),
        ],
    )
    .map(|_| ())
    .map_err(|error| if is_table_not_exists(&error) { refresh_hist_missing_table() } else { error })
}

/// Go master `insertRefreshHistFailed`.
#[allow(clippy::too_many_arguments)]
fn insert_refresh_hist_failed<S: MvSession>(
    session: &mut S,
    refresh_job_id: u64,
    mview_id: i64,
    schema: &str,
    name: &str,
    method: &str,
    start: chrono::DateTime<chrono::Local>,
    end: chrono::DateTime<chrono::Local>,
    read_tso: Option<u64>,
    reason: &str,
) -> Result<(), DriverError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockInsertRefreshHistFailedError").is_some_and(|value| value.as_bool() == Some(true)) {
        return Err(plain("mock insert failed refresh history error"));
    }
    let (start_text, end_text) = (hist_time(start), hist_time(end));
    let duration = format_duration_seconds_between(start, end);
    sys_sql(
        session,
        "INSERT INTO mysql.tidb_mview_refresh_hist (\n\tREFRESH_JOB_ID,\n\tMVIEW_ID,\n\tMVIEW_SCHEMA,\n\tMVIEW_NAME,\n\tREFRESH_METHOD,\n\tREFRESH_START_TIME,\n\tREFRESH_END_TIME,\n\tREFRESH_DURATION_SEC,\n\tREFRESH_STATUS,\n\tREFRESH_READ_TSO,\n\tREFRESH_FAILED_REASON,\n\tLAST_HEARTBEAT_TIME\n) VALUES (\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?,\n\t%?\n)",
        &[
            SqlArg::Unsigned(refresh_job_id),
            SqlArg::Signed(mview_id),
            SqlArg::String(schema.as_bytes()),
            SqlArg::String(name.as_bytes()),
            SqlArg::String(method.as_bytes()),
            SqlArg::String(start_text.as_bytes()),
            SqlArg::String(end_text.as_bytes()),
            SqlArg::String(duration.as_bytes()),
            SqlArg::String(REFRESH_HIST_STATUS_FAILED.as_bytes()),
            read_tso.map_or(SqlArg::Null, SqlArg::Unsigned),
            SqlArg::String(reason.as_bytes()),
            SqlArg::String(end_text.as_bytes()),
        ],
    )
    .map(|_| ())
    .map_err(|error| if is_table_not_exists(&error) { refresh_hist_missing_table() } else { error })
}

/// Go master `finalizeRefreshHist`.
#[allow(clippy::too_many_arguments)]
fn finalize_refresh_hist<S: MvSession>(
    session: &mut S,
    refresh_job_id: u64,
    mview_id: i64,
    status: &str,
    read_tso: Option<u64>,
    commit_tso: Option<u64>,
    refresh_rows: Option<i64>,
    start: chrono::DateTime<chrono::Local>,
    end: chrono::DateTime<chrono::Local>,
    schedule_duration: Option<std::time::Duration>,
    failed_reason: Option<&str>,
) -> Result<(), DriverError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockFinalizeRefreshHistError").is_some_and(|value| value.as_bool() == Some(true)) {
        return Err(plain("mock finalize refresh history error"));
    }
    let end_text = hist_time(end);
    // Go `formatDurationSeconds`.
    let schedule_duration = schedule_duration.map(|duration| {
        let micros = duration.as_micros();
        format!("{}.{:06}", micros / 1_000_000, micros % 1_000_000)
    });
    let duration = format_duration_seconds_between(start, end);
    sys_sql(
        session,
        "UPDATE mysql.tidb_mview_refresh_hist\nSET\n\tREFRESH_END_TIME = %?,\n\tREFRESH_STATUS = %?,\n\tREFRESH_ROWS = %?,\n\tREFRESH_DURATION_SEC = %?,\n\tREFRESH_SCHEDULE_DURATION_SEC = %?,\n\tREFRESH_READ_TSO = %?,\n\tREFRESH_COMMIT_TSO = %?,\n\tREFRESH_FAILED_REASON = %?\nWHERE REFRESH_JOB_ID = %?\n  AND MVIEW_ID = %?",
        &[
            SqlArg::String(end_text.as_bytes()),
            SqlArg::String(status.as_bytes()),
            refresh_rows.map_or(SqlArg::Null, SqlArg::Signed),
            SqlArg::String(duration.as_bytes()),
            schedule_duration.as_ref().map_or(SqlArg::Null, |duration| SqlArg::String(duration.as_bytes())),
            read_tso.map_or(SqlArg::Null, SqlArg::Unsigned),
            commit_tso.map_or(SqlArg::Null, SqlArg::Unsigned),
            failed_reason.map_or(SqlArg::Null, |reason| SqlArg::String(reason.as_bytes())),
            SqlArg::Unsigned(refresh_job_id),
            SqlArg::Signed(mview_id),
        ],
    )
    .map(|_| ())
    .map_err(|error| if is_table_not_exists(&error) { refresh_hist_missing_table() } else { error })
}

/// Go master `finalizeRefreshHistWithRetry`.
#[allow(clippy::too_many_arguments)]
fn finalize_refresh_hist_with_retry<S: MvSession>(
    session: &mut S,
    refresh_job_id: u64,
    mview_id: i64,
    status: &str,
    read_tso: Option<u64>,
    commit_tso: Option<u64>,
    refresh_rows: Option<i64>,
    start: chrono::DateTime<chrono::Local>,
    end: chrono::DateTime<chrono::Local>,
    schedule_duration: Option<std::time::Duration>,
    failed_reason: Option<&str>,
) -> Result<(), DriverError> {
    let first = match finalize_refresh_hist(
        session,
        refresh_job_id,
        mview_id,
        status,
        read_tso,
        commit_tso,
        refresh_rows,
        start,
        end,
        schedule_duration,
        failed_reason,
    ) {
        Ok(()) => return Ok(()),
        Err(error) => error,
    };
    finalize_refresh_hist(session, refresh_job_id, mview_id, status, read_tso, commit_tso, refresh_rows, start, end, schedule_duration, failed_reason)
        .map_err(|retry| {
            tidb_logutil::bg_logger().warn(
                "refresh materialized view: failed to finalize refresh history after retry",
                &[
                    Field::new("refreshJobID", Value::U64(refresh_job_id)),
                    Field::new("mviewID", Value::I64(mview_id)),
                    Field::string("refreshStatus", status),
                    Field::string("firstAttemptErr", driver_message(&first)),
                    Field::string("retryErr", driver_message(&retry)),
                ],
            );
            annotate(&retry, &format!("first finalize attempt failed: {}", driver_message(&first)))
        })
}

/// Go master's refresh `startMVTaskMonitor`: the cancel request read from
/// and the heartbeat written to the job's `tidb_mview_refresh_hist` row.
fn start_refresh_task_monitor<S: MvSession>(
    watch: S,
    controller: &std::sync::Arc<MvTaskCancelController>,
    refresh_job_id: u64,
    mview_id: i64,
) -> Result<MvTaskMonitor, DriverError> {
    start_mv_task_monitor(
        watch,
        std::sync::Arc::clone(controller),
        format!("refresh-{refresh_job_id}"),
        // Go master `readRefreshHistCancelRequest`.
        Box::new(move |session: &mut S| {
            read_hist_cancel_request(
                session,
                "SELECT CANCEL_REQUEST_TIME, CANCEL_REQUESTED_BY\nFROM mysql.tidb_mview_refresh_hist\nWHERE REFRESH_JOB_ID = %?\n  AND MVIEW_ID = %?",
                refresh_job_id,
                mview_id,
                "refresh materialized view: required system table mysql.tidb_mview_refresh_hist does not exist",
            )
        }),
        // Go master `updateRefreshHistHeartbeat`.
        Some(Box::new(move |session: &mut S| {
            sys_sql(
                session,
                "UPDATE mysql.tidb_mview_refresh_hist\nSET LAST_HEARTBEAT_TIME = NOW(6)\nWHERE REFRESH_JOB_ID = %?\n  AND MVIEW_ID = %?\n  AND REFRESH_STATUS = 'running'",
                &[SqlArg::Unsigned(refresh_job_id), SqlArg::Signed(mview_id)],
            )
            .map(|_| ())
            .map_err(|error| if is_table_not_exists(&error) { refresh_hist_missing_table() } else { error })
        })),
    )
}

/// Go master `reportMVRefreshFailed`: the view's alert is raised and the
/// failure logged for a view defined with `ALERT REFRESH FAILED`.
#[allow(clippy::too_many_arguments)]
fn report_mv_refresh_failed<S: MvSession>(
    session: &mut S,
    mview: &tidb_model::table::MaterializedViewInfo,
    mview_id: i64,
    schema: &str,
    name: &str,
    refresh_job_id: u64,
    refresh_method: &str,
    is_internal_sql: bool,
    refresh_err_msg: &str,
) {
    if !mview.alert_refresh_failed {
        return;
    }
    if let Err(error) = mark_refresh_failed_alert_state(session, mview_id, schema, name) {
        tidb_logutil::bg_logger().warn(
            "refresh materialized view: failed to mark refresh_failed alert",
            &[
                Field::new("mviewID", Value::I64(mview_id)),
                Field::string("schema", schema),
                Field::string("mview", name),
                Field::new("refreshJobID", Value::U64(refresh_job_id)),
                tidb_logutil::zap_error(driver_message(&error)),
            ],
        );
    }
    tidb_logutil::bg_logger().error(
        "Materialized_view_refresh_failed",
        &[
            Field::new("mview_id", Value::I64(mview_id)),
            Field::string("schema", schema),
            Field::string("mview", name),
            Field::new("refresh_job_id", Value::U64(refresh_job_id)),
            Field::string("refresh_method", refresh_method),
            Field::new("internal_sql", Value::Bool(is_internal_sql)),
            Field::string("error", refresh_err_msg),
        ],
    );
}

/// Go master `markRefreshFailedAlertState`.
fn mark_refresh_failed_alert_state<S: MvSession>(session: &mut S, mview_id: i64, schema: &str, name: &str) -> Result<(), DriverError> {
    sys_sql(
        session,
        "INSERT INTO mysql.tidb_mview_refresh_alert (\n\tMVIEW_ID,\n\tMVIEW_SCHEMA,\n\tMVIEW_NAME,\n\tREFRESH_FAILED,\n\tUPDATE_TIME\n) VALUES (\n\t%?,\n\t%?,\n\t%?,\n\t'YES',\n\tNOW(6)\n) ON DUPLICATE KEY UPDATE\nMVIEW_SCHEMA = VALUES(MVIEW_SCHEMA),\nMVIEW_NAME = VALUES(MVIEW_NAME),\nREFRESH_FAILED = VALUES(REFRESH_FAILED),\nUPDATE_TIME = VALUES(UPDATE_TIME)",
        &[SqlArg::Signed(mview_id), SqlArg::String(schema.as_bytes()), SqlArg::String(name.as_bytes())],
    )
    .map(|_| ())
    .map_err(refresh_alert_error)
}

/// Go master `releaseMVRefreshAdvisoryLockFully`: how many times the lock
/// was released.
fn release_mv_refresh_advisory_lock_fully<S: MvSession>(refresh: &mut S, lock_name: &str) -> i64 {
    if let Some(count) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockReleaseMVRefreshAdvisoryLockFullyCount").and_then(|value| value.as_int()) {
        return count;
    }
    let mut released = 0;
    while sys_sql(refresh, "SELECT RELEASE_LOCK(%?)", &[SqlArg::String(lock_name.as_bytes())])
        .ok()
        .and_then(|rows| rows.first().and_then(|row| row.first()).and_then(datum_i64))
        == Some(1)
    {
        released += 1;
    }
    released
}

/// Go master `deleteRefreshAlertState`.
fn delete_refresh_alert_state<S: MvSession>(session: &mut S, mview_id: i64) -> Result<(), DriverError> {
    sys_sql(session, "DELETE FROM mysql.tidb_mview_refresh_alert\nWHERE MVIEW_ID = %?", &[SqlArg::Signed(mview_id)])
        .map(|_| ())
        .map_err(refresh_alert_error)
}

fn refresh_alert_error(error: DriverError) -> DriverError {
    if is_table_not_exists(&error) {
        plain("refresh materialized view: required system table mysql.tidb_mview_refresh_alert does not exist")
    } else {
        error
    }
}

/// `session` as Go's `sctx.GetSQLExecutor()` for `mviewutil`.
pub fn session_sql_exec<S: MvSession>(
    session: &mut S,
) -> impl FnMut(&str, &[SqlArg<'_>]) -> Result<Vec<Vec<Datum>>, DriverError> + '_ {
    move |sql, args| sys_sql(session, sql, args)
}

/// Go master `mviewutil.ReadRefreshSourceIDs`.
fn read_refresh_source_ids<S: MvSession>(session: &mut S, mview_id: i64) -> Result<Vec<i64>, DriverError> {
    tidb_mviewutil::refresh_source::read_refresh_source_ids(&mut session_sql_exec(session), mview_id)
}

/// Go master `mviewutil.ReplaceRefreshSourceIDs`.
fn replace_refresh_source_ids<S: MvSession>(session: &mut S, mview_id: i64, mlog_ids: &[i64]) -> Result<(), DriverError> {
    tidb_mviewutil::refresh_source::replace_refresh_source_ids(&mut session_sql_exec(session), mview_id, mlog_ids)
}

/// Go master `getRefreshReadTSOForSuccess`: MV refresh executes in a
/// pessimistic transaction and reads data at `for_update_ts`, which the
/// refresh metadata persists (`TxnCtx.GetForUpdateTS()` as the data-change
/// statement left it).
fn get_refresh_read_tso_for_success<S: MvSession>(refresh: &S) -> Result<u64, DriverError> {
    match u64::try_from(refresh.current_for_update_ts().value()).unwrap_or(0) {
        0 => Err(plain("refresh materialized view: invalid refresh read tso")),
        read_tso => Ok(read_tso),
    }
}

/// The last statement's answer of `@@tidb_last_query_info` / `@@tidb_last_txn_info`.
fn session_json_u64<S: MvSession>(session: &mut S, variable: &str, key: &str) -> Option<u64> {
    let rows = sys_sql(session, &format!("SELECT @@{variable}"), &[]).ok()?;
    let text = rows.first().and_then(|row| row.first()).and_then(tidb_datatype::datum_text::sysvar_datum_text)?;
    let value: serde_json::Value = serde_json::from_str(&text).ok()?;
    value.get(key).and_then(serde_json::Value::as_u64).filter(|&ts| ts != 0)
}

use tidb_variable::mview_execution::{MViewExecutionSessionVars, MViewExecutionSessionVarsRestore};

/// Go `recover()` with `util.GetRecoverError`: a panic in `f` becomes its
/// error -- the panicked error itself, else the value as text.
pub fn recover_refresh_panic<T>(f: impl FnOnce() -> Result<T, DriverError>) -> Result<T, DriverError> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(panic) => {
            let panic = match panic.downcast::<DriverError>() {
                Ok(error) => return Err(*error),
                Err(panic) => panic,
            };
            let panic = match panic.downcast::<MysqlError>() {
                Ok(error) => return Err(DriverError::Mysql(*error)),
                Err(panic) => panic,
            };
            Err(plain(tidb_logutil::panic_text(&*panic)))
        }
    }
}

/// Go master `captureRefreshExecutionSessionVars`: the caller's
/// materialized view execution settings.
pub fn capture_refresh_execution_session_vars<S: MvSession>(user: &S) -> MViewExecutionSessionVars {
    MViewExecutionSessionVars::capture(|name| user.vars().get_system(name).ok())
}

/// The settings `session` currently runs under (Go master
/// `CaptureAppliedMViewExecutionSessionVars`).
fn applied_execution_session_vars<S: MvSession>(session: &S) -> MViewExecutionSessionVars {
    MViewExecutionSessionVars::capture_applied(|name| session.vars().get_system(name).ok())
}

/// Go master `applyRefreshExecutionSessionVars`: `target` applied to the
/// maintenance session -- best effort for an internal refresh, whose failure
/// falls back to the session's defaults -- then the applied TiFlash settings
/// reported. Answers the restore closure (`None`: Go's `func() {}`).
pub fn apply_refresh_execution_session_vars<S: MvSession>(
    session: &mut S,
    target: &MViewExecutionSessionVars,
    best_effort: bool,
) -> Result<Option<MViewExecutionSessionVarsRestore>, DriverError> {
    use tidb_ddl::cluster_ddl::materialized_view as ddl;
    let applied = if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockRefreshExecutionSessionVarsApplyError").is_some() {
        Err(MysqlError::unknown("mock refresh execution session vars apply error"))
    } else if best_effort {
        ddl::apply_m_view_execution_session_vars_best_effort(session.vars_mut(), target)
    } else {
        ddl::apply_m_view_execution_session_vars(session.vars_mut(), target)
    };
    session.take_var_warnings();
    let restore = match applied {
        Ok(restore) => restore,
        Err(error) if best_effort => {
            tidb_logutil::bg_logger().warn(
                "refresh materialized view: failed to apply execution session vars, fallback to internal session defaults",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
            );
            return Ok(None);
        }
        Err(error) => return Err(DriverError::Mysql(error)),
    };
    let applied = applied_execution_session_vars(session);
    inject_tiflash_session_vars_applied(
        "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewTiFlashSessionVarsApplied",
        "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewTiFlashSpillSessionVarsApplied",
        &applied,
    );
    Ok(Some(restore))
}

/// The restore closures a refresh session's setup defers (Go's
/// `restoreSessVars` then `restoreRefreshExecutionVars`).
#[derive(Default)]
#[must_use = "the session keeps the maintenance settings until it is restored"]
pub struct RefreshSessionRestore {
    execution: Option<MViewExecutionSessionVarsRestore>,
    mview: Option<tidb_ddl::cluster_ddl::materialized_view::MViewSessionRestore>,
}

impl RefreshSessionRestore {
    /// Runs the deferred closures, the last one set up first.
    pub fn restore<S: MvSession>(self, session: &mut S) {
        if let Some(mview) = self.mview {
            mview.restore(session.vars_mut());
        }
        if let Some(execution) = self.execution {
            execution.restore(session.vars_mut());
        }
        session.take_var_warnings();
    }
}

/// Go's paired `...TiFlashSessionVarsApplied` / `...TiFlashSpillSessionVarsApplied`
/// InjectCalls with the session's applied settings.
pub fn inject_tiflash_session_vars_applied(vars_failpoint: &str, spill_failpoint: &str, applied: &MViewExecutionSessionVars) {
    tidb_failpoint::inject_call(
        vars_failpoint,
        &mut (applied.tiflash_max_threads, applied.fine_grained_stream_count, applied.fine_grained_batch_size),
    );
    tidb_failpoint::inject_call(
        spill_failpoint,
        &mut (
            applied.tiflash_max_bytes_before_ext_join,
            applied.tiflash_max_bytes_before_ext_agg,
            applied.tiflash_max_bytes_before_ext_sort,
            applied.tiflash_mem_quota_query_per_node,
            applied.tiflash_query_spill_ratio,
        ),
    );
}

/// Go master's refresh and out-of-place build session setup:
/// `applyRefreshExecutionSessionVars` of the caller's settings, the
/// applied-settings InjectCalls, then `ddl.InitMViewSession`: the
/// definition's variables, the view's schema and the caller's statement
/// resource group. What is set up lands in `restore` as it is set.
#[allow(clippy::too_many_arguments)]
fn init_refresh_session<S: MvSession>(
    session: &mut S,
    target: &MViewExecutionSessionVars,
    is_internal_sql: bool,
    mview: &tidb_model::table::MaterializedViewInfo,
    schema: &str,
    resource_group: &str,
    out_of_place_build: bool,
    restore: &mut RefreshSessionRestore,
) -> Result<(), DriverError> {
    restore.execution = apply_refresh_execution_session_vars(session, target, is_internal_sql)?;
    let applied = applied_execution_session_vars(session);
    let (mem_quota, engines) = if out_of_place_build {
        (
            "github.com/pingcap/tidb/pkg/executor/mvMaintainMemQuotaAppliedOnRefreshOutOfPlaceBuildSession",
            "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceBuildIsolationReadEnginesApplied",
        )
    } else {
        (
            "github.com/pingcap/tidb/pkg/executor/mvMaintainMemQuotaAppliedOnRefreshSession",
            "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewIsolationReadEnginesApplied",
        )
    };
    tidb_failpoint::inject_call(mem_quota, &mut (applied.maintain_mem_quota, target.maintain_mem_quota));
    tidb_failpoint::inject_call(
        engines,
        &mut (applied.isolation_read_engines.clone(), target.isolation_read_engines.clone()),
    );
    if out_of_place_build {
        inject_tiflash_session_vars_applied(
            "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceBuildTiFlashSessionVarsApplied",
            "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceBuildTiFlashSpillSessionVarsApplied",
            &applied,
        );
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceBuildImportSessionVarsApplied",
            &mut (applied.import_threads, applied.import_disk_quota.clone()),
        );
    }
    // Go `ddl.InitMViewSession(sessVars, mview, schema, resourceGroup)`.
    let init = tidb_ddl::cluster_ddl::materialized_view::init_m_view_session(session.vars_mut(), mview, schema, resource_group);
    session.take_var_warnings();
    restore.mview = Some(init.map_err(DriverError::Mysql)?);
    let group = session.vars().resource_group.clone();
    session.set_active_resource_group(group);
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterInitSession", session);
    Ok(())
}

/// Sets each `(name, value)` session variable through `SET @@SESSION`.
pub fn set_session_vars<S: MvSession>(session: &mut S, vars: &[(String, String)]) -> Result<(), DriverError> {
    for (name, value) in vars {
        sys_sql(session, &format!("SET @@SESSION.{name} = %?"), &[SqlArg::String(value.as_bytes())])?;
    }
    Ok(())
}

/// Go master `validateRefreshMaterializedViewStmt`: the mode and the history
/// row's `REFRESH_METHOD`.
pub fn validate_refresh_materialized_view_stmt(
    s: &RefreshMaterializedViewStmt,
    is_internal_sql: bool,
) -> Result<String, DriverError> {
    let method = match s.mode {
        RefreshMaterializedViewMode::Fast if s.as_of.is_some() => "bounded fast",
        RefreshMaterializedViewMode::Fast => "fast",
        RefreshMaterializedViewMode::CompleteDeltaApply => "complete delta apply",
        RefreshMaterializedViewMode::CompleteInPlace => "complete in place",
        RefreshMaterializedViewMode::CompleteOutOfPlace => "complete out of place",
    };
    if s.with_async_mode {
        return Err(plain("refresh materialized view: WITH ASYNC MODE is not supported yet"));
    }
    if s.as_of.is_some() && s.mode != RefreshMaterializedViewMode::Fast {
        return Err(plain("refresh materialized view: AS OF TIMESTAMP is only supported for FAST refresh"));
    }
    let origin = if is_internal_sql { "auto" } else { "manual" };
    Ok(format!("{method} {origin}"))
}


/// Go master `mviewutil.ResolveRefreshSources`: the view's sources and their
/// logs in `catalog`, sorted by table ID.
/// Go `infoschema.InfoSchema` as `mviewutil.ResolveRefreshSources` and
/// `checkMVRefreshLogBaseline` read it (`TableByID`, `TableItemByID`); a
/// test substitutes tables by wrapping it, as Go's tests wrap the interface.
pub trait RefreshSourceSchema: Send + Sync {
    /// Go `TableByID(id).Meta()`.
    fn table_info_by_id(&self, id: i64) -> Option<tidb_model::GoShared<tidb_model::TableInfo>>;
    /// Go `TableItemByID(id).DBName`.
    fn schema_name_by_table_id(&self, id: i64) -> Option<String>;
}

impl RefreshSourceSchema for tidb_infoschema::SessionExtendedInfoSchema {
    fn table_info_by_id(&self, id: i64) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
        tidb_infoschema::SessionExtendedInfoSchema::table_info_by_id(self, id)
    }
    fn schema_name_by_table_id(&self, id: i64) -> Option<String> {
        tidb_infoschema::SessionExtendedInfoSchema::schema_name_by_table_id(self, id)
    }
}

/// Go `failpoint.InjectCall("mvRefreshValidateInputSnapshot", readTSO, plan,
/// &snapshotIS)`: the FAST refresh's computation read TSO, its planned log
/// (`plan.MLogTableID`) and the computation snapshot, each replaceable.
pub struct MvRefreshValidateInputSnapshot {
    /// The computation's read TSO.
    pub read_tso: u64,
    /// The planned log's table id (`plan.MLogTableID`).
    pub plan_mlog_table_id: i64,
    /// The computation snapshot.
    pub snapshot: Box<dyn RefreshSourceSchema>,
}

/// Go `failpoint.InjectCall("mvRefreshResolveInputSnapshot", readTSO,
/// mviewID, &snapshotIS)`.
pub struct MvRefreshResolveInputSnapshot {
    /// The computation's read TSO.
    pub read_tso: u64,
    /// The materialized view's id.
    pub mview_id: i64,
    /// The computation snapshot.
    pub snapshot: Box<dyn RefreshSourceSchema>,
}

/// Go master `resolveRefreshSources`: each base table of materialized view
/// `mview_id` with the log id the refresh reads it through.
pub fn resolve_refresh_sources(
    catalog: &dyn RefreshSourceSchema,
    mview_id: i64,
) -> Result<Vec<tidb_model::MViewRefreshSource>, DriverError> {
    let mview = catalog
        .table_info_by_id(mview_id)
        .and_then(|table| table.read().materialized_view.clone())
        .ok_or_else(|| plain(format!("refresh materialized view: target {mview_id} is missing from the computation schema")))?;
    let mut sources = Vec::new();
    for &id in mview.read().base_table_ids.iter() {
        let source = catalog
            .table_info_by_id(id)
            .ok_or_else(|| plain(format!("refresh materialized view: source {id} is missing from the computation schema")))?;
        let source = source.read();
        sources.push(tidb_model::MViewRefreshSource {
            table_id: source.id,
            mlog_id: source.materialized_view_base.as_ref().map_or(0, |base| base.read().mlog_id),
        });
    }
    sources.sort_by_key(|source| source.table_id);
    if sources.is_empty() {
        return Err(plain("refresh materialized view: source set is empty"));
    }
    Ok(sources)
}

/// Go master `allocJobID`: the store's current version, read as a fresh
/// transaction's start TS.
pub fn session_current_tso<S: MvSession>(session: &mut S) -> Result<u64, DriverError> {
    let version = session.store_current_version().map_err(plain)?;
    if version == 0 {
        return Err(plain("invalid job id"));
    }
    Ok(version)
}


/// Go master `buildMVRefreshOutOfPlaceBuildSQL`: IMPORT INTO the shadow on a
/// TiKV store (`shouldUseImportIntoForMVRefreshOutOfPlace`), INSERT INTO
/// otherwise.
pub(super) fn build_mv_refresh_out_of_place_build_sql(
    schema_name: &str,
    shadow_table_name: &str,
    select_sql: &str,
    store_name: &str,
    import_threads: i64,
    import_disk_quota: &str,
) -> Result<String, DriverError> {
    if select_sql.is_empty() {
        return Err(plain("refresh materialized view: invalid select sql"));
    }
    let target = [SqlArg::String(schema_name.as_bytes()), SqlArg::String(shadow_table_name.as_bytes())];
    if store_name == MV_REFRESH_IMPORT_INTO_STORE_NAME {
        let prefix =
            tidb_sqlescape::escape_sql_text("IMPORT INTO %n.%n FROM ", &target).map_err(|error| plain(error.to_string()))?;
        let options = tidb_ddl_build::materialized_view::build_mview_import_into_options(import_threads, import_disk_quota)
            .map_err(DriverError::Mysql)?;
        return Ok(format!("{prefix}({select_sql}) WITH {}", options.join(", ")));
    }
    let prefix = tidb_sqlescape::escape_sql_text("INSERT INTO %n.%n ", &target).map_err(|error| plain(error.to_string()))?;
    Ok(format!("{prefix}{select_sql}"))
}

#[cfg(test)]
mod out_of_place_build_sql_tests {
    /// Go master `materialized_view_refresh_internal_test.go`'s
    /// `buildMVRefreshOutOfPlaceBuildSQL` cases.
    #[test]
    fn test_build_mv_refresh_out_of_place_build_sql() {
        let select = "select a, count(1) from t group by a";
        let sql = super::build_mv_refresh_out_of_place_build_sql("test", "__mv_shadow_1", select, "TiKV", 12, "64gib").unwrap();
        assert!(sql.contains("IMPORT INTO `test`.`__mv_shadow_1` FROM ("), "{sql}");
        let options = tidb_ddl_build::materialized_view::build_mview_import_into_options(12, "64gib").unwrap();
        assert!(sql.contains(&format!("WITH {}", options.join(", "))), "{sql}");
        let sql = super::build_mv_refresh_out_of_place_build_sql("test", "__mv_shadow_1", select, "TiDB", 12, "64gib").unwrap();
        assert_eq!(sql, "INSERT INTO `test`.`__mv_shadow_1` select a, count(1) from t group by a");
    }
}

/// Go master `checkMVRefreshOutOfPlaceMLogSchema`: the view's own log must
/// have no column mid-change.
fn check_mv_refresh_out_of_place_mlog_schema<S: MvSession>(
    session: &S,
    schema: &str,
    mview: &tidb_model::TableInfo,
) -> Result<(), DriverError> {
    // "MLog DDL and refresh share the advisory lock. Read committed metadata
    // under that lock so a lagging InfoSchema cannot hide intermediate columns
    // before refresh submits DDL behind the existing MLog job."
    let ver = session.fresh_timestamp().map_err(plain)?;
    let mut m = session.snapshot_meta(ver).map_err(plain)?;
    let mut get_table = |id: i64| {
        tidb_infoschema::cluster_catalog::with_meta_reader(&mut m, |reader| reader.table(mview.db_id, id))
            .map_err(|error| plain(error.to_string()))
    };
    let not_exists = |table: &str| {
        DriverError::Mysql(MysqlError::from_terror(
            &tidb_infoschema::err_table_not_exists(schema, table),
        ))
    };
    let current = get_table(mview.id)?.ok_or_else(|| not_exists(mview.name.original()))?;
    let mlog_id = current.materialized_view_base.as_ref().map_or(0, |base| base.read().mlog_id);
    if mlog_id == 0 {
        return Ok(());
    }
    let mlog = get_table(mlog_id)?
        .ok_or_else(|| not_exists(tidb_model::table::materialized_view_log_table_name(&mview.name).original()))?;
    if mlog.columns.iter_deref().any(|column| column.read().state != tidb_model::SchemaState::PUBLIC) {
        return Err(DriverError::Mysql(MysqlError::from_terror(
            &tidb_exeerrors::ERR_MV_ADVISORY_LOCK_CONFLICT.fast_gen_by_args(&[format!(
                "cannot refresh materialized view {schema}.{} complete OUT OF PLACE: materialized view log schema change is in progress, please retry later",
                mview.name.original()
            )
            .into()]),
        )));
    }
    Ok(())
}

/// Go master `checkMVRefreshCompleteInPlaceTarget`: IN PLACE is refused for
/// a view that has a log, in the refresh transaction's schema.
fn check_mv_refresh_complete_in_place_target<S: MvSession>(
    refresh: &mut S,
    schema: &str,
    mview: &tidb_model::TableInfo,
) -> Result<(), DriverError> {
    let name = mview.name.original();
    // "BEGIN alone does not pin the target table. This zero-row read acquires
    // MDL so the check and subsequent writes use the same table metadata
    // version."
    sys_sql(refresh, "SELECT 1 FROM %n.%n LIMIT 0", &[SqlArg::String(schema.as_bytes()), SqlArg::String(name.as_bytes())])?;
    refresh.with_planning_catalog(|is| {
        let current = match is.table_in(schema, name) {
            Some(tidb_infoschema::TableEntry::Kv(table)) if table.table_id() == mview.id => Some(table.meta()),
            _ => None,
        };
        let Some(current) = current else {
            return Err(DriverError::Mysql(MysqlError::from_terror(
                &tidb_infoschema::err_table_not_exists(schema, name),
            )));
        };
        if current.read().materialized_view_base.as_ref().is_some_and(|base| base.read().mlog_id != 0) {
            return Err(plain(format!(
                "refresh materialized view complete IN PLACE is not supported for materialized view {schema}.{name} with a materialized view log"
            )));
        }
        Ok(())
    })
}

/// Go master's refusal of a refresh without the metadata lock, on
/// `vardef.IsMDLEnabled()` and on the transaction's `TxnCtx.EnableMDL`.
fn check_mv_refresh_mdl(enabled: bool) -> Result<(), DriverError> {
    if enabled {
        return Ok(());
    }
    Err(plain("REFRESH MATERIALIZED VIEW requires tidb_enable_metadata_lock to be ON"))
}

/// Go master `checkMVRefreshLogBaseline`. "Keep diagnostic name lookups on
/// error paths: every FAST refresh runs this check."
fn check_mv_refresh_log_baseline(
    is: &dyn RefreshSourceSchema,
    mview_id: i64,
    sources: &[tidb_model::MViewRefreshSource],
    registered: &[i64],
) -> Result<(), DriverError> {
    // Go `is.TableItemByID(mviewID)`, whose names are empty when missing.
    let names = || -> [tidb_mysql::errors::FormatArg; 2] {
        let db = is.schema_name_by_table_id(mview_id).unwrap_or_default();
        let table = is.table_info_by_id(mview_id).map(|table| table.read().name.original().to_owned()).unwrap_or_default();
        [db.into(), table.into()]
    };
    if sources.iter().any(|source| source.mlog_id == 0) {
        return Err(DriverError::Mysql(MysqlError::from_terror(&tidb_exeerrors::ERR_MV_REFRESH_LOG_BASELINE_CHANGED.fast_gen(
            "refresh materialized view %s.%s fast: source has no materialized view log; cannot perform FAST refresh",
            &names(),
        ))));
    }
    if tidb_mviewutil::refresh_source::refresh_source_log_ids(sources) != registered {
        return Err(DriverError::Mysql(MysqlError::from_terror(
            &tidb_exeerrors::ERR_MV_REFRESH_LOG_BASELINE_CHANGED.fast_gen_by_args(&names()),
        )));
    }
    Ok(())
}

/// Go master `readMLogPurgeInfoLastPurgedTSO`.
fn read_mlog_purge_info_last_purged_tso<S: MvSession>(session: &mut S, mlog_id: i64) -> Result<Option<u64>, DriverError> {
    let rows = sys_sql(session, "SELECT LAST_PURGED_TSO FROM mysql.tidb_mlog_purge_info WHERE MLOG_ID = %?", &[SqlArg::Signed(mlog_id)])
        .map_err(|error| {
            if is_table_not_exists(&error) {
                plain("refresh materialized view: required system table mysql.tidb_mlog_purge_info does not exist")
            } else {
                error
            }
        })?;
    let Some(row) = rows.first() else {
        return Err(plain(format!("refresh materialized view: mlog purge info row missing for mlog id {mlog_id}")));
    };
    Ok(row.first().and_then(datum_u64))
}

/// Go master `readLatestHazardousMLogPurgeCutoffTSO`.
fn read_latest_hazardous_mlog_purge_cutoff_tso<S: MvSession>(session: &mut S, mlog_id: i64) -> Result<Option<u64>, DriverError> {
    let rows = sys_sql(
        session,
        "SELECT PURGE_CUTOFF_TSO\nFROM mysql.tidb_mlog_purge_hist\nWHERE MLOG_ID = %?\n  AND (\n    PURGE_STATUS = %?\n    OR PURGE_STATUS = %?\n    OR PURGE_ROWS > 0\n  )\nORDER BY PURGE_JOB_ID DESC\nLIMIT 1",
        &[SqlArg::Signed(mlog_id), SqlArg::String(b"running"), SqlArg::String(b"orphaned")],
    )
    .map_err(|error| {
        if is_table_not_exists(&error) {
            plain("refresh materialized view: required system table mysql.tidb_mlog_purge_hist does not exist")
        } else {
            error
        }
    })?;
    Ok(rows.first().and_then(|row| row.first()).and_then(datum_u64))
}

/// Go master `resolveRefreshMaterializedViewLogInfo`: the source's log, from
/// the planner's FAST source resolution.
fn resolve_refresh_materialized_view_log_info(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    info: &tidb_model::TableInfo,
) -> Result<i64, DriverError> {
    tidb_planner::mview::resolve_fast_refresh_source(catalog, info)
        .map(|source| source.mlog_table_id)
        .map_err(|error| plain(format!("refresh materialized view fast: {error}")))
}

/// Go master `checkFastRefreshMLogIntegrity` (with
/// `resolveRefreshMaterializedViewLogInfo`): the log may not have been purged
/// past the last successful read TSO; answers the retained lower TSO.
pub fn check_fast_refresh_mlog_integrity<S: MvSession>(
    session: &mut S,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    info: &tidb_model::TableInfo,
    last_success_read_tso: u64,
) -> Result<u64, DriverError> {
    let mlog_id = resolve_refresh_materialized_view_log_info(catalog, info)?;
    let last_purged = read_mlog_purge_info_last_purged_tso(session, mlog_id)?;
    let hazard_cutoff = read_latest_hazardous_mlog_purge_cutoff_tso(session, mlog_id)?;
    let hazard_fence = last_purged.unwrap_or(0).max(hazard_cutoff.unwrap_or(0));
    if hazard_fence > last_success_read_tso {
        return Err(plain(format!(
            "refresh materialized view fast: materialized view log may have been purged beyond LAST_SUCCESS_READ_TSO (hazard tso {hazard_fence}, LAST_SUCCESS_READ_TSO {last_success_read_tso})"
        )));
    }
    Ok(hazard_fence)
}


/// Go master `collectMLogScanPlanIDs`: the plan ids of the scans of a
/// materialized view log, pushed-down plans included.
fn collect_mlog_scan_plan_ids(plan: &tidb_planner_core_operator_physicalop::PhysicalPlan, out: &mut Vec<i64>) {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    match plan {
        PhysicalPlan::TableScan(scan) => {
            if scan.table.as_ref().is_some_and(|table| table.read().materialized_view_log.is_some()) {
                out.push(i64::from(plan.id()));
            }
        }
        PhysicalPlan::TableReader(reader) => {
            if let Some(pushed) = reader.table_plan.as_ref() {
                collect_mlog_scan_plan_ids(pushed, out);
            }
        }
        _ => {
            for child in plan.children() {
                collect_mlog_scan_plan_ids(child, out);
            }
        }
    }
}

/// Go master `pkg/executor`'s methods of this file over a session.
pub trait MviewRefreshExec: MvSession {
    /// Go master `RefreshMaterializedViewExec.Next` for COMPLETE IN PLACE and
    /// COMPLETE OUT OF PLACE; `sql` is the statement's text (the cutover
    /// job's query).
    fn refresh_materialized_view(
        &mut self,
        s: &RefreshMaterializedViewStmt,
        sql: &str,
    ) -> Result<StmtOutput, DriverError> {
        self.end_txn_after_stmt();
        if s.mode == RefreshMaterializedViewMode::CompleteOutOfPlace {
            return self.execute_refresh_materialized_view(s, sql, &mut RefreshProgress::default());
        }
        let start = Instant::now();
        let mut progress = RefreshProgress::default();
        let result = self.execute_refresh_materialized_view(s, sql, &mut progress);
        if let Some(mut fields) = slow_refresh_fields(start, &mut progress.execute_data_changes) {
            let (schema, name) = match s.view_name.as_slice() {
                [schema, name] => (schema.to_string(), name.to_string()),
                [name] => (self.current_database().to_owned(), name.to_string()),
                _ => Default::default(),
            };
            fields.extend([
                Field::string("schema", schema),
                Field::string("mview", name),
                Field::new("mviewID", Value::I64(progress.mview_id)),
                Field::string("refreshType", if s.mode == RefreshMaterializedViewMode::Fast { "fast" } else { "complete" }),
                Field::new("internalSQL", Value::Bool(self.vars().restricted_sql)),
                Field::new("success", Value::Bool(result.is_ok())),
                Field::duration("lockRefreshInfoRow", progress.lock_refresh_info_row),
                Field::duration("executeRefreshMaterializedViewDataChanges", progress.execute_data_changes),
                Field::duration("transactionTotal", progress.transaction_total),
            ]);
            if let Err(error) = &result {
                fields.push(Field::string("error", driver_message(error)));
            }
            tidb_logutil::bg_logger().info("refresh materialized view is slow", &fields);
        }
        result
    }

    /// Go master `executeRefreshMaterializedView`.
    fn execute_refresh_materialized_view(
        &mut self,
        s: &RefreshMaterializedViewStmt,
        sql: &str,
        progress: &mut RefreshProgress,
    ) -> Result<StmtOutput, DriverError> {
        // Go master `isInternalSQL`: the MV service runs its refreshes as
        // restricted SQL.
        let is_internal_sql = self.vars().restricted_sql;
        let method = validate_refresh_materialized_view_stmt(s, is_internal_sql)?;
        // Go master `evaluateRefreshMaterializedViewTargetTSO`: FAST ... AS OF
        // TIMESTAMP bounds the window.
        let target_tso = match &s.as_of {
            Some(as_of) => {
                let target = self.calculate_as_of_ts_expr(as_of)?;
                self.validate_snapshot_read_ts(target)?;
                target
            }
            None => 0,
        };
        let refresh_start = chrono::Local::now();
        let (schema, info) = self.resolve_refresh_materialized_view_target(s)?;
        if s.mode != tidb_ast::RefreshMaterializedViewMode::CompleteOutOfPlace {
            self.ddl_statement_context().activate_schema_read_only_write(info.id, &schema).map_err(DriverError::Mysql)?;
        }
        let mview = info.materialized_view.as_ref().expect("resolved as a view").read().clone();
        self.check_refresh_materialized_view_base_table_select(&self.refresh_latest_info_schema(), &mview)?;
        let name = info.name.original().to_owned();
        progress.mview_id = info.id;
        // Go `newMVTaskCancelController(kctx)` over the statement's context.
        let controller = std::sync::Arc::new(MvTaskCancelController::new(&self.exec_ctx()));
        // Go's deferred `recover()`: a panic fails the refresh with its value.
        let result = recover_refresh_panic(|| {
            self.refresh_complete(
                &controller,
                s.mode,
                target_tso,
                sql,
                &schema,
                &info,
                &mview,
                &method,
                refresh_start,
                progress,
            )
        });
        let Err(error) = result else {
            return result;
        };
        if progress.hist_running_inserted {
            return Err(error);
        }
        // Go master `insertRefreshHistFailedFallback`.
        let (failed_reason, error) = controller.normalize_task_failure(error);
        let after = |failed: &DriverError, what: &str| {
            annotate(failed, &format!("refresh materialized view: failed to {what} after error {}", driver_message(&error)))
        };
        let mut hist = self.open_refresh_system_session().map_err(|failed| after(&failed, "open history session"))?;
        if progress.refresh_job_id == 0 {
            progress.refresh_job_id =
                session_current_tso(&mut hist).map_err(|failed| after(&failed, "allocate history job id"))?;
        }
        let reason = failed_reason.unwrap_or_else(|| driver_message(&error));
        report_mv_refresh_failed(
            &mut hist,
            &mview,
            info.id,
            &schema,
            &name,
            progress.refresh_job_id,
            &method,
            is_internal_sql,
            &reason,
        );
        insert_refresh_hist_failed(
            &mut hist,
            progress.refresh_job_id,
            info.id,
            &schema,
            &name,
            &method,
            refresh_start,
            chrono::Local::now(),
            refresh_hist_read_tso_on_failure(s, target_tso),
            &reason,
        )
        .map_err(|failed| after(&failed, "insert failed refresh history"))?;
        Err(error)
    }

    /// Go master `resolveRefreshMaterializedViewTarget`.
    fn resolve_refresh_materialized_view_target(
        &self,
        s: &RefreshMaterializedViewStmt,
    ) -> Result<(String, tidb_model::TableInfo), DriverError> {
        self.resolve_mview_statement_target(&self.refresh_latest_info_schema(), &s.view_name, "refresh materialized view")
    }

    /// Go master `resolveRefreshMaterializedViewTarget` and
    /// `resolveCompareMaterializedViewTarget` over `catalog`: the view's
    /// schema and table, `op` prefixing the invalid-SQL error.
    fn resolve_mview_statement_target(
        &self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        view_name: &[tidb_ast::Name],
        op: &str,
    ) -> Result<(String, tidb_model::TableInfo), DriverError> {
        let (schema, view) = match view_name {
            [schema, view] => (schema.to_string(), view.to_string()),
            [view] => {
                if self.current_database().is_empty() {
                    return Err(DriverError::Mysql(MysqlError::from_terror(
                        &tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
                    )));
                }
                (self.current_database().to_owned(), view.to_string())
            }
            _ => return Err(plain(format!("{op}: missing view name"))),
        };
        if catalog.schema_by_name(&schema).is_none() {
            return Err(DriverError::Mysql(MysqlError::from_terror(
                &tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS.gen_with_stack_by_args(&[schema.into()]),
            )));
        }
        let (_, table) = catalog
            .table_info_by_name(&schema, &view)
            .ok_or_else(|| tidb_infoschema::err_table_not_exists(&schema, &view))?;
        let table = table.read().clone_like_go();
        let Some(info) = table.materialized_view.as_ref().map(|info| info.read().clone()) else {
            return Err(DriverError::Mysql(MysqlError::from_terror(&tidb_dbterror::ERR_WRONG_OBJECT.gen_with_stack_by_args(
                &[schema.clone().into(), view.clone().into(), "MATERIALIZED VIEW".into()],
            ))));
        };
        if info.sql_content.is_empty() {
            return Err(plain(format!("{op}: invalid select sql")));
        }
        // Go master `checkRefreshMaterializedViewReady`.
        let state = tidb_model::table::MaterializedViewInfo::get_init_build_state(Some(&info));
        if !state.is_ready() {
            return Err(plain(state.access_error_message(&format!("{schema}.{}", table.name.original()))));
        }
        Ok((schema, table))
    }

    /// Go master `checkRefreshMaterializedViewBaseTableSelect` over
    /// `catalog`: a user statement needs SELECT on every base table.
    fn check_refresh_materialized_view_base_table_select(
        &self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        info: &tidb_model::table::MaterializedViewInfo,
    ) -> Result<(), DriverError> {
        if self.vars().in_mview_maintenance {
            if !self.vars().restricted_sql {
                return Err(DriverError::Mysql(MysqlError::from_terror(
                    &tidb_plannererrors::ERR_INTERNAL
                        .gen_with_stack("materialized view maintenance should only run in restricted SQL mode"),
                )));
            }
            return Ok(());
        }
        if self.vars().restricted_sql {
            return Ok(());
        }
        for &id in info.base_table_ids.iter() {
            let Some(base) = catalog.table_info_by_id(id) else {
                continue;
            };
            let Some(schema) = catalog.schema_name_by_table_id(id) else {
                continue;
            };
            let base_name = base.read().name.lowercase().to_owned();
            if !self.has_table_privilege(&tidb_hack::go_to_lower(&schema), &base_name, tidb_mysql::SelectPriv) {
                let (user, host) = self
                    .current_identity()
                    .map(|(user, host)| (user.to_owned(), host.to_owned()))
                    .unwrap_or_default();
                return Err(DriverError::Mysql(MysqlError::from_terror(
                    &tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                        "SELECT".into(),
                        user.into(),
                        host.into(),
                        base_name.into(),
                    ]),
                )));
            }
        }
        Ok(())
    }

    /// Go master `executeRefreshMaterializedView` for the COMPLETE modes:
    /// the refresh system session, the advisory lock and its checks, then
    /// the mode's path to the history row.
    #[allow(clippy::too_many_arguments)]
    fn refresh_complete(
        &mut self,
        controller: &std::sync::Arc<MvTaskCancelController>,
        mode: RefreshMaterializedViewMode,
        target_tso: u64,
        sql: &str,
        schema: &str,
        info: &tidb_model::TableInfo,
        mview: &tidb_model::table::MaterializedViewInfo,
        method: &str,
        refresh_start: chrono::DateTime<chrono::Local>,
        progress: &mut RefreshProgress,
    ) -> Result<StmtOutput, DriverError> {
        let name = info.name.original().to_owned();
        let mview_id = info.id;
        check_mv_refresh_mdl(tidb_vardef::is_mdl_enabled(tidb_config_kerneltype::is_next_gen()))?;
        let mut refresh = self.open_system_session_writing(schema)?;
        if self.mv_refresh_observer().is_some() {
            // Go master `setMVRefreshObserveRedaction`: plans follow the
            // caller's redaction.
            refresh.vars_mut().set_enable_redact_log(self.vars().enable_redact_log().to_owned());
        }
        // Go: the refresh session runs under the task's cancelable context.
        let refresh_watch = controller.watch_guard(&refresh);
        let target = capture_refresh_execution_session_vars(self);
        let is_internal_sql = self.vars().restricted_sql;
        let resource_group = self.active_resource_group().to_owned();
        let mut restore = RefreshSessionRestore::default();
        let outcome = (|| {
            init_refresh_session(&mut refresh, &target, is_internal_sql, mview, schema, &resource_group, false, &mut restore)?;
            // Go master `acquireMVRefreshAdvisoryLock`.
            let lock_name = tidb_mviewutil::refresh_advisory_lock_name(info.db_id, mview_id);
            let got = sys_sql(
                &mut refresh,
                "SELECT GET_LOCK(%?, %?)",
                &[SqlArg::String(lock_name.as_bytes()), SqlArg::Signed(MV_REFRESH_ADVISORY_LOCK_TIMEOUT_SEC)],
            )?;
            if got.first().and_then(|row| row.first()).and_then(datum_i64) != Some(1) {
                return Err(DriverError::Mysql(MysqlError::from_terror(
                    &tidb_exeerrors::ERR_MV_ADVISORY_LOCK_CONFLICT.fast_gen_by_args(&[format!(
                        "another refresh or materialized view log creation is running for materialized view {schema}.{name}, please retry later"
                    )
                    .into()]),
                )));
            }
            let locked = (|| {
                if mode == RefreshMaterializedViewMode::CompleteOutOfPlace {
                    // "A resumed MLog DDL can hold the DDL scheduling claim
                    // while waiting for this lock. Reject its intermediate
                    // schema before submitting any shadow/cutover DDL, which
                    // would otherwise form a circular wait."
                    check_mv_refresh_out_of_place_mlog_schema(self, schema, info)?;
                }
                // Go: CREATE publishes the input logs; a missing
                // registration is metadata corruption.
                if read_refresh_source_ids(&mut refresh, mview_id)?.is_empty() {
                    return Err(plain(format!(
                        "refresh materialized view: input log records are missing for {schema}.{name}"
                    )));
                }
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterAcquireAdvisoryLock", &mut ());
                if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockRefreshMaterializedViewErrorBeforeInsertHist") {
                    return Err(plain(value.string()));
                }
                if mode == RefreshMaterializedViewMode::CompleteOutOfPlace {
                    return self.refresh_complete_out_of_place_locked(
                        controller,
                        &mut refresh,
                        sql,
                        schema,
                        info,
                        mview,
                        method,
                        refresh_start,
                        progress,
                    );
                }
                self.refresh_complete_in_place_locked(
                    mode,
                    target_tso,
                    controller,
                    &refresh_watch,
                    &mut refresh,
                    schema,
                    info,
                    mview,
                    method,
                    refresh_start,
                    progress,
                )
            })();
            // Go releases the lock through the session, outside the task's
            // canceled context.
            refresh_watch.reset();
            // Go master `releaseMVRefreshAdvisoryLockFully`: the lock is held
            // exactly once.
            let released = release_mv_refresh_advisory_lock_fully(&mut refresh, &lock_name);
            if released != 1 {
                let invariant = format!(
                    "refresh materialized view: advisory lock cleanup invariant violated (lock={lock_name} released={released})"
                );
                tidb_logutil::bg_logger().error(
                    "refresh materialized view advisory lock cleanup invariant violated",
                    &[
                        Field::string("schema", schema),
                        Field::string("mview", name.as_str()),
                        Field::new("schemaID", Value::I64(info.db_id)),
                        Field::new("mviewID", Value::I64(mview_id)),
                        Field::string("lockName", lock_name.as_str()),
                        Field::new("releasedCount", Value::I64(released)),
                    ],
                );
                return match locked {
                    Ok(_) => Err(plain(invariant)),
                    Err(error) => Err(annotate(&error, &invariant)),
                };
            }
            locked
        })();
        restore.restore(&mut refresh);
        outcome
    }

    /// Go `executeRefreshMaterializedView` once the refresh holds the view's lock.
    #[allow(clippy::too_many_arguments)]
    fn refresh_complete_in_place_locked(
        &mut self,
        mode: RefreshMaterializedViewMode,
        target_tso: u64,
        controller: &std::sync::Arc<MvTaskCancelController>,
        refresh_watch: &MvTaskWatch,
        refresh: &mut Self,
        schema: &str,
        info: &tidb_model::TableInfo,
        mview: &tidb_model::table::MaterializedViewInfo,
        method: &str,
        refresh_start: chrono::DateTime<chrono::Local>,
        progress: &mut RefreshProgress,
    ) -> Result<StmtOutput, DriverError> {
        let txn_start = Instant::now();
        self.observe_mv_refresh_step("TXN_BEGIN", || sys_sql(refresh, "BEGIN PESSIMISTIC", &[]))?;
        // Go `sessVars.TxnCtx.EnableMDL`, which BEGIN captures.
        let txn_enable_mdl = tidb_vardef::is_mdl_enabled(tidb_config_kerneltype::is_next_gen());
        let mut txn_finished = false;
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterBegin", &mut ());
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pauseRefreshMaterializedViewAfterBegin", |_| {});
        let (name, mview_id) = (info.name.original(), info.id);
        let fast = mode == RefreshMaterializedViewMode::Fast;
        let result = (|| {
            check_mv_refresh_mdl(txn_enable_mdl)?;
            let locked = self.observe_mv_refresh_step("LOCK_REFRESH_INFO", || {
                timed(&mut progress.lock_refresh_info_row, || lock_refresh_info_row(refresh, mview_id))
            })?;
            let schedule_duration = build_refresh_schedule_duration(self.vars().restricted_sql, refresh_start, &locked);
            if fast && locked.last_success_read_tso_null {
                return Err(plain("refresh materialized view fast: LAST_SUCCESS_READ_TSO is NULL"));
            }
            if fast && target_tso > 0 && target_tso == locked.last_success_read_tso {
                // The window is empty.
                return Ok(MvRefreshStmtResult::from_write_counts(0, 0, 0).apply(self));
            }
            let mut hist = self.open_refresh_system_session()?;
            // Re-read the registration under the refresh-info row lock.
            let registered_logs = read_refresh_source_ids(refresh, mview_id)?;
            if registered_logs.is_empty() {
                return Err(plain("refresh materialized view: input log records are missing"));
            }
            let latest = self.refresh_latest_info_schema();
            if fast {
                check_mv_refresh_log_baseline(latest.as_ref(), mview_id, &resolve_refresh_sources(latest.as_ref(), mview_id)?, &registered_logs)?;
            }
            let bounded_fast = fast && target_tso > 0 && target_tso > locked.last_success_read_tso;
            // Go `checkFastRefreshMLogIntegrity`, on the history session so it
            // sees the latest committed purge state.
            let mlog_retained_lower_tso = if fast {
                check_fast_refresh_mlog_integrity(&mut hist, &latest, info, locked.last_success_read_tso)?
            } else {
                0
            };
            // Go `refreshSctx.Txn(true).StartTS()`: the lock above activated
            // the transaction.
            let start_ts = refresh.explicit_start_ts()
                .filter(|&ts| ts != 0)
                .ok_or_else(|| plain("refresh materialized view: invalid transaction start tso"))?;
            progress.refresh_job_id = start_ts;
            self.observe_mv_refresh_step("INSERT_HIST_RUNNING", || {
                insert_refresh_hist_running(&mut hist, start_ts, mview_id, schema, name, method, &hist_time(refresh_start))
            })?;
            progress.hist_running_inserted = true;
            let is_internal_sql = self.vars().restricted_sql;
            let finalize_failure = |hist: &mut Self, refresh: &mut Self, txn_finished: &mut bool, error: DriverError| {
                let (failed_reason, error) = controller.normalize_task_failure(error);
                let mut reason = failed_reason.unwrap_or_else(|| driver_message(&error));
                let mut rollback_error = None;
                if !*txn_finished {
                    // Go `finalizeCtx`: the rollback runs uncanceled.
                    refresh_watch.reset();
                    if let Err(rollback) = sys_sql(refresh, "ROLLBACK", &[]) {
                        reason = format!("{reason}; rollback error: {}", driver_message(&rollback));
                        rollback_error = Some(rollback);
                    }
                    *txn_finished = true;
                }
                report_mv_refresh_failed(hist, mview, mview_id, schema, name, start_ts, method, is_internal_sql, &reason);
                let finalized = self.observe_mv_refresh_step("FINALIZE_HIST", || {
                    finalize_refresh_hist_with_retry(
                        hist,
                        start_ts,
                        mview_id,
                        REFRESH_HIST_STATUS_FAILED,
                        // Go `refreshHistReadTSOOnFailure`: only an AS OF
                        // refresh has a target.
                        (target_tso != 0).then_some(target_tso),
                        None,
                        None,
                        refresh_start,
                        chrono::Local::now(),
                        None,
                        Some(&reason),
                    )
                });
                if let Err(hist_error) = finalized {
                    let context = match &rollback_error {
                        Some(rollback) => format!(
                            "refresh materialized view: rollback failed ({}) and failed to finalize refresh history after error {}",
                            driver_message(rollback),
                            driver_message(&error)
                        ),
                        None => format!(
                            "refresh materialized view: failed to finalize refresh history after error {}",
                            driver_message(&error)
                        ),
                    };
                    return annotate(&hist_error, &context);
                }
                if let Some(rollback) = rollback_error {
                    return annotate(
                        &rollback,
                        &format!("refresh materialized view: rollback failed after error {}", driver_message(&error)),
                    );
                }
                error
            };
            let monitor =
                self.open_refresh_system_session().and_then(|watch| start_refresh_task_monitor(watch, controller, start_ts, mview_id));
            // Go `defer stopTaskMonitor()`: dropped when the refresh returns.
            let _monitor = match monitor {
                Ok(monitor) => monitor,
                Err(error) => return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error)),
            };
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterInsertRefreshHistRunning", &mut ());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pauseRefreshMaterializedViewAfterInsertRefreshHistRunning", |_| {});
            if mode == RefreshMaterializedViewMode::CompleteInPlace {
                if let Err(error) = check_mv_refresh_complete_in_place_target(refresh, schema, info) {
                    return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error));
                }
            }
            if fast && target_tso > 0 && target_tso < locked.last_success_read_tso {
                let error = plain(format!(
                    "refresh materialized view fast as of timestamp: target tso {target_tso} is older than LAST_SUCCESS_READ_TSO {}",
                    locked.last_success_read_tso
                ));
                return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error));
            }
            let implement = if fast {
                RefreshImplementOptions {
                    last_successful_refresh_read_tso: locked.last_success_read_tso,
                    target_refresh_read_tso: target_tso,
                    mlog_retained_lower_tso,
                    registered_mlog_ids: registered_logs.clone(),
                }
            } else {
                RefreshImplementOptions::default()
            };
            let data = self.execute_refresh_materialized_view_data_changes(
                refresh,
                mode,
                schema,
                name,
                &mview.sql_content,
                implement,
                &mut progress.execute_data_changes,
            );
            let MvRefreshDataChanges { stmt_result, read_tso: actual_read_tso, mut confirmed_sources, refresh_rows } = match data {
                Ok(data) => data,
                Err(error) => return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error)),
            };
            // Go `failpoint.InjectCall("mvRefreshInputCaptured", refreshSctx,
            // actualRefreshReadTSO)`: the refresh session, whose for-update
            // timestamp the read TSO is.
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/mvRefreshInputCaptured", &mut *refresh);
            // Go's test closures reach the refresh session they captured;
            // the call hands it to them.
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterDataChanges", &mut *refresh);
            if let Some(value) =
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockRefreshMaterializedViewErrorAfterDataChanges")
            {
                let message = value
                    .as_string()
                    .unwrap_or_else(|| "mock refresh materialized view error after data changes".to_owned());
                return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, plain(message)));
            }
            // Go master `resolveMVCompleteRefreshSources` for COMPLETE IN
            // PLACE: the sources its read confirmed.
            if mode == RefreshMaterializedViewMode::CompleteInPlace {
                confirmed_sources = match self.resolve_mv_complete_refresh_sources(mview_id, actual_read_tso) {
                    Ok(sources) => sources,
                    Err(error) => return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error)),
                };
            }
            let mut read_tso = actual_read_tso;
            if bounded_fast {
                if target_tso > actual_read_tso {
                    let error = plain(format!(
                        "refresh materialized view fast as of timestamp: target tso {target_tso} is newer than actual refresh read tso {actual_read_tso}"
                    ));
                    return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error));
                }
                read_tso = target_tso;
            }
            // Go master `deriveRuntimeMaterializedScheduleNextUnixSeconds`.
            let next_refresh = match derive_runtime_materialized_schedule_next_unix_seconds(schema, name, mview, is_internal_sql) {
                Ok(next) => next,
                Err(error) => return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error)),
            };
            // The source baseline replaced when the logs changed.
            let persisted = (|| {
                self.observe_mv_refresh_step("PERSIST_REFRESH_INFO", || {
                    // FAST keeps its registered logs; a COMPLETE refresh
                    // re-registers the ones its read confirmed.
                    if !fast {
                        let confirmed = tidb_mviewutil::refresh_source::refresh_source_log_ids(&confirmed_sources);
                        if registered_logs != confirmed {
                            replace_refresh_source_ids(refresh, mview_id, &confirmed)?;
                        }
                    }
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterReplaceSourceInfo",
                        &mut read_tso.clone(),
                    );
                    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockRefreshMaterializedViewAfterReplaceSourceInfoError").is_some() {
                        return Err(plain("mock refresh error after replacing source info"));
                    }
                    persist_refresh_success(refresh, mview_id, locked, read_tso, chrono::Utc::now().timestamp(), next_refresh)
                })?;
                self.observe_mv_refresh_step("TXN_COMMIT", || sys_sql(refresh, "COMMIT", &[]).map(|_| ()))
            })();
            if let Err(error) = persisted {
                return Err(finalize_failure(&mut hist, refresh, &mut txn_finished, error));
            }
            txn_finished = true;
            progress.transaction_total = txn_start.elapsed();
            let commit_tso = session_json_u64(refresh, "tidb_last_txn_info", "commit_ts");
            if commit_tso.is_none() {
                append_cause_warning(
                    self,
                    &annotate(
                        &plain("refresh materialized view: last transaction info is empty"),
                        "refresh materialized view: refresh committed but failed to capture refresh commit tso",
                    ),
                );
            }
            let output = stmt_result.apply(self);
            // Go `finalizeSuccess`.
            if let Err(error) = self.observe_mv_refresh_step("FINALIZE_HIST", || {
                finalize_refresh_hist_with_retry(
                    &mut hist,
                    start_ts,
                    mview_id,
                    REFRESH_HIST_STATUS_SUCCESS,
                    Some(read_tso),
                    commit_tso,
                    refresh_rows,
                    refresh_start,
                    chrono::Local::now(),
                    schedule_duration,
                    None,
                )
            }) {
                append_cause_warning(
                    self,
                    &annotate(&error, "refresh materialized view: refresh committed but failed to finalize refresh history"),
                );
            }
            if let Err(error) = delete_refresh_alert_state(&mut hist, mview_id) {
                append_cause_warning(
                    self,
                    &annotate(&error, "refresh materialized view: refresh committed but failed to delete refresh alert"),
                );
            }
            // Go `observeMVRefreshScheduleDuration`.
            observe_mv_refresh_schedule_duration(schedule_duration);
            Ok(output)
        })();
        if !txn_finished {
            let _ = sys_sql(refresh, "ROLLBACK", &[]);
        }
        if progress.transaction_total.is_zero() {
            progress.transaction_total = txn_start.elapsed();
        }
        result
    }

    /// Go `executeRefreshMaterializedViewDataChanges`: the data changes, which
    /// run in materialized view maintenance, and what Go reads of the refresh
    /// session right after them.
    #[allow(clippy::too_many_arguments)]
    fn execute_refresh_materialized_view_data_changes(
        &self,
        refresh: &mut Self,
        mode: RefreshMaterializedViewMode,
        schema: &str,
        name: &str,
        sql_content: &str,
        implement: RefreshImplementOptions,
        taken: &mut Duration,
    ) -> Result<MvRefreshDataChanges, DriverError> {
        let original = std::mem::replace(&mut refresh.vars_mut().in_mview_maintenance, true);
        let data = timed(taken, || match mode {
            RefreshMaterializedViewMode::CompleteInPlace => {
                self.execute_refresh_materialized_view_complete_in_place(refresh, schema, name, sql_content)
            }
            RefreshMaterializedViewMode::Fast => {
                self.execute_refresh_materialized_view_fast(refresh, schema, name, implement)
            }
            RefreshMaterializedViewMode::CompleteDeltaApply => {
                self.execute_refresh_materialized_view_complete_delta_apply(refresh, schema, name)
            }
            RefreshMaterializedViewMode::CompleteOutOfPlace => {
                Err(plain("refresh materialized view: complete OUT OF PLACE should use dedicated execution path"))
            }
        });
        refresh.vars_mut().in_mview_maintenance = original;
        data
    }

    /// Go `executeRefreshMaterializedViewCompleteInPlace`: deletes the view's
    /// rows and inserts its query's.
    fn execute_refresh_materialized_view_complete_in_place(
        &self,
        refresh: &mut Self,
        schema: &str,
        name: &str,
        sql_content: &str,
    ) -> Result<MvRefreshDataChanges, DriverError> {
        let view_args = [SqlArg::String(schema.as_bytes()), SqlArg::String(name.as_bytes())];
        let mut write = |step, sql: &str, args: &[SqlArg<'_>]| {
            self.observe_mv_refresh_step(step, || sys_sql(refresh, sql, args))?;
            let rows = i64::try_from(refresh.affected_rows()).unwrap_or(i64::MAX);
            self.emit_mv_refresh_step_plan_rows(step, refresh);
            Ok::<_, DriverError>(rows)
        };
        let delete_rows = write("DATA_CHANGE_COMPLETE_DELETE", "DELETE FROM %n.%n", &view_args)?;
        let prefix = tidb_sqlescape::escape_sql_text("INSERT INTO %n.%n ", &view_args)
            .map_err(|error| plain(error.to_string()))?;
        let insert_rows = write("DATA_CHANGE_COMPLETE_INSERT", &format!("{prefix}{sql_content}"), &[])?;
        Ok(MvRefreshDataChanges {
            stmt_result: MvRefreshStmtResult::from_write_counts(insert_rows, 0, delete_rows),
            read_tso: get_refresh_read_tso_for_success(refresh)?,
            confirmed_sources: Vec::new(),
            refresh_rows: None,
        })
    }

    /// Go `executeRefreshMaterializedViewFast`: merges the logs' window.
    fn execute_refresh_materialized_view_fast(
        &self,
        refresh: &mut Self,
        schema: &str,
        name: &str,
        implement: RefreshImplementOptions,
    ) -> Result<MvRefreshDataChanges, DriverError> {
        let original = std::mem::replace(&mut refresh.vars_mut().internal_sql_scan_user_table, true);
        let merged = self.execute_refresh_materialized_view_implement(
            refresh,
            "DATA_CHANGE_FAST_MERGE",
            RefreshMaterializedViewMode::Fast,
            schema,
            name,
            implement,
        );
        refresh.vars_mut().internal_sql_scan_user_table = original;
        let affected_rows = merged?;
        Ok(MvRefreshDataChanges {
            // From the statement's plan.
            refresh_rows: refresh.fast_refresh_mlog_scan_rows(),
            stmt_result: MvRefreshStmtResult::capture(refresh, affected_rows),
            read_tso: get_refresh_read_tso_for_success(refresh)?,
            confirmed_sources: Vec::new(),
        })
    }

    /// Go `executeRefreshMaterializedViewCompleteDeltaApply`: the statement's
    /// plan carries the read TSO and the sources its executor builder
    /// confirmed (`RefreshReadTSO`, `RefreshSources`).
    fn execute_refresh_materialized_view_complete_delta_apply(
        &self,
        refresh: &mut Self,
        schema: &str,
        name: &str,
    ) -> Result<MvRefreshDataChanges, DriverError> {
        let affected_rows = self.execute_refresh_materialized_view_implement(
            refresh,
            "DATA_CHANGE_COMPLETE_DELTA_APPLY",
            RefreshMaterializedViewMode::CompleteDeltaApply,
            schema,
            name,
            RefreshImplementOptions::default(),
        )?;
        let stmt_result = MvRefreshStmtResult::capture(refresh, affected_rows);
        let (read_tso, confirmed_sources) = match refresh.take_refresh_plan_input() {
            Some(input) => input,
            None => (get_refresh_read_tso_for_success(refresh)?, Vec::new()),
        };
        Ok(MvRefreshDataChanges { stmt_result, read_tso, confirmed_sources, refresh_rows: None })
    }

    /// Go `executeRefreshMaterializedViewImplement`: the internal
    /// `RefreshMaterializedViewImplementStmt` on the refresh session. A
    /// statement that was never parsed has no text. Returns the rows it
    /// changed.
    fn execute_refresh_materialized_view_implement(
        &self,
        refresh: &mut Self,
        step: &'static str,
        mode: RefreshMaterializedViewMode,
        schema: &str,
        name: &str,
        options: RefreshImplementOptions,
    ) -> Result<u64, DriverError> {
        let implement = tidb_ast::Stmt::Admin(tidb_ast::NodeBox::new(tidb_ast::AdminStmt::RefreshMaterializedViewImplement(
            Box::new(tidb_ast::RefreshMaterializedViewImplementStmt {
                refresh_stmt: RefreshMaterializedViewStmt {
                    view_name: tidb_ast::name_path([schema, name]),
                    with_async_mode: false,
                    mode,
                    observe_type: RefreshMaterializedViewObserveType::None,
                    as_of: None,
                },
                last_successful_refresh_read_tso: options.last_successful_refresh_read_tso,
                target_refresh_read_tso: options.target_refresh_read_tso,
                mlog_retained_lower_tso: options.mlog_retained_lower_tso,
                registered_mlog_ids: options.registered_mlog_ids,
            }),
        )));
        let (affected_rows, _) = self
            .observe_mv_refresh_step(step, || refresh.run_ordinary_write("", &implement).map_err(DriverError::Mysql))?;
        self.emit_mv_refresh_step_plan_rows(step, refresh);
        Ok(affected_rows)
    }

    /// Go master `executeRefreshMaterializedView`'s COMPLETE OUT OF PLACE
    /// branch: the job ID from the store (`allocJobID`), the running history
    /// row, the shadow build and cutover, then the finalized history row.
    #[allow(clippy::too_many_arguments)]
    fn refresh_complete_out_of_place_locked(
        &mut self,
        controller: &std::sync::Arc<MvTaskCancelController>,
        refresh: &mut Self,
        sql: &str,
        schema: &str,
        info: &tidb_model::TableInfo,
        mview: &tidb_model::table::MaterializedViewInfo,
        method: &str,
        refresh_start: chrono::DateTime<chrono::Local>,
        progress: &mut RefreshProgress,
    ) -> Result<StmtOutput, DriverError> {
        let (mview_id, name) = (info.id, info.name.original().to_owned());
        let expected = read_refresh_info_snapshot(refresh, mview_id)?;
        let schedule_duration = build_refresh_schedule_duration(self.vars().restricted_sql, refresh_start, &expected);
        progress.refresh_job_id = session_current_tso(refresh)
            .map_err(|error| annotate(&error, "refresh materialized view: failed to allocate refresh job id"))?;
        let job_id = progress.refresh_job_id;
        let is_internal_sql = self.vars().restricted_sql;
        let mut hist = self.open_refresh_system_session()?;
        self.observe_mv_refresh_step("INSERT_HIST_RUNNING", || {
            insert_refresh_hist_running(&mut hist, job_id, mview_id, schema, &name, method, &hist_time(refresh_start))
        })?;
        progress.hist_running_inserted = true;
        let monitor = self
            .open_refresh_system_session()
            .and_then(|watch| start_refresh_task_monitor(watch, controller, job_id, mview_id));
        let build = monitor.and_then(|monitor| {
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterInsertRefreshHistRunning", &mut ());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pauseRefreshMaterializedViewAfterInsertRefreshHistRunning", |_| {});
            let build =
                self.refresh_out_of_place_with_slow_log(controller, refresh, sql, schema, info, mview, expected);
            // Go `defer stopTaskMonitor()`.
            drop(monitor);
            build
        });
        let (build_read_tso, inserted) = match build {
            Ok(build) => build,
            Err(error) => {
                // Go `finalizeFailure`.
                let (failed_reason, error) = controller.normalize_task_failure(error);
                let reason = failed_reason.unwrap_or_else(|| driver_message(&error));
                report_mv_refresh_failed(&mut hist, mview, mview_id, schema, &name, job_id, method, is_internal_sql, &reason);
                if let Err(hist_error) = self.observe_mv_refresh_step("FINALIZE_HIST", || {
                    finalize_refresh_hist_with_retry(
                        &mut hist,
                        job_id,
                        mview_id,
                        REFRESH_HIST_STATUS_FAILED,
                        None,
                        None,
                        None,
                        refresh_start,
                        chrono::Local::now(),
                        None,
                        Some(&reason),
                    )
                }) {
                    return Err(annotate(
                        &hist_error,
                        &format!(
                            "refresh materialized view: failed to finalize refresh history after error {}",
                            driver_message(&error)
                        ),
                    ));
                }
                return Err(error);
            }
        };
        // Go `finalizeSuccess`.
        if let Err(error) = self.observe_mv_refresh_step("FINALIZE_HIST", || {
            finalize_refresh_hist_with_retry(
                &mut hist,
                job_id,
                mview_id,
                REFRESH_HIST_STATUS_SUCCESS,
                Some(build_read_tso),
                None,
                None,
                refresh_start,
                chrono::Local::now(),
                schedule_duration,
                None,
            )
        }) {
            append_cause_warning(
                self,
                &annotate(&error, "refresh materialized view: refresh committed but failed to finalize refresh history"),
            );
        }
        if let Err(error) = delete_refresh_alert_state(&mut hist, mview_id) {
            append_cause_warning(
                self,
                &annotate(&error, "refresh materialized view: refresh committed but failed to delete refresh alert"),
            );
        }
        // Go `newMVRefreshStmtResultFromWriteCounts(shadow load rows, 0, 0)`.
        self.set_statement_message(format!("Rows inserted: {inserted}  Updated: 0  Deleted: 0"));
        // Go `observeMVRefreshScheduleDuration`.
        observe_mv_refresh_schedule_duration(schedule_duration);
        Ok(StmtOutput::Affected(u64::try_from(inserted).unwrap_or_default()))
    }

    /// The out-of-place refresh with its own slow log (Go's `defer` at the
    /// head of `executeRefreshMaterializedViewCompleteOutOfPlace`).
    #[allow(clippy::too_many_arguments)]
    fn refresh_out_of_place_with_slow_log(
        &mut self,
        controller: &std::sync::Arc<MvTaskCancelController>,
        refresh: &mut Self,
        sql: &str,
        schema: &str,
        info: &tidb_model::TableInfo,
        mview: &tidb_model::table::MaterializedViewInfo,
        expected: RefreshInfoSnapshot,
    ) -> Result<(u64, i64), DriverError> {
        let start = Instant::now();
        let mut durations = OutOfPlaceDurations::default();
        let result = self.execute_refresh_materialized_view_complete_out_of_place(
            controller,
            refresh,
            sql,
            schema,
            info,
            mview,
            expected,
            &mut durations,
        );
        if let Some(mut fields) = slow_refresh_fields(start, &mut durations.load_shadow) {
            fields.extend([
                Field::string("schema", schema),
                Field::string("mview", info.name.original()),
                Field::new("mviewID", Value::I64(info.id)),
                Field::new("internalSQL", Value::Bool(self.vars().restricted_sql)),
                Field::new("success", Value::Bool(result.is_ok())),
                Field::duration("createShadow", durations.create_shadow),
                Field::duration("loadShadow", durations.load_shadow),
                Field::duration("cutover", durations.cutover),
                Field::duration("cleanupShadow", durations.cleanup_shadow),
            ]);
            if let Err(error) = &result {
                fields.push(Field::string("error", driver_message(error)));
            }
            tidb_logutil::bg_logger().info("refresh materialized view complete out-of-place is slow", &fields);
        }
        result
    }

    /// Go master `executeRefreshMaterializedViewCompleteOutOfPlace`: the
    /// shadow table (`CreateMaterializedViewShadowTable`), its build on its own
    /// system session (Go's TiKV store builds by IMPORT INTO; this port runs
    /// the INSERT path everywhere, as the initial build does), the build read
    /// TSO, the sources at that TSO and the cutover job; a failure after the
    /// shadow table exists drops it (`DropMaterializedViewShadowTable`).
    /// Answers the build read TSO and the rows loaded.
    fn execute_refresh_materialized_view_complete_out_of_place(
        &mut self,
        controller: &std::sync::Arc<MvTaskCancelController>,
        refresh: &mut Self,
        sql: &str,
        schema: &str,
        info: &tidb_model::TableInfo,
        mview: &tidb_model::table::MaterializedViewInfo,
        expected: RefreshInfoSnapshot,
        durations: &mut OutOfPlaceDurations,
    ) -> Result<(u64, i64), DriverError> {
        let name = info.name.original().to_owned();
        controller.err()?;
        // Go `domain.GetDomain(e.Ctx()).InfoSchema()`: the domain's latest.
        let mut build = self.open_system_session_writing(schema)?;
        if self.mv_refresh_observer().is_some() {
            build.vars_mut().set_enable_redact_log(self.vars().enable_redact_log().to_owned());
        }
        // Go: the build session runs under the task's cancelable context.
        let _build_watch = controller.watch_guard(&build);
        let ddl = self
            .ddl_service()
            .ok_or_else(|| DriverError::unsupported("the session has no DDL to refresh out of place with"))?;
        let target = capture_refresh_execution_session_vars(self);
        let is_internal_sql = self.vars().restricted_sql;
        let resource_group = self.active_resource_group().to_owned();
        let mut restore = RefreshSessionRestore::default();
        let shadow_name = format!(
            "{MV_REFRESH_SHADOW_TABLE_PREFIX}{}_{}",
            info.id,
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let mut shadow_needs_cleanup = false;
        // Go master: the build session runs in materialized view maintenance.
        let original_maintenance = std::mem::replace(&mut build.vars_mut().in_mview_maintenance, true);
        // Go: a panic unwinding the build still drops the shadow (the deferred
        // cleanup), and the refresh reports it (`util.GetRecoverError`).
        let outcome = recover_refresh_panic(|| {
            init_refresh_session(&mut build, &target, is_internal_sql, mview, schema, &resource_group, true, &mut restore)?;
            // Go `buildMVRefreshOutOfPlaceShadowTableInfo`.
            let mut shadow = tidb_ddl_build::table_info_build::build_table_info_with_like(
                schema,
                &shadow_name,
                info,
                tidb_ast::CreateTableTemporary::None,
                false,
            )
            .map_err(|error| DriverError::Mysql(error.to_mysql_error()))?;
            shadow.materialized_view_shadow = Some(tidb_model::GoShared::new(tidb_model::table::MaterializedViewShadowInfo {
                source_mview_id: info.id,
                ..Default::default()
            }));
            self.observe_mv_refresh_step("OUT_OF_PLACE_CREATE_SHADOW", || {
                timed(&mut durations.create_shadow, || {
                    controller.err()?;
                    ddl.create_materialized_view_shadow_table(info.db_id, schema, shadow, &refresh.ddl_statement_context())
                })
            })?;
            shadow_needs_cleanup = true;
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterCreateShadow", &mut ());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pauseRefreshMaterializedViewOutOfPlaceAfterCreateShadow", |_| {});
            // Go `buildMVRefreshOutOfPlaceBuildSQL`: a TiKV store loads the
            // shadow by IMPORT INTO with the refresh's import options, any
            // other by INSERT INTO.
            if mview.sql_content.is_empty() {
                return Err(plain("refresh materialized view: invalid select sql"));
            }
            let store_name = ddl.store_name();
            let import_into = store_name == MV_REFRESH_IMPORT_INTO_STORE_NAME;
            tidb_logutil::bg_logger().info(
                "refresh materialized view complete out-of-place: choose shadow build method",
                &[
                    tidb_log::Field::new("schema", tidb_log::Value::Str(schema.to_owned())),
                    tidb_log::Field::new("mview", tidb_log::Value::Str(name.clone())),
                    tidb_log::Field::new("storeName", tidb_log::Value::Str(store_name.to_owned())),
                    tidb_log::Field::new(
                        "expectedStoreName",
                        tidb_log::Value::Str(MV_REFRESH_IMPORT_INTO_STORE_NAME.to_owned()),
                    ),
                    tidb_log::Field::new("caseSensitiveEqual", tidb_log::Value::Bool(import_into)),
                    tidb_log::Field::new(
                        "caseInsensitiveEqual",
                        tidb_log::Value::Bool(store_name.eq_ignore_ascii_case(MV_REFRESH_IMPORT_INTO_STORE_NAME)),
                    ),
                    tidb_log::Field::new(
                        "method",
                        tidb_log::Value::Str(if import_into { "import-into" } else { "insert-into" }.to_owned()),
                    ),
                ],
            );
            let (threads, disk_quota) = if import_into {
                let threads = self
                    .vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_MVIEW_MAINTAIN_IMPORT_THREADS)
                    .ok()
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(tidb_vardef::defaults::DEF_TIDB_MVIEW_MAINTAIN_IMPORT_THREADS);
                let disk_quota =
                    self.vars().get_system(tidb_vardef::tidb_vars::TIDB_MVIEW_MAINTAIN_IMPORT_DISK_QUOTA).unwrap_or_default();
                (threads, disk_quota)
            } else {
                (0, String::new())
            };
            let build_sql = build_mv_refresh_out_of_place_build_sql(
                schema,
                &shadow_name,
                &mview.sql_content,
                store_name,
                threads,
                &disk_quota,
            )?;
            self.observe_mv_refresh_step("OUT_OF_PLACE_LOAD_SHADOW", || {
                timed(&mut durations.load_shadow, || sys_sql(&mut build, &build_sql, &[]))
            })?;
            // Go `buildSessVars.StmtCtx.AffectedRows()` of the load.
            let inserted = i64::try_from(build.affected_rows()).unwrap_or(i64::MAX);
            self.emit_mv_refresh_step_plan_rows("OUT_OF_PLACE_LOAD_SHADOW", &mut build);
            // Go `getMVRefreshOutOfPlaceBuildReadTSO`.
            let build_read_tso = sys_sql(
                &mut build,
                "SELECT COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(@@tidb_last_query_info, '$.start_ts')) AS UNSIGNED), CAST(0 AS UNSIGNED))",
                &[],
            )?
            .first()
            .and_then(|row| row.first())
            .and_then(datum_u64)
            .ok_or_else(|| plain("refresh materialized view complete OUT OF PLACE: cannot fetch build read tso"))?;
            if build_read_tso == 0 {
                return Err(plain("refresh materialized view complete OUT OF PLACE: invalid build read tso"));
            }
            if let Some(value) = tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/executor/mockRefreshMaterializedViewOutOfPlaceBuildErrorAfterLoadShadow",
            ) {
                return Err(plain(value.as_string().unwrap_or_else(
                    || "mock refresh materialized view out-of-place build error after load shadow".to_owned(),
                )));
            }
            let sources = self.resolve_mv_complete_refresh_sources(info.id, build_read_tso)?;
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterBuildDataLoad",
                &mut build_read_tso.clone(),
            );
            // Go `getMVRefreshOutOfPlaceShadowTableID`.
            // Go `buildSctx.GetLatestInfoSchema()`.
            let shadow_table_id = build
                .refresh_latest_info_schema()
                .table_info_by_name(schema, &shadow_name)
                .map(|(_, table)| table.read().id)
                .ok_or_else(|| plain("refresh materialized view complete OUT OF PLACE: cannot resolve shadow table id"))?;
            if shadow_table_id == 0 {
                return Err(plain("refresh materialized view complete OUT OF PLACE: invalid shadow table id"));
            }
            // Go: an internal refresh re-derives the schedule
            // (`deriveRuntimeMaterializedScheduleNextUnixSeconds`); a manual
            // one keeps it.
            let (next_refresh_unix_seconds, should_update_next_refresh_unix_seconds) =
                derive_runtime_materialized_schedule_next_unix_seconds(schema, &name, mview, is_internal_sql)?;
            // The DDL executor fills the output log's IDs (Go
            // `RefreshMaterializedViewCompleteOutOfPlaceCutover`, submit).
            let args = tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs {
                old_mlog_id: 0,
                new_mlog_id: 0,
                old_mview_id: info.id,
                shadow_table_id,
                build_read_tso,
                build_sources: Some(sources),
                expected_old_mview_revision: Some(info.revision),
                expected_last_success_read_tso: expected.last_success_read_tso,
                expected_last_success_read_tso_null: expected.last_success_read_tso_null,
                next_refresh_unix_seconds,
                should_update_next_refresh_unix_seconds,
                old_mview_has_affinity: false,
            };
            let context = self.ddl_statement_context().with_ddl_query(sql);
            self.observe_mv_refresh_step("OUT_OF_PLACE_CUTOVER", || {
                timed(&mut durations.cutover, || {
                    controller.err()?;
                    ddl.refresh_materialized_view_complete_out_of_place_cutover(
                        info.db_id,
                        schema,
                        &tidb_hack::go_to_lower(&name),
                        args,
                        &context,
                    )
                })
            })?;
            shadow_needs_cleanup = false;
            Ok((build_read_tso, inserted))
        });
        let outcome = match outcome {
            Err(error) if shadow_needs_cleanup => {
                let query = tidb_sqlescape::escape_sql_text(
                    "DROP TABLE IF EXISTS %n.%n",
                    &[SqlArg::String(schema.as_bytes()), SqlArg::String(shadow_name.as_bytes())],
                )
                .unwrap_or_default();
                let context = build.ddl_statement_context().with_ddl_query(query);
                match timed(&mut durations.cleanup_shadow, || ddl.drop_materialized_view_shadow_table(schema, &shadow_name, &context)) {
                    Ok(_) => Err(error),
                    Err(drop_error) => {
                        tidb_logutil::bg_logger().warn(
                            "failed to cleanup shadow table after out-of-place complete refresh error",
                            &[
                                tidb_log::Field::new("schema", tidb_log::Value::Str(schema.to_owned())),
                                tidb_log::Field::new("mview", tidb_log::Value::Str(name.clone())),
                                tidb_log::Field::new("shadowTable", tidb_log::Value::Str(shadow_name.clone())),
                                tidb_log::Field::new("error", tidb_log::Value::Str(driver_message(&drop_error))),
                            ],
                        );
                        Err(annotate(
                            &error,
                            &format!("cleanup shadow table {schema}.{shadow_name} failed: {}", driver_message(&drop_error)),
                        ))
                    }
                }
            }
            other => other,
        };
        restore.restore(&mut build);
        build.vars_mut().in_mview_maintenance = original_maintenance;
        outcome
    }

    /// Go master `resolveMVCompleteRefreshSources`: the view's sources and
    /// their logs in the schema as of `read_tso` (`GetSnapshotInfoSchema`,
    /// `mviewutil.ResolveRefreshSources`), sorted by table ID.
    fn resolve_mv_complete_refresh_sources(
        &self,
        mview_id: i64,
        read_tso: u64,
    ) -> Result<Vec<tidb_model::MViewRefreshSource>, DriverError> {
        let mut input = MvRefreshResolveInputSnapshot {
            read_tso,
            mview_id,
            snapshot: Box::new(self.computation_snapshot_info_schema(read_tso)?),
        };
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/mvRefreshResolveInputSnapshot", &mut input);
        resolve_refresh_sources(input.snapshot.as_ref(), mview_id)
    }

    /// Go master `buildRefreshMaterializedViewImplement`'s `lookupIS`: an AS
    /// OF refresh's MIN / MAX lookup plans over the target's schema
    /// (`staleread.GetSessionSnapshotInfoSchema`), the GC safe point checked
    /// (`gcutil.ValidateSnapshotWithGCSafePoint`).
    fn refresh_snapshot_info_schema_at(
        &self,
        to_ts: u64,
    ) -> Result<tidb_infoschema::SessionExtendedInfoSchema, DriverError> {
        self.validate_snapshot_gc(to_ts)?;
        self.snapshot_info_schema(to_ts)
            .map_err(|error| annotate(&error, "refresh materialized view: cannot load computation snapshot schema"))
    }

    /// The schema at a refresh computation's read TSO (Go `snapshotIS`).
    fn computation_snapshot_info_schema(
        &self,
        read_tso: u64,
    ) -> Result<tidb_infoschema::SessionExtendedInfoSchema, DriverError> {
        self.snapshot_info_schema(read_tso)
            .map_err(|error| annotate(&error, "refresh materialized view: cannot load computation snapshot schema"))
    }

    /// Go master `MViewCompleteDeltaApplyExec` for the refresh session's
    /// internal `RefreshMaterializedViewImplementStmt`: the view's diff rows
    /// applied, the statement's affected rows and message set.
    fn mview_complete_delta_apply(
        &mut self,
        apply: &tidb_planner::common_plans::MViewCompleteDeltaApply,
    ) -> Result<StmtOutput, DriverError> {
        let ctx = self.reset_refresh_implement_stmt_ctx();
        // Go `buildMViewCompleteDeltaApply`: the sources confirmed at the
        // statement's for-update TS before its source is read, kept on the
        // plan (`RefreshReadTSO`, `RefreshSources`) for the refresh.
        let read_tso = match ctx.txn_store() {
            Some(store) => store.stmt_for_update_ts().map_err(|error| plain(error.to_string()))?,
            None => u64::try_from(self.current_for_update_ts().value()).unwrap_or_default(),
        };
        let sources = self.resolve_mv_complete_refresh_sources(apply.diff.mv_table_id, read_tso)?;
        self.set_refresh_plan_input(Some((read_tso, sources)));
        let stats = self.with_staged_catalog(|catalog| {
            crate::driver::mview_complete_delta_apply::run_mview_complete_delta_apply(apply, catalog, &ctx)
        });
        for warning in ctx.take_warnings() {
            self.append_sql_warning(warning);
        }
        let stats = stats?;
        self.set_statement_message(stats.stmt_message());
        Ok(StmtOutput::Affected(stats.affected_rows()))
    }

    /// Go master `MViewDeltaMergeAggExec` (with `buildMViewDeltaMerge`'s
    /// `validateMVFastRefreshInput`) for FAST refresh's internal
    /// `RefreshMaterializedViewImplementStmt`: the log window merged into the
    /// view, the statement's affected rows and message set.
    fn mview_delta_merge(
        &mut self,
        merge: &tidb_planner::common_plans::MViewDeltaMerge,
    ) -> Result<StmtOutput, DriverError> {
        let ctx = self.reset_refresh_implement_stmt_ctx();
        let build = &crate::driver::mview_delta_merge::planned(merge)?.build;
        // Go `sessiontxn.GetTxnManager(sctx).GetStmtForUpdateTS()`: the
        // statement's for-update TS, fetched now for a pessimistic statement
        // -- the one its reads then use. `validateMVFastRefreshInput` reads at
        // it and the retained log window ends at it.
        let read_tso = match ctx.txn_store() {
            Some(store) => store.stmt_for_update_ts().map_err(|error| plain(error.to_string()))?,
            None => u64::try_from(self.current_for_update_ts().value()).unwrap_or_default(),
        };
        // Go `validateMVFastRefreshInput`.
        let mut input = MvRefreshValidateInputSnapshot {
            read_tso,
            plan_mlog_table_id: build.mlog_table_id,
            snapshot: Box::new(self.computation_snapshot_info_schema(read_tso)?),
        };
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/mvRefreshValidateInputSnapshot", &mut input);
        let sources = resolve_refresh_sources(input.snapshot.as_ref(), build.mv_table_id)?;
        check_mv_refresh_log_baseline(input.snapshot.as_ref(), build.mv_table_id, &sources, &merge.registered_mlog_ids)?;
        if !sources.iter().any(|source| source.table_id == build.base_table_id && source.mlog_id == input.plan_mlog_table_id) {
            return Err(plain(
                "refresh materialized view: planned source/log binding differs from the computation snapshot; retry refresh",
            ));
        }
        let snapshot_reader = self.mview_snapshot_reader_context(&ctx);
        let stats = self.with_staged_catalog(|catalog| {
            crate::driver::mview_delta_merge::run_mview_delta_merge(merge, catalog, &ctx, &snapshot_reader)
        });
        for warning in ctx.take_warnings() {
            self.append_sql_warning(warning);
        }
        let stats = stats?;
        self.set_statement_message(stats.stmt_message());
        Ok(StmtOutput::Affected(stats.affected_rows()))
    }

    /// Go `sessionctx.ValidateSnapshotReadTS` for a stale read: a read
    /// timestamp after the store's current one is refused.
    fn validate_snapshot_read_ts(&self, read_ts: u64) -> Result<(), DriverError> {
        let mut sys = self.open_refresh_system_session()?;
        let current = sys.store_current_version().map_err(plain)?;
        if read_ts > current {
            return Err(plain(format!(
                "cannot set read timestamp to a future time, readTS: {read_ts}, currentTS: {current}"
            )));
        }
        Ok(())
    }

    /// Go master `collectFastRefreshMLogScanRows`: the rows the FAST merge's
    /// one log scan read, from this session's last statement plan and its
    /// runtime stats.
    fn fast_refresh_mlog_scan_rows(&self) -> Option<i64> {
        let (plan, runtime) = {
            let info = self.process_plan_info();
            let cell = info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (cell.plan.clone()?, cell.runtime_stats_coll.clone()?)
        };
        let physical = plan.get::<tidb_planner_core_operator_physicalop::PhysicalPlan>()?;
        let tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root) = &*physical else {
            return None;
        };
        if root.go_operator != "MViewDeltaMerge" {
            return None;
        }
        let mut scan_ids = Vec::new();
        collect_mlog_scan_plan_ids(root.select_plan.as_ref()?, &mut scan_ids);
        if scan_ids.len() != 1 {
            return None;
        }
        let source = runtime.get::<tidb_execdetails::runtime_stats::RuntimeStatsColl>()?;
        tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource::cop_runtime_info(&*source, scan_ids[0]).map(|info| info.act_rows)
    }
}

impl<T: MvSession> MviewRefreshExec for T {}
