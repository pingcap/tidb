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

//! Go `pkg/ddl/cluster.go`: FLASHBACK CLUSTER's job (`onFlashbackCluster`,
//! `finishFlashbackCluster`) and the checks and key ranges it runs over.

use super::add_index::action_step;
use super::recover_table::{gc_error, WorkerGcContext};
use super::table::job_args;
use super::*;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use tidb_ddl_build::cluster::{merge_continuous_key_ranges, KeyRangeMayExclude};
use tidb_ddl_build::session_pool::DdlSessionPool;
use tidb_gcutil::Context as _;
use tidb_model::{FlashbackClusterArgs, PD_SCHEDULE_CLOSED, PD_SCHEDULE_CLOSING, PD_SCHEDULE_SAVED};

/// Go `pdScheduleKey`.
const PD_SCHEDULE_KEY: [&str; 1] = ["merge-schedule-limit"];

/// Go `flashbackMaxBackoff`'s companion `flashbackGetMinSafeTimeTimeout`.
const FLASHBACK_GET_MIN_SAFE_TIME_TIMEOUT: Duration = Duration::from_secs(60);

fn unknown(message: String) -> DdlPlanError {
    DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(message))
}

/// Go's `mockFlashbackTest` failpoint: the store cannot flash back, so the
/// job walks its states without the region RPCs.
fn in_flashback_test() -> bool {
    #[cfg(feature = "failpoints")]
    {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest").is_some_and(|val| val.bool())
    }
    #[cfg(not(feature = "failpoints"))]
    {
        false
    }
}

/// Go's `injectSafeTS` failpoint.
fn inject_safe_ts() -> Option<u64> {
    #[cfg(feature = "failpoints")]
    {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/injectSafeTS").map(|val| val.int() as u64)
    }
    #[cfg(not(feature = "failpoints"))]
    {
        None
    }
}

/// Go's `changeFlashbackGetMinSafeTimeTimeout` failpoint (nanoseconds).
fn flashback_get_min_safe_time_timeout() -> Duration {
    #[cfg(feature = "failpoints")]
    {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/changeFlashbackGetMinSafeTimeTimeout")
            .map_or(FLASHBACK_GET_MIN_SAFE_TIME_TIMEOUT, |val| Duration::from_nanos(u64::try_from(val.int()).unwrap_or(0)))
    }
    #[cfg(not(feature = "failpoints"))]
    {
        FLASHBACK_GET_MIN_SAFE_TIME_TIMEOUT
    }
}

/// Go `closePDSchedule`. The limits are PD's, for every keyspace: a
/// multi-keyspace node's step neither saves nor closes them (design §10
/// phase 2). Only a job whose arguments say it is closing them gets here
/// ([`PD_SCHEDULE_CLOSING`]); `closed` runs once PD has answered.
fn close_pd_schedule(state: &str, closed: impl FnOnce()) -> Result<(), DdlPlanError> {
    if state != PD_SCHEDULE_CLOSING || !super::step_pd_write("FLASHBACK CLUSTER")? {
        return Ok(());
    }
    let close_map: HashMap<String, serde_json::Value> = PD_SCHEDULE_KEY
        .iter()
        .map(|key| ((*key).to_owned(), serde_json::json!(0)))
        .collect();
    tidb_domain_infosync::info_syncer::set_pd_schedule_config(&close_map).map_err(unknown)?;
    closed();
    Ok(())
}

/// Keeps the close of PD's schedule limits on record when the `DELETE_ONLY`
/// step that closed them (`closed`) fails afterwards, whether the failure
/// cancels the job or is one the job retries. A failed step's job goes back
/// to its entry bytes (the step-savepoint contract), and those bytes still
/// say [`PD_SCHEDULE_CLOSING`]. So when this step closed the limits, the
/// step's raw arguments, which record [`PD_SCHEDULE_CLOSED`], are carried
/// onto the restored job. A cancellation, in this step or before the retry,
/// then has `finish_flashback_cluster` restore the limits instead of handing
/// them off to the operator. The outcome is otherwise the default one of a
/// failed step, so the retry and the cancellation proceed as before.
fn keep_close_record(txn: &JobTxn<'_>, closed: bool, error: DdlPlanError) -> DdlPlanError {
    if closed {
        let keep_closed: super::step_savepoint::ApplyJobDelta = Box::new(|restored: &mut Job, post_step: &Job| {
            restored.raw_args = post_step.raw_args.clone();
        });
        super::step_savepoint::set_step_outcome(
            txn,
            super::step_savepoint::discard_step_outcome(Some(error.clone()), Some(keep_closed)),
        );
    }
    error
}

/// Go `savePDSchedule`.
fn save_pd_schedule(args: &mut FlashbackClusterArgs) -> Result<(), DdlPlanError> {
    if !super::step_pd_write("FLASHBACK CLUSTER")? {
        return Ok(());
    }
    let ret_value = tidb_domain_infosync::info_syncer::get_pd_schedule_config().map_err(unknown)?;
    args.pd_schedule_value = Some(
        PD_SCHEDULE_KEY
            .iter()
            .map(|key| {
                (
                    (*key).to_owned(),
                    ret_value.get(*key).cloned().unwrap_or(serde_json::Value::Null),
                )
            })
            .collect(),
    );
    PD_SCHEDULE_SAVED.clone_into(&mut args.pd_schedule_state);
    Ok(())
}

/// Go `job.FillArgs(args)`, with the raw arguments refreshed too: a step
/// that fails after this point cancels the job, and the cancellation's
/// `finish_flashback_cluster` (which decodes a version-1 job's raw
/// arguments) and its persisted job then carry these arguments.
fn fill_args(job: &mut Job, args: &tidb_model::GoShared<FlashbackClusterArgs>) -> Result<(), DdlPlanError> {
    job.fill_args(Some(args.clone()));
    job.encode(true).map(drop).map_err(|error| DdlPlanError::Encode(error.to_string()))
}

/// Whether the job's closed PD schedule limits are its own to restore.
#[derive(Debug, PartialEq, Eq)]
enum PdScheduleOwnership {
    /// The job never closed them, or saved nothing to restore.
    Untouched,
    /// The job closed them: restore the saved value.
    Closed,
    /// The job may have closed them, or an operator may have set the
    /// limits since: leave them and hand off to the operator.
    Ambiguous,
}

/// [`PdScheduleOwnership`] of a finishing job in `schema_state`.
///
/// A job of this port records how far it got (`pd_schedule_state`): its
/// intent is persisted before it asks PD to close the limits, and the close
/// right after PD answers. Intent without the close is a job that stopped
/// between the two, so whether PD took the close is unknown. A job with no
/// record (started by a Go node or before the field) closed the limits in
/// the step that left `DELETE_ONLY`, so a later state proves the close and
/// `DELETE_ONLY` proves nothing; a current limit of zero does not tell the
/// job's close from an operator's. This port never advances such a job past
/// `DELETE_ONLY` (`on_flashback_cluster` cancels it there), so a later state
/// with no record is still a Go node's close.
fn pd_schedule_ownership(schema_state: SchemaState, args: &FlashbackClusterArgs) -> PdScheduleOwnership {
    match args.pd_schedule_state.as_str() {
        PD_SCHEDULE_CLOSED => PdScheduleOwnership::Closed,
        PD_SCHEDULE_CLOSING => PdScheduleOwnership::Ambiguous,
        PD_SCHEDULE_SAVED => PdScheduleOwnership::Untouched,
        _ if args.pd_schedule_value.as_ref().is_none_or(BTreeMap::is_empty) => PdScheduleOwnership::Untouched,
        _ if schema_state == SchemaState::DELETE_ONLY => PdScheduleOwnership::Ambiguous,
        _ => PdScheduleOwnership::Closed,
    }
}

/// The operator handoff for a job that may have closed PD's schedule
/// limits: they are left as they are, and the job's warning (kept in its
/// history, `ADMIN SHOW DDL JOB QUERIES` / `mysql.tidb_ddl_history`) and an
/// error log name the job and the value to restore by hand.
fn hand_off_pd_schedule(job: &mut Job, args: &FlashbackClusterArgs) {
    let saved = serde_json::to_string(&args.pd_schedule_value).unwrap_or_default();
    // A read only, for the report: the limits are not written.
    let current = tidb_domain_infosync::info_syncer::get_pd_schedule_config().map_or_else(
        |error| format!("unknown ({error})"),
        |config| {
            let current: BTreeMap<_, _> = PD_SCHEDULE_KEY
                .iter()
                .map(|key| (*key, config.get(*key).cloned().unwrap_or(serde_json::Value::Null)))
                .collect();
            serde_json::to_string(&current).unwrap_or_default()
        },
    );
    let message = format!(
        "FLASHBACK CLUSTER job {} may have closed PD's schedule limits and cannot tell; they are left as they are \
         (now {current}). If PD's {} still shows this job's 0, restore the value it saved: {saved}",
        job.id,
        PD_SCHEDULE_KEY.join(", "),
    );
    tidb_ddl_logutil::ddl_logger().error(
        "flashback cluster left PD's schedule limits to the operator",
        &[
            tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
            tidb_log::Field::new("savedPDSchedule", tidb_log::Value::Str(saved)),
            tidb_log::Field::new("currentPDSchedule", tidb_log::Value::Str(current)),
        ],
    );
    job.warning = Some(tidb_model::GoShared::new(tidb_terror::TerrorError::synthesize(
        tidb_terror::TerrorClass::Ddl,
        tidb_terror::TerrorCode::new(isize::from(tidb_mysql::errors::errcode::ErrUnknown as i16)),
        message,
    )));
}

/// Go `recoverPDSchedule`.
fn recover_pd_schedule(pd_schedule_param: Option<&BTreeMap<String, serde_json::Value>>) -> Result<(), DdlPlanError> {
    let Some(pd_schedule_param) = pd_schedule_param else {
        return Ok(());
    };
    let config: HashMap<String, serde_json::Value> = pd_schedule_param
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    tidb_domain_infosync::info_syncer::set_pd_schedule_config(&config).map_err(unknown)
}

/// Go `oracle.GetTimeFromTS(ts)`'s instant, in milliseconds.
fn physical(ts: u64) -> i64 {
    tikv_client::oracle::extract_physical(ts)
}

/// Go `getStoreGlobalMinSafeTS`.
fn get_store_global_min_safe_ts(pool: &dyn DdlSessionPool) -> u64 {
    inject_safe_ts().unwrap_or_else(|| pool.min_safe_ts())
}

/// Go `ValidateFlashbackTS`: the timestamp is not in the future, every store
/// has resolved up to it, and GC has not passed it.
pub(crate) fn validate_flashback_ts(pool: &dyn DdlSessionPool, flashback_ts: u64) -> Result<(), DdlPlanError> {
    let current_ts = pool
        .current_version()
        .map_err(|error| unknown(format!("fail to validate flashback timestamp: {error}")))?;
    if physical(flashback_ts) > physical(current_ts) {
        return Err(unknown("cannot set flashback timestamp to future time".to_owned()));
    }

    let timeout = flashback_get_min_safe_time_timeout();
    let start = Instant::now();
    let mut min_safe_ts = get_store_global_min_safe_ts(pool);
    while physical(flashback_ts) > physical(min_safe_ts) {
        if start.elapsed() >= timeout {
            return Err(unknown(format!(
                "cannot set flashback timestamp after min-resolved-ts({})",
                tidb_go_time_layout::go_unix_milli_string(physical(min_safe_ts))
            )));
        }
        tidb_goruntime::proc::sleep(Duration::from_secs(1));
        min_safe_ts = get_store_global_min_safe_ts(pool);
    }

    let mut gc = WorkerGcContext::new(pool);
    let gc_safe_point = tidb_gcutil::get_gc_safe_point(&mut gc).map_err(gc_error)?;
    tidb_gcutil::validate_snapshot_with_gc_safe_point(flashback_ts, gc_safe_point).map_err(|error| {
        gc_error(match error {
            tidb_gcutil::Error::SnapshotTooOld { safe_point_time } => {
                tidb_gcutil::Error::SnapshotTooOld { safe_point_time }
            }
            other => tidb_gcutil::Error::Context(tidb_terror::MysqlError::unknown(other.to_string())),
        })
    })
}

/// Go `getGlobalSysVarAsBool`.
fn get_global_sys_var_as_bool(pool: &dyn DdlSessionPool, name: &str) -> Result<bool, DdlPlanError> {
    let val = WorkerGcContext::new(pool)
        .get_global_sys_var(name)
        .map_err(DdlPlanError::from_mysql_error)?;
    Ok(tidb_vardef::option_values::tidb_opt_on(&val))
}

/// Go `setGlobalSysVarFromBool`.
fn set_global_sys_var_from_bool(pool: &dyn DdlSessionPool, name: &str, value: bool) -> Result<(), DdlPlanError> {
    let sv = if value { tidb_vardef::tidb_vars::ON } else { tidb_vardef::tidb_vars::OFF };
    WorkerGcContext::new(pool)
        .set_global_sys_var(name, sv)
        .map_err(DdlPlanError::from_mysql_error)
}

/// Go `isFlashbackSupportedDDLAction`.
fn is_flashback_supported_ddl_action(action: ActionType) -> bool {
    !matches!(
        action,
        ActionType::ACTION_SET_TI_FLASH_REPLICA
            | ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS
            | ActionType::ACTION_ALTER_PLACEMENT_POLICY
            | ActionType::ACTION_ALTER_TABLE_PLACEMENT
            | ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT
            | ActionType::ACTION_CREATE_PLACEMENT_POLICY
            | ActionType::ACTION_DROP_PLACEMENT_POLICY
            | ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT
            | ActionType::ACTION_ALTER_TABLE_ATTRIBUTES
            | ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES
            | ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP
            | ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP
    )
}

/// Go `checkSystemSchemaID` over the snapshot at the flashback timestamp.
fn check_system_schema_id(
    store: &dyn SnapshotMetaAt,
    flashback_ts: u64,
    schema_id: i64,
    flashback_ts_string: &str,
) -> Result<(), DdlPlanError> {
    if schema_id <= 0 {
        return Ok(());
    }
    let Some(db_info) = store.database_at(flashback_ts, schema_id)? else {
        return Ok(());
    };
    if tidb_filter::is_system_schema(db_info.name.lowercase()) {
        return Err(unknown(format!(
            "Detected modified system table during [{flashback_ts_string}, now), can't do flashback"
        )));
    }
    Ok(())
}

/// Go `checkSystemSchemaDiff`: a schema diff must not modify a system
/// schema.
fn check_system_schema_diff(
    store: &dyn SnapshotMetaAt,
    flashback_ts: u64,
    diff: &tidb_model::SchemaDiff,
    flashback_ts_string: &str,
) -> Result<(), DdlPlanError> {
    if matches!(
        diff.action_type,
        ActionType::ACTION_CREATE_MASKING_POLICY
            | ActionType::ACTION_ALTER_MASKING_POLICY
            | ActionType::ACTION_DROP_MASKING_POLICY
    ) {
        // The SchemaID of a masking policy diff is the policy ID, allocated
        // independently of database IDs. Check the bound table instead.
        return check_system_schema_table_id(store, flashback_ts, diff.table_id, flashback_ts_string);
    }
    check_system_schema_id(store, flashback_ts, diff.schema_id, flashback_ts_string)?;
    if diff.action_type == ActionType::ACTION_RENAME_TABLES {
        // SchemaID is the target schema of the first table only; the other
        // targets are in AffectedOpts.
        for opt in diff.affected_options.iter_deref() {
            check_system_schema_id(store, flashback_ts, opt.read().schema_id, flashback_ts_string)?;
        }
    }
    Ok(())
}

/// Go `checkSystemSchemaTableID`: whether the table was in a system schema
/// at the flashback snapshot. A table entering a system schema later does so
/// by a diff carrying that schema as a target, which
/// [`check_system_schema_diff`] refuses.
fn check_system_schema_table_id(
    store: &dyn SnapshotMetaAt,
    flashback_ts: u64,
    table_id: i64,
    flashback_ts_string: &str,
) -> Result<(), DdlPlanError> {
    for db_info in store.databases_at(flashback_ts)? {
        if !tidb_filter::is_system_schema(db_info.name.lowercase()) {
            continue;
        }
        if store.table_at(flashback_ts, db_info.id, table_id)?.is_some() {
            return Err(unknown(format!(
                "Detected modified system table during [{flashback_ts_string}, now), can't do flashback"
            )));
        }
    }
    Ok(())
}

/// Go `oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)`.
fn flashback_ts_string(ts: u64) -> String {
    let time = chrono::DateTime::from_timestamp_millis(physical(ts))
        .expect("a TSO's physical part is a valid instant")
        .with_timezone(&chrono::Local);
    // Go `types.TimeFSPFormat` ("2006-01-02 15:04:05.999999"): the fraction
    // without its trailing zeros, and no point for a whole second.
    let mut formatted = time.format("%Y-%m-%d %H:%M:%S").to_string();
    let fraction = format!("{:06}", time.timestamp_subsec_micros());
    let fraction = fraction.trim_end_matches('0');
    if !fraction.is_empty() {
        formatted.push('.');
        formatted.push_str(fraction);
    }
    formatted
}

/// Go `checkAndSetFlashbackClusterInfo`.
fn check_and_set_flashback_cluster_info(
    txn: &mut JobTxn<'_>,
    sessions: &DdlStepWorker,
    job_id: i64,
    flashback_ts: u64,
    pd_schedule_state: &str,
    pd_schedule_closed: impl FnOnce(),
) -> Result<(), DdlPlanError> {
    let pool = sessions.sess_pool.as_ref();
    validate_flashback_ts(pool, flashback_ts)?;

    tidb_gcutil::disable_gc(&mut WorkerGcContext::new(pool)).map_err(gc_error)?;
    close_pd_schedule(pd_schedule_state, pd_schedule_closed)?;
    set_global_sys_var_from_bool(pool, tidb_vardef::tidb_vars::TIDB_ENABLE_AUTO_ANALYZE, false)?;
    set_global_sys_var_from_bool(pool, tidb_vardef::tidb_vars::TIDB_SUPER_READ_ONLY, true)?;
    set_global_sys_var_from_bool(pool, tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE, false)?;

    let meta = txn.meta();
    let meta_error = |error| job_meta_error(&meta, error);
    let now_schema_version = meta.schema_version().map_err(meta_error)?;

    let store = sessions
        .store
        .as_deref()
        .ok_or_else(|| unknown("the DDL worker has no store to read snapshots from".to_owned()))?;
    let flashback_schema_version = store.schema_version_at(flashback_ts)?;

    let flashback_ts_string = flashback_ts_string(flashback_ts);

    // Check if there is an upgrade during [flashbackTS, now)
    let rows = pool.exec_restricted_sql(&format!(
        "select VARIABLE_VALUE from mysql.tidb as of timestamp '{flashback_ts_string}' where VARIABLE_NAME='tidb_server_version'"
    ));
    let Some(version) = rows
        .ok()
        .and_then(|rows| rows.into_iter().next())
        .and_then(|row| row.into_iter().next())
    else {
        return Err(unknown(
            "Get history `tidb_server_version` failed, can't do flashback".to_owned(),
        ));
    };
    let rows = pool
        .exec_restricted_sql(&format!(
            "select 1 from mysql.tidb where VARIABLE_NAME='tidb_server_version' and VARIABLE_VALUE={}",
            String::from_utf8_lossy(version.go_bytes())
        ))
        .map_err(DdlPlanError::from_mysql_error)?;
    if rows.is_empty() {
        return Err(unknown(format!(
            "Detected TiDB upgrade during [{flashback_ts_string}, now), can't do flashback"
        )));
    }

    // Check is there a DDL task at flashbackTS.
    let rows = pool.exec_restricted_sql(&format!(
        "select count(*) from mysql.tidb_ddl_job as of timestamp '{flashback_ts_string}'"
    ));
    let Some(count) = rows
        .ok()
        .and_then(|rows| rows.into_iter().next())
        .and_then(|row| row.into_iter().next())
    else {
        return Err(unknown("Get history ddl jobs failed, can't do flashback".to_owned()));
    };
    if count != tidb_datatype::Datum::Int(0) {
        return Err(unknown(format!(
            "Detected another DDL job at {flashback_ts_string}, can't do flashback"
        )));
    }

    // If flashbackSchemaVersion not same as nowSchemaVersion, we should
    // check all schema diffs during [flashbackTs, now).
    let mut affinity_diffs = crate::ddl_affinity::FlashbackAffinityDiffs::default();
    for version in flashback_schema_version + 1..=now_schema_version {
        let Some(diff) = meta.schema_diff(version).map_err(meta_error)? else {
            continue;
        };
        if !is_flashback_supported_ddl_action(diff.action_type) {
            return Err(unknown(format!(
                "Detected unsupported DDL job type({}) during [{flashback_ts_string}, now), can't do flashback",
                diff.action_type
            )));
        }
        check_system_schema_diff(store, flashback_ts, &diff, &flashback_ts_string)?;
        affinity_diffs.record(&diff);
    }

    // Go `GetAllDDLJobs`.
    let rows = pool
        .exec_restricted_sql("select job_meta from mysql.tidb_ddl_job where 1 order by job_id")
        .map_err(DdlPlanError::from_mysql_error)?;
    let mut jobs = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut job = Job::default();
        job.decode(row[0].go_bytes())
            .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
        jobs.push(job);
    }
    // Other ddl jobs in queue, return error.
    if jobs.len() != 1 {
        let other_job = jobs.iter().find(|job| job.id != job_id).map_or(0, |job| job.id);
        return Err(unknown(format!(
            "have other ddl jobs(jobID: {other_job}) in queue, can't do flashback"
        )));
    }
    // MV maintenance tables are not flashed back. Check both endpoints because
    // objects dropped after flashbackTS can reappear without their maintenance state.
    check_flashback_materialized_views(pool, 0)?;
    check_flashback_materialized_views(pool, flashback_ts)?;
    if flashback_schema_version != now_schema_version {
        crate::ddl_affinity::check_flashback_affinity_groups(
            pool,
            store,
            &crate::ddl_affinity::SnapshotMetaReader { store, ts: flashback_ts },
            &meta,
            flashback_ts,
            &flashback_ts_string,
            &affinity_diffs,
        )?;
    }
    check_flashback_affinity_table_groups(
        &store.affinity_table_groups_at(flashback_ts)?,
        &meta.affinity_table_groups().map_err(meta_error)?,
        &flashback_ts_string,
    )
}

/// Go `checkFlashbackAffinityTableGroups`: the group sets at both endpoints
/// must be equal, because the affinity groups in PD do not flash back with
/// the metadata, and a schema diff in between may be missing.
fn check_flashback_affinity_table_groups(
    before: &[tidb_model::AffinityTableGroupInfo],
    now: &[tidb_model::AffinityTableGroupInfo],
    flashback_ts_string: &str,
) -> Result<(), DdlPlanError> {
    let group_states = |groups: &[tidb_model::AffinityTableGroupInfo]| {
        groups
            .iter()
            .map(|group| (group.id, group.state))
            .collect::<std::collections::HashMap<_, _>>()
    };
    if group_states(before) != group_states(now) {
        return Err(unknown(format!(
            "Detected affinity table group changes during [{flashback_ts_string}, now), can't do flashback"
        )));
    }
    Ok(())
}

/// Go master `checkFlashbackMaterializedViews`: a materialized view or log
/// in the current state (`snapshot_ts` 0) or at the target refuses the
/// flashback. This branch's bootstrap does not create Go master's
/// maintenance tables, and none of these objects exists without them, so a
/// missing table holds none.
fn check_flashback_materialized_views(pool: &dyn DdlSessionPool, snapshot_ts: u64) -> Result<(), DdlPlanError> {
    let snapshot = if snapshot_ts == 0 {
        "current state".to_owned()
    } else {
        format!("target snapshot at TSO {snapshot_ts}")
    };
    let ctx = tikv_client::util::with_internal_source_type(
        &tikv_client::trace::TraceContext::new(),
        tidb_kv::INTERNAL_TXN_DDL,
    );
    let opts = [tidb_sqlexec::exec_option_with_snapshot(snapshot_ts)];
    for (table_name, id_column, object_type) in [
        ("tidb_mview_refresh_info", "MVIEW_ID", "materialized view"),
        ("tidb_mlog_purge_info", "MLOG_ID", "materialized view log"),
    ] {
        let rows = match pool
            .restricted_sql_executor()
            .exec_restricted_sql(
                &ctx,
                &opts,
                "SELECT %n FROM mysql.%n LIMIT 1",
                &[
                    tidb_sqlescape::SqlArg::String(id_column.as_bytes()),
                    tidb_sqlescape::SqlArg::String(table_name.as_bytes()),
                ],
            )
            .map(|(rows, _)| rows)
            .map_err(|error| tidb_terror::MysqlError::of_cause(&*error))
        {
            Err(error) if error.equal(&tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS) => continue,
            Err(error) => {
                return Err(unknown(format!(
                    "check {object_type} in {snapshot} failed, can't do flashback: {error}"
                )))
            }
            Ok(rows) => rows,
        };
        if let Some(row) = rows.first() {
            let id = row.first().map_or(0, tidb_datatype::Datum::get_int64);
            return Err(unknown(format!(
                "Detected {object_type} (ID: {id}) in {snapshot}, can't do flashback"
            )));
        }
    }
    Ok(())
}

/// Go `addToSlice`.
fn add_to_slice(schema: &str, table_name: &str, table_id: i64, flashback_ids: &mut Vec<i64>) {
    // Go master: policies bind to the user-table IDs flashback restores, so
    // their rows return to the same snapshot, those DROP deleted included.
    if tidb_filter::is_system_schema(schema)
        && !table_name.starts_with("stats_")
        && table_name != "gc_delete_range"
        && table_name != "tidb_masking_policy"
    {
        flashback_ids.push(table_id);
    }
}

/// Go `getTableDataKeyRanges`: every table data key range but those of
/// `non_flashback_table_ids`.
fn get_table_data_key_ranges(mut non_flashback_table_ids: Vec<i64>) -> Vec<tidb_kv::KeyRange> {
    non_flashback_table_ids.push(-1);
    non_flashback_table_ids.sort_unstable();

    let mut key_ranges: Vec<tidb_kv::KeyRange> = non_flashback_table_ids
        .windows(2)
        .map(|ids| {
            tidb_kv::KeyRange::new(
                tidb_tablecodec::table_key::encode_table_prefix(ids[0] + 1).into(),
                tidb_tablecodec::table_key::encode_table_prefix(ids[1]).into(),
            )
        })
        .collect();

    // Add all other key ranges.
    let last = non_flashback_table_ids[non_flashback_table_ids.len() - 1];
    key_ranges.push(tidb_kv::KeyRange::new(
        tidb_tablecodec::table_key::encode_table_prefix(last + 1).into(),
        tidb_tablecodec::table_key::encode_table_prefix(tidb_metadef::MAX_USER_GLOBAL_ID).into(),
    ));
    key_ranges
}

/// Go `getFlashbackKeyRanges`: the meta ranges of every user schema (now or
/// at the flashback timestamp), the schema list, and every table data range
/// outside the system tables that keep their rows.
fn get_flashback_key_ranges(
    catalog: &SessionExtendedInfoSchema,
    store: &dyn SnapshotMetaAt,
    flashback_ts: u64,
) -> Result<Vec<tidb_kv::KeyRange>, DdlPlanError> {
    let schemas: Vec<_> = catalog
        .database_names()
        .iter()
        .filter_map(|name| catalog.schema_by_name(name))
        .map(|schema| {
            let schema = schema.read();
            (schema.id, schema.name.lowercase().to_owned())
        })
        .collect();

    // get snapshot schema IDs.
    #[cfg(feature = "failpoints")]
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockFlashbackSnapshotSchemasError")
        .is_some()
    {
        return Err(unknown(
            "mock error reading the schemas at the flashback timestamp".to_owned(),
        ));
    }
    let snapshot_schemas = store.databases_at(flashback_ts)?;

    let mut schema_ids = BTreeSet::new();
    let mut exclude_schema_ids = BTreeSet::new();
    let all = schemas
        .iter()
        .map(|(id, name)| (*id, name.as_str()))
        .chain(snapshot_schemas.iter().map(|schema| (schema.id, schema.name.lowercase())));
    for (id, name) in all {
        if tidb_filter::is_system_schema(name) {
            exclude_schema_ids.insert(id);
        } else {
            schema_ids.insert(id);
        }
    }

    let schema_key_range = |schema_id: i64, exclude: bool| KeyRangeMayExclude {
        range: tidb_kv::KeyRange::new(
            tidb_tablecodec::table_key::encode_meta_key_prefix(&tidb_meta::key::db_key(schema_id)).into(),
            tidb_tablecodec::table_key::encode_meta_key_prefix(&tidb_meta::key::db_key(schema_id + 1)).into(),
        ),
        exclude,
    };
    let mut schema_key_ranges: Vec<KeyRangeMayExclude> = schema_ids
        .iter()
        .map(|id| schema_key_range(*id, false))
        .chain(exclude_schema_ids.iter().map(|id| schema_key_range(*id, true)))
        .collect();
    schema_key_ranges.sort_by(|a, b| a.range.start_key.cmp(&b.range.start_key));

    let mut key_ranges = merge_continuous_key_ranges(&schema_key_ranges);

    let start_key: tidb_kv::Key = tidb_tablecodec::table_key::encode_meta_key_prefix(b"DBs").into();
    let end_key = start_key.prefix_next();
    key_ranges.push(tidb_kv::KeyRange::new(start_key, end_key));

    let mut non_flashback_table_ids = Vec::new();
    for (_, schema) in &schemas {
        for table_name in catalog.table_names(schema).unwrap_or_default() {
            let Some((_, info)) = catalog.table_info_by_name(schema, &table_name) else {
                continue;
            };
            let info = info.read();
            if !info.is_base_table() || info.id > tidb_metadef::MAX_USER_GLOBAL_ID {
                continue;
            }
            let name = info.name.lowercase();
            add_to_slice(schema, name, info.id, &mut non_flashback_table_ids);
            if let Some(partition) = info.partition.as_ref() {
                partition.read().definitions.with_visible(|definitions| {
                    for definition in definitions {
                        add_to_slice(schema, name, definition.id, &mut non_flashback_table_ids);
                    }
                });
            }
        }
    }

    key_ranges.extend(get_table_data_key_ranges(non_flashback_table_ids));
    Ok(key_ranges)
}

/// Go `onFlashbackCluster`.
///
/// 1. before lock flashbackClusterJobID, check the PD schedule, GC and the
///    global variables, and record them in the job's arguments.
/// 2. check the flashback timestamp, close GC and the PD schedule, and get
///    the flashback key ranges.
/// 3. lock the related key ranges.
/// 4. send the flashback RPCs.
pub(super) fn on_flashback_cluster(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sessions: &DdlStepWorker,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let in_flashback_test = in_flashback_test();
    // TODO: Support flashback in unistore.
    if sessions.sess_pool.store_name() != "TiKV" && !in_flashback_test {
        return Err(cancel_ddl_job(
            active,
            unknown("Not support flashback cluster in non-TiKV env".to_owned()),
        ));
    }

    let args = job_args(active, tidb_model::get_flashback_cluster_args)?;
    let pool = sessions.sess_pool.as_ref();

    match active.job.schema_state {
        // Stage 1, check and set FlashbackClusterJobID, and update job args.
        SchemaState::NONE => {
            let mut saved = args.read().clone();
            let checked = save_pd_schedule(&mut saved).and_then(|()| {
                saved.enable_gc =
                    tidb_gcutil::check_gc_enable(&mut WorkerGcContext::new(pool)).map_err(gc_error)?;
                saved.enable_auto_analyze =
                    get_global_sys_var_as_bool(pool, tidb_vardef::tidb_vars::TIDB_ENABLE_AUTO_ANALYZE)?;
                saved.super_read_only = get_global_sys_var_as_bool(pool, tidb_vardef::tidb_vars::TIDB_SUPER_READ_ONLY)?;
                saved.enable_ttl_job = get_global_sys_var_as_bool(pool, tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE)?;
                Ok(())
            });
            // Go writes each value into `args` as it is read, but the job
            // keeps its raw arguments until `FillArgs`.
            checked.map_err(|error| cancel_ddl_job(active, error))?;
            *args.write() = saved;
            fill_args(&mut active.job, &args)?;
            active.job.schema_state = SchemaState::DELETE_ONLY;
            Ok(action_step(job_only_write(active.job.id, Vec::new())))
        }
        // Stage 2, check flashbackTS, close GC and PD schedule, get flashback key ranges.
        SchemaState::DELETE_ONLY => {
            let flashback_ts = args.read().flashback_ts;
            // A job with a saved value and no record (a Go node's, or from
            // before the record) cannot tell whether PD's current limits
            // are its saved baseline, its own close or an operator's
            // setting since, and PD's schedule configuration has no
            // compare-and-set to close them only while they still hold the
            // saved value. Closing would take ownership of a value it does
            // not own; advancing without closing would later be taken for a
            // job that closed them. It is cancelled here instead, writing
            // nothing to PD, and `finish_flashback_cluster` hands the saved
            // and current values to the operator.
            let unrecorded = {
                let args = args.read();
                args.pd_schedule_state.is_empty() && args.pd_schedule_value.as_ref().is_some_and(|value| !value.is_empty())
            };
            if unrecorded {
                return Err(cancel_ddl_job(
                    active,
                    unknown(
                        "FLASHBACK CLUSTER job has no record of PD's schedule limits it saved; it is cancelled and \
                         hands them off to the operator"
                            .to_owned(),
                    ),
                ));
            }
            // The intent to close PD's schedule limits is persisted, in a
            // step of its own, before the close: a job that stops between
            // the two is then known to be ambiguous rather than untouched
            // (`pd_schedule_ownership`).
            if args.read().pd_schedule_state == PD_SCHEDULE_SAVED {
                if !super::step_pd_write("FLASHBACK CLUSTER").map_err(|error| cancel_ddl_job(active, error))? {
                    // The saved limits cannot be closed here: the flashback
                    // would run with PD scheduling on.
                    return Err(cancel_ddl_job(
                        active,
                        unknown("FLASHBACK CLUSTER saved PD's schedule limits but cannot close them on this node".to_owned()),
                    ));
                }
                validate_flashback_ts(pool, flashback_ts).map_err(|error| cancel_ddl_job(active, error))?;
                PD_SCHEDULE_CLOSING.clone_into(&mut args.write().pd_schedule_state);
                fill_args(&mut active.job, &args)?;
                return Ok(action_step(job_only_write(active.job.id, Vec::new())));
            }
            let pd_schedule_state = args.read().pd_schedule_state.clone();
            let job_id = active.job.id;
            let mut closed = false;
            let checked = check_and_set_flashback_cluster_info(txn, sessions, job_id, flashback_ts, &pd_schedule_state, || {
                closed = true;
            });
            // Every error from here on comes after PD acknowledged the close
            // when `closed`: the close stays on record across it.
            let step = (|| {
                if closed {
                    PD_SCHEDULE_CLOSED.clone_into(&mut args.write().pd_schedule_state);
                    fill_args(&mut active.job, &args)?;
                }
                checked.map_err(|error| cancel_ddl_job(active, error))?;
                // We should get startTS here to avoid lost startTS when TiDB
                // crashed during send prepare flashback RPC.
                let start_ts = pool.current_version().map_err(|error| {
                    cancel_ddl_job(active, DdlPlanError::from_mysql_error(error))
                })?;
                let store = sessions.store.as_deref().ok_or_else(|| {
                    unknown("the DDL worker has no store to read snapshots from".to_owned())
                })?;
                let key_ranges = get_flashback_key_ranges(catalog, store, flashback_ts)?;
                {
                    let mut args = args.write();
                    args.start_ts = start_ts;
                    args.flashback_key_ranges = Some(
                        key_ranges
                            .into_iter()
                            .map(|key_range| tidb_model::KeyRange {
                                start_key: Some(key_range.start_key.into()),
                                end_key: Some(key_range.end_key.into()),
                            })
                            .collect(),
                    );
                }
                fill_args(&mut active.job, &args)?;
                active.job.schema_state = SchemaState::WRITE_ONLY;
                update_schema_version(txn, active, &[]).map(action_step)
            })();
            step.map_err(|error| keep_close_record(txn, closed, error))
        }
        // Stage 3, lock related key ranges.
        SchemaState::WRITE_ONLY => {
            // TODO: Support flashback in unistore.
            if in_flashback_test {
                let write = update_schema_version(txn, active, &[])?;
                active.job.schema_state = SchemaState::WRITE_REORGANIZATION;
                return Ok(action_step(write));
            }
            let (flashback_ts, start_ts, key_ranges) = flashback_rpc_args(&args.read());
            // Split region by keyRanges, make sure no unrelated key ranges be locked.
            let region_store = flashback_region_store(sessions)?;
            let concurrency = tidb_vardef::snapshot::current().ddl_flashback_concurrency().load(std::sync::atomic::Ordering::SeqCst) as usize;
            split_regions_by_key_ranges(&tidb_gocontext::Context::background(), region_store.as_ref(), &key_ranges);
            let total_regions = std::sync::Arc::default();
            for (start_key, end_key) in &key_ranges {
                region_store
                    .prepare_flashback_to_version(flashback_ts, start_ts, start_key, end_key, concurrency, &total_regions)
                    .map_err(flashback_failed)?;
            }
            // We should get commitTS here to avoid lost commitTS when TiDB
            // crashed during send flashback RPC.
            let commit_ts = pool.current_version().map_err(DdlPlanError::from_mysql_error)?;
            {
                let mut args = args.write();
                args.locked_region_cnt = total_regions.load(std::sync::atomic::Ordering::Acquire);
                args.commit_ts = commit_ts;
            }
            fill_args(&mut active.job, &args)?;
            active.job.schema_state = SchemaState::WRITE_REORGANIZATION;
            Ok(action_step(job_only_write(active.job.id, Vec::new())))
        }
        // Stage 4, get key ranges and send flashback RPC.
        SchemaState::WRITE_REORGANIZATION => {
            // TODO: Support flashback in unistore.
            if in_flashback_test {
                async_notify_event(txn, SchemaChangeEvent::new_flashback_cluster_event(), &active.job, NO_SUB_JOB)?;
                active.job.state = JobState::DONE;
                active.job.schema_state = SchemaState::PUBLIC;
                return Ok(action_step(job_only_write(active.job.id, Vec::new())));
            }
            let (flashback_ts, start_ts, key_ranges) = flashback_rpc_args(&args.read());
            let (commit_ts, locked_regions) = {
                let args = args.read();
                (args.commit_ts, args.locked_region_cnt)
            };
            let completed_regions = std::sync::Arc::default();
            let region_store = flashback_region_store(sessions)?;
            let concurrency = tidb_vardef::snapshot::current().ddl_flashback_concurrency().load(std::sync::atomic::Ordering::SeqCst) as usize;
            for (start_key, end_key) in &key_ranges {
                // Use same startTS as prepare phase to simulate 1PC txn.
                region_store
                    .flashback_to_version(
                        flashback_ts,
                        start_ts,
                        commit_ts,
                        start_key,
                        end_key,
                        concurrency,
                        &completed_regions,
                        locked_regions,
                    )
                    .map_err(flashback_failed)?;
            }
            async_notify_event(txn, SchemaChangeEvent::new_flashback_cluster_event(), &active.job, NO_SUB_JOB)?;
            let write = update_schema_version(txn, active, &[])?;
            active.job.state = JobState::DONE;
            active.job.schema_state = SchemaState::PUBLIC;
            Ok(action_step(write))
        }
        _ => Ok(action_step(job_only_write(active.job.id, Vec::new()))),
    }
}

fn flashback_failed(error: String) -> DdlPlanError {
    tidb_ddl_logutil::ddl_logger().warn("Get error when do flashback", &[tidb_logutil::zap_error(&error)]);
    unknown(error)
}

type FlashbackRanges = Vec<(Vec<u8>, Vec<u8>)>;

fn flashback_rpc_args(args: &FlashbackClusterArgs) -> (u64, u64, FlashbackRanges) {
    let key_ranges = args
        .flashback_key_ranges
        .iter()
        .flatten()
        .map(|key_range| {
            (
                key_range.start_key.clone().unwrap_or_default(),
                key_range.end_key.clone().unwrap_or_default(),
            )
        })
        .collect();
    (args.flashback_ts, args.start_ts, key_ranges)
}

fn flashback_region_store(
    sessions: &DdlStepWorker,
) -> Result<std::sync::Arc<dyn tidb_kv::region_map::RegionStore>, DdlPlanError> {
    sessions
        .region_store
        .clone()
        .ok_or_else(|| unknown("the DDL worker has no region store to flash back through".to_owned()))
}

/// Go `splitRegionsByKeyRanges`: the regions are split at both ends of every
/// range so no unrelated key range is locked; a failed split is retried.
fn split_regions_by_key_ranges(ctx: &tidb_gocontext::Context, region_store: &dyn tidb_kv::region_map::RegionStore, key_ranges: &FlashbackRanges) {
    for (start_key, end_key) in key_ranges {
        // tableID is useless when scatter == false
        while region_store
            .split_regions(ctx, vec![start_key.clone(), end_key.clone()], false, None)
            .1
            .is_some()
        {}
    }
}

/// Go `finishFlashbackCluster`: whatever the job closed is restored, however
/// the job ended. PD's schedule limits are restored only when the job owns
/// their closed value (`pd_schedule_ownership`); when that is unknown they
/// are handed off to the operator instead (Go restores whenever the job left
/// `StateNone`, which can write a stale saved value over a newer setting).
pub(super) fn finish_flashback_cluster(job: &mut Job, sessions: &DdlStepWorker) -> Result<(), DdlPlanError> {
    if job.type_ != ActionType::ACTION_FLASHBACK_CLUSTER {
        return Ok(());
    }
    // Didn't do anything during flashback, return directly
    if job.schema_state == SchemaState::NONE {
        return Ok(());
    }
    let args = tidb_model::get_flashback_cluster_args(job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?
        .ok_or_else(|| DdlPlanError::Encode("FLASHBACK CLUSTER job has nil args".to_owned()))?;
    let args = args.read().clone();
    let pool = sessions.sess_pool.as_ref();

    match pd_schedule_ownership(job.schema_state, &args) {
        PdScheduleOwnership::Closed => recover_pd_schedule(args.pd_schedule_value.as_ref())?,
        PdScheduleOwnership::Ambiguous => hand_off_pd_schedule(job, &args),
        PdScheduleOwnership::Untouched => {}
    }
    if args.enable_gc {
        tidb_gcutil::enable_gc(&mut WorkerGcContext::new(pool)).map_err(gc_error)?;
    }
    set_global_sys_var_from_bool(pool, tidb_vardef::tidb_vars::TIDB_SUPER_READ_ONLY, args.super_read_only)?;
    if job.is_cancelled() {
        // only restore `tidb_ttl_job_enable` when flashback failed
        set_global_sys_var_from_bool(pool, tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE, args.enable_ttl_job)?;
    }
    set_global_sys_var_from_bool(pool, tidb_vardef::tidb_vars::TIDB_ENABLE_AUTO_ANALYZE, args.enable_auto_analyze)
}

/// Go `executor.FlashbackCluster`: the job after the clock check.
pub fn flashback_cluster_job(
    flashback_ts: u64,
    job_context: &dyn DdlSessionContext,
) -> tidb_ddl_jobsubmit::JobSpec {
    let time = chrono::DateTime::from_timestamp_millis(physical(flashback_ts)).unwrap_or_default();
    tidb_ddl_logutil::ddl_logger().info(
        "get flashback cluster job",
        &[tidb_log::Field::string(
            "flashbackTS",
            tidb_go_time_layout::go_time_string(time.with_timezone(&chrono::Local)),
        )],
    );
    let mut job = session_job(job_context, ActionType::ACTION_FLASHBACK_CLUSTER);
    // FLASHBACK CLUSTER affects all schemas and tables.
    job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
        database: tidb_model::job::INVOLVING_ALL.into(),
        table: tidb_model::job::INVOLVING_ALL.into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }]);
    // The value for global variables is meaningless, it will cover during
    // flashback cluster.
    let args = FlashbackClusterArgs {
        flashback_ts: flashback_ts,
        pd_schedule_value: Some(BTreeMap::new()),
        enable_gc: true,
        enable_auto_analyze: true,
        enable_ttl_job: true,
        ..FlashbackClusterArgs::default()
    };
    tidb_ddl_jobsubmit::JobSpec {
        job,
        args: JobArgsValue::FlashbackCluster(Some(GoShared::new(args))),
        id_allocated: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestFlashbackSupportedAffinityActions` (Go master dae13f380e6).
    #[test]
    fn flashback_supported_affinity_actions() {
        for action in [
            ActionType::ACTION_ALTER_TABLE_AFFINITY,
            ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY,
        ] {
            assert!(is_flashback_supported_ddl_action(action), "{action}");
        }
        for action in [
            ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP,
            ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP,
        ] {
            assert!(!is_flashback_supported_ddl_action(action), "{action}");
        }
    }
}
