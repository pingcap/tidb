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

//! Go `ddl/ttl.go`: the owner steps of a table's TTL.

use super::table::{job_args, update_table_and_finish_job};
use super::*;
use std::sync::atomic::Ordering;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use tidb_extworkload::client::ClientError;
use tidb_log::Field;

/// Go `onTTLInfoRemove`.
pub(super) fn on_ttl_info_remove(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    info.ttl_info = None;
    let table_id = info.id;
    let step = update_table_and_finish_job(txn, active, info)?;
    delete_ttl_table_from_external_workload(table_id)
        .map_err(|error| cancel_job_on_external_ttl_workload_error(active, &error))?;
    Ok(step)
}

/// Go `onTTLInfoChange`.
pub(super) fn on_ttl_info_change(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // At least one of them is set.
    let args = job_args(active, tidb_model::get_alter_ttl_info_args)?;
    let (ttl_info, ttl_info_enable, ttl_info_job_interval) = {
        let args = args.read();
        (args.ttl_info.clone(), args.ttl_enable, args.ttl_cron_job_schedule.clone())
    };
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;

    if let Some(ttl_info) = ttl_info {
        // An option that is not set explicitly keeps its original value.
        if let Some(original) = &info.ttl_info {
            let original = original.read();
            let mut ttl_info = ttl_info.write();
            if ttl_info_enable.is_none() {
                ttl_info.enable = original.enable;
            }
            if ttl_info_job_interval.is_none() {
                ttl_info.job_interval = original.job_interval.clone();
            }
        }
        info.ttl_info = Some(ttl_info);
    }
    let table_ttl = |option: &'static str| {
        info.ttl_info.clone().ok_or_else(|| {
            DdlPlanError::from(
                tidb_dbterror::ERR_SET_TTL_OPTION_FOR_NON_TTL_TABLE.gen_with_stack_by_args(&[option.into()]),
            )
        })
    };
    if let Some(enable) = ttl_info_enable {
        table_ttl("TTL_ENABLE")?.write().enable = enable;
    }
    if let Some(job_interval) = ttl_info_job_interval {
        table_ttl("TTL_JOB_INTERVAL")?.write().job_interval = job_interval;
    }
    let changed = info.clone();
    let step = update_table_and_finish_job(txn, active, info)?;
    sync_ttl_table_to_external_workload(&changed)
        .map_err(|error| cancel_job_on_external_ttl_workload_error(active, &error))?;
    Ok(step)
}

/// Go `cancelJobOnExternalTTLWorkloadError`.
fn cancel_job_on_external_ttl_workload_error(active: &mut ActiveDdlJob, error: &ClientError) -> DdlPlanError {
    cancel_ddl_job(active, DdlPlanError::plain_refusal(error.to_string()))
}

/// Go `registerTTLTableToExternalWorkload`. Go's `ddlCtx.extWorkload` is the
/// store's manager.
fn register_ttl_table_to_external_workload(info: &TableInfo) -> Result<(), ClientError> {
    if !ttl_enabled(info) {
        return Ok(());
    }
    register_ttl_table_id_to_external_workload(info.id)
}

/// Whether the table has a TTL that is on.
fn ttl_enabled(info: &TableInfo) -> bool {
    info.ttl_info.as_ref().is_some_and(|ttl| ttl.read().enable)
}

/// Go `registerTTLTableIDToExternalWorkload`.
fn register_ttl_table_id_to_external_workload(table_id: i64) -> Result<(), ClientError> {
    let Some(manager) = tidb_extworkload::get_manager_from_store() else {
        return Ok(());
    };
    manager.register_ttl_table_info(table_id, tidb_vardef::ENABLE_TTL_JOB.load(Ordering::SeqCst))
}

/// Go `syncTTLTableToExternalWorkload`.
fn sync_ttl_table_to_external_workload(info: &TableInfo) -> Result<(), ClientError> {
    if ttl_enabled(info) {
        register_ttl_table_to_external_workload(info)
    } else {
        delete_ttl_table_from_external_workload(info.id)
    }
}

/// Go `deleteTTLTableFromExternalWorkload`.
fn delete_ttl_table_from_external_workload(table_id: i64) -> Result<(), ClientError> {
    tidb_extworkload::get_manager_from_store().map_or(Ok(()), |manager| manager.delete_ttl_table_info(table_id))
}

/// Go `worker.registerTTLTablesToExternalWorkload`: the new tables of a
/// CREATE job. A failure takes back the tables registered before it and
/// cancels the job.
pub(super) fn register_ttl_tables_to_external_workload(
    active: &mut ActiveDdlJob,
    infos: &[TableInfo],
) -> Result<(), DdlPlanError> {
    for (position, info) in infos.iter().enumerate() {
        if let Err(error) = register_ttl_table_to_external_workload(info) {
            for registered in infos[..position].iter().rev().filter(|info| ttl_enabled(info)) {
                if let Err(compensate) = delete_ttl_table_from_external_workload(registered.id) {
                    tidb_ddl_logutil::ddl_logger().warn(
                        "failed to roll back TTL table registration in external workload controller",
                        &[Field::int("tableID", registered.id), tidb_logutil::zap_error(&compensate)],
                    );
                }
            }
            return Err(cancel_job_on_external_ttl_workload_error(active, &error));
        }
    }
    Ok(())
}

/// The first step of a DROP TABLE job: Go's
/// `deleteTTLTableFromExternalWorkload` of a table with a TTL.
pub(super) fn drop_ttl_table_from_external_workload(
    active: &mut ActiveDdlJob,
    info: &TableInfo,
) -> Result<(), DdlPlanError> {
    if info.ttl_info.is_none() {
        return Ok(());
    }
    delete_ttl_table_from_external_workload(info.id)
        .map_err(|error| cancel_job_on_external_ttl_workload_error(active, &error))
}

/// Go `worker.dropSchemaTTLTablesFromExternalWorkload`: a failure registers
/// the tables deleted before it again and cancels the job.
pub(super) fn drop_schema_ttl_tables_from_external_workload(
    active: &mut ActiveDdlJob,
    infos: &[TableInfo],
) -> Result<(), DdlPlanError> {
    let tables: Vec<&TableInfo> = infos.iter().filter(|info| info.ttl_info.is_some()).collect();
    for (position, info) in tables.iter().enumerate() {
        if let Err(error) = delete_ttl_table_from_external_workload(info.id) {
            for restore in tables[..position].iter().rev().filter(|info| ttl_enabled(info)) {
                if let Err(compensate) = register_ttl_table_id_to_external_workload(restore.id) {
                    tidb_ddl_logutil::ddl_logger().warn(
                        "drop schema TTL external workload compensation failed",
                        &[
                            Field::string("keyword", "drop_schema_ttl_restore_registrations_failed"),
                            Field::string("dbName", active.job.schema_name.to_string()),
                            Field::int("tableID", restore.id),
                            Field::string("tableName", restore.name.original().to_owned()),
                            tidb_logutil::zap_error(&compensate),
                            Field::string("deleteTTLTableErr", error.to_string()),
                        ],
                    );
                }
            }
            return Err(cancel_job_on_external_ttl_workload_error(active, &error));
        }
    }
    Ok(())
}

/// Go `worker.truncateTTLTableInExternalWorkload`: a failure to register the
/// new table registers the old one again and cancels the job.
pub(super) fn truncate_ttl_table_in_external_workload(
    active: &mut ActiveDdlJob,
    old_info: &TableInfo,
    new_table_id: i64,
) -> Result<(), DdlPlanError> {
    drop_ttl_table_from_external_workload(active, old_info)?;
    if !ttl_enabled(old_info) {
        return Ok(());
    }
    register_ttl_table_id_to_external_workload(new_table_id).map_err(|error| {
        if let Err(compensate) = register_ttl_table_id_to_external_workload(old_info.id) {
            tidb_ddl_logutil::ddl_logger().warn(
                "truncate TTL external workload compensation failed",
                &[
                    Field::string("keyword", "truncate_ttl_restore_old_registration_failed"),
                    Field::int("oldTableID", old_info.id),
                    Field::int("newTableID", new_table_id),
                    tidb_logutil::zap_error(&compensate),
                    Field::string("registerNewTableErr", error.to_string()),
                ],
            );
        }
        cancel_job_on_external_ttl_workload_error(active, &error)
    })
}

/// Go `checkDropColumnWithTTLConfig` (`pkg/ddl/ttl.go`).
pub(super) fn check_drop_column_with_ttl_config(info: &TableInfo, col_name: &str) -> Result<(), DdlPlanError> {
    if let Some(ttl) = &info.ttl_info {
        if ttl.read().column_name.lowercase() == col_name {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_TTL_COLUMN_CANNOT_DROP,
                format!("Cannot drop column '{col_name}': needed in TTL config"),
            ));
        }
    }
    Ok(())
}
