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
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// Go `onTTLInfoRemove`.
pub(super) fn on_ttl_info_remove(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    info.ttl_info = None;
    update_table_and_finish_job(txn, active, info)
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
    update_table_and_finish_job(txn, active, info)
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
