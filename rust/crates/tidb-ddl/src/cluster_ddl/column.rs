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

//! Go `ddl/column.go`: the owner step of a column's default value.

use super::table::{job_args, job_table, revertible_point_with_table, update_table_and_finish_job};
use super::*;
use tidb_ddl_build::table_info_build::{
    check_column_default_value_in_reorg_context, check_default_value_in_reorg_context,
};
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// Go `onSetDefaultValue`.
pub(super) fn on_set_default_value(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_set_default_value_args)?;
    let new_col = job_args(active, |_| Ok(args.read().column.get()))?;
    let new_col = new_col.read().clone_like_go();
    update_column_default_value(txn, active, &new_col, new_col.name.lowercase(), start_ts)
}

/// Go `updateColumnDefaultValue`.
fn update_column_default_value(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    new_col: &tidb_model::ColumnInfo,
    old_col_name: &str,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut info = job_table(txn, active)?;
    if let Some(step) = revertible_point_with_table(txn, active, &mut info, true, start_ts)? {
        return Ok(step);
    }
    let Some(old_col) = tidb_model::column::find_column_info(&info.columns, old_col_name)
        .filter(|column| column.read().state == SchemaState::PUBLIC)
    else {
        return Err(cancel_ddl_job(
            active,
            tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS.gen_with_stack_by_args(&[
                new_col.name.original().to_owned().into(),
                info.name.original().to_owned().into(),
            ]),
        ));
    };
    let has_default_value = check_column_default_value_in_reorg_context(&old_col.read(), &new_col.default_value)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
    if !has_default_value {
        return Err(cancel_ddl_job(
            active,
            tidb_dbterror::ERR_INVALID_DEFAULT_VALUE
                .gen_with_stack_by_args(&[new_col.name.original().to_owned().into()]),
        ));
    }

    // The offset of `new_col` may be the one of an old schema version, so its
    // default moves onto the column as it stands.
    {
        let mut old_col = old_col.write();
        old_col.default_value = new_col.default_value.clone();
        old_col.default_value_bit = new_col.default_value_bit.clone();
        old_col.default_is_expr = new_col.default_is_expr;
        let no_default_value = u64::from(FieldTypeFlags::NO_DEFAULT_VALUE);
        if new_col.get_flag() & no_default_value != 0 {
            old_col.add_flag(no_default_value);
        } else {
            old_col.del_flag(no_default_value);
            check_default_value_in_reorg_context(&old_col)
                .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
        }
    }
    update_table_and_finish_job(txn, active, info, start_ts).map_err(|error| cancel_ddl_job(active, error))
}
