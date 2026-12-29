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

use super::table::{job_args, revertible_point_with_table, update_table_and_finish_job};
use super::*;
use tidb_ddl_build::table_info_build::{
    check_column_default_value_in_reorg_context, check_default_value_in_reorg_context,
};
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// Go `onSetDefaultValue`.
pub(super) fn on_set_default_value(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_set_default_value_args)?;
    let new_col = job_args(active, |_| Ok(args.read().column.get()))?;
    let new_col = new_col.read().clone_like_go();
    update_column_default_value(txn, active, &new_col, new_col.name.lowercase())
}

/// Go `updateColumnDefaultValue`.
fn update_column_default_value(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    new_col: &tidb_model::ColumnInfo,
    old_col_name: &str,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    if let Some(step) = revertible_point_with_table(txn, active, &mut info, true)? {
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
    update_table_and_finish_job(txn, active, info).map_err(|error| cancel_ddl_job(active, error))
}

/// Go `LocateOffsetToMove` (`ddl/column.go:516`): where a column at
/// `current_offset` must end up for this position clause.
///
/// `AFTER` names a column that must EXIST and be public; Go answers
/// `ErrColumnNotExists` otherwise. The `current_offset <= c.Offset` arm is
/// Go's: a column already left of its anchor lands ON the anchor's offset,
/// because removing it first shifts the anchor down by one.
pub(super) fn locate_offset_to_move(
    current_offset: usize,
    position: &tidb_ast::ColumnPosition,
    info: &TableInfo,
) -> Result<usize, DdlPlanError> {
    match position {
        tidb_ast::ColumnPosition::Default => Ok(current_offset),
        tidb_ast::ColumnPosition::First => Ok(0),
        tidb_ast::ColumnPosition::After(name) => {
            let wanted = name.last().map(|name| name.go_to_lower()).unwrap_or_default();
            let mut anchor = None;
            for column in info.columns.iter_deref() {
                let column = column.read();
                if column.name.lowercase() == wanted
                    && column.state == tidb_model::SchemaState::PUBLIC
                {
                    anchor = Some(column.offset);
                    break;
                }
            }
            let anchor = anchor.ok_or_else(|| {
                // Go `infoschema.ErrColumnNotExists` (1054).
                DdlPlanError::from(
                    tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                        .gen_with_stack_by_args(&[
                            tidb_ast::ColumnName::from_path(name).to_string().into(),
                            (info.name.original().to_owned()).into(),
                        ]),
                )
            })?;
            let anchor = usize::try_from(anchor).unwrap_or(0);
            if current_offset <= anchor {
                Ok(anchor)
            } else {
                Ok(anchor + 1)
            }
        }
    }
}

/// Go `validatePosition`: a column moved after itself, or after one that does
/// not exist, is refused.
pub(super) fn validate_position(
    info: &TableInfo,
    old: &tidb_model::ColumnInfo,
    position: &tidb_ast::ColumnPosition,
) -> Result<(), DdlPlanError> {
    if let tidb_ast::ColumnPosition::After(name) = position {
        if name.last().is_some_and(|name| name.go_to_lower() == old.name.lowercase()) {
            return Err(tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                .gen_with_stack_by_args(&[
                    old.name.original().to_owned().into(),
                    info.name.original().to_owned().into(),
                ])
                .into());
        }
    }
    locate_offset_to_move(usize::try_from(old.offset).unwrap_or_default(), position, info).map(|_| ())
}

/// Go `isDroppableColumn` (`pkg/ddl/column.go`).
///
/// `column_count` is Go's `len(tblInfo.Columns)` at the check, which inside a
/// multi-schema change counts columns other sub-jobs are still adding.
pub(super) fn is_droppable_column(
    info: &TableInfo,
    column: &str,
    column_count: usize,
) -> Result<(), DdlPlanError> {
    let col_name = column.go_to_lower();
    if let Some(hidden) = super::generated_column::has_dependent_by_generated_column(info, &col_name) {
        return Err(super::generated_column::generated_column_dependency_error(&col_name, hidden).into());
    }
    if column_count == 1 {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_CANT_REMOVE_ALL_FIELDS,
            format!(
                "can't drop only column {column} in table {}",
                info.name.original()
            ),
        ));
    }
    // Go `isColumnCanDropWithIndex`: `ErrCantDropColWithIndex`.
    for index in info.indices.iter_deref() {
        let index = index.read();
        if !(index.primary || index.columns.len() > 1 || index.is_columnar_index()) {
            continue;
        }
        if index
            .columns
            .iter_deref()
            .any(|indexed| indexed.read().name.lowercase() == col_name)
        {
            let covered = if index.is_columnar_index() {
                "with Columnar Index covered now"
            } else {
                "with composite index covered or Primary Key covered now"
            };
            return Err(coded_refusal(
                &tidb_dbterror::ERR_CANT_DROP_COL_WITH_INDEX,
                format!("can't drop column {col_name} {covered}"),
            ));
        }
    }
    // Go `IsColumnDroppableWithCheckConstraint`: a CHECK that also names
    // another column cannot survive this DROP (3959). A single-column CHECK
    // is allowed; `table.LoadCheckConstraint` removes that now-invalid
    // metadata lazily when the post-DDL table is loaded.
    if let Some(constraint) = info.constraints.iter_deref().find(|constraint| {
        let constraint = constraint.read();
        constraint.constraint_cols.len() > 1
            && tidb_ddl_build::check_constraint::uses_column(&constraint, column)
    }) {
        let constraint = constraint.read();
        let error = tidb_ddl_build::check_constraint::err_cant_drop_col_with_check_constraint(
            constraint.name.original(),
            column,
        );
        return Err(DdlPlanError::from_mysql_error(error));
    }
    check_column_referenced_by_partial_condition(info, column)
}

/// Go `checkAddColumnTooManyColumns` (`ddl/column.go`).
pub(super) fn check_add_column_too_many_columns(col_num: usize) -> Result<(), DdlPlanError> {
    if col_num > table_column_count_limit() {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_TOO_MANY_FIELDS,
            "Too many columns",
        ));
    }
    Ok(())
}
