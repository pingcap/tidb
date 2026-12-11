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

//! DROP COLUMN as Go runs it: the executor's `DropColumn` queues a job, and
//! the owner steps it through `onDropColumn` -- write-only, delete-only,
//! delete-reorganization, gone -- leaving the entries of the single-column
//! indexes that go with it to the delete range. A rolling-back ADD COLUMN
//! runs the same steps from delete-only.

use super::add_index::{
    action_step, partition_ids, update_version_and_table_info, AddIndexSubmission,
};
use super::*;

/// Go `executor.DropColumn` with the prepared column/index definition.
#[allow(clippy::too_many_arguments)]
pub(crate) fn drop_column_by_name<S: MetaSnapshot>(
    _snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    if_exists: &bool,
    column: &String,
    allow_remove_auto_inc: &bool,
    job_context: &dyn DdlSessionContext,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let (schema_id, stored) = locate_table(&catalog, schema, table)?;
    tidb_failpoint::inject_call_ref::<crate::cluster_ddl::AfterGetSchemaAndTableByIdent>(
        "github.com/pingcap/tidb/pkg/ddl/afterGetSchemaAndTableByIdent",
        |f| f(job_context),
    );
    let stored = stored.read();
    if !check_is_droppable_column(
        &catalog,
        schema,
        &stored,
        column,
        *if_exists,
        *allow_remove_auto_inc,
    )? {
        // Go `checkIsDroppableColumn`: IF EXISTS appends the 1091 note.
        return Ok(Some(AddIndexSubmission::AlreadySatisfied {
            detail: format!("column `{column}` does not exist on `{schema}`.`{table}`"),
            warnings: vec![crate::real_tikv_ddl::ddl_note(
                tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.gen_with_stack_by_args(&[column.into()]),
            )],
        }));
    }
    check_visible_column_cnt(&stored, 0, 1)?;
    let mut job = session_job(job_context, ActionType::ACTION_DROP_COLUMN);
    job.schema_id = schema_id;
    job.table_id = stored.id;
    job.schema_name = schema.go_to_lower().into();
    job.schema_state = SchemaState::PUBLIC;
    job.table_name = stored.name.lowercase().to_owned().into();
    let args = GoShared::new(tidb_model::TableColumnArgs {
        col: Some(GoShared::new(tidb_model::ColumnInfo {
            name: CiString::new(column.clone()),
            ..tidb_model::ColumnInfo::default()
        })),
        ignore_existence_err: *if_exists,
        ..tidb_model::TableColumnArgs::default()
    });
    Ok(Some(AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::TableColumn(Some(args)),
            id_allocated: true,
        }),
        Vec::new(),
    )))
}

/// What Go `checkDropColumn` found.
struct DropColumnTarget {
    info: TableInfo,
    column: GoShared<tidb_model::ColumnInfo>,
    indexes: Vec<GoShared<IndexInfo>>,
    args: GoShared<tidb_model::TableColumnArgs>,
}

/// Go master `checkDropColumnWithMLogBaseConstraint`: a base table's column
/// its materialized view log tracks cannot be dropped.
fn check_drop_column_with_mlog_base_constraint(
    txn: &mut JobTxn<'_>,
    schema_id: i64,
    info: &TableInfo,
    column: &str,
) -> Result<(), DdlPlanError> {
    let mlog_id = info
        .materialized_view_base
        .as_ref()
        .map_or(0, |base| base.read().mlog_id);
    if mlog_id == 0 {
        return Ok(());
    }
    let unsupported = |message: String| {
        DdlPlanError::from(
            tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[message.into()]),
        )
    };
    let meta = txn.meta();
    let log = match meta.table(schema_id, mlog_id) {
        Ok(Some(mlog)) => mlog.materialized_view_log.clone(),
        _ => None,
    };
    let Some(log) = log else {
        return Err(unsupported(
            "ALTER TABLE on base table with invalid materialized view log metadata".to_owned(),
        ));
    };
    if log
        .read()
        .columns
        .iter()
        .any(|tracked| tracked.lowercase() == column)
    {
        return Err(unsupported(format!(
            "ALTER TABLE on base table column {column} referenced by materialized view log"
        )));
    }
    Ok(())
}

/// Go `checkDropColumn`. `Ok(Err((if_exists, error)))` when the column is
/// not there (the job is cancelled).
fn check_drop_column_in_owner(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<Result<DropColumnTarget, (bool, DdlPlanError)>, DdlPlanError> {
    let stored = checked_job_table(txn, active, true)?.read().clone_like_go();
    let args = tidb_model::get_table_column_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("DROP COLUMN job has nil args".to_owned()),
            )
        })?;
    let (name, if_exists) = {
        let args = args.read();
        (args.col_name(), args.ignore_existence_err)
    };
    let info = stored;
    let Some(column) = tidb_model::column::find_column_info(&info.columns, name.lowercase())
        .filter(|column| !column.read().hidden)
    else {
        active.job.state = JobState::CANCELLED;
        return Ok(Err((
            if_exists,
            coded_refusal(
                &tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY,
                format!("column {} doesn't exist", name.original()),
            ),
        )));
    };
    if column.read().state == SchemaState::PUBLIC {
        check_drop_column_with_mlog_base_constraint(
            txn,
            active.job.schema_id,
            &info,
            name.lowercase(),
        )
        .map_err(|error| cancel_ddl_job(active, error))?;
    }
    is_droppable_column(&info, name.original(), info.columns.len())
        .map_err(|error| cancel_ddl_job(active, error))?;
    // Go `checkDropColumnWithForeignKeyConstraintInOwner` cancels the job.
    if tidb_vardef::ENABLE_FOREIGN_KEY.load(std::sync::atomic::Ordering::SeqCst) {
        let schema = active.job.schema_name.to_string();
        crate::foreign_key_build::check_drop_column_with_foreign_key_constraint(
            catalog,
            &schema,
            &info,
            name.lowercase(),
        )
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
    }
    check_drop_column_with_ttl_config(&info, name.lowercase())?;
    // Go `listIndicesWithColumn`: the single-column indexes on the column.
    let indexes = info
        .indices
        .iter_deref()
        .filter(|index| {
            let index = index.read();
            index.columns.len() == 1
                && index
                    .columns
                    .iter_deref()
                    .next()
                    .is_some_and(|part| part.read().name.lowercase() == name.lowercase())
        })
        .collect();
    Ok(Ok(DropColumnTarget {
        info,
        column,
        indexes,
        args,
    }))
}

/// Go `onDropColumn` for a DROP COLUMN job, and for an ADD COLUMN job
/// rolling back.
pub(super) fn on_drop_column(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let DropColumnTarget {
        mut info,
        column,
        indexes,
        args,
    } = match check_drop_column_in_owner(catalog, txn, active)? {
        Ok(target) => target,
        Err((true, error)) => {
            // Go: IF EXISTS turns the error into the job's warning.
            active.job.warning = Some(GoShared::new(
                tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.generate(error.to_sql_error().message),
            ));
            active.job.state = JobState::DONE;
            return Ok(PersistedDdlActionStep {
                write: job_only_write(active.job.id, Vec::new()),
                update_raw_args: true,
                run_error: None,
                reorg: None,
            });
        }
        Err((false, error)) => return Err(error),
    };
    let database_id = active.job.schema_id;
    let original_state = column.read().state;
    // Go: a multi-schema sub-job stops at its revertible point first.
    if !active.job.is_rollingback() && is_revertible_sub_job(&active.job) {
        active.job.mark_non_revertible();
        active.job.schema_state = original_state;
        check_table_info_valid(&info)?;
        let write =
            update_version_and_table_info(txn, active, database_id, &info, false, start_ts)?;
        return Ok(action_step(write));
    }
    let move_to_back = |info: &mut TableInfo| {
        let offset = usize::try_from(column.read().offset).unwrap_or(0);
        let last = info.columns.len() - 1;
        move_column_info(info, offset, last);
    };
    let mut finished = false;
    match original_state {
        SchemaState::PUBLIC => {
            column.write().state = SchemaState::WRITE_ONLY;
            for index in &indexes {
                index.write().state = SchemaState::WRITE_ONLY;
            }
            move_to_back(&mut info);
            tidb_ddl_build::table_info_build::check_drop_column_for_state_public(
                &mut column.write(),
            )
            .map_err(DdlPlanError::Admission)?;
            check_table_info_valid(&info)?;
        }
        SchemaState::WRITE_ONLY => {
            // write only -> delete only
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/ddl/onDropColumnStateWriteOnly",
                &mut (),
            );
            column.write().state = SchemaState::DELETE_ONLY;
            move_to_back(&mut info);
            if !indexes.is_empty() {
                let dropped: Vec<i64> = indexes.iter().map(|index| index.read().id).collect();
                let kept: Vec<_> = (0..info.indices.len())
                    .filter_map(|position| {
                        let handle = info.indices.get(position)?;
                        let id = handle.read().id;
                        (!dropped.contains(&id)).then_some(Some(handle))
                    })
                    .collect();
                info.indices = tidb_model::GoSharedPointerSlice::from_handles(kept);
            }
            args.write().index_ids = indexes.iter().map(|index| index.read().id).collect();
            active.job.fill_args(Some(args.clone()));
        }
        SchemaState::DELETE_ONLY => {
            column.write().state = SchemaState::DELETE_REORGANIZATION;
            move_to_back(&mut info);
        }
        SchemaState::DELETE_REORGANIZATION => {
            move_to_back(&mut info);
            let last = info.columns.len() - 1;
            info.columns.delete_go(last, last + 1);
            column.write().state = SchemaState::NONE;
            finished = true;
        }
        _ => {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_JOB.gen_with_stack_by_args(&[
                    FormatArg::from("table"),
                    FormatArg::new(
                        info.state.to_string(),
                        info.state.0.to_string(),
                        "model.SchemaState",
                    ),
                ]),
            ))
        }
    }
    let new_state = column.read().state;
    let write = update_version_and_table_info(
        txn,
        active,
        database_id,
        &info,
        original_state != new_state,
        start_ts,
    )?;
    if finished && !active.job.is_rollingback() {
        // Go `onDropColumn`'s `dropMaskingPoliciesOnColumn`.
        super::masking_policy::drop_masking_policies_on_column(txn, info.id, column.read().id)?;
    }
    if finished {
        if active.job.is_rollingback() {
            active.job.finish_table_job(
                JobState::ROLLBACK_DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info.clone_like_go())),
            );
        } else {
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info.clone_like_go())),
            );
            args.write().partition_ids = partition_ids(&info);
            active.job.fill_args(Some(args.clone()));
        }
    }
    active.job.schema_state = new_state;
    Ok(action_step(write))
}

/// Go `rollingbackDropColumn`: cancellable only before the job has run; past
/// that the drop runs on.
pub(super) fn rollingback_drop_column(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let target = check_drop_column_in_owner(catalog, txn, active)?.map_err(|(_, error)| error)?;
    for index in &target.indexes {
        match index.read().state {
            SchemaState::WRITE_ONLY
            | SchemaState::DELETE_ONLY
            | SchemaState::DELETE_REORGANIZATION
            | SchemaState::NONE => {
                active.job.state = JobState::RUNNING;
                return Ok(job_control_step(&active.job));
            }
            SchemaState::PUBLIC => {}
            state => {
                return Err(DdlPlanError::from(
                    tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                        FormatArg::from("index"),
                        FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
                    ]),
                ))
            }
        }
    }
    if target.column.read().state == SchemaState::PUBLIC {
        return Err(cancelled_ddl_job(active));
    }
    active.job.state = JobState::RUNNING;
    Ok(job_control_step(&active.job))
}
