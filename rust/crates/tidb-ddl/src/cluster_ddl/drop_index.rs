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

//! DROP INDEX / DROP PRIMARY KEY as Go runs them: the executor's
//! `dropIndex` builds a persisted job, and the owner steps it through
//! `onDropIndex` -- write-only, delete-only, delete-reorganization, gone --
//! leaving the entries to the delete range the finished job records.

use super::add_index::{
    action_step, partition_ids, remove_index_and_hidden_columns, update_version_and_table_info, AddIndexSubmission,
};
use super::*;

/// Go `executor.dropIndex`, shared with `DropPrimaryKey`.
pub(crate) fn drop_index_by_name<S: MetaSnapshot>(
    _snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    index: &String,
    if_exists: bool,
    hypo: bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    if hypo {
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        job_context
            .drop_hypo_index(
                &schema.go_to_lower(),
                stored.name.lowercase(),
                index,
                if_exists,
            )
            .map_err(DdlPlanError::from_mysql_error)?;
        return Ok(Some(AddIndexSubmission::AlreadySatisfied {
            detail: format!("hypothetical index `{index}` dropped from the session"),
            warnings: Vec::new(),
        }));
    }
    let index_name = index.clone();
    let (schema_id, stored) = locate_table(&catalog, schema, table)?;
    let stored = stored.read();
    super::materialized_view::check_materialized_view_group_key_index_constraints(&stored, &index_name, "DROP INDEX")
        .map_err(DdlPlanError::from_mysql_error)?;
    let index = find_index(&stored, &index_name);
    // Go `CheckIsDropPrimaryKey`: a general index merely named `primary` is
    // not the primary key (#14243).
    let is_pk = index_name.go_to_lower() == "primary"
        && index.as_ref().is_none_or(|index| index.read().primary);
    if is_pk {
        if index.is_none() && !stored.pk_is_handle {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY
                    .gen_with_stack_by_args(&[("PRIMARY".to_owned()).into()]),
            ));
        }
        if stored.is_common_handle || stored.pk_is_handle {
            return Err(DdlPlanError::Admission(
                tidb_ddl_build::table_info_build::DdlAdmissionError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_MODIFY_PRIMARY_KEY.gen_with_stack(
                        "Unsupported drop primary key when the table is using clustered index",
                    ),
                ),
            ));
        }
        // The context asks for a primary key only outside restricted SQL.
        if job_context.metabuild_context().primary_key_required() {
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_WITHOUT_PRIMARY_KEY.gen_with_stack_by_args(&[]),
            ));
        }
    }
    let Some(index) = index else {
        // Go `ErrCantDropFieldOrKey.GenWithStack("index %s doesn't exist")`,
        // a note under IF EXISTS.
        if if_exists {
            return Ok(Some(AddIndexSubmission::AlreadySatisfied {
                detail: format!("index `{index_name}` does not exist on `{schema}`.`{table}`"),
                warnings: vec![crate::real_tikv_ddl::ddl_note(
                    tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY
                        .gen_with_stack(format!("index {index_name} doesn't exist")),
                )],
            }));
        }
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY
                .gen_with_stack(format!("index {} doesn't exist", (index_name))),
        ));
    };
    super::materialized_view::check_index_operation_materialized_view_constraints(&stored, "DROP INDEX", false)
        .map_err(DdlPlanError::from_mysql_error)?;
    if !multi_schema {
        super::materialized_view::check_base_table_dependent_mview_min_max_index_constraints(
            job_context,
            &catalog,
            schema,
            &stored,
            &index_name,
            "DROP INDEX",
        )?;
    }
    let index = index.read().clone_like_go();
    crate::foreign_key_build::check_index_needed_in_foreign_key(&catalog, schema, &stored, &index)
        .map_err(DdlPlanError::Admission)?;

    let action = if is_pk {
        ActionType::ACTION_DROP_PRIMARY_KEY
    } else {
        ActionType::ACTION_DROP_INDEX
    };
    let mut job = table_job(job_context, action, schema_id, schema, &stored);
    job.schema_state = index.state;
    let args = GoShared::new(tidb_model::ModifyIndexArgs {
        index_args: vec![tidb_model::IndexArg {
            index_name: CiString::new(index_name),
            if_exist: if_exists,
            ..tidb_model::IndexArg::default()
        }]
        .into(),
        op_type: tidb_model::IndexOp::DROP_INDEX,
        ..tidb_model::ModifyIndexArgs::default()
    });
    Ok(Some(AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::ModifyIndex(Some(args)),
            id_allocated: true,
        }),
        Vec::new(),
    )))
}

/// Go `checkDropIndex`: the indexes the job names, each still there and not
/// needed by a foreign key. `Ok(Err(if_exists))` when one is missing.
fn check_drop_index(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<
    (
        TableInfo,
        Result<Vec<GoShared<IndexInfo>>, (bool, DdlPlanError)>,
    ),
    DdlPlanError,
> {
    let stored = checked_job_table(txn, active, false)?.read().clone();
    let args = tidb_model::get_drop_index_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("DROP INDEX has nil args".to_owned()),
            )
        })?;
    let schema = active.job.schema_name.to_string();
    let mut indexes = Vec::new();
    for arg in args.read().index_args.iter_deref() {
        let arg = arg.read();
        let name = arg.index_name.original().to_owned();
        // Go master: "Reject before the first transition; later drop states
        // cannot be safely cancelled. Rollback of an add-index job must still
        // be able to remove it."
        if !active.job.is_rollingback()
            && find_index(&stored, &name).is_none_or(|index| index.read().state == SchemaState::PUBLIC)
        {
            if let Err(error) =
                super::materialized_view::check_materialized_view_group_key_index_constraints(&stored, &name, "DROP INDEX")
            {
                return Err(cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)));
            }
        }
        let Some(index) = find_index(&stored, &name) else {
            active.job.state = JobState::CANCELLED;
            return Ok((
                stored,
                Err((
                    arg.if_exist,
                    DdlPlanError::from(
                        tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY
                            .gen_with_stack(format!("index {} doesn't exist", (name))),
                    ),
                )),
            ));
        };
        let found = index.read().clone_like_go();
        // Go `checkInvisibleIndexesOnPK`: what is left must not make an
        // invisible unique index the implicit primary key.
        let mut remaining = stored.clone_like_go();
        let kept: Vec<IndexInfo> = remaining
            .indices
            .iter_deref()
            .filter(|other| other.read().name.lowercase() != found.name.lowercase())
            .map(|other| other.read().clone_like_go())
            .collect();
        remaining.indices = kept.into();
        tidb_ddl_build::table_info_build::check_invisible_index_on_pk(&remaining)
            .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
        // Go `checkIndexNeededInForeignKeyInOwner`.
        crate::foreign_key_build::check_index_needed_in_foreign_key(
            catalog, &schema, &stored, &found,
        )
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
        indexes.push(index);
    }
    // Go `buildEffectiveBaseTableInfoForDropIndexMViewMinMaxConstraints`.
    let mut effective = stored.clone_like_go();
    let dropping: Vec<i64> = indexes.iter().map(|index| index.read().id).collect();
    let kept: Vec<IndexInfo> = effective
        .indices
        .iter_deref()
        .filter(|index| !dropping.contains(&index.read().id))
        .map(|index| index.read().clone_like_go())
        .collect();
    effective.indices = kept.into();
    if active.job.type_ == ActionType::ACTION_DROP_PRIMARY_KEY {
        effective.pk_is_handle = false;
    }
    for arg in args.read().index_args.iter_deref() {
        let name = arg.read().index_name.original().to_owned();
        super::materialized_view::check_base_table_dependent_mview_min_max_index_constraints_in_owner(
            catalog, active, &stored, &effective, &name, "DROP INDEX",
        )?;
    }
    Ok((stored, Ok(indexes)))
}

/// The step in which `onDropIndex` removes `indexes`: they leave the table,
/// and TiFlash learns of a dropped columnar index. Returns the removed IDs.
pub(super) fn drop_index_infos(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
    indexes: &[GoShared<IndexInfo>],
    start_ts: u64,
) -> Result<(super::DdlWrite, Vec<i64>), DdlPlanError> {
    let index_ids: Vec<i64> = indexes.iter().map(|index| index.read().id).collect();
    for index_id in &index_ids {
        remove_index_and_hidden_columns(info, *index_id);
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockExceedErrorLimit").is_some_and(|val| val.bool()) {
        panic!("panic test in cancelling add index");
    }
    let write = update_version_and_table_info(txn, active, active.job.schema_id, info, true, start_ts)?;
    if indexes[0].read().is_columnar_index() {
        sync_dropped_columnar_index(info.id);
    }
    Ok((write, index_ids))
}

/// Go `onDropIndex` for a DROP INDEX / DROP PRIMARY KEY job.
pub(super) fn on_drop_index(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (stored, checked) = check_drop_index(catalog, txn, active)?;
    let indexes = match checked {
        Ok(indexes) => indexes,
        Err((true, error)) if error.equal(&tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY) => {
            // Go: under IF EXISTS the job finishes with the 1091 as its
            // warning.
            active.job.warning = Some(GoShared::new(error.to_job_error()));
            active.job.state = JobState::DONE;
            return Ok(PersistedDdlActionStep {
                write: job_only_write(active.job.id, Vec::new()),
                update_raw_args: true,
                run_error: None,
                reorg: None,
            });
        }
        Err((_, error)) => return Err(error),
    };
    if stored.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return Err(tidb_dbterror::ERR_OPT_ON_CACHE_TABLE
            .gen_with_stack_by_args(&["Drop Index".into()])
            .into());
    }
    let database_id = active.job.schema_id;
    let mut info = stored.clone_like_go();
    let indexes: Vec<GoShared<IndexInfo>> = indexes
        .iter()
        .filter_map(|index| find_index(&info, index.read().name.original()))
        .collect();
    let original_state = indexes[0].read().state;
    // Go: a multi-schema sub-job stops at its revertible point first.
    if !active.job.is_rollingback() && is_revertible_sub_job(&active.job) {
        active.job.mark_non_revertible();
        active.job.schema_state = original_state;
        let write = update_version_and_table_info(txn, active, database_id, &mut info, false, start_ts)?;
        return Ok(action_step(write));
    }
    let next = match original_state {
        SchemaState::PUBLIC => SchemaState::WRITE_ONLY,
        SchemaState::WRITE_ONLY => SchemaState::DELETE_ONLY,
        SchemaState::DELETE_ONLY => SchemaState::DELETE_REORGANIZATION,
        SchemaState::DELETE_REORGANIZATION => SchemaState::NONE,
        state => {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                    FormatArg::from("index"),
                    FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
                ]),
            ))
        }
    };
    if next != SchemaState::NONE {
        for index in &indexes {
            index.write().state = next;
        }
        active.job.schema_state = next;
        let write = update_version_and_table_info(txn, active, database_id, &mut info, true, start_ts)?;
        return Ok(action_step(write));
    }
    // Delete-reorganization -> absent.
    let first = indexes[0].read().clone_like_go();
    let (write, index_ids) = drop_index_infos(txn, active, &mut info, &indexes, start_ts)?;
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::NONE,
        write.schema_version,
        Some(GoShared::new(info.clone())),
    );
    // Go fills the drop args back with the index id, its columnar kind and,
    // for a non-global index, the partitions whose entries the delete range
    // covers.
    let drop_args = tidb_model::get_drop_index_args(&mut active.job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?
        .ok_or_else(|| DdlPlanError::Encode("DROP INDEX has nil args".to_owned()))?;
    {
        let mut args = drop_args.write();
        args.op_type = tidb_model::IndexOp::DROP_INDEX;
        if let Some(arg) = args.index_args.get(0) {
            let mut arg = arg.write();
            arg.index_id = index_ids[0];
            arg.is_columnar = first.is_columnar_index();
            arg.columnar_index_type = first.get_columnar_index_type();
        }
        if !first.global {
            args.partition_ids = partition_ids(&stored).into();
        }
    }
    active.job.fill_finished_args(Some(drop_args));
    active.job.schema_state = SchemaState::NONE;
    Ok(PersistedDdlActionStep {
        write,
        // Go `needUpdateRawArgs`: history and the delete range read these.
        update_raw_args: true,
        run_error: None,
        reorg: None,
    })
}

/// Go `onDropIndex`, a columnar index's: TiFlash is told of the new schema,
/// and a failure to is only logged.
pub(super) fn sync_dropped_columnar_index(table_id: i64) {
    if let Err(error) = tidb_domain_infosync::tiflash_manager::sync_tiflash_table_schema(table_id) {
        tidb_ddl_logutil::ddl_logger().warn(
            "run drop column index but syncing TiFlash schema failed",
            &[tidb_logutil::zap_error(error)],
        );
    }
}

/// Go `rollingbackDropIndex`: only a job whose index is still public can be
/// cancelled; past that the drop runs on.
pub(super) fn rollingback_drop_index(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (_, checked) = check_drop_index(catalog, txn, active)?;
    let indexes = checked.map_err(|(_, error)| error)?;
    if indexes[0].read().state == SchemaState::PUBLIC {
        return Err(cancelled_ddl_job(active));
    }
    active.job.state = JobState::RUNNING;
    Ok(job_control_step(&active.job))
}
