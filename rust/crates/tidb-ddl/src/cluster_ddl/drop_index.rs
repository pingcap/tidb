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

use super::add_index::{action_step, modify_index_args, drop_index_column_flag, get_partition_ids, remove_dependent_hidden_columns, remove_index_info};
use super::table::{job_args, update_version_and_table_info};
use super::executor_alter::{Executor, ExecutorResult};
use super::*;
use crate::executor::ExecutorStore;
use tidb_model::Ident;

/// Go `CheckIsDropPrimaryKey`: a general index merely named `primary` is not
/// the primary key (#14243).
fn check_is_drop_primary_key(
    index_name: &str,
    index: Option<&GoShared<IndexInfo>>,
    stored: &TableInfo,
) -> Result<bool, TerrorError> {
    let is_pk = index_name.go_to_lower() == "primary" && index.is_none_or(|index| index.read().primary);
    if is_pk {
        if index.is_none() && !stored.pk_is_handle {
            return Err(tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.gen_with_stack_by_args(&["PRIMARY".into()]));
        }
        if stored.is_common_handle || stored.pk_is_handle {
            return Err(tidb_dbterror::ERR_UNSUPPORTED_MODIFY_PRIMARY_KEY
                .gen_with_stack("Unsupported drop primary key when the table is using clustered index"));
        }
    }
    Ok(is_pk)
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.dropIndex`, shared with `DropPrimaryKey`.
    pub(crate) fn drop_index(
        &mut self,
        ident: &Ident,
        index_name: &str,
        if_exists: bool,
        is_hypo: bool,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let job = {
            let stored = table.read();
            check_not_cached(&stored, "Drop Index")?;
            if is_hypo {
                return Ok(self.context.drop_hypo_index(
                    ident.schema.lowercase(),
                    stored.name.lowercase(),
                    index_name,
                    if_exists,
                )?);
            }
            super::materialized_view::check_materialized_view_group_key_index_constraints(
                &stored,
                index_name,
                "DROP INDEX",
            )?;
            let index = find_index(&stored, index_name);
            let is_pk = check_is_drop_primary_key(index_name, index.as_ref(), &stored)?;
            // The context asks for a primary key only outside restricted SQL.
            if is_pk && self.context.metabuild_context().primary_key_required() {
                return Err(tidb_infoschema::infoschema_errors::ERR_TABLE_WITHOUT_PRIMARY_KEY
                    .gen_with_stack_by_args(&[])
                    .into());
            }
            let Some(index) = index else {
                let error = tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY
                    .gen_with_stack(format!("index {index_name} doesn't exist"));
                if if_exists {
                    self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
                    return Ok(());
                }
                return Err(error.into());
            };
            super::materialized_view::check_index_operation_materialized_view_constraints(
                &stored,
                "DROP INDEX",
                false,
            )?;
            let catalog = self.info_schema()?;
            let index = index.read();
            if self.bctx.is_none() {
                super::materialized_view::check_base_table_dependent_mview_min_max_index_constraints(
                    self.context,
                    &catalog,
                    ident.schema.original(),
                    &stored,
                    index_name,
                    "DROP INDEX",
                )?;
                crate::foreign_key_build::check_index_needed_in_foreign_key(
                    &catalog,
                    ident.schema.original(),
                    &stored,
                    &index,
                    None,
                )?;
            }
            let action = if is_pk {
                ActionType::ACTION_DROP_PRIMARY_KEY
            } else {
                ActionType::ACTION_DROP_INDEX
            };
            let mut job = self.table_job(action, &schema, &stored);
            job.schema_state = index.state;
            job
        };
        let arg = tidb_model::IndexArg {
            index_name: CiString::new(index_name),
            if_exist: if_exists,
            ..tidb_model::IndexArg::default()
        };
        self.submit_or_collect(job, modify_index_args(arg, tidb_model::IndexOp::DROP_INDEX))
    }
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
    let stored = check_table_exist_and_cancel_non_exist_job(txn, active.job.schema_id, active)?;
    let args = job_args(active, tidb_model::get_drop_index_args)?;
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
        // Go `checkIndexNeededInForeignKeyInOwner`. The atomic commit batch
        // applies earlier DROP FOREIGN KEY clauses, so a sub-job checks the
        // supporting index when its drop starts, skipping cancellation.
        let checks = active.job.multi_schema_info.as_ref().is_none_or(|info| {
            active.job.is_rollingback() || (!info.read().revertible && !active.job.is_cancelling())
        });
        if checks {
            crate::foreign_key_build::check_index_needed_in_foreign_key(catalog, &schema, &stored, &found, None)
                .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
        }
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
) -> Result<(super::DdlWrite, Vec<i64>), DdlPlanError> {
    let index_ids: Vec<i64> = indexes.iter().map(|index| index.read().id).collect();
    for index in indexes {
        let index = index.read().clone_like_go();
        drop_index_column_flag(info, &index);
        remove_dependent_hidden_columns(info, &index);
        remove_index_info(info, index.id);
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockExceedErrorLimit").is_some_and(|val| val.bool()) {
        panic!("panic test in cancelling add index");
    }
    let write = update_version_and_table_info(txn, active, info, true)?;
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
    let mut info = stored.clone_like_go();
    let indexes: Vec<GoShared<IndexInfo>> = indexes
        .iter()
        .filter_map(|index| find_index(&info, index.read().name.original()))
        .collect();
    let original_state = indexes[0].read().state;
    // Go: a multi-schema sub-job stops at its revertible point first.
    if !active.job.is_rollingback() && active.job.is_revertible_sub_job() {
        active.job.mark_non_revertible();
        active.job.schema_state = original_state;
        let write = update_version_and_table_info(txn, active, &mut info, false)?;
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
                    schema_state_arg(state),
                ]),
            ))
        }
    };
    if next != SchemaState::NONE {
        for index in &indexes {
            index.write().state = next;
        }
        active.job.schema_state = next;
        let write = update_version_and_table_info(txn, active, &mut info, true)?;
        return Ok(action_step(write));
    }
    // Delete-reorganization -> absent.
    let first = indexes[0].read().clone_like_go();
    let (write, index_ids) = drop_index_infos(txn, active, &mut info, &indexes)?;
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
            args.partition_ids = get_partition_ids(&stored).into();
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
