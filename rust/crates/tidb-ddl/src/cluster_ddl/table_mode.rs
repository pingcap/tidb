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

//! `pkg/ddl/table_mode.go` and BR's `RefreshMeta`: the two internal jobs
//! IMPORT INTO and BR queue by ID. `executor.AlterTableMode` resolves the
//! table in the latest schema and queues `ActionAlterTableMode`, which the
//! owner's `onAlterTableMode` applies in one step; `executor.RefreshMeta`
//! queues `ActionRefreshMeta`, whose `onRefreshMeta` only publishes a schema
//! version so every node reloads the table from the store.

use super::add_index::{action_step, update_version_and_table_info};
use super::executor_alter::{Executor, ExecutorResult};
use super::*;
use crate::executor::ExecutorStore;

fn invalid_table_mode_set(
    current: tidb_model::TableMode,
    target: tidb_model::TableMode,
    table: &str,
) -> DdlPlanError {
    DdlPlanError::from(
        tidb_infoschema::infoschema_errors::ERR_INVALID_TABLE_MODE_SET.gen_with_stack_by_args(&[
            current.to_string().into(),
            target.to_string().into(),
            table.into(),
        ]),
    )
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.AlterTableMode`.
    pub(crate) fn alter_table_mode(
        &mut self,
        table_mode: tidb_model::TableMode,
        schema_id: i64,
        table_id: i64,
    ) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let schema = catalog.schema_by_id(schema_id).ok_or_else(|| {
            tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                .gen_with_stack_by_args(&[format!("SchemaID: {schema_id}").into()])
        })?;
        let schema_name = schema.read().name.clone();
        let table = catalog.table_info_by_id(table_id).ok_or_else(|| {
            tidb_infoschema::err_table_not_exists(schema_name.original(), &format!("TableID: {table_id}"))
        })?;
        let (table_name, current_mode) = {
            let table = table.read();
            (table.name.clone(), table.mode)
        };
        let built = tidb_ddl_jobsubmit::build_alter_table_mode_job(
            self.context.ddl_cdc_write_source(),
            self.context.ddl_sql_mode(),
            &tidb_model::AlterTableModeTarget {
                schema_id,
                schema_name,
                table_id,
                table_name,
                current_mode,
                target_mode: table_mode,
            },
        )
        .map_err(DdlPlanError::from)?;
        let Some((mut job, args)) = built else {
            return Ok(());
        };
        // Go `DoDDLJobWrapper` adds the session's trace info.
        job.trace_info = session_job(self.context, ActionType::ACTION_ALTER_TABLE_MODE).trace_info;
        self.do_ddl_job2(job, JobArgsValue::AlterTableMode(Some(args)))
    }

    /// Go `executor.RefreshMeta`.
    pub(crate) fn refresh_meta(
        &mut self,
        schema_id: i64,
        table_id: i64,
        involved_db: &str,
        involved_table: &str,
    ) -> ExecutorResult {
        let mut job = session_job(self.context, ActionType::ACTION_REFRESH_META);
        job.query = "skip".into();
        job.version = tidb_model::JobVersion::V2;
        job.schema_id = schema_id;
        job.table_id = table_id;
        job.schema_name = involved_db.into();
        job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
            database: involved_db.into(),
            table: involved_table.into(),
            ..tidb_model::InvolvingSchemaInfo::default()
        }]);
        let args = tidb_model::RefreshMetaArgs {
            schema_id: GoField::new(schema_id),
            table_id: GoField::new(table_id),
            involved_database: GoField::new(involved_db.into()),
            involved_table: GoField::new(involved_table.into()),
        };
        self.do_ddl_job2(job, JobArgsValue::RefreshMeta(Some(GoShared::new(args))))
    }
}

/// Go `onAlterTableMode`.
pub(super) fn on_alter_table_mode(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = tidb_model::get_alter_table_mode_args(&mut active.job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?
        .ok_or_else(|| DdlPlanError::Encode("alter table mode job has nil args".to_owned()))?;
    let target = args.read().table_mode.get();
    let mut info = checked_job_table(txn, active, false)?.read().clone();
    let schema_id = active.job.schema_id;
    match info.mode {
        tidb_model::TableMode::NORMAL
        | tidb_model::TableMode::IMPORT
        | tidb_model::TableMode::RESTORE => {
            if info.mode == target {
                active.job.state = JobState::DONE;
                return Ok(action_step(job_only_write(active.job.id, Vec::new())));
            }
            // Go `alterTableMode`: directly to the target mode.
            if !info.mode.can_transition_to(target) {
                return Err(cancel_ddl_job(
                    active,
                    invalid_table_mode_set(info.mode, target, info.name.original()),
                ));
            }
            info.mode = target;
            let write =
                update_version_and_table_info(txn, active, schema_id, &mut info, true, start_ts)?;
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::PUBLIC,
                write.schema_version,
                Some(GoShared::new(info.clone())),
            );
            Ok(action_step(write))
        }
        mode => Err(cancel_ddl_job(
            active,
            invalid_table_mode_set(mode, target, info.name.original()),
        )),
    }
}

/// Go `onRefreshMeta`.
pub(super) fn on_refresh_meta(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    tidb_model::get_refresh_meta_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?;
    let diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id: active.job.schema_id,
        table_id: active.job.table_id,
        ..SchemaDiff::default()
    };
    let write = schema_version_write(txn, active, diff, Vec::new())?;
    active.job.state = JobState::DONE;
    active.job.schema_state = SchemaState::PUBLIC;
    Ok(action_step(write))
}
