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

//! Resource groups as Go runs them: the session's executor checks the
//! statement (`AddResourceGroup`, `AlterResourceGroup`, `DropResourceGroup`)
//! and queues a job; the owner's `onCreateResourceGroup`,
//! `onAlterResourceGroup` and `onDropResourceGroup` change the meta record
//! and tell the resource manager in the same step.

use super::add_index::action_step;
use super::table::job_args;
use super::*;

/// Go `executor.AddResourceGroup`: the job before `doDDLJob2`.
pub fn add_resource_group(
    group: &tidb_model::ResourceGroupInfo,
    context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    let mut info = group.clone();
    info.id = 0;
    info.state = SchemaState::NONE;
    resource_group_job(
        ActionType::ACTION_CREATE_RESOURCE_GROUP,
        info,
        0,
        false,
        context,
    )
}

/// Go `executor.AlterResourceGroup`: the job before `doDDLJob2`.
pub fn alter_resource_group(
    group: &tidb_model::ResourceGroupInfo,
    context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    resource_group_job(
        ActionType::ACTION_ALTER_RESOURCE_GROUP,
        group.clone(),
        group.id,
        true,
        context,
    )
}

/// Go `executor.DropResourceGroup`: the job before `doDDLJob2`.
pub fn drop_resource_group(
    group: &tidb_model::ResourceGroupInfo,
    context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    resource_group_job(
        ActionType::ACTION_DROP_RESOURCE_GROUP,
        tidb_model::ResourceGroupInfo {
            name: group.name.clone(),
            ..Default::default()
        },
        group.id,
        true,
        context,
    )
}

/// Go `executor`'s shared resource-group job fields.
fn resource_group_job(
    action: ActionType,
    group: tidb_model::ResourceGroupInfo,
    schema_id: i64,
    id_allocated: bool,
    job_context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    let mut job = session_job(job_context, action);
    job.schema_id = schema_id;
    job.schema_name = group.name.lowercase().to_owned().into();
    job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
        resource_group: group.name.lowercase().to_owned().into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }]);
    let args = tidb_model::ResourceGroupArgs {
        resource_group_info: GoField::new(Some(GoShared::new(group))),
    };
    crate::JobWrapper {
        job,
        args: JobArgsValue::ResourceGroup(Some(GoShared::new(args))),
        id_allocated,
    }
}

fn group_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<tidb_model::ResourceGroupInfo, DdlPlanError> {
    let args = job_args(active, tidb_model::get_resource_group_args)?;
    let info = args.read().resource_group_info.get();
    info.map(|info| info.read().clone()).ok_or_else(|| {
        cancel_ddl_job(
            active,
            DdlPlanError::Encode("resource group job has no group".to_owned()),
        )
    })
}

/// Go `checkResourceGroupExist`.
fn stored_group<'a>(
    catalog: &'a SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    group_id: i64,
) -> Result<&'a tidb_model::ResourceGroupInfo, DdlPlanError> {
    stored_resource_group(catalog, group_id).map_err(|error| cancel_ddl_job(active, error))
}

/// One step publishing a group change (`write`, through the step's
/// mutator) under a new version (`updateSchemaVersion`).
fn group_step(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    write: impl FnOnce(&JobMeta<'_, '_>) -> tidb_meta::Result<()>,
    update: ResourceGroupUpdate,
    finished_state: SchemaState,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut write = super::placement_policy::versioned_object_write(txn, active, write)?;
    active
        .job
        .finish_db_job(JobState::DONE, finished_state, write.schema_version, None);
    write.resource_group_update = Some(update);
    Ok(action_step(write))
}

/// Go `resourcegroup.NewGroupFromOptions` in a job step: settings that do
/// not convert cancel the job.
fn job_group_proto(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    group: &tidb_model::ResourceGroupInfo,
) -> Result<tidb_proto::resource_manager::ResourceGroup, DdlPlanError> {
    resource_group_proto(group).map_err(|error| {
        tidb_ddl_logutil::ddl_logger()
            .warn("convert to resource group failed", &[tidb_logutil::zap_error(error.to_string())]);
        cancel_ddl_job(active, error)
    })
}

/// Go `onCreateResourceGroup`.
pub(super) fn on_create_resource_group(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut group = group_args(active)?;
    let proto = job_group_proto(active, &group)?;
    group.state = SchemaState::PUBLIC;
    active.job.schema_id = group.id;
    group_step(
        txn,
        active,
        |meta| meta.add_resource_group(&group),
        ResourceGroupUpdate::Add(Box::new(proto)),
        SchemaState::PUBLIC,
    )
}

/// Go `onAlterResourceGroup`.
pub(super) fn on_alter_resource_group(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let altered = group_args(active)?;
    let proto = job_group_proto(active, &altered)?;
    let mut group = stored_group(catalog, active, altered.id)?.clone();
    group.settings = altered.settings;
    group_step(
        txn,
        active,
        |meta| meta.update_resource_group(&group),
        ResourceGroupUpdate::Modify(Box::new(proto)),
        SchemaState::PUBLIC,
    )
}

/// Go `onDropResourceGroup`: public -> none in one step.
pub(super) fn on_drop_resource_group(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let group_id = active.job.schema_id;
    let group = stored_group(catalog, active, group_id)?.clone();
    if group.state != SchemaState::PUBLIC {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("resource_group"),
                schema_state_arg(group.state),
            ]),
        ));
    }
    group_step(
        txn,
        active,
        |meta| meta.drop_resource_group(group.id),
        ResourceGroupUpdate::Delete(group.name.lowercase().to_owned()),
        SchemaState::NONE,
    )
}

impl ResourceGroupUpdate {
    /// The group PD should hold after the write, `None` after a drop.
    #[must_use]
    pub fn desired(&self) -> Option<&tidb_proto::resource_manager::ResourceGroup> {
        match self {
            Self::Add(group) | Self::Modify(group) => Some(group),
            Self::Delete(_) => None,
        }
    }
}

/// Go `resourcegroup.NewGroupFromOptions(groupInfo.Name.L, settings)`: the
/// group as the resource manager takes it, refusing invalid settings.
fn resource_group_proto(
    group: &tidb_model::ResourceGroupInfo,
) -> Result<tidb_proto::resource_manager::ResourceGroup, DdlPlanError> {
    tidb_ddl_resourcegroup::new_group_from_options(
        group.name.lowercase(),
        group.settings.as_deref(),
    )
    .map_err(|error| {
        DdlPlanError::Admission(tidb_terror::MysqlError::unknown(
            error.to_string(),
        ))
    })
}

/// Go `checkResourceGroupExist`: the stored group of the job's ID.
fn stored_resource_group(
    catalog: &SessionExtendedInfoSchema,
    group_id: i64,
) -> Result<&tidb_model::ResourceGroupInfo, DdlPlanError> {
    catalog
        .resource_groups()
        .find(|group| group.id == group_id)
        .ok_or_else(|| {
            coded_refusal(
                &tidb_infoschema::infoschema_errors::ERR_RESOURCE_GROUP_NOT_EXISTS,
                format!("Unknown resource group '(Group ID {group_id})'"),
            )
        })
}
