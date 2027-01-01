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

//! Go `pkg/ddl/affinity_table_group.go`: the executor checks CREATE and DROP
//! AFFINITY TABLE GROUP and queues their jobs; the owner creates the group's
//! affinity groups in PD before the group becomes visible, and deletes them
//! while it is delete-only.

use std::collections::BTreeMap;

use tidb_ddl_label::LabelCodec;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use tidb_domain_affinity::{AffinityGroupKeyRange, AffinityGroups, PdHttpError};
use tidb_infoschema::infoschema_errors::{ERR_AFFINITY_TABLE_GROUP_EXISTS, ERR_AFFINITY_TABLE_GROUP_NOT_EXISTS};
use tidb_model::{AffinityTableGroupArgs, AffinityTableGroupInfo};

use super::add_index::action_step;
use super::executor_alter::{StatementRun, ExecutorError, ExecutorResult};
use super::placement_policy::versioned_object_write;
use super::table::job_args;
use super::*;
use crate::ddl_affinity::{affinity_group_id_prefix, build_affinity_group_id_range};
use crate::executor::ExecutorStore;

/// Go `affinityTableGroupBatchSize`: the number of PD affinity groups in a
/// request. PD writes this many groups with their label rules in one etcd
/// transaction, so a request succeeds or fails as a whole.
const AFFINITY_TABLE_GROUP_BATCH_SIZE: usize = 60;
/// Go `maxReportedAffinityGroupIDs`: limits the PD affinity group IDs in an
/// error.
const MAX_REPORTED_AFFINITY_GROUP_IDS: usize = 10;

impl<E: ExecutorStore> StatementRun<'_, E> {
    /// The `action` job on `group` (Go's `model.Job` literal).
    fn affinity_table_group_job(
        &mut self,
        action: ActionType,
        schema_id: i64,
        schema_state: SchemaState,
        group: AffinityTableGroupInfo,
    ) -> ExecutorResult {
        let mut job = session_job(self.context, action);
        job.schema_id = schema_id;
        job.schema_name = group.name.lowercase().into();
        job.schema_state = schema_state;
        job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
            affinity_table_group: group.name.lowercase().into(),
            ..tidb_model::InvolvingSchemaInfo::default()
        }]);
        let args = AffinityTableGroupArgs {
            group_info: GoField::new(Some(GoShared::new(group))),
        };
        self.do_ddl_job2(job, JobArgsValue::AffinityTableGroup(Some(GoShared::new(args))))
    }

    /// Go `executor.CreateAffinityTableGroup`.
    pub(crate) fn create_affinity_table_group(
        &mut self,
        stmt: &tidb_ast::CreateAffinityTableGroupStmt,
    ) -> ExecutorResult {
        let group = build_affinity_table_group_info(stmt)?;
        if !tidb_vardef::snapshot::current().enable_affinity_table_group().load(std::sync::atomic::Ordering::SeqCst) {
            return Err(unavailable(format!(
                "{} is OFF",
                tidb_vardef::tidb_vars::TIDB_ENABLE_AFFINITY_TABLE_GROUP
            )));
        }
        // A group in another state is being dropped. The job waits for that
        // DROP.
        let is = self.info_schema()?;
        if let Some(old) = is
            .affinity_table_group_by_name(&group.name)
            .filter(|old| old.state == SchemaState::PUBLIC)
        {
            if stmt.if_not_exists {
                self.append_affinity_table_group_exists_warning(&group, Some(old));
                return Ok(());
            }
            return Err(ERR_AFFINITY_TABLE_GROUP_EXISTS
                .gen_with_stack_by_args(&[group.name.original().into()])
                .into());
        }
        tidb_domain_infosync::check_affinity_table_group_supported()?;
        let current_id = tidb_ddl_jobsubmit::GlobalIdAllocator::load(self.snapshot()?)
            .map_err(DdlPlanError::from)?
            .current();
        // The job allocates two more IDs: its own and that of the group.
        tidb_ddl_jobsubmit::check_affinity_table_group_id_budget(current_id, 2, &group).map_err(DdlPlanError::from)?;
        // Probe PD with an ID in the format that the job uses, before
        // reserving IDs.
        let probe = affinity_table_group_ordinal_id(&self.store.store_keyspace(), 1, 0);
        if let Err(error) = tidb_domain_affinity::get_existing_groups(&[probe]) {
            return Err(unavailable(format!("failed to read affinity groups from PD: {error}")));
        }

        let result =
            self.affinity_table_group_job(ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP, 0, SchemaState::NONE, group.clone());
        match result {
            Err(ExecutorError::Job(error))
                if stmt.if_not_exists && error.identity == Some(ERR_AFFINITY_TABLE_GROUP_EXISTS.identity()) =>
            {
                let is = self.info_schema()?;
                self.append_affinity_table_group_exists_warning(&group, is.affinity_table_group_by_name(&group.name));
                Ok(())
            }
            result => result,
        }
    }

    /// Go `executor.DropAffinityTableGroup`.
    pub(crate) fn drop_affinity_table_group(
        &mut self,
        stmt: &tidb_ast::DropAffinityTableGroupStmt,
    ) -> ExecutorResult {
        let name = CiString::new(stmt.group_name.as_str());
        let is = self.info_schema()?;
        let Some(group) = is.affinity_table_group_by_name(&name) else {
            let error = ERR_AFFINITY_TABLE_GROUP_NOT_EXISTS.gen_with_stack_by_args(&[name.original().into()]);
            if !stmt.if_exists {
                return Err(error.into());
            }
            self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            return Ok(());
        };
        tidb_domain_infosync::check_affinity_table_group_supported()?;
        let result = self.affinity_table_group_job(
            ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP,
            group.id,
            SchemaState::PUBLIC,
            AffinityTableGroupInfo {
                id: group.id,
                name: group.name.clone(),
                ..AffinityTableGroupInfo::default()
            },
        );
        self.ignore_job_error(result, stmt.if_exists, &ERR_AFFINITY_TABLE_GROUP_NOT_EXISTS)
    }

    /// Go `appendAffinityTableGroupExistsWarning`: reports for IF NOT EXISTS
    /// that the group exists. It is a warning if the existing group has
    /// another definition. `existing` is `None` if it cannot be read.
    fn append_affinity_table_group_exists_warning(
        &self,
        group: &AffinityTableGroupInfo,
        existing: Option<&AffinityTableGroupInfo>,
    ) {
        let differs = |existing: &&AffinityTableGroupInfo| {
            existing.partitions != group.partitions || existing.member_slots != group.member_slots
        };
        if let Some(existing) = existing.filter(differs) {
            self.context.append_sql_warn(tidb_context::SqlWarn::new(
                tidb_context::WarningLevel::Warning,
                tidb_context::WarnErr::Terror(ERR_AFFINITY_TABLE_GROUP_EXISTS.gen_with_stack(format!(
                    "Affinity table group '{}' already exists with PARTITIONS {} MEMBER_SLOTS = {}",
                    existing.name.original(),
                    existing.partitions,
                    existing.member_slots
                ))),
            ));
            return;
        }
        self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(
            ERR_AFFINITY_TABLE_GROUP_EXISTS.fast_gen_by_args(&[group.name.original().into()]),
        ));
    }
}

fn unavailable(reason: String) -> ExecutorError {
    tidb_dbterror::ERR_AFFINITY_TABLE_GROUP_UNAVAILABLE
        .gen_with_stack_by_args(&[reason.into()])
        .into()
}

/// Go `buildAffinityTableGroupInfo`.
fn build_affinity_table_group_info(
    stmt: &tidb_ast::CreateAffinityTableGroupStmt,
) -> Result<AffinityTableGroupInfo, DdlPlanError> {
    let invalid = |reason: String| {
        DdlPlanError::from(tidb_dbterror::ERR_INVALID_AFFINITY_TABLE_GROUP.gen_with_stack_by_args(&[reason.into()]))
    };
    if stmt.group_name.is_empty() {
        return Err(invalid("the group name is empty".to_owned()));
    }
    // The statement cannot be restored as a TiDB special comment with such a
    // name.
    if stmt.group_name.contains("*/") {
        return Err(invalid("the group name contains '*/'".to_owned()));
    }
    tidb_ddl_build::check_too_long_identifier(&stmt.group_name).map_err(DdlPlanError::from_mysql_error)?;
    let max_partitions = tidb_model::MAX_AFFINITY_TABLE_GROUP_PARTITIONS;
    let partitions = i64::try_from(stmt.partitions)
        .ok()
        .filter(|partitions| (1..=max_partitions).contains(partitions))
        .ok_or_else(|| invalid(format!("PARTITIONS must be between 1 and {max_partitions}")))?;
    let max_member_slots = tidb_model::MAX_AFFINITY_TABLE_GROUP_MEMBER_SLOTS;
    let member_slots = match stmt.member_slots {
        None => tidb_model::DEF_AFFINITY_TABLE_GROUP_MEMBER_SLOTS,
        Some(member_slots) => i64::try_from(member_slots)
            .ok()
            .filter(|member_slots| (1..=max_member_slots).contains(member_slots))
            .ok_or_else(|| invalid(format!("MEMBER_SLOTS must be between 1 and {max_member_slots}")))?,
    };
    if partitions * member_slots > tidb_model::MAX_AFFINITY_TABLE_GROUP_IDS {
        return Err(invalid(format!(
            "PARTITIONS * MEMBER_SLOTS must not exceed {}",
            tidb_model::MAX_AFFINITY_TABLE_GROUP_IDS
        )));
    }
    Ok(AffinityTableGroupInfo {
        name: CiString::new(stmt.group_name.as_str()),
        partitions,
        member_slots,
        ..AffinityTableGroupInfo::default()
    })
}

/// Go `affinityTableGroupOrdinalID`: the PD affinity group ID of a partition
/// ordinal. Classic format: `_tidb_tg_{groupID}_i{ordinal}`; NextGen format:
/// `_tidb_ks{keyspaceID}_tg_{groupID}_i{ordinal}`.
fn affinity_table_group_ordinal_id(codec: &dyn LabelCodec, group_id: i64, ordinal: i64) -> String {
    format!("{}tg_{group_id}_i{ordinal}", affinity_group_id_prefix(codec))
}

/// Go `pdAffinityTableGroup`: the state that PD should have for an affinity
/// table group.
struct PdAffinityTableGroup {
    /// In the order of partition ordinals.
    ids: Vec<String>,
    ranges: BTreeMap<String, AffinityGroupKeyRange>,
}

/// What Go `pdAffinityTableGroup.compare` answers.
struct Compared {
    /// PD has the group with the expected key range.
    matched: Vec<String>,
    /// PD does not have the group.
    missing: Vec<String>,
    /// PD has another range for the group's ID.
    conflicting: Vec<String>,
}

/// Why Go `pdAffinityTableGroup.ensure` failed.
enum EnsureError {
    /// `ErrAffinityTableGroupInconsistent`.
    Inconsistent(DdlPlanError),
    /// A request failed, or its effect does not show.
    Pd(PdHttpError),
}

impl From<PdHttpError> for EnsureError {
    fn from(error: PdHttpError) -> Self {
        Self::Pd(error)
    }
}

impl PdAffinityTableGroup {
    /// Go `newPDAffinityTableGroup`.
    fn new(codec: &dyn LabelCodec, group: &AffinityTableGroupInfo) -> Self {
        let ids: Vec<String> = (0..group.partitions)
            .map(|ordinal| affinity_table_group_ordinal_id(codec, group.id, ordinal))
            .collect();
        let ranges = ids
            .iter()
            .zip(0..)
            .map(|(id, ordinal)| {
                let (start, end) = group.ordinal_range(ordinal);
                (id.clone(), build_affinity_group_id_range(codec, start, end))
            })
            .collect();
        Self { ids, ranges }
    }

    /// Go `compare`: reads the affinity groups in PD.
    fn compare(&self) -> Result<Compared, PdHttpError> {
        let mut compared = Compared { matched: Vec::new(), missing: Vec::new(), conflicting: Vec::new() };
        for batch in self.ids.chunks(AFFINITY_TABLE_GROUP_BATCH_SIZE) {
            let states = tidb_domain_affinity::get_existing_groups(batch)?;
            let ranges = tidb_domain_affinity::get_group_ranges(batch)?;
            for id in batch {
                let part = match ranges.get(id) {
                    None => &mut compared.missing,
                    Some(Some(actual)) if actual.is_empty() => &mut compared.missing,
                    Some(actual) if actual.as_deref() != Some(std::slice::from_ref(&self.ranges[id])) => {
                        &mut compared.conflicting
                    }
                    Some(_) if !states.contains_key(id) => &mut compared.missing,
                    Some(_) => &mut compared.matched,
                };
                part.push(id.clone());
            }
        }
        Ok(compared)
    }

    /// Go `ensure`: creates the missing affinity groups. PD skips a group
    /// whose ID exists without checking its range, so it reads the groups
    /// back.
    fn ensure(&self) -> Result<(), EnsureError> {
        let mut compared = self.compare()?;
        if compared.conflicting.is_empty() && !compared.missing.is_empty() {
            for batch in compared.missing.chunks(AFFINITY_TABLE_GROUP_BATCH_SIZE) {
                let groups: AffinityGroups =
                    batch.iter().map(|id| (id.clone(), vec![self.ranges[id].clone()])).collect();
                tidb_domain_affinity::create_groups_if_not_exists(&groups)?;
            }
            compared = self.compare()?;
        }
        if !compared.conflicting.is_empty() {
            return Err(EnsureError::Inconsistent(inconsistent(format!(
                "affinity groups with other key ranges exist: {}",
                summarize_affinity_group_ids(&compared.conflicting)
            ))));
        }
        if !compared.missing.is_empty() {
            return Err(EnsureError::Pd(PdHttpError::Message(format!(
                "affinity groups are still missing in PD after creation: {}",
                summarize_affinity_group_ids(&compared.missing)
            ))));
        }
        Ok(())
    }
}

fn inconsistent(reason: String) -> DdlPlanError {
    tidb_dbterror::ERR_AFFINITY_TABLE_GROUP_INCONSISTENT
        .gen_with_stack_by_args(&[reason.into()])
        .into()
}

/// Go `summarizeAffinityGroupIDs`.
fn summarize_affinity_group_ids(ids: &[String]) -> String {
    match ids.split_at_checked(MAX_REPORTED_AFFINITY_GROUP_IDS) {
        Some((reported, rest)) if !rest.is_empty() => {
            format!("{} and {} more", reported.join(", "), rest.len())
        }
        _ => ids.join(", "),
    }
}

/// The group in an affinity table group job's arguments; Go cancels a job
/// whose arguments do not decode.
fn job_group(active: &mut ActiveDdlJob) -> Result<GoShared<AffinityTableGroupInfo>, DdlPlanError> {
    let group = job_args(active, tidb_model::get_affinity_table_group_args)?.read().group_info.get();
    Ok(group.expect("nil AffinityTableGroupArgs.GroupInfo"))
}

/// Go `infosync.CheckAffinityTableGroupSupported` in a job step: the job moves
/// to `state` when a node lacks the support.
fn check_supported_or(active: &mut ActiveDdlJob, state: JobState) -> Result<(), DdlPlanError> {
    tidb_domain_infosync::check_affinity_table_group_supported().map_err(|error| {
        if error.identity == Some(tidb_dbterror::ERR_AFFINITY_TABLE_GROUP_UNAVAILABLE.identity()) {
            active.job.state = state;
        }
        DdlPlanError::from_mysql_error(error)
    })
}

/// Go `onCreateAffinityTableGroup`: creates the affinity groups in PD before
/// the group becomes visible. The step can be repeated after a failure or an
/// owner change.
pub(super) fn on_create_affinity_table_group(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let group = job_group(active)?;
    let pd_group = PdAffinityTableGroup::new(txn.keyspace(), &group.read());
    if active.job.is_rollingback() {
        return rollback_create_affinity_table_group(active, &pd_group);
    }

    check_supported_or(active, JobState::ROLLINGBACK)?;
    let groups = {
        let meta = txn.meta();
        meta.list_affinity_table_groups().map_err(|error| job_meta_error(&meta, error))?
    };
    let name = group.read().name.clone();
    if groups.iter().any(|other| other.name.lowercase() == name.lowercase()) {
        // Jobs of the same name run one by one, so this job has not written
        // PD.
        return Err(cancel_ddl_job(
            active,
            ERR_AFFINITY_TABLE_GROUP_EXISTS.gen_with_stack_by_args(&[name.original().into()]),
        ));
    }

    pd_group.ensure().map_err(|error| match error {
        EnsureError::Inconsistent(error) => {
            active.job.state = JobState::ROLLINGBACK;
            error
        }
        EnsureError::Pd(error) if !tidb_domain_affinity::is_retryable_group_error(&error) => {
            active.job.state = JobState::ROLLINGBACK;
            inconsistent(format!("PD rejected the request: {error}"))
        }
        EnsureError::Pd(error) => pd_step_error(None, error.to_string()),
    })?;

    group.write().state = SchemaState::PUBLIC;
    let created = group.read().clone();
    active.job.schema_id = created.id;
    let write = versioned_object_write(txn, active, |meta| meta.create_affinity_table_group(&created))?;
    active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, write.schema_version, None);
    Ok(action_step(write))
}

/// Go `rollingbackCreateAffinityTableGroup`: leaves the PD cleanup to the next
/// step, as a cancelled job does not run again.
pub(super) fn rollingback_create_affinity_table_group(
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // A rolling back job writes its args back, so they must be decoded.
    job_args(active, tidb_model::get_affinity_table_group_args)?;
    active.job.state = JobState::ROLLINGBACK;
    Err(cancelled_ddl_job_error())
}

/// Go `rollbackCreateAffinityTableGroup`: deletes the affinity groups that the
/// job created, which are those with both the expected IDs and key ranges.
fn rollback_create_affinity_table_group(
    active: &mut ActiveDdlJob,
    pd_group: &PdAffinityTableGroup,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let deleted = pd_group
        .compare()
        .and_then(|compared| tidb_domain_affinity::delete_groups_with_retry(&compared.matched));
    if let Err(error) = deleted {
        let retryable = tidb_domain_affinity::is_retryable_group_error(&error);
        tidb_ddl_logutil::ddl_logger().warn(
            "failed to delete affinity groups while rolling back an affinity table group",
            &[
                tidb_log::Field::new("jobID", tidb_log::Value::I64(active.job.id)),
                tidb_log::Field::new("retryable", tidb_log::Value::Bool(retryable)),
                tidb_logutil::zap_error(&error),
            ],
        );
        if retryable {
            // The job records the returned error as its result. Keep the one
            // that started the rollback.
            return Err(match &active.job.error {
                Some(error) => error.read().clone().into(),
                None => pd_step_error(None, error.to_string()),
            });
        }
    }
    active.job.state = JobState::ROLLBACK_DONE;
    active.job.schema_state = SchemaState::NONE;
    Ok(super::job_control_step(&active.job))
}

/// Go `onDropAffinityTableGroup`: only moves forward after the group is
/// delete-only.
pub(super) fn on_drop_affinity_table_group(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let stored = {
        let meta = txn.meta();
        meta.affinity_table_group(active.job.schema_id).map_err(|error| job_meta_error(&meta, error))?
    };
    let Some(mut group) = stored else {
        let error = ERR_AFFINITY_TABLE_GROUP_NOT_EXISTS.gen_with_stack_by_args(&[active.job.schema_name.to_string().into()]);
        return Err(cancel_ddl_job(active, error));
    };
    match group.state {
        SchemaState::PUBLIC => {
            check_supported_or(active, JobState::CANCELLED)?;
            group.state = SchemaState::DELETE_ONLY;
            {
                let meta = txn.meta();
                meta.update_affinity_table_group(&group).map_err(|error| job_meta_error(&meta, error))?;
            }
            active.job.schema_state = SchemaState::DELETE_ONLY;
            Ok(action_step(update_schema_version(txn, active, &[])?))
        }
        SchemaState::DELETE_ONLY => {
            // The IDs contain the unique group ID, so delete them whatever
            // ranges they have.
            let ids = PdAffinityTableGroup::new(txn.keyspace(), &group).ids;
            let pd_error = |error: PdHttpError| pd_step_error(None, error.to_string());
            tidb_domain_affinity::delete_groups_with_retry(&ids).map_err(pd_error)?;
            // The deletion also succeeds if PD has no affinity API, so read
            // back.
            let remaining = tidb_domain_affinity::get_existing_groups(&ids).map_err(pd_error)?;
            if !remaining.is_empty() {
                return Err(DdlPlanError::plain_refusal(format!(
                    "{} affinity groups of affinity table group {} remain in PD after deletion",
                    remaining.len(),
                    group.id
                )));
            }
            let write = versioned_object_write(txn, active, |meta| meta.drop_affinity_table_group(group.id))?;
            active.job.finish_db_job(JobState::DONE, SchemaState::NONE, write.schema_version, None);
            Ok(action_step(write))
        }
        state => Err(tidb_dbterror::ERR_INVALID_DDL_STATE
            .gen_with_stack_by_args(&["affinity table group".into(), schema_state_arg(state)])
            .into()),
    }
}
