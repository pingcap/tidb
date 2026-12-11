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

//! Go `pkg/meta/model/action_trait.go` (Go master 8288e4cd50): the
//! declarative per-action traits `Job.MayNeedReorg` and `Job.IsRollbackable`
//! read, with completeness guards in the tests.

use crate::action_type::ActionType;
use crate::job::Job;
use crate::schema_state::SchemaState;

/// Go `actionLifecycle`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ActionLifecycle {
    /// Go `actionLifecycleUnknown`: not registered.
    Unknown,
    /// Go `actionLifecycleActive`: an executable action DDL workers handle.
    Active,
    /// Go `actionLifecycleDeprecated`.
    Deprecated,
    /// Go `actionLifecycleReserved`.
    Reserved,
}

/// Go `reorgNeed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReorgNeed {
    /// Go `reorgUnset`.
    Unset,
    /// Go `reorgNever`.
    Never,
    /// Go `reorgAlways`.
    Always,
    /// Go `reorgByJobFlag`: the job's `NeedReorg`.
    ByJobFlag,
    /// Go `reorgSubJobs`: any sub-job's.
    SubJobs,
}

/// Go `actionTrait`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ActionTrait {
    pub(crate) lifecycle: ActionLifecycle,
    pub(crate) reorg: ReorgNeed,
    pub(crate) is_rollbackable: Option<fn(&Job) -> bool>,
}

const UNREGISTERED: ActionTrait = ActionTrait {
    lifecycle: ActionLifecycle::Unknown,
    reorg: ReorgNeed::Unset,
    is_rollbackable: None,
};

/// Go `activeActionTrait`.
const fn active_action_trait(reorg: ReorgNeed, is_rollbackable: fn(&Job) -> bool) -> ActionTrait {
    ActionTrait {
        lifecycle: ActionLifecycle::Active,
        reorg,
        is_rollbackable: Some(is_rollbackable),
    }
}

/// Go's `{lifecycle: ...}` entries of deprecated and reserved actions.
const fn inactive_action_trait(lifecycle: ActionLifecycle) -> ActionTrait {
    ActionTrait {
        lifecycle,
        reorg: ReorgNeed::Unset,
        is_rollbackable: None,
    }
}

/// Go `rollbackAlways`.
fn rollback_always(_: &Job) -> bool {
    true
}

/// Go `rollbackAtStateNone`.
fn rollback_at_state_none(job: &Job) -> bool {
    job.schema_state == SchemaState::NONE
}

/// Go `rollbackAtStatePublic`.
fn rollback_at_state_public(job: &Job) -> bool {
    job.schema_state == SchemaState::PUBLIC
}

/// Go `rollbackExceptPublic`.
fn rollback_except_public(job: &Job) -> bool {
    job.schema_state != SchemaState::PUBLIC
}

/// Go `rollbackDropIndex`: we can't cancel if the index is in
/// StateDeleteOnly, StateDeleteReorganization or StateWriteOnly, otherwise
/// record and index become inconsistent. ActionDropIndex and
/// ActionDropPrimaryKey share this rule and are non-rollbackable in
/// StateWriteOnly (expression indexes need hidden-column cleanup, and
/// primary-key WriteOnly rollback is not enabled).
fn rollback_drop_index(job: &Job) -> bool {
    !matches!(
        job.schema_state,
        SchemaState::DELETE_ONLY | SchemaState::DELETE_REORGANIZATION | SchemaState::WRITE_ONLY
    )
}

/// Go `rollbackAddTablePartition`.
fn rollback_add_table_partition(job: &Job) -> bool {
    matches!(
        job.schema_state,
        SchemaState::NONE | SchemaState::REPLICA_ONLY
    )
}

/// Go `rollbackTruncateTablePartition`.
fn rollback_truncate_table_partition(job: &Job) -> bool {
    matches!(
        job.schema_state,
        SchemaState::PUBLIC | SchemaState::WRITE_ONLY
    )
}

/// Go `rollbackMultiSchemaChange`.
fn rollback_multi_schema_change(job: &Job) -> bool {
    job.multi_schema_info
        .as_ref()
        .is_some_and(|info| info.read().revertible)
}

/// Go `rollbackFlashbackCluster`.
fn rollback_flashback_cluster(job: &Job) -> bool {
    !matches!(
        job.schema_state,
        SchemaState::WRITE_REORGANIZATION | SchemaState::WRITE_ONLY
    )
}

/// Go `rollbackCreateMaterializedView`.
fn rollback_create_materialized_view(job: &Job) -> bool {
    matches!(
        job.schema_state,
        SchemaState::NONE | SchemaState::WRITE_REORGANIZATION
    )
}

/// Go `actionTraits`.
pub(crate) static ACTION_TRAITS: [ActionTrait; 256] = build_action_traits();

const fn build_action_traits() -> [ActionTrait; 256] {
    let mut traits = [UNREGISTERED; 256];
    traits[ActionType::ACTION_CREATE_SCHEMA.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_SCHEMA.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_CREATE_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_ADD_COLUMN.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_COLUMN.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_ADD_INDEX.0 as usize] =
        active_action_trait(ReorgNeed::Always, rollback_always);
    traits[ActionType::ACTION_DROP_INDEX.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_drop_index);
    traits[ActionType::ACTION_ADD_FOREIGN_KEY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_DROP_FOREIGN_KEY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_TRUNCATE_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_MODIFY_COLUMN.0 as usize] =
        active_action_trait(ReorgNeed::ByJobFlag, rollback_except_public);
    traits[ActionType::ACTION_REBASE_AUTO_ID.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_RENAME_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_SET_DEFAULT_VALUE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_SHARD_ROW_ID.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_MODIFY_TABLE_COMMENT.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_RENAME_INDEX.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ADD_TABLE_PARTITION.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_add_table_partition);
    traits[ActionType::ACTION_DROP_TABLE_PARTITION.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_CREATE_VIEW.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_TRUNCATE_TABLE_PARTITION.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_truncate_table_partition);
    traits[ActionType::ACTION_DROP_VIEW.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_RECOVER_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_LOCK_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_UNLOCK_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_REPAIR_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_SET_TI_FLASH_REPLICA.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ADD_PRIMARY_KEY.0 as usize] =
        active_action_trait(ReorgNeed::Always, rollback_always);
    traits[ActionType::ACTION_DROP_PRIMARY_KEY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_drop_index);
    traits[ActionType::ACTION_CREATE_SEQUENCE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_SEQUENCE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_SEQUENCE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_ADD_COLUMNS.0 as usize] =
        inactive_action_trait(ActionLifecycle::Deprecated);
    traits[ActionType::ACTION_DROP_COLUMNS.0 as usize] =
        inactive_action_trait(ActionLifecycle::Deprecated);
    traits[ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_REBASE_AUTO_RANDOM_BASE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_INDEX_VISIBILITY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_EXCHANGE_TABLE_PARTITION.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ADD_CHECK_CONSTRAINT.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_CHECK_CONSTRAINT.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_ALTER_CHECK_CONSTRAINT.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::DEPRECATEDACTION_ALTER_TABLE_ALTER_PARTITION.0 as usize] =
        inactive_action_trait(ActionLifecycle::Deprecated);
    traits[ActionType::ACTION_RENAME_TABLES.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::DEPRECATEDACTION_DROP_INDEXES.0 as usize] =
        inactive_action_trait(ActionLifecycle::Deprecated);
    traits[ActionType::ACTION_ALTER_TABLE_ATTRIBUTES.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_CREATE_PLACEMENT_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_PLACEMENT_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_PLACEMENT_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_ALTER_TABLE_PLACEMENT.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_CACHE_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_STATS_OPTIONS.0 as usize] =
        inactive_action_trait(ActionLifecycle::Reserved);
    traits[ActionType::ACTION_ALTER_NO_CACHE_TABLE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_CREATE_TABLES.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_MULTI_SCHEMA_CHANGE.0 as usize] =
        active_action_trait(ReorgNeed::SubJobs, rollback_multi_schema_change);
    traits[ActionType::ACTION_FLASHBACK_CLUSTER.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_flashback_cluster);
    traits[ActionType::ACTION_RECOVER_SCHEMA.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_REORGANIZE_PARTITION.0 as usize] =
        active_action_trait(ReorgNeed::Always, rollback_except_public);
    traits[ActionType::ACTION_ALTER_TTLINFO.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TTLREMOVE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_CREATE_RESOURCE_GROUP.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_RESOURCE_GROUP.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_RESOURCE_GROUP.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_PARTITIONING.0 as usize] =
        active_action_trait(ReorgNeed::Always, rollback_except_public);
    traits[ActionType::ACTION_REMOVE_PARTITIONING.0 as usize] =
        active_action_trait(ReorgNeed::Always, rollback_except_public);
    traits[ActionType::ACTION_ADD_COLUMNAR_INDEX.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_MODE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_REFRESH_META.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_AFFINITY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_SOFT_DELETE_INFO.0 as usize] =
        inactive_action_trait(ActionLifecycle::Reserved);
    traits[ActionType::ACTION_MODIFY_SCHEMA_SOFT_DELETE_AND_ACTIVE_ACTIVE.0 as usize] =
        inactive_action_trait(ActionLifecycle::Reserved);
    traits[ActionType::ACTION_CREATE_MASKING_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_MASKING_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_MASKING_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_TABLE_SET_REGION_SPLIT_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_CREATE_MATERIALIZED_VIEW.0 as usize] =
        active_action_trait(ReorgNeed::Always, rollback_create_materialized_view);
    traits[ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_DROP_MATERIALIZED_VIEW.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_ALTER_MATERIALIZED_VIEW_REFRESH.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_MATERIALIZED_VIEW_LOG_PURGE.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_ALTER_MATERIALIZED_VIEW_ATTRIBUTES.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_none);
    traits[ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_at_state_public);
    traits[ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits[ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL.0 as usize] =
        active_action_trait(ReorgNeed::Never, rollback_always);
    traits
}

impl ActionType {
    /// Go `ActionType.IsActive`: whether this is an executable DDL action
    /// handled by DDL workers.
    #[must_use]
    pub fn is_active(self) -> bool {
        ACTION_TRAITS[usize::from(self.0)].lifecycle == ActionLifecycle::Active
    }
}

#[cfg(test)]
#[path = "action_trait_test.rs"]
mod tests;
