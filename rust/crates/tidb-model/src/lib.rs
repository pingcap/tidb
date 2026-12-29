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

//! `pkg/meta/model`: TiDB schema/table metadata types.
//!
//! This remains a Go-package seed. Individual modules are not independent
//! whole-package completion claims.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod action_trait;
pub mod affinity_table_group;
pub mod action_type;
pub mod bdr;
pub mod column;
pub mod db;
pub mod engine_attribute;
pub mod flags;
pub mod generated_expr;
pub mod go_any;
pub use tidb_goruntime::go_duration;
pub mod go_runtime;
pub mod history;
pub mod index;
pub mod job;
pub mod job_args;
mod job_args_json;
pub mod job_enums;
mod job_json;
pub mod masking_policy;
pub mod partition;
pub mod placement;
pub mod reorg;
pub mod resource_group;
pub mod schema_diff;
pub mod schema_state;
pub mod serde_helpers;
mod serde_shared_slices;
mod setting_builder;
pub mod table;
pub mod table_info;
mod table_info_holder;
pub mod table_mode;

pub use action_type::{ActionType, ACTION_MAP};
pub use bdr::{
    ts_convert_2_time, ActionBDRMap, BDRActionMap, DDLBDRType, ACTION_BDR_MAP, BDR_ACTION_MAP,
};
pub use column::{
    gen_removing_obj_name, gen_unique_changing_column_name, ChangeStateInfo, ColumnInfo,
};
pub use db::{less_db_info, DBInfo};
pub use engine_attribute::{
    build_storage_class_string, parse_engine_attribute_from_string, EngineAttribute,
    StorageClassDef, StorageClassTransitRule,
};
pub use go_any::{
    ColumnDefaultValue, GoAny, GoAnyArray, GoAnyBytes, GoAnyJsonError, GoAnyJsonErrorKind,
    GoAnyMap, GoAnyPointer, GoAnySlice, GoAnyStruct, GoAnyValue, GoAnyView, GoDefinedString,
    GoEqualityProjection, GoJsonContext, GoJsonProjection, GoJsonReference,
    GoJsonReferenceIdentity, GoJsonValue, GoTypeIdentity, GoTypeKind,
};
pub use go_runtime::{GoNullClonePolicy, GoPointerAny, GoShared, GoSharedPointerSlice, GoTime, GoTimeLocation};
use tidb_goruntime::go_runtime::GoSharedSlice;
pub use index::{
    field_type_to_inverted_index_info, find_index_by_columns,
    find_index_by_columns_for_foreign_key, find_index_info_by_id, gen_unique_changing_index_name,
    indexable_distance_metric_to_fn_name, indexable_fn_name_to_distance_metric,
    is_index_prefix_covered, is_index_prefix_covered_for_foreign_key, ColumnarIndexType,
    FullTextIndexInfo, HypoIndexInfo, IndexColumn, IndexInfo, InvertedIndexInfo, RegionSplitPolicy,
    VectorIndexInfo, VEC_COSINE_DISTANCE_FN, VEC_L2_DISTANCE_FN,
};
pub use job::{
    AdminCommandOperator, HistoryInfo, InvolvingSchemaInfo,
    InvolvingSchemaInfoMode, Job, JobMeta, JobPauseReason, JobResumeReason, JobW, JobWarnings,
    MultiSchemaInfo, PersistedRawJson, ResolvedTimeZone, SubJob, TimeZoneLocation, TraceInfo,
};
pub use job_args::{
    fill_roll_back_args_for_add_column, fill_rollback_args_for_add_partition,
    get_add_check_constraint_args, get_add_foreign_key_args, get_alter_index_visibility_args,
    get_alter_sequence_args, get_alter_table_affinity_args, get_alter_table_affinity_policy_args, get_alter_table_attributes_args,
    get_alter_table_mode_args, get_alter_table_partition_args, get_alter_table_placement_args,
    get_alter_table_set_region_split_policy_args, get_alter_ttl_info_args,
    get_batch_create_table_args, get_check_constraint_args, get_create_schema_args,
    get_create_table_args, get_repair_table_args, get_drop_foreign_key_args, get_drop_index_args, get_drop_schema_args,
    get_drop_table_args, get_exchange_table_partition_args, get_finished_drop_schema_args,
    get_finished_drop_table_args, get_finished_modify_column_args, get_finished_modify_index_args,
    get_finished_table_partition_args, get_finished_truncate_table_args, get_lock_tables_args,
    get_modify_column_args, get_modify_index_args, get_modify_schema_args,
    get_modify_table_auto_id_cache_args, get_modify_table_charset_and_collate_args,
    get_modify_table_comment_args, get_modify_table_engine_attribute_args,
    get_masking_policy_args, get_placement_policy_args, get_rebase_auto_id_args, get_refresh_meta_args,
    get_rename_table_args, get_rename_tables_args, get_affinity_table_group_args, get_resource_group_args,
    get_set_default_value_args, get_set_tiflash_replica_args, get_shard_row_id_args,
    get_table_column_args, get_table_partition_args, get_truncate_table_args,
    get_update_tiflash_replica_status_args, index_arg_columnar_index_type,
    get_rename_tables_args_from_v_1, AddCheckConstraintArgs, AddForeignKeyArgs,
    AlterIndexVisibilityArgs, AlterSequenceArgs, AlterTTLInfoArgs, AlterTableAffinityArgs, AlterTableAffinityPolicyArgs,
    AlterTableAttributesArgs, AlterTableModeArgs, AlterTablePartitionArgs, AlterTablePlacementArgs,
    AlterTableSetRegionSplitPolicyArgs, BatchCreateTableArgs, CheckConstraintArgs,
    CreateSchemaArgs, CreateTableArgs, RepairTableArgs, DropForeignKeyArgs, DropSchemaArgs, DropTableArgs,
    EmptyArgs, ExchangeTablePartitionArgs, FinishedJobArgs, GoByteSlice, GoField, Ident, IndexArg,
    IndexArgSplitOpt, IndexOp, JobArgs, JobArgsValue, TiFlashReplicaSpec, LockTablesArgs,
    ModifyColumnArgs, ModifyIndexArgs, ModifySchemaArgs, ModifyTableAutoIDCacheArgs,
    ModifyTableCharsetAndCollateArgs, ModifyTableCommentArgs, ModifyTableEngineAttributeArgs,
    MaskingPolicyArgs, PlacementPolicyArgs, RebaseAutoIDArgs, RecoverArgs, RecoverSchemaInfo, RecoverTableInfo,
    AutoIdGroup, get_recover_args, get_flashback_cluster_args, FlashbackClusterArgs, KeyRange, PD_SCHEDULE_CLOSED, PD_SCHEDULE_CLOSING, PD_SCHEDULE_SAVED, RefreshMetaArgs, RenameTableArgs, RenameTablesArgs,
    AffinityTableGroupArgs, ResourceGroupArgs, SetDefaultValueArgs, SetTiFlashReplicaArgs, ShardRowIDArgs, TableColumnArgs,
    TableIDIndexID, TablePartitionArgs, TruncateTableArgs, UpdateTiFlashReplicaStatusArgs,
    get_alter_materialized_view_attributes_args, get_alter_materialized_view_log_purge_args,
    get_alter_materialized_view_refresh_args, get_create_materialized_view_args,
    get_create_materialized_view_log_args, AlterMaterializedViewAttributesArgs,
    AlterMaterializedViewLogPurgeArgs, AlterMaterializedViewRefreshArgs, CreateMaterializedViewArgs,
    CreateMaterializedViewLogArgs, MViewRefreshSource, RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
    get_refresh_materialized_view_complete_out_of_place_cutover_args,
};
pub use job_enums::{
    get_job_ver_in_use, modify_type_to_string, set_job_ver_in_use, str_to_job_state, JobState,
    JobVersion,
};
pub use masking_policy::{
    clone_masking_policy_info, MaskingPolicyAlterAction, MaskingPolicyInfo, MaskingPolicyStatus, MaskingPolicyType,
};
pub use partition::{PartitionDefinition, PartitionInfo, PartitionState, UpdateIndexInfo};
pub use placement::{PlacementSettings, PolicyInfo, PolicyRefInfo};
pub use reorg::{
    BackfillMeta, BackfillState, DDLReorgMeta, DDLReorgProcessDefaults, DDLWarningCountMap,
    DDLWarningMap, ReorgStage, ReorgType,
};
pub use affinity_table_group::{
    AffinityTableGroupInfo, DEF_AFFINITY_TABLE_GROUP_MEMBER_SLOTS, MAX_AFFINITY_TABLE_GROUP_IDS,
    MAX_AFFINITY_TABLE_GROUP_MEMBER_SLOTS, MAX_AFFINITY_TABLE_GROUP_PARTITIONS,
};
pub use resource_group::{
    ResourceGroupBackgroundSettings, ResourceGroupInfo, ResourceGroupRunawayAction,
    ResourceGroupRunawaySettings, ResourceGroupRunawayWatch, ResourceGroupSettings,
    ResourceGroupShared, DEFAULT_RESOURCE_GROUP_NAME,
};
pub use schema_diff::{AffectedOption, SchemaDiff};
pub use schema_state::SchemaState;
pub use table::{
    find_fk_info_by_name, get_idx_changing_field_type, new_table_affinity_info_with_level,
    time_unit_type_from_keyword, time_unit_type_keyword, SessionInfo, StatsLoadItem, TTLInfo,
    TableAffinityInfo, TableCacheStatusType, TableItemID, TableLockInfo, TableLockState,
    TableLockTpInfo, TableNameInfo, TempTableType, TiFlashReplicaInfo, ViewInfo,
    DEFAULT_TTL_JOB_INTERVAL, OLD_DEFAULT_TTL_JOB_INTERVAL, STARTER_DEFAULT_TTL_JOB_INTERVAL,
};
pub use table_info_holder::TableInfoHolder;
pub use table_info::{TableInfo, TABLE_INFO_VERSION5};
pub use table_mode::{AlterTableModeTarget, TableMode};
