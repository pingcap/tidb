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

//! Go `ddl/action_spec.go`: what runs and what cancels a job of each action.
//! Its third column, `needGC`, is [`crate::ddl_delete_range::job_need_gc`].

use super::job_worker::JobContext;
use super::*;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// The `runStep` column of Go `buildActionSpecs`' table, for the job's action.
pub(super) fn run_step(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    ctx: &JobContext<'_>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let JobContext { catalog, start_ts, worker: sessions, .. } = *ctx;
    // A job of its own reads the latest outcome; a multi-schema change hands
    // each sub-job its own.
    let reorg_outcome = ctx.reorg_outcomes.last();
    match active.job.type_ {
        ActionType::ACTION_ADD_CHECK_CONSTRAINT => constraint::on_add_check_constraint(txn, active, start_ts),
        ActionType::ACTION_DROP_CHECK_CONSTRAINT => constraint::on_drop_check_constraint(txn, active, start_ts),
        ActionType::ACTION_ALTER_CHECK_CONSTRAINT => constraint::on_alter_check_constraint(txn, active, start_ts),
        ActionType::ACTION_CREATE_SCHEMA => schema::on_create_schema(txn, catalog, active),
        ActionType::ACTION_CREATE_TABLE => create_table::on_create_table(txn, catalog, active, start_ts),
        ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER => materialized_view::on_refresh_materialized_view_complete_out_of_place_cutover(txn, active, start_ts, sessions),
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW => materialized_view::on_create_materialized_view_shadow(txn, catalog, active, start_ts),
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG => materialized_view::on_create_materialized_view_log(txn, catalog, active, start_ts, sessions),
        ActionType::ACTION_ALTER_MATERIALIZED_VIEW_LOG_PURGE => materialized_view::on_alter_materialized_view_log_purge(txn, active, start_ts),
        ActionType::ACTION_ALTER_MATERIALIZED_VIEW_REFRESH => materialized_view::on_alter_materialized_view_refresh(txn, active, start_ts),
        ActionType::ACTION_ALTER_MATERIALIZED_VIEW_ATTRIBUTES => materialized_view::on_alter_materialized_view_attributes(txn, active, start_ts),
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW => materialized_view::on_create_materialized_view(txn, catalog, active, start_ts, reorg_outcome, sessions),
        ActionType::ACTION_CREATE_TABLES => create_table::on_create_tables(txn, catalog, active, start_ts),
        ActionType::ACTION_RECOVER_TABLE => recover_table::on_recover_table(txn, catalog, active, start_ts, sessions),
        ActionType::ACTION_RECOVER_SCHEMA => recover_table::on_recover_schema(txn, active, start_ts, sessions),
        ActionType::ACTION_FLASHBACK_CLUSTER => flashback_cluster::on_flashback_cluster(txn, catalog, active, sessions),
        ActionType::ACTION_CREATE_VIEW => create_table::on_create_view(txn, catalog, active, start_ts),
        ActionType::ACTION_CREATE_SEQUENCE => sequence::on_create_sequence(txn, catalog, active, start_ts),
        ActionType::ACTION_ALTER_SEQUENCE => sequence::on_alter_sequence(txn, active, start_ts),
        ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE
        | ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT => schema::on_modify_schema_charset_and_collate(txn, active),
        ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY => schema::on_modify_schema_read_only(txn, active, sessions),
        ActionType::ACTION_CREATE_PLACEMENT_POLICY => placement_policy::on_create_placement_policy(txn, catalog, active),
        ActionType::ACTION_ALTER_PLACEMENT_POLICY => placement_policy::on_alter_placement_policy(txn, catalog, active),
        ActionType::ACTION_DROP_PLACEMENT_POLICY => placement_policy::on_drop_placement_policy(txn, catalog, active),
        ActionType::ACTION_CREATE_RESOURCE_GROUP => resource_group::on_create_resource_group(txn, active),
        ActionType::ACTION_ALTER_RESOURCE_GROUP => resource_group::on_alter_resource_group(txn, catalog, active),
        ActionType::ACTION_DROP_RESOURCE_GROUP => resource_group::on_drop_resource_group(txn, catalog, active),
        ActionType::ACTION_CREATE_MASKING_POLICY => masking_policy::on_create_masking_policy(txn, catalog, active),
        ActionType::ACTION_ALTER_MASKING_POLICY => masking_policy::on_alter_masking_policy(txn, catalog, active),
        ActionType::ACTION_DROP_MASKING_POLICY => masking_policy::on_drop_masking_policy(txn, active),
        ActionType::ACTION_LOCK_TABLE => table_lock::on_lock_tables(txn, active, start_ts),
        ActionType::ACTION_UNLOCK_TABLE => table_lock::on_unlock_tables(txn, active, start_ts),
        ActionType::ACTION_ADD_TABLE_PARTITION => partition::on_add_table_partition(txn, active, start_ts),
        ActionType::ACTION_DROP_TABLE_PARTITION => partition::on_drop_table_partition(txn, active, start_ts, reorg_outcome),
        ActionType::ACTION_REORGANIZE_PARTITION
        | ActionType::ACTION_ALTER_TABLE_PARTITIONING
        | ActionType::ACTION_REMOVE_PARTITIONING => reorganize_partition::on_reorganize_partition(txn, catalog, active, start_ts, reorg_outcome),
        ActionType::ACTION_EXCHANGE_TABLE_PARTITION => exchange_partition::on_exchange_table_partition(txn, active, reorg_outcome),
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION => partition::on_truncate_table_partition(txn, active, start_ts, reorg_outcome),
        ActionType::ACTION_RENAME_TABLE | ActionType::ACTION_RENAME_TABLES => rename_table::on_rename_table(txn, catalog, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_MODE => table_mode::on_alter_table_mode(txn, active, start_ts),
        ActionType::ACTION_REFRESH_META => table_mode::on_refresh_meta(txn, active),
        ActionType::ACTION_REPAIR_TABLE => repair_table::on_repair_table(txn, active, start_ts),
        ActionType::ACTION_DROP_SCHEMA => schema::on_drop_schema(txn, catalog, active),
        ActionType::ACTION_DROP_TABLE
        | ActionType::ACTION_DROP_VIEW
        | ActionType::ACTION_DROP_SEQUENCE
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => table::on_drop_table_or_view(txn, catalog, active, start_ts),
        ActionType::ACTION_ADD_COLUMNAR_INDEX => add_index::on_create_columnar_index(txn, active, sessions, start_ts),
        ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY => add_index::on_create_index(txn, active, sessions, start_ts, reorg_outcome),
        ActionType::ACTION_DROP_INDEX | ActionType::ACTION_DROP_PRIMARY_KEY => drop_index::on_drop_index(txn, catalog, active, start_ts),
        ActionType::ACTION_TRUNCATE_TABLE => truncate::on_truncate_table(txn, catalog, active),
        ActionType::ACTION_ADD_COLUMN => add_column::on_add_column(txn, catalog, active, start_ts, sessions),
        ActionType::ACTION_DROP_COLUMN => drop_column::on_drop_column(txn, catalog, active, start_ts),
        ActionType::ACTION_MULTI_SCHEMA_CHANGE => multi_schema::on_multi_schema_change(txn, active, ctx),
        ActionType::ACTION_ADD_FOREIGN_KEY => foreign_key::on_create_foreign_key(txn, catalog, active, start_ts, reorg_outcome),
        ActionType::ACTION_MODIFY_COLUMN => modify_column::on_modify_column(txn, catalog, active, start_ts, reorg_outcome),
        ActionType::ACTION_REBASE_AUTO_ID => table::on_rebase_auto_increment_id_type(txn, active, start_ts),
        ActionType::ACTION_REBASE_AUTO_RANDOM_BASE => table::on_rebase_auto_random_type(txn, active, start_ts),
        ActionType::ACTION_SHARD_ROW_ID => table::on_shard_row_id(txn, active, start_ts),
        ActionType::ACTION_MODIFY_TABLE_COMMENT => table::on_modify_table_comment(txn, active, start_ts),
        ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE => table::on_modify_table_auto_id_cache(txn, active, start_ts),
        ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE => table::on_modify_table_charset_and_collate(txn, active, start_ts),
        ActionType::ACTION_SET_DEFAULT_VALUE => column::on_set_default_value(txn, active, start_ts),
        ActionType::ACTION_DROP_FOREIGN_KEY => foreign_key::on_drop_foreign_key(txn, active, start_ts),
        ActionType::ACTION_RENAME_INDEX => index::on_rename_index(txn, active, start_ts),
        ActionType::ACTION_ALTER_INDEX_VISIBILITY => index::on_alter_index_visibility(txn, catalog, active, start_ts),
        ActionType::ACTION_SET_TI_FLASH_REPLICA => table::on_set_table_flash_replica(txn, active, start_ts),
        ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS => table::on_update_ti_flash_replica_status(txn, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_ATTRIBUTES => table::on_alter_table_attributes(txn, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES => table::on_alter_table_partition_attributes(txn, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT => table::on_alter_table_partition_placement(txn, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_PLACEMENT => table::on_alter_table_placement(txn, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_AFFINITY => table::on_alter_table_affinity(txn, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY => table::on_alter_table_affinity_policy(txn, active, start_ts),
        ActionType::ACTION_ALTER_TABLE_SET_REGION_SPLIT_POLICY => table::on_alter_table_set_region_split_policy(txn, active, start_ts),
        ActionType::ACTION_ALTER_CACHE_TABLE => table::on_alter_cache_table(txn, active, start_ts),
        ActionType::ACTION_ALTER_NO_CACHE_TABLE => table::on_alter_no_cache_table(txn, active, start_ts),
        ActionType::ACTION_ALTER_TTLINFO => ttl::on_ttl_info_change(txn, active, start_ts),
        ActionType::ACTION_ALTER_TTLREMOVE => ttl::on_ttl_info_remove(txn, active, start_ts),
        ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE | ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL => engine_attribute::on_modify_table_engine_attribute(txn, active, start_ts),
        // Invalid job, cancel it.
        action => Err(cancel_ddl_job(
            active,
            tidb_dbterror::ERR_INVALID_DDL_JOB.generate(format!("invalid ddl job type: {action}")),
        )),
    }
}

/// Go `runCancelStep`: the `cancelStep` column of the table.
/// Conversion is its own step; an irreversible DROP resumes next time.
pub(super) fn run_cancel_step(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    ctx: &JobContext<'_>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let JobContext { catalog, start_ts, .. } = *ctx;
    match active.job.type_ {
        ActionType::ACTION_ADD_FOREIGN_KEY
        | ActionType::ACTION_REBASE_AUTO_ID
        | ActionType::ACTION_RENAME_TABLE
        | ActionType::ACTION_SHARD_ROW_ID
        | ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE
        | ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE
        | ActionType::ACTION_REPAIR_TABLE
        | ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE
        | ActionType::ACTION_ALTER_INDEX_VISIBILITY
        | ActionType::ACTION_RENAME_TABLES
        | ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT
        | ActionType::ACTION_RECOVER_SCHEMA
        | ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW => {
            rollingback::cancel_only_not_handled_job(active, SchemaState::NONE)
        }
        ActionType::ACTION_DROP_FOREIGN_KEY => rollingback::cancel_only_not_handled_job(active, SchemaState::PUBLIC),
        ActionType::ACTION_DROP_SCHEMA => rollingback::rollingback_drop_schema(txn, active),
        ActionType::ACTION_DROP_TABLE
        | ActionType::ACTION_DROP_VIEW
        | ActionType::ACTION_DROP_SEQUENCE
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => rollingback::rollingback_drop_table_or_view(txn, active),
        ActionType::ACTION_TRUNCATE_TABLE => rollingback::rollingback_truncate_table(txn, active),
        ActionType::ACTION_RENAME_INDEX => rollingback::rollingback_rename_index(txn, active),
        ActionType::ACTION_ADD_CHECK_CONSTRAINT => rollingback::rolling_back_add_constraint(txn, active, start_ts),
        ActionType::ACTION_DROP_CHECK_CONSTRAINT => rollingback::rolling_back_drop_constraint(txn, active),
        ActionType::ACTION_ALTER_CHECK_CONSTRAINT => rollingback::rolling_back_alter_constraint(txn, active, start_ts),
        // Go `rollingbackAddColumanrIndex`: before the reorganization state
        // `convertNotReorgAddIdxJob2RollbackJob`, in it `onCreateColumnarIndex`'s
        // cancelling branch -- both `convertAddIdxJob2RollbackJob` with
        // `ErrCancelledDDLJob`.
        ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY | ActionType::ACTION_ADD_COLUMNAR_INDEX => {
            add_index::rollingback_add_index(txn, active, start_ts)
        }
        ActionType::ACTION_DROP_INDEX | ActionType::ACTION_DROP_PRIMARY_KEY => {
            drop_index::rollingback_drop_index(catalog, txn, active)
        }
        ActionType::ACTION_ADD_COLUMN => add_column::rollingback_add_column(txn, active, start_ts),
        ActionType::ACTION_DROP_COLUMN => drop_column::rollingback_drop_column(catalog, txn, active),
        ActionType::ACTION_MODIFY_COLUMN => modify_column::rollingback_modify_column(txn, active),
        ActionType::ACTION_MULTI_SCHEMA_CHANGE => multi_schema::rolling_back_multi_schema_change(active),
        ActionType::ACTION_ADD_TABLE_PARTITION => partition::rollingback_add_table_partition(txn, active, start_ts),
        ActionType::ACTION_DROP_TABLE_PARTITION => partition::rollingback_drop_table_partition(txn, active),
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION => {
            partition::rollingback_truncate_table_partition(txn, active, start_ts)
        }
        ActionType::ACTION_EXCHANGE_TABLE_PARTITION => {
            exchange_partition::rollingback_exchange_table_partition(txn, active)
        }
        ActionType::ACTION_REORGANIZE_PARTITION
        | ActionType::ACTION_ALTER_TABLE_PARTITIONING
        | ActionType::ACTION_REMOVE_PARTITIONING => {
            reorganize_partition::on_rollback_reorganize_partition(txn, active, start_ts)
        }
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW => materialized_view::rollingback_create_materialized_view(active),
        ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY => schema::rollback_modify_schema_read_only(txn, active),
        // Go `cancelDirectly`.
        _ => Err(cancelled_ddl_job(active)),
    }
}
