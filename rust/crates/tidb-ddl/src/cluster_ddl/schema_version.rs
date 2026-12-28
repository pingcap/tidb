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

//! Go `ddl/schema_version.go`: a job's next schema version and its diff.

use super::partition::build_placement_affects;
use super::table::job_args;
use super::*;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// Go `SetSchemaDiffForCreateTables`.
fn set_schema_diff_for_create_tables(diff: &mut SchemaDiff, active: &mut ActiveDdlJob) -> Result<(), DdlPlanError> {
    let args = job_args(active, tidb_model::get_batch_create_table_args)?;
    let tables = args.read().tables.get();
    diff.affected_options = tables
        .iter_deref()
        .filter_map(|table| table.read().table_info.get().map(|info| info.read().id))
        .map(|table_id| table_of_schema(active.job.schema_id, table_id))
        .collect::<Vec<_>>()
        .into();
    Ok(())
}

/// The affected option of a table that keeps its schema and id.
fn table_of_schema(schema_id: i64, table_id: i64) -> AffectedOption {
    AffectedOption {
        schema_id,
        old_schema_id: schema_id,
        table_id,
        old_table_id: table_id,
    }
}

/// Go `SetSchemaDiffForTruncateTable`: truncate table has two table IDs.
fn set_schema_diff_for_truncate_table(diff: &mut SchemaDiff, txn: &JobTxn<'_>, job: &Job) -> Result<(), DdlPlanError> {
    let args = txn.job_args::<tidb_model::TruncateTableArgs>()?;
    let args = args.read();
    diff.table_id = args.new_table_id.get();
    diff.old_table_id = job.table_id;
    // The affected options update the placement rule cache.
    diff.affected_options = build_placement_affects(
        &args.old_part_ids_with_policy.get().snapshot(),
        &args.new_part_ids_with_policy.get().snapshot(),
    )
    .into();
    Ok(())
}

/// Go `SetSchemaDiffForCreateView`: `CREATE OR REPLACE VIEW` over a view has
/// two table IDs.
fn set_schema_diff_for_create_view(diff: &mut SchemaDiff, active: &mut ActiveDdlJob) -> Result<(), DdlPlanError> {
    let args = job_args(active, tidb_model::get_create_table_args)?;
    let args = args.read();
    let old_view_id = args.old_view_table_id.get();
    if old_view_id > 0 && args.on_exist_replace.get() {
        diff.old_table_id = old_view_id;
    }
    diff.table_id = super::create_table::args_table(&args)?.read().id;
    Ok(())
}

/// The old schema a rename's diff names: its finishing step pins the new one.
fn adjusted_old_schema_id(info: &tidb_model::RenameTableArgs) -> i64 {
    if info.old_schema_id_for_schema_diff > 0 {
        info.old_schema_id_for_schema_diff
    } else {
        info.old_schema_id
    }
}

/// Go `SetSchemaDiffForRenameTable`.
fn set_schema_diff_for_rename_table(diff: &mut SchemaDiff, txn: &JobTxn<'_>, job: &Job) -> Result<(), DdlPlanError> {
    let args = txn.job_args::<tidb_model::RenameTableArgs>()?;
    diff.old_schema_id = adjusted_old_schema_id(&args.read());
    diff.table_id = job.table_id;
    Ok(())
}

/// Go `SetSchemaDiffForRenameTables`. The first table is the diff's own and
/// no affected option (tidb#47064).
fn set_schema_diff_for_rename_tables(diff: &mut SchemaDiff, txn: &JobTxn<'_>) -> Result<(), DdlPlanError> {
    let args = txn.job_args::<tidb_model::RenameTablesArgs>()?;
    let infos = args.read().rename_table_infos.get();
    let mut options = infos.iter_deref().map(|info| {
        let info = info.read();
        AffectedOption {
            schema_id: info.new_schema_id,
            table_id: info.table_id,
            old_table_id: info.table_id,
            old_schema_id: adjusted_old_schema_id(&info),
        }
    });
    let first = options
        .next()
        .ok_or_else(|| DdlPlanError::Encode("RENAME TABLES job names no table".to_owned()))?;
    diff.table_id = first.table_id;
    diff.schema_id = first.schema_id;
    diff.old_schema_id = first.old_schema_id;
    diff.affected_options = options.collect::<Vec<_>>().into();
    Ok(())
}

/// Go `SetSchemaDiffForExchangeTablePartition`. The old table is the
/// original standalone one.
fn set_schema_diff_for_exchange_table_partition(
    diff: &mut SchemaDiff,
    active: &mut ActiveDdlJob,
    multi_infos: &[(i64, i64)],
) -> Result<(), DdlPlanError> {
    let args = job_args(active, tidb_model::get_exchange_table_partition_args)?;
    let args = args.read();
    let job = &active.job;
    diff.old_table_id = job.table_id;
    diff.old_schema_id = job.schema_id;
    // "This is needed for not crashing TiFlash!"
    let mut affected = AffectedOption {
        table_id: args.partitioned_table_id.get(),
        ..AffectedOption::default()
    };
    // When a rolling back job is done, its schema state is public too, and
    // the diff names the old standalone table as well.
    if job.state == JobState::ROLLBACK_DONE || job.schema_state != SchemaState::PUBLIC {
        // No change, just to refresh the standalone table with its new
        // `ExchangePartitionInfo`. Its own schema ID avoids an early rename
        // in TiFlash.
        diff.table_id = job.table_id;
        affected.schema_id = job.schema_id;
        // The old schema ID marks a partitioned table to reload.
        if !multi_infos.is_empty() {
            affected.old_schema_id = args.partitioned_table_schema_id.get();
        }
    } else {
        // Swap.
        diff.table_id = args.partition_id.get();
        affected.schema_id = args.partitioned_table_schema_id.get();
    }
    diff.affected_options = vec![affected].into();
    Ok(())
}

/// Go `SetSchemaDiffForTruncateTablePartition`.
fn set_schema_diff_for_truncate_table_partition(
    diff: &mut SchemaDiff,
    txn: &JobTxn<'_>,
    job: &Job,
) -> Result<(), DdlPlanError> {
    diff.table_id = job.table_id;
    let args = txn.job_args::<tidb_model::TruncateTableArgs>()?;
    let args = args.read();
    if args.should_update_affected_partitions.get() {
        diff.affected_options = build_placement_affects(
            &args.old_partition_ids.get().snapshot(),
            &args.new_partition_ids.get().snapshot(),
        )
        .into();
    }
    Ok(())
}

/// Go `SetSchemaDiffForDropTable`. The affected options update the placement
/// rule cache.
fn set_schema_diff_for_drop_table(diff: &mut SchemaDiff, txn: &JobTxn<'_>, job: &Job) -> Result<(), DdlPlanError> {
    diff.table_id = job.table_id;
    let args = txn.job_args::<tidb_model::DropTableArgs>()?;
    let args = args.read();
    diff.affected_options = build_placement_affects(&args.old_partition_ids, &args.old_partition_ids).into();
    Ok(())
}

/// Go `SetSchemaDiffForDropTablePartition`.
fn set_schema_diff_for_drop_table_partition(
    diff: &mut SchemaDiff,
    txn: &JobTxn<'_>,
    job: &Job,
) -> Result<(), DdlPlanError> {
    diff.table_id = job.table_id;
    let args = txn.job_args::<tidb_model::TablePartitionArgs>()?;
    let dropped = args.read().old_physical_table_ids.get().snapshot();
    diff.affected_options = build_placement_affects(&dropped, &dropped).into();
    Ok(())
}

/// Go `SetSchemaDiffForRecoverTable`.
fn set_schema_diff_for_recover_table(diff: &mut SchemaDiff, txn: &JobTxn<'_>, job: &Job) -> Result<(), DdlPlanError> {
    diff.table_id = job.table_id;
    let args = txn.job_args::<tidb_model::RecoverArgs>()?;
    let args = args.read();
    diff.affected_options = build_placement_affects(&args.affected_physical_ids, &args.affected_physical_ids).into();
    Ok(())
}

/// Go `SetSchemaDiffForReorganizePartition`.
fn set_schema_diff_for_reorganize_partition(
    diff: &mut SchemaDiff,
    txn: &JobTxn<'_>,
    job: &Job,
) -> Result<(), DdlPlanError> {
    diff.table_id = job.table_id;
    diff.affected_options = reorganized_partitions(&txn.job_args::<tidb_model::TablePartitionArgs>()?.read()).into();
    Ok(())
}

/// The dropped and the added partitions of a reorganization, the shorter
/// list filled up with 0; nothing before partitions were added.
fn reorganized_partitions(args: &tidb_model::TablePartitionArgs) -> Vec<AffectedOption> {
    let mut dropped = args.old_physical_table_ids.get().snapshot();
    let mut added = args.new_partition_ids.get().snapshot();
    if added.is_empty() {
        return Vec::new();
    }
    let max_parts = dropped.len().max(added.len());
    dropped.resize(max_parts, 0);
    added.resize(max_parts, 0);
    build_placement_affects(&dropped, &added)
}

/// Go `SetSchemaDiffForPartitionModify`.
fn set_schema_diff_for_partition_modify(
    diff: &mut SchemaDiff,
    txn: &JobTxn<'_>,
    job: &Job,
) -> Result<(), DdlPlanError> {
    diff.table_id = job.table_id;
    diff.old_table_id = job.table_id;
    if job.schema_state == SchemaState::NONE {
        let args = txn.job_args::<tidb_model::TablePartitionArgs>()?;
        let args = args.read();
        // Final part, the new table id is assigned.
        diff.table_id = args
            .part_info
            .get()
            .ok_or_else(|| DdlPlanError::Encode(format!("{} job has nil part_info", job.type_)))?
            .read()
            .new_table_id;
        diff.affected_options = reorganized_partitions(&args).into();
    }
    Ok(())
}

/// Go `SetSchemaDiffForCreateTable`.
fn set_schema_diff_for_create_table(diff: &mut SchemaDiff, txn: &JobTxn<'_>, job: &Job) -> Result<(), DdlPlanError> {
    diff.table_id = job.table_id;
    let creates_mview = job.type_ == ActionType::ACTION_CREATE_MATERIALIZED_VIEW;
    if creates_mview || job.type_ == ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG {
        if job.state == JobState::ROLLBACK_DONE {
            diff.old_table_id = job.table_id;
            diff.table_id = 0;
        } else if creates_mview && job.schema_state == SchemaState::WRITE_REORGANIZATION {
            diff.old_table_id = job.table_id;
        }
        return Ok(());
    }
    let args = txn.job_args::<tidb_model::CreateTableArgs>()?;
    let info = super::create_table::args_table(&args.read())?;
    let info = info.read();
    // A table with foreign keys goes from none to delete-only, then to
    // public. In the second change the infoschema loader drops the old table
    // first, then applies the new one.
    if info.state == SchemaState::PUBLIC && !info.foreign_keys.is_empty() {
        diff.old_table_id = job.table_id;
    }
    Ok(())
}

/// Go `SetSchemaDiffForMViewRefreshOutOfPlaceCutover`: the table IDs with
/// which the infoschema replaces a view by its shadow table atomically.
fn set_schema_diff_for_mview_refresh_out_of_place_cutover(
    diff: &mut SchemaDiff,
    txn: &JobTxn<'_>,
) -> Result<(), DdlPlanError> {
    let args = txn.job_args::<tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs>()?;
    let args = args.read();
    diff.table_id = args.shadow_table_id;
    diff.old_table_id = args.old_mview_id;
    if args.old_mlog_id != 0 {
        diff.affected_options = vec![AffectedOption {
            schema_id: diff.schema_id,
            old_schema_id: diff.schema_id,
            table_id: args.new_mlog_id,
            old_table_id: args.old_mlog_id,
        }]
        .into();
    }
    Ok(())
}

/// Go `SetSchemaDiffForRecoverSchema`: the reload reads the tables from meta.
fn set_schema_diff_for_recover_schema(diff: &mut SchemaDiff, active: &mut ActiveDdlJob) -> Result<(), DdlPlanError> {
    let args = job_args(active, tidb_model::get_recover_args)?;
    let tables = args.read().recover_table_infos();
    diff.affected_options = tables
        .iter()
        .filter_map(|info| info.read().table_info.as_ref().map(|table| table.read().id))
        .map(|table_id| table_of_schema(active.job.schema_id, table_id))
        .collect::<Vec<_>>()
        .into();
    diff.read_table_from_meta = true;
    Ok(())
}

/// Go `SetSchemaDiffForFlashbackCluster`.
fn set_schema_diff_for_flashback_cluster(diff: &mut SchemaDiff, job: &Job) {
    diff.table_id = -1;
    // The final flashback step writes its diff before moving to public.
    diff.regenerate_schema_map = job.schema_state == SchemaState::WRITE_REORGANIZATION;
}

/// Go `jobCtx.setSchemaVersion(jobCtx, job)`: the next schema version,
/// generated under the DDL's schema version lock, which the job holds until
/// its step commits.
fn set_schema_version(session: &crate::job_txn::StepSession, job_id: i64) -> Result<i64, DdlPlanError> {
    session
        .schema_ver
        .set_schema_version(job_id)
        .map_err(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)))
}

/// Go `updateSchemaVersion`: the job's next schema version and its diff,
/// which the step's write carries. `multi_infos` are the other tables the
/// version changes, each `(schema id, table id)`.
pub(super) fn update_schema_version(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    multi_infos: &[(i64, i64)],
) -> Result<DdlWrite, DdlPlanError> {
    // Go `failpoint.InjectCall("beforeUpdateSchemaVersion", job, &err)`:
    // the callback reads the job and may set the error.
    let mut call = (active.job.clone(), None::<String>);
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", &mut call);
    if let Some(error) = call.1 {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)));
    }
    let schema_version = set_schema_version(&txn.session(), active.job.id)?;
    let mut diff = SchemaDiff {
        version: schema_version,
        action_type: active.job.type_,
        schema_id: active.job.schema_id,
        ..SchemaDiff::default()
    };
    let job = &active.job;
    match job.type_ {
        ActionType::ACTION_CREATE_TABLES => set_schema_diff_for_create_tables(&mut diff, active)?,
        ActionType::ACTION_TRUNCATE_TABLE => set_schema_diff_for_truncate_table(&mut diff, txn, job)?,
        ActionType::ACTION_CREATE_VIEW => set_schema_diff_for_create_view(&mut diff, active)?,
        ActionType::ACTION_RENAME_TABLE => set_schema_diff_for_rename_table(&mut diff, txn, job)?,
        ActionType::ACTION_RENAME_TABLES => set_schema_diff_for_rename_tables(&mut diff, txn)?,
        ActionType::ACTION_EXCHANGE_TABLE_PARTITION => {
            set_schema_diff_for_exchange_table_partition(&mut diff, active, multi_infos)?;
        }
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION => {
            set_schema_diff_for_truncate_table_partition(&mut diff, txn, job)?;
        }
        ActionType::ACTION_DROP_TABLE_PARTITION => set_schema_diff_for_drop_table_partition(&mut diff, txn, job)?,
        ActionType::ACTION_RECOVER_TABLE => set_schema_diff_for_recover_table(&mut diff, txn, job)?,
        ActionType::ACTION_DROP_TABLE
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => set_schema_diff_for_drop_table(&mut diff, txn, job)?,
        ActionType::ACTION_REORGANIZE_PARTITION => set_schema_diff_for_reorganize_partition(&mut diff, txn, job)?,
        ActionType::ACTION_REMOVE_PARTITIONING | ActionType::ACTION_ALTER_TABLE_PARTITIONING => {
            set_schema_diff_for_partition_modify(&mut diff, txn, job)?;
        }
        ActionType::ACTION_CREATE_TABLE
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW => {
            set_schema_diff_for_create_table(&mut diff, txn, job)?;
        }
        ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER => {
            set_schema_diff_for_mview_refresh_out_of_place_cutover(&mut diff, txn)?;
        }
        ActionType::ACTION_RECOVER_SCHEMA => set_schema_diff_for_recover_schema(&mut diff, active)?,
        ActionType::ACTION_FLASHBACK_CLUSTER => set_schema_diff_for_flashback_cluster(&mut diff, job),
        _ => diff.table_id = job.table_id,
    }
    set_schema_diff_for_multi_infos(&mut diff, multi_infos);
    let meta = txn.meta();
    meta.set_schema_diff(&diff).map_err(|error| job_meta_error(&meta, error))?;
    active.job.last_schema_version = schema_version;
    Ok(DdlWrite {
        schema_version,
        diff,
        ..job_only_write(active.job.id, Vec::new())
    })
}

/// Go `SetSchemaDiffForMultiInfos`: each extra table not already in the diff
/// becomes an affected option of its own schema.
pub(crate) fn set_schema_diff_for_multi_infos(diff: &mut SchemaDiff, infos: &[(i64, i64)]) {
    if infos.is_empty() {
        return;
    }
    let mut affected: Vec<AffectedOption> = diff.affected_options.iter_deref().map(|a| a.read().clone()).collect();
    let mut seen: Vec<i64> = std::iter::once(diff.table_id).chain(affected.iter().map(|a| a.table_id)).collect();
    for &(schema_id, table_id) in infos {
        if seen.contains(&table_id) {
            continue;
        }
        seen.push(table_id);
        affected.push(table_of_schema(schema_id, table_id));
    }
    diff.affected_options = GoSharedPointerSlice::from(affected);
}
