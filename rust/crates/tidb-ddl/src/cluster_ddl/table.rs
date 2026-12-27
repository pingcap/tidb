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

//! Go `ddl/table.go`: the owner steps of the ALTER TABLE actions that change
//! the table itself, and the table write every step ends with.

use super::add_index::action_step;
use super::alter_table::{
    adjust_new_base_to_next_global_id, alter_temporary_table_cache, cant_reset_auto_increment,
    check_alter_table_charset, check_columnar_storage_enabled, check_tiflash_replica_count, driver_refusal,
    partition_mode_on_cache_table, rebase_auto_increment_counter,
    AutoIdKind,
};
use super::*;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// Go `updateVersionAndTableInfo`: when the state moved, the version bump
/// with its diff (`updateSchemaVersion`), then the table write
/// (`updateTable` -> `Mutator.UpdateTable`), both through the step's
/// transaction.
pub(super) fn update_version_and_table_info(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    database_id: i64,
    info: &mut TableInfo,
    should_update_version: bool,
    start_ts: u64,
) -> Result<DdlWrite, DdlPlanError> {
    table_step_with_diff(
        txn,
        active,
        database_id,
        info,
        should_update_version,
        start_ts,
        |_| {},
    )
}

/// [`update_version_and_table_info`] whose diff `fill` completes, as Go's `updateSchemaVersion`
/// does per action (the affected physical tables of a partition job).
pub(super) fn table_step_with_diff(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    database_id: i64,
    info: &mut TableInfo,
    should_update_version: bool,
    start_ts: u64,
    fill: impl FnOnce(&mut SchemaDiff),
) -> Result<DdlWrite, DdlPlanError> {
    update_version_and_table_infos(txn, active, database_id, info, &mut [], should_update_version, start_ts, fill)
}

/// [`table_step_with_diff`] with Go's `multiInfos`: the other tables, each
/// under its schema, that the same version changes.
pub(super) fn update_version_and_table_infos(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    database_id: i64,
    info: &mut TableInfo,
    multi_infos: &mut [(i64, TableInfo)],
    should_update_version: bool,
    start_ts: u64,
    fill: impl FnOnce(&mut SchemaDiff),
) -> Result<DdlWrite, DdlPlanError> {
    if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr") {
        match value.int() {
            1 => {
                return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                    "mock update version and tableInfo error",
                )))
            }
            2 => {
                // "We change it cancelled directly here, because we want to
                // get the original error with the job id appended."
                active.job.state = JobState::CANCELLED;
                return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(format!(
                    "mock update version and tableInfo error, jobID={}",
                    active.job.id
                ))));
            }
            _ => {}
        }
    }
    let multi_ids: Vec<(i64, i64)> = multi_infos.iter().map(|(schema_id, info)| (*schema_id, info.id)).collect();
    let meta = txn.meta();
    // Go: one multi-schema step publishes one version, the sub-jobs after the
    // first skipping theirs.
    let should_update_version = should_update_version && !skips_version(&active.job);
    let (schema_version, diff) = if should_update_version {
        let mut diff = SchemaDiff {
            action_type: active.job.type_,
            schema_id: database_id,
            table_id: info.id,
            ..SchemaDiff::default()
        };
        fill(&mut diff);
        set_schema_diff_for_multi_infos(&mut diff, &multi_ids);
        update_schema_version(&meta, active, diff)?
    } else {
        (0, SchemaDiff::default())
    };
    // Go `updateTable`'s `needUpdateTs`: a public table's `UpdateTS` moves,
    // except under the jobs that keep the table's identity in place.
    let need_update_ts = info.state == SchemaState::PUBLIC
        && !matches!(
            active.job.type_,
            ActionType::ACTION_TRUNCATE_TABLE
                | ActionType::ACTION_TRUNCATE_TABLE_PARTITION
                | ActionType::ACTION_RENAME_TABLE
                | ActionType::ACTION_RENAME_TABLES
                | ActionType::ACTION_EXCHANGE_TABLE_PARTITION
        );
    // Go `updateTable` stores the handler's table itself, whose new `UpdateTS`
    // and `Revision` the job's history then shows.
    let others = multi_infos.iter_mut().map(|(schema_id, info)| (*schema_id, info));
    for (schema_id, info) in std::iter::once((database_id, info)).chain(others) {
        if need_update_ts {
            info.update_ts = start_ts;
        }
        meta.update_table(schema_id, info).map_err(|error| job_meta_error(&meta, error))?;
    }
    txn.record_multi_schema_infos(&multi_ids);
    // The step's meta writes are its transaction's.
    Ok(versioned_write(active.job.id, Vec::new(), schema_version, diff))
}

/// Go `updateVersionAndTableInfoWithCheck`: a table that fails
/// `checkTableInfoValid` cancels the job, which would otherwise retry the
/// same metadata for ever.
pub(super) fn update_version_and_table_info_with_check(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    database_id: i64,
    info: &mut TableInfo,
    should_update_version: bool,
    start_ts: u64,
) -> Result<DdlWrite, DdlPlanError> {
    check_table_info_or_cancel(active, info)?;
    update_version_and_table_info(txn, active, database_id, info, should_update_version, start_ts)
}

/// Go `job.FinishTableJob(state, schemaState, ver, tblInfo)`.
pub(super) fn finish_table_job(
    active: &mut ActiveDdlJob,
    state: JobState,
    schema_state: SchemaState,
    write: DdlWrite,
    info: TableInfo,
) -> PersistedDdlActionStep {
    active
        .job
        .finish_table_job(state, schema_state, write.schema_version, Some(GoShared::new(info)));
    action_step(write)
}

/// How most one-step actions end: Go's `updateVersionAndTableInfo`, then
/// `job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)`.
pub(super) fn update_table_and_finish_job(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    mut info: TableInfo,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let schema_id = active.job.schema_id;
    let write = update_version_and_table_info(txn, active, schema_id, &mut info, true, start_ts)?;
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// The job's arguments (Go `model.Get…Args`); one whose arguments cannot be
/// read is cancelled.
pub(super) fn job_args<T>(
    active: &mut ActiveDdlJob,
    get: impl FnOnce(&mut Job) -> Result<Option<T>, serde_json::Error>,
) -> Result<T, DdlPlanError> {
    let message = match get(&mut active.job) {
        Ok(Some(args)) => return Ok(args),
        Ok(None) => format!("{} job has nil args", active.job.type_),
        Err(error) => error.to_string(),
    };
    Err(cancel_ddl_job(active, DdlPlanError::Encode(message)))
}

/// Go: a sub-job of a multi-schema change stops at its revertible point
/// first, publishing nothing.
pub(super) fn revertible_point(active: &mut ActiveDdlJob) -> Option<PersistedDdlActionStep> {
    if !active.job.is_revertible_sub_job() {
        return None;
    }
    active.job.mark_non_revertible();
    Some(action_step(job_only_write(active.job.id, Vec::new())))
}

/// [`revertible_point`] storing the table as it stands, without a version.
pub(super) fn revertible_point_with_table(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &mut TableInfo,
    with_check: bool,
    start_ts: u64,
) -> Result<Option<PersistedDdlActionStep>, DdlPlanError> {
    if !active.job.is_revertible_sub_job() {
        return Ok(None);
    }
    active.job.mark_non_revertible();
    let schema_id = active.job.schema_id;
    let update = if with_check { update_version_and_table_info_with_check } else { update_version_and_table_info };
    Ok(Some(action_step(update(txn, active, schema_id, info, false, start_ts)?)))
}

/// Go `GetTableInfoAndCancelFaultJob`, the table a step changes its own copy
/// of.
pub(super) fn job_table(txn: &mut JobTxn<'_>, active: &mut ActiveDdlJob) -> Result<TableInfo, DdlPlanError> {
    Ok(checked_job_table(txn, active, true)?.read().clone())
}

/// The table's fields of a log line.
fn table_id_field(info: &TableInfo) -> tidb_log::Field {
    tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id))
}

/// Go `onRebaseAutoIncrementIDType`.
pub(super) fn on_rebase_auto_increment_id_type(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    on_rebase_auto_id(txn, active, AutoIdKind::Increment, start_ts)
}

/// Go `onRebaseAutoRandomType`.
pub(super) fn on_rebase_auto_random_type(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    on_rebase_auto_id(txn, active, AutoIdKind::Random, start_ts)
}

/// Go `onRebaseAutoID`.
fn on_rebase_auto_id(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    tp: AutoIdKind,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_rebase_auto_id_args)?;
    let (mut new_base, force) = {
        let args = args.read();
        (args.new_base.get(), args.force.get())
    };
    if let Some(step) = revertible_point(active) {
        return Ok(step);
    }
    let mut info = job_table(txn, active).map_err(|error| cancel_ddl_job(active, error))?;
    let schema_id = active.job.schema_id;
    if !force {
        let adjusted = adjust_new_base_to_next_global_id(txn, tp, schema_id, &info, new_base)?;
        if adjusted != new_base {
            active.job.warning = Some(GoShared::new(tidb_terror::TerrorError::synthesize(
                tidb_terror::TerrorClass::Ddl,
                tidb_terror::TerrorCode::new(isize::from(tidb_mysql::errors::errcode::ErrUnknown as i16)),
                cant_reset_auto_increment(new_base, adjusted),
            )));
        }
        new_base = adjusted;
    }
    match tp {
        AutoIdKind::Increment => info.auto_inc_id = new_base,
        AutoIdKind::Random => info.auto_rand_id = new_base,
    }
    let mut counter_writes = Vec::new();
    rebase_auto_increment_counter(txn, tp, schema_id, &info, new_base, force, &mut counter_writes)
        .map_err(|error| cancel_ddl_job(active, error))?;
    let mut step = update_table_and_finish_job(txn, active, info, start_ts)?;
    step.write.mutations.extend(counter_writes);
    Ok(step)
}

/// Go `onModifyTableAutoIDCache`.
pub(super) fn on_modify_table_auto_id_cache(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_modify_table_auto_id_cache_args)?;
    let mut info = job_table(txn, active)?;
    info.auto_id_cache = args.read().new_cache.get();
    update_table_and_finish_job(txn, active, info, start_ts)
}

/// Go `verifyNoOverflowShardBits`: the row-id allocator's next global id
/// must leave the new shard bits clear (`tables.OverflowShardBits` with the
/// sign bit reserved).
pub(super) fn verify_no_overflow_shard_bits<S: MetaSnapshot>(
    snapshot: &mut S,
    db_id: i64,
    info: &TableInfo,
    shard_row_id_bits: u64,
) -> Result<(), DdlPlanError> {
    if shard_row_id_bits == 0 {
        return Ok(());
    }
    let schema_id = if info.auto_id_schema_id == 0 {
        db_id
    } else {
        info.auto_id_schema_id
    };
    // The row-id counter holds the id last handed out; `NextGlobalAutoID` is
    // one past it, and an absent key reads as 0.
    let counter = match snapshot.get(&key::auto_table_id_kv_key(schema_id, info.id))? {
        Some(value) => value::parse_int_value(&value)
            .map_err(|error| DdlPlanError::Encode(error.to_string()))?,
        None => 0,
    };
    let next_global = counter.wrapping_add(1);
    if tidb_table::tables::overflow_shard_bits(
        next_global,
        shard_row_id_bits,
        tidb_autoid::shard_id_format::ROW_ID_BIT_LENGTH,
        true,
    ) {
        return Err(coded_refusal(
            &tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED,
            format!(
                "shard_row_id_bits {shard_row_id_bits} will cause next global auto ID {next_global} overflow"
            ),
        ));
    }
    Ok(())
}

/// Go `onShardRowID`.
pub(super) fn on_shard_row_id(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_shard_row_id_args)?;
    let shard_row_id_bits = args.read().shard_row_id_bits.get();
    let mut info = job_table(txn, active).map_err(|error| cancel_ddl_job(active, error))?;
    if shard_row_id_bits >= info.shard_row_id_bits {
        let schema_id = active.job.schema_id;
        verify_no_overflow_shard_bits(txn, schema_id, &info, shard_row_id_bits)
            .map_err(|error| cancel_ddl_job(active, error))?;
        // The largest bits ever used check the overflow of the row ids.
        info.max_shard_row_id_bits = shard_row_id_bits;
    }
    info.shard_row_id_bits = shard_row_id_bits;
    update_table_and_finish_job(txn, active, info, start_ts).map_err(|error| cancel_ddl_job(active, error))
}

/// Go `onModifyTableComment`.
pub(super) fn on_modify_table_comment(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_modify_table_comment_args)?;
    let mut info = job_table(txn, active)?;
    if let Some(step) = revertible_point(active) {
        return Ok(step);
    }
    info.comment = args.read().comment.get().to_string();
    update_table_and_finish_job(txn, active, info, start_ts)
}

/// Go `isColumnAffectedByCharsetConversion`.
pub(super) fn is_column_affected_by_charset_conversion(
    column: &tidb_model::ColumnInfo,
    to_charset: &str,
    to_collate: &str,
) -> bool {
    column.state == SchemaState::PUBLIC
        && column.field_type.has_charset()
        && (!column.field_type.charset_name().eq_ignore_ascii_case(to_charset)
            || !column.field_type.collation_name().eq_ignore_ascii_case(to_collate))
}

/// `field_types.HasCharset`'s two cases: a column that holds text takes the
/// new pair, any other is binary.
pub(super) fn set_column_charset(column: &mut tidb_model::ColumnInfo, to_charset: &str, to_collate: &str) {
    let (charset, collate) =
        if column.field_type.has_charset() { (to_charset, to_collate) } else { ("binary", "binary") };
    column.field_type.set_charset_name(charset);
    column.field_type.set_collation_name(collate);
}

/// Go `onModifyTableCharsetAndCollate`.
pub(super) fn on_modify_table_charset_and_collate(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_modify_table_charset_and_collate_args)?;
    let (to_charset, to_collate, needs_overwrite_cols) = {
        let args = args.read();
        (
            args.to_charset.get().to_string(),
            args.to_collate.get().to_string(),
            args.needs_overwrite_columns.get(),
        )
    };
    let database = check_schema_exist_and_cancel_not_exist_job(txn, active)?;
    let mut info = job_table(txn, active)?;
    // Double check.
    check_alter_table_charset(&info, &database.read(), &to_charset, &to_collate, needs_overwrite_cols)
        .map_err(|error| cancel_ddl_job(active, error))?;
    if let Some(step) = revertible_point(active) {
        return Ok(step);
    }
    if needs_overwrite_cols {
        // Preceding DROP sub-jobs have already made their columns non-public
        // in this transaction. The parent must keep these writes revertible
        // until the policy check passes.
        let affected: Vec<i64> = info
            .columns
            .iter_deref()
            .filter(|column| is_column_affected_by_charset_conversion(&column.read(), &to_charset, &to_collate))
            .map(|column| column.read().id)
            .collect();
        if !affected.is_empty() {
            let policies = masking_policy::get_masking_policies_by_table_id_from_sys_table(txn, info.id)
                .map_err(DdlPlanError::from_mysql_error)?;
            if policies.iter().any(|policy| affected.contains(&policy.column_id)) {
                return Err(cancel_ddl_job(
                    active,
                    modify_column::unsupported_modify_column("masked column charset/collation change is forbidden"),
                ));
            }
        }
        for column in info.columns.iter_deref() {
            set_column_charset(&mut column.write(), &to_charset, &to_collate);
        }
    }
    info.charset = to_charset;
    info.collate = to_collate;
    update_table_and_finish_job(txn, active, info, start_ts)
}

/// Go `onSetTableFlashReplica`.
pub(super) fn on_set_table_flash_replica(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_set_tiflash_replica_args)?;
    tidb_failpoint::inject(
        "github.com/pingcap/tidb/pkg/ddl/forceSetTiFlashReplicaSkipColumnarStorageGate",
        |_| args.write().skip_columnar_storage_gate = true,
    );
    let (replica_info, reset_available, skip_columnar_storage_gate) = {
        let args = args.read();
        (args.tiflash_replica.clone(), args.reset_available, args.skip_columnar_storage_gate)
    };
    let mut info = job_table(txn, active)?;
    // Ban setting replica count for tables in system database.
    if tidb_metadef::is_mem_or_sys_db(&active.job.schema_name.to_string().go_to_lower()) {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_UNSUPPORTED_TI_FLASH_OPERATION_FOR_SYS_OR_MEM_TABLE.clone(),
        ));
    }
    // Go `w.checkTiFlashReplicaCount` over a session of `w.sessPool`.
    let session = txn.session();
    let stores = || session.pool.tiflash_store_count().map_err(|error| error.message.to_string());
    check_tiflash_replica_count(replica_info.count, &stores).map_err(|error| cancel_ddl_job(active, error))?;
    // Removing the replica, or repairing its placement rules, does not
    // require Columnar Storage.
    if replica_info.count > 0 && !skip_columnar_storage_gate {
        check_columnar_storage_enabled(&|name| session.pool.get_global_var(name))
            .map_err(|error| cancel_ddl_job(active, error))?;
    }

    // We should check this first, in order to avoid creating redundant DDL
    // jobs.
    let labels = replica_info.labels.clone().unwrap_or_default();
    if let Some(partition) = info.get_partition_info() {
        let (definitions, adding) = {
            let partition = partition.read();
            (partition.definitions.snapshot(), partition.adding_definitions.snapshot())
        };
        tidb_ddl_logutil::ddl_logger()
            .info("Set TiFlash replica pd rule for partitioned table", &[table_id_field(&info)]);
        configure_tiflash_pd_for_partitions(false, &definitions, replica_info.count, &labels, info.id)
            .map_err(|error| cancel_ddl_job(active, error))?;
        // Partitions that in adding mid-state. They have high priorities, so
        // we should set accordingly pd rules.
        configure_tiflash_pd_for_partitions(true, &adding, replica_info.count, &labels, info.id)
            .map_err(|error| cancel_ddl_job(active, error))?;
    } else {
        tidb_ddl_logutil::ddl_logger().info("Set TiFlash replica pd rule", &[table_id_field(&info)]);
        configure_tiflash_pd_for_table(info.id, replica_info.count, &labels)
            .map_err(|error| cancel_ddl_job(active, error))?;
    }

    info.tiflash_replica = if replica_info.count > 0 {
        // A replica that was available stays so while its count changes; the
        // repair of its placement rules after a restore resets it, for the
        // peers are to be rebuilt.
        let available =
            !reset_available && info.tiflash_replica.as_ref().is_some_and(|replica| replica.read().available);
        let mut replica = tidb_model::table::TiFlashReplicaInfo::default();
        replica.count = replica_info.count;
        replica.location_labels = labels.into();
        replica.available = available;
        Some(GoShared::new(replica))
    } else {
        if info.tiflash_replica.is_some() {
            // Go `infosync.DeleteTiFlashTableSyncProgress`.
            tidb_domain_infosync::tiflash_manager::delete_tiflash_table_sync_progress(&info);
        }
        None
    };
    update_table_and_finish_job(txn, active, info, start_ts)
}

/// Go `onUpdateTiFlashReplicaStatus`.
pub(super) fn on_update_ti_flash_replica_status(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_update_tiflash_replica_status_args)?;
    let (available, physical_id) = {
        let args = args.read();
        (args.available, args.physical_id)
    };
    let info = job_table(txn, active)?;
    let outdated = info.tiflash_replica.clone().filter(|replica| {
        let replica = replica.read();
        let current =
            if info.id == physical_id { replica.available } else { replica.is_partition_available(physical_id) };
        current != available
    });
    let Some(replica) = outdated else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::Encode(format!(
                "the replica available status of table {} is already updated",
                info.name
            )),
        ));
    };
    if info.id == physical_id {
        replica.write().available = available;
    } else if let Some(partition) = info.get_partition_info() {
        let mut replica = replica.write();
        let mut ids: Vec<i64> = replica.available_partition_ids.iter().copied().collect();
        if available {
            // Partition replica become available.
            let definitions = partition.read().definitions.snapshot();
            if definitions.iter().any(|definition| definition.id == physical_id) {
                ids.push(physical_id);
            }
            replica.available = definitions.iter().all(|definition| ids.contains(&definition.id));
        } else if let Some(position) = ids.iter().position(|id| *id == physical_id) {
            // Partition replica become unavailable.
            ids.remove(position);
            replica.available = false;
            tidb_ddl_logutil::ddl_logger().info(
                "TiFlash replica become unavailable",
                &[
                    table_id_field(&info),
                    tidb_log::Field::new("partitionID", tidb_log::Value::I64(physical_id)),
                ],
            );
        }
        replica.available_partition_ids = ids.into();
    } else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::Encode(format!(
                "unknown physical ID {physical_id} in table {}",
                info.name.original()
            )),
        ));
    }
    if replica.read().available {
        tidb_ddl_logutil::ddl_logger().info("TiFlash replica available", &[table_id_field(&info)]);
    }
    update_table_and_finish_job(txn, active, info, start_ts)
}

/// The write of a persisted label rule, which the worker sends once the step's
/// write is staged: a rule without labels (`ATTRIBUTES=DEFAULT`, or an empty
/// list) deletes the stored one (Go `infosync.UpdateLabelRules`), any other
/// replaces it (Go `PutLabelRule`).
fn label_rule_step(
    active: &mut ActiveDdlJob,
    rule: Option<GoShared<serde_json::Value>>,
) -> Result<LabelRuleStep, DdlPlanError> {
    let rule = job_args(active, |_| Ok(rule))?;
    let rule: tidb_ddl_label::Rule =
        serde_json::from_value(rule.read().clone()).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    let write = if rule.labels.with_visible(<[_]>::is_empty) {
        label_rules::LabelRuleWrite::Patch(tidb_ddl_label::new_rule_patch(Vec::new(), vec![rule.id]))
    } else {
        label_rules::LabelRuleWrite::Put(rule)
    };
    Ok(LabelRuleStep {
        write,
        error_context: Some(LABEL_RULES_NOTIFY_ERROR),
    })
}

/// Go `onAlterTableAttributes`.
pub(super) fn on_alter_table_attributes(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_table_attributes_args)?;
    let info = job_table(txn, active)?;
    let rule = label_rule_step(active, args.read().label_rule.clone())?;
    let mut step = update_table_and_finish_job(txn, active, info, start_ts)?;
    step.write.label_rules = vec![rule];
    Ok(step)
}

/// Go `onAlterTablePartitionAttributes`.
pub(super) fn on_alter_table_partition_attributes(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_table_partition_args)?;
    let (partition_id, rule) = {
        let args = args.read();
        (args.partition_id.get(), args.label_rule.get())
    };
    let info = job_table(txn, active)?;
    if partition_definition(&info, partition_id).is_none() {
        return Err(cancel_ddl_job(active, unknown_partition(&info)));
    }
    let rule = label_rule_step(active, rule)?;
    let mut step = update_table_and_finish_job(txn, active, info, start_ts)?;
    step.write.label_rules = vec![rule];
    Ok(step)
}

/// Go `table.ErrUnknownPartition` as the partition jobs answer it.
fn unknown_partition(info: &TableInfo) -> DdlPlanError {
    coded_refusal(
        &tidb_table::table_errors::ERR_UNKNOWN_PARTITION,
        format!("Unknown partition 'drop?' in table '{}'", info.name.original()),
    )
}

/// The position of the partition `partition_id` in the table's definitions.
fn partition_definition(info: &TableInfo, partition_id: i64) -> Option<usize> {
    info.get_partition_info()?
        .read()
        .definitions
        .with_visible(|definitions| definitions.iter().position(|definition| definition.id == partition_id))
}

/// Go `onAlterTablePartitionPlacement`.
pub(super) fn on_alter_table_partition_placement(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_table_partition_args)?;
    let (partition_id, policy_ref_info) = {
        let args = args.read();
        (args.partition_id.get(), args.policy_ref_info.get())
    };
    let info = job_table(txn, active)?;
    let Some(position) = partition_definition(&info, partition_id) else {
        return Err(cancel_ddl_job(active, unknown_partition(&info)));
    };
    let mut old_partition_enables_placement = false;
    let mut partition_def = None;
    if let Some(partition) = info.get_partition_info() {
        partition.read().definitions.update(position, |definition| {
            old_partition_enables_placement = definition.placement_policy_ref.is_some();
            definition.placement_policy_ref = policy_ref_info.clone();
            partition_def = Some(definition.clone());
        });
    }
    let partition_def = partition_def.expect("the partition was found above");
    let mut step = update_table_and_finish_job(txn, active, info, start_ts)?;
    placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(txn, active, &policy_ref_info)?;
    let bundle = tidb_placement::new_partition_bundle(&load_policies(txn)?, &partition_def)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::plain_refusal(error.to_string())))?
        .or_else(|| old_partition_enables_placement.then(|| tidb_placement::new_bundle(partition_id)));
    step.write.placement_bundles.extend(bundle);
    Ok(step)
}

/// Go `onAlterTablePlacement`.
pub(super) fn on_alter_table_placement(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_table_placement_args)?;
    let policy_ref_info = args.read().placement_policy_ref.clone();
    let mut info = job_table(txn, active)?;
    placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(txn, active, &policy_ref_info)?;
    let old_table_enables_placement = info.placement_policy_ref.is_some();
    info.placement_policy_ref = policy_ref_info;
    let bundle = tidb_placement::new_table_bundle(&load_policies(txn)?, &info)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::plain_refusal(error.to_string())))?
        .or_else(|| old_table_enables_placement.then(|| tidb_placement::new_bundle(info.id)));
    let mut step = update_table_and_finish_job(txn, active, info, start_ts)?;
    step.write.placement_bundles.extend(bundle);
    Ok(step)
}

/// One step of the cache status: `from` turns to switching, switching to
/// `target`, which finishes the job.
fn switch_table_cache_status(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    mut info: TableInfo,
    from: tidb_model::TableCacheStatusType,
    target: tidb_model::TableCacheStatusType,
    operation: &str,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let switching = tidb_model::TableCacheStatusType::SWITCHING;
    let status = info.table_cache_status_type;
    if status != from && status != switching {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_STATE.generate(format!("invalid {operation} state {status:?}")),
            ),
        ));
    }
    info.table_cache_status_type = if status == from { switching } else { target };
    let schema_id = active.job.schema_id;
    let write = update_version_and_table_info_with_check(txn, active, schema_id, &mut info, true, start_ts)?;
    if status == from {
        return Ok(action_step(write));
    }
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `job.FinishTableJob(model.JobStateDone, model.StatePublic, ver,
/// tblInfo)` before any version is written: the job ends with the table as
/// it stands.
pub(super) fn finish_without_version(active: &mut ActiveDdlJob, info: TableInfo) -> PersistedDdlActionStep {
    let write = job_only_write(active.job.id, Vec::new());
    finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info)
}

/// Go `onAlterCacheTable`.
pub(super) fn on_alter_cache_table(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let info = job_table(txn, active)?;
    // If the table is already in the cache state.
    if info.table_cache_status_type == tidb_model::TableCacheStatusType::ENABLE {
        return Ok(finish_without_version(active, info));
    }
    if info.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(alter_temporary_table_cache());
    }
    if info.partition.is_some() {
        return Err(partition_mode_on_cache_table());
    }
    switch_table_cache_status(
        txn,
        active,
        info,
        tidb_model::TableCacheStatusType::DISABLE,
        tidb_model::TableCacheStatusType::ENABLE,
        "alter table cache",
        start_ts,
    )
}

/// Go `onAlterNoCacheTable`.
pub(super) fn on_alter_no_cache_table(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let info = job_table(txn, active)?;
    // If the table is not in the cache state.
    if info.table_cache_status_type == tidb_model::TableCacheStatusType::DISABLE {
        return Ok(finish_without_version(active, info));
    }
    switch_table_cache_status(
        txn,
        active,
        info,
        tidb_model::TableCacheStatusType::ENABLE,
        tidb_model::TableCacheStatusType::DISABLE,
        "alter table no cache",
        start_ts,
    )
}

/// The error of a policy PD refused: one that may pass later leaves the job
/// running.
fn affinity_policy_error(active: &mut ActiveDdlJob, error: crate::ddl_affinity::AffinityPolicyError) -> DdlPlanError {
    if error.is_retryable() {
        error.into_step_error()
    } else {
        cancel_ddl_job(active, error.into_step_error())
    }
}

/// Go `onAlterTableAffinity`.
pub(super) fn on_alter_table_affinity(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_table_affinity_args)?;
    let affinity = args.read().affinity.as_ref().map(|affinity| affinity.read().clone());
    let mut info = job_table(txn, active)?;
    let old_affinity = info.affinity.clone();
    tidb_ddl_build::validate_table_affinity(
        info.temp_table_type != tidb_model::TempTableType::NONE,
        info.get_partition_info().is_some(),
        affinity.as_ref(),
    )
    .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
    info.affinity = affinity.map(GoShared::new);
    // Create new affinity groups first (critical operation - must succeed).
    // If the job is cancelled, `delete_affinity_groups_of_cancelled_job`
    // deletes the groups of a new level, including groups PD created before
    // it failed.
    if info.affinity.is_some() {
        crate::ddl_affinity::create_table_affinity_groups_in_pd(txn.keyspace(), &info, &[])
            .map_err(|error| cancel_ddl_job(active, pd_step_error(None, error)))?;
        if old_affinity.is_none() {
            // Creation can reuse groups whose deletion failed when affinity
            // was disabled.
            let group_ids = crate::ddl_affinity::affinity_policy_group_ids(txn.keyspace(), &info, &[])
                .map_err(|error| cancel_ddl_job(active, error))?;
            // Older PD versions without the policy API only support the
            // default behavior.
            match crate::ddl_affinity::set_affinity_policy_in_pd(&info, &group_ids, tidb_ast::TABLE_AFFINITY_POLICY_AUTO)
            {
                Err(error) if !error.is_policy_not_supported() => return Err(affinity_policy_error(active, error)),
                _ => {}
            }
        }
    }
    let step = update_table_and_finish_job(txn, active, info, start_ts)?;
    // The groups of the old level stay until the job commits, because a later
    // failure in this step can still cancel the job and keep the old affinity.
    // `cleanup_alter_table_affinity_groups_after_commit` deletes them
    // afterwards.
    args.write().old_affinity = old_affinity;
    active.job.fill_args(Some(args));
    Ok(step)
}

/// Go `onAlterTableAffinityPolicy`: sets the balance policy of the groups of
/// the table, or of some of its partitions, in PD. Setting it is idempotent,
/// so a retry after an owner change gives the same result; the table metadata
/// stays as it is.
pub(super) fn on_alter_table_affinity_policy(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_table_affinity_policy_args)?;
    let (policy, partition_names) = {
        let args = args.read();
        (args.policy.clone(), args.partition_names.clone())
    };
    let info = job_table(txn, active)?;
    // Resolve the groups from the current metadata, which jobs queued before
    // this one, such as TRUNCATE or ALTER TABLE ... AFFINITY, may have
    // changed.
    let group_ids = crate::ddl_affinity::affinity_policy_group_ids(txn.keyspace(), &info, &partition_names)
        .map_err(|error| cancel_ddl_job(active, error))?;
    crate::ddl_affinity::set_affinity_policy_in_pd(&info, &group_ids, &policy)
        .map_err(|error| affinity_policy_error(active, error))?;
    // Bump the schema version and table UpdateTS to complete the DDL job,
    // while keeping the affinity table options unchanged.
    update_table_and_finish_job(txn, active, info, start_ts)
}

/// Go `onAlterTableSetRegionSplitPolicy`.
pub(super) fn on_alter_table_set_region_split_policy(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_table_set_region_split_policy_args)?;
    let (index_name, policy) = {
        let args = args.read();
        (
            args.index_name.clone(),
            args.policy.as_ref().map(|policy| policy.read().clone()).unwrap_or_default(),
        )
    };
    let mut info = job_table(txn, active)?;
    if !index_name.is_empty() && find_index(&info, &index_name).is_none() {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_KEY_NOT_EXISTS
                    .gen_with_stack_by_args(&[index_name.into(), info.name.original().to_owned().into()]),
            ),
        ));
    }
    tidb_ddl_build::table_info_build::set_region_split_policy(&mut info, &index_name, policy);
    let schema_id = active.job.schema_id;
    let write = update_version_and_table_info(txn, active, schema_id, &mut info, true, start_ts)?;
    // Go `preSplitAndScatterTable` with the job's scatter scope (`ScatterOff`
    // when unset).
    crate::pre_split::pre_split_and_scatter_by_job(txn.region_store().as_ref(), &active.job, &info, None);
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `infoschema.ErrDatabaseNotExists.GenWithStackByArgs("")`: the database
/// of a job's schema id is gone.
pub(super) fn err_database_not_exists() -> DdlPlanError {
    tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS.gen_with_stack_by_args(&["".into()]).into()
}

/// Go `infoschema.ErrTableExists.GenWithStackByArgs(name)`.
pub(super) fn err_table_exists(name: &str) -> DdlPlanError {
    tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS.gen_with_stack_by_args(&[name.into()]).into()
}

/// Go `checkTableNotExists`: `catalog` is the infoschema cache's image at the
/// step's version. Every caller cancels the job on either error.
pub(super) fn check_table_not_exists(
    catalog: &SessionExtendedInfoSchema,
    schema_id: i64,
    table_name: &str,
) -> Result<(), DdlPlanError> {
    let schema = catalog.schema_by_id(schema_id).ok_or_else(err_database_not_exists)?;
    if catalog.table_exists(schema.read().name.original(), table_name) {
        return Err(err_table_exists(table_name));
    }
    Ok(())
}

/// Go `checkConstraintNamesNotExists`: a name another table's constraint has
/// cancels the job.
pub(super) fn check_constraint_names_not_exists(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    constraints: &[GoShared<tidb_model::table::ConstraintInfo>],
) -> Result<(), DdlPlanError> {
    let names: Vec<_> = constraints
        .iter()
        .filter(|constraint| constraint.read().state != SchemaState::WRITE_ONLY)
        .map(|constraint| constraint.read().name.lowercase().to_owned())
        .collect();
    if names.is_empty() {
        return Ok(());
    }
    let mut duplicate = None;
    let meta = txn.meta();
    meta.iter_tables(active.job.schema_id, |table| {
        if duplicate.is_none() {
            duplicate = names.iter().find(|name| table.find_constraint_info_by_name(name).is_some());
        }
        Ok(())
    })
    .map_err(|error| job_meta_error(&meta, error))?;
    match duplicate {
        Some(name) => Err(cancel_ddl_job(
            active,
            tidb_infoschema::infoschema_errors::ERR_CHECK_CONSTRAINT_DUP_NAME
                .gen_with_stack_by_args(&[name.as_str().into()]),
        )),
        None => Ok(()),
    }
}

/// Go `worker.onDropTableOrView`: public, write only, delete only, gone, one
/// version for each; the rows are left to the delete range.
pub(super) fn on_drop_table_or_view(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_drop_table_args)?;
    let mut info = checked_job_table(txn, active, false)?.read().clone();
    let action = active.job.type_;
    if action == ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW && info.materialized_view_shadow.is_none() {
        let error = tidb_dbterror::ERR_WRONG_OBJECT.gen_with_stack_by_args(&[
            active.job.schema_name.to_string().into(),
            active.job.table_name.to_string().into(),
            "MATERIALIZED VIEW SHADOW TABLE".into(),
        ]);
        return Err(cancel_ddl_job(active, error));
    }

    let schema_id = active.job.schema_id;
    let original_state = active.job.schema_state;
    let write = match info.state {
        SchemaState::PUBLIC => {
            // public -> write only
            if action == ActionType::ACTION_DROP_MATERIALIZED_VIEW {
                // An owned MLog may have been created after the executor
                // precheck.
                materialized_view::check_base_table_materialized_view_dependency_constraints(
                    &info,
                    "DROP MATERIALIZED VIEW",
                )
                .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
            }
            if action == ActionType::ACTION_DROP_TABLE {
                materialized_view::check_table_materialized_view_constraints(&info, "DROP TABLE")
                    .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
                super::foreign_key::check_drop_table_has_foreign_key_referred_in_owner(catalog, active, &args.read())?;
            }
            if matches!(action, ActionType::ACTION_DROP_TABLE | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG) {
                materialized_view::check_drop_materialized_view_log_has_no_dependent_mvs(txn, active, &info)?;
            }
            info.state = SchemaState::WRITE_ONLY;
            update_version_and_table_info(txn, active, schema_id, &mut info, original_state != SchemaState::WRITE_ONLY, start_ts)?
        }
        SchemaState::WRITE_ONLY => {
            // write only -> delete only
            info.state = SchemaState::DELETE_ONLY;
            update_version_and_table_info(txn, active, schema_id, &mut info, original_state != SchemaState::DELETE_ONLY, start_ts)?
        }
        SchemaState::DELETE_ONLY => {
            info.state = SchemaState::NONE;
            let old_partition_ids = add_index::partition_ids(&info);
            let old_rule_ids = label_rules::label_rule_ids_of_tables(
                txn.keyspace(),
                &active.job.schema_name.to_string(),
                &[LabelRuleTable::from_table_info(&info)],
            );
            let mut extra_infos = materialized_view::update_materialized_view_base_info_on_drop(txn, &active.job, &info)?;
            let write = update_version_and_table_infos(
                txn,
                active,
                schema_id,
                &mut info,
                &mut extra_infos,
                original_state != SchemaState::NONE,
                start_ts,
                // Go `SetSchemaDiffForDropTable`: the affected options update
                // the placement rule cache.
                |diff| {
                    diff.affected_options =
                        super::partition::build_placement_affects(&old_partition_ids, &old_partition_ids).into();
                },
            )?;
            drop_table_meta(txn, active, &info)?;
            // Finish this job.
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info.clone())),
            );
            active.job.fill_finished_args(Some(GoShared::new(tidb_model::DropTableArgs {
                start_key: tidb_model::GoByteSlice(GoSharedSlice::from_vec(
                    tidb_tablecodec::table_key::gen_table_prefix(active.job.table_id),
                )),
                old_partition_ids,
                old_rule_ids,
                ..tidb_model::DropTableArgs::default()
            })));
            write
        }
        state => {
            return Err(tidb_dbterror::ERR_INVALID_DDL_STATE
                .gen_with_stack_by_args(&["table".into(), schema_state_arg(state)])
                .into())
        }
    };
    active.job.schema_state = info.state;
    Ok(action_step(write))
}

/// `onDropTableOrView`'s last step: the object's metadata goes, with what else
/// names it. Its placement rules and affinity groups stay until delete-range
/// GC, so flashback and recover can retain them.
fn drop_table_meta(txn: &mut JobTxn<'_>, active: &ActiveDdlJob, info: &TableInfo) -> Result<(), DdlPlanError> {
    let (schema_id, table_id) = (active.job.schema_id, active.job.table_id);
    masking_policy::drop_masking_policies_on_table(txn, info.id)?;
    {
        let meta = txn.meta();
        let meta_error = |error| job_meta_error(&meta, error);
        if info.is_sequence() {
            meta.drop_sequence(schema_id, table_id).map_err(meta_error)?;
        } else {
            meta.drop_table_or_view(schema_id, table_id).map_err(meta_error)?;
            meta.auto_ids(schema_id, table_id).delete().map_err(meta_error)?;
        }
    }
    if info.tiflash_replica.is_some() {
        tidb_domain_infosync::tiflash_manager::delete_tiflash_table_sync_progress(info);
    }
    if info.materialized_view.is_some() {
        materialized_view::delete_create_materialized_view_refresh_info(txn, table_id)?;
        if let Err(error) = materialized_view::delete_create_materialized_view_refresh_alert(txn, table_id) {
            tidb_ddl_logutil::ddl_logger().warn(
                "drop table/view: failed to delete materialized view refresh alert",
                &[
                    tidb_log::Field::new("schemaName", tidb_log::Value::Str(active.job.schema_name.to_string())),
                    tidb_log::Field::new("tableName", tidb_log::Value::Str(info.name.original().to_owned())),
                    tidb_log::Field::new("mviewID", tidb_log::Value::I64(table_id)),
                    tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
                ],
            );
        }
    }
    if info.materialized_view_log.is_some() {
        materialized_view::delete_materialized_view_log_purge_info(txn, table_id)?;
    }
    if !info.is_sequence() && !info.is_view() {
        async_notify_event(txn, SchemaChangeEvent::drop_table(info.clone_like_go()), &active.job, NO_SUB_JOB)?;
    }
    Ok(())
}

/// The check of Go `updateVersionAndTableInfoWithCheck`: a table that fails it
/// cancels the job, which would otherwise retry the same metadata for ever.
pub(super) fn check_table_info_or_cancel(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
) -> Result<(), DdlPlanError> {
    check_table_info_valid(info).map_err(|error| cancel_ddl_job(active, error))
}

pub(super) fn checked_job_table(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    require_public: bool,
) -> Result<GoShared<TableInfo>, DdlPlanError> {
    let meta = txn.meta();
    let table = match meta.table(active.job.schema_id, active.job.table_id) {
        Ok(table) => table,
        Err(tidb_meta::MetaError::DatabaseNotExists) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_dbterror::CLASS_SCHEMA
                        .new_std(tidb_errno::errcode::ErrBadDB)
                        .generate(format!(
                            "Unknown database '(Schema ID {})'",
                            active.job.schema_id
                        )),
                ),
            ));
        }
        Err(error) => return Err(job_meta_error(&meta, error)),
    };
    let table = table.map(GoShared::new).ok_or_else(|| {
        cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrNoSuchTable)
                    .generate(format!(
                        "Table '(Schema ID {}).(Table ID {})' doesn't exist",
                        active.job.schema_id, active.job.table_id
                    )),
            ),
        )
    })?;
    let shared = table;
    let table = shared.read();
    // Check if table name is renamed.
    if !active.job.table_name.is_empty()
        && table.name.lowercase() != active.job.table_name.to_string()
        && active.job.type_ != ActionType::ACTION_REPAIR_TABLE
    {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrNoSuchTable)
                    .generate(format!(
                        "Table '{}.{}' doesn't exist",
                        active.job.schema_name, active.job.table_name
                    )),
            ),
        ));
    }
    if require_public && table.state != SchemaState::PUBLIC {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(tidb_dbterror::ERR_INVALID_DDL_STATE.generate(format!(
                "table {} is not in public, but {}",
                table.name, table.state
            ))),
        ));
    }
    drop(table);
    Ok(shared)
}

/// Go `getTableInfo` over `jobCtx.metaMut`, a missing schema or table
/// answered `None`.
pub(super) fn stored_table_by_ids(
    txn: &mut JobTxn<'_>,
    schema_id: i64,
    table_id: i64,
) -> Result<Option<GoShared<TableInfo>>, DdlPlanError> {
    let meta = txn.meta();
    match meta.table(schema_id, table_id) {
        Ok(table) => Ok(table.map(GoShared::new)),
        Err(tidb_meta::MetaError::DatabaseNotExists) => Ok(None),
        Err(error) => Err(job_meta_error(&meta, error)),
    }
}
