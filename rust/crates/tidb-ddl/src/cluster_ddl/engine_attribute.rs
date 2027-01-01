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

//! Go `ddl/engine_attribute.go`: the owner step of a table's
//! `ENGINE_ATTRIBUTE`, which names its storage class.

use super::alter_table::driver_refusal;
use super::table::{finish_table_job, finish_without_version, job_args, revertible_point, update_version_and_table_info};
use super::*;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use tidb_ddl_build::storage_class_interval::{
    check_storage_class_interval_compatibility, check_storage_class_less_than_partition_key,
    storage_class_interval_now,
};
use tidb_log::{Field, Value as LogValue};

/// Go `onModifyTableEngineAttribute`: ALTER TABLE ... ENGINE_ATTRIBUTE, or a
/// recalculation that moves the partitions which newly cross an interval
/// selector's time from STANDARD to IA.
pub(super) fn on_modify_table_engine_attribute(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_modify_table_engine_attribute_args)?;
    let engine_attribute = args.read().engine_attribute.get().to_string();
    let interval_recalculation = active.job.type_ == ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL;
    let attribute = tidb_model::parse_engine_attribute_from_string(&engine_attribute)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error)))?;
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let table_fields = [
        Field::int("tableID", info.id),
        Field::string("table", info.name.original()),
    ];

    if interval_recalculation && info.engine_attribute != engine_attribute {
        tidb_logutil::bg_logger()
            .info("storage class interval recalculation skipped, engine attribute changed", &table_fields);
        return Ok(finish_without_version(active, info));
    }
    // SQL cannot change a table in import or restore mode. The recalculation
    // does not go through SQL, so it leaves such a table alone: a log restore
    // replays schema changes onto it at a fixed timestamp, which a newer
    // metadata write would hide.
    if interval_recalculation && info.mode != tidb_model::TableMode::NORMAL {
        let [table_id, table] = table_fields;
        tidb_logutil::bg_logger().info(
            "storage class interval recalculation skipped, table is not in normal mode",
            &[table_id, table, Field::string("mode", info.mode.to_string())],
        );
        return Ok(finish_without_version(active, info));
    }

    // An older SQL node submits a new rule without the admission checks, so
    // the owner repeats them, as the schema read-only check does.
    if !interval_recalculation {
        check_storage_class_less_than_partition_key(&engine_attribute, &info)
            .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
        check_storage_class_interval_compatibility(&engine_attribute)
            .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
    }
    if let Some(step) = revertible_point(active) {
        return Ok(step);
    }
    let old_state = crate::storage_class_transition::snapshot_physical_storage_classes(&info);

    if interval_recalculation {
        // Move only the partitions that newly cross their less_than time from
        // STANDARD to IA, evaluated on the current metadata with the owner's
        // time. Other partitions keep their tiers, so one the rules would move
        // out of IA, for example after the clock moved back, neither moves nor
        // blocks the others.
        let changes = crate::storage_class_interval_recalc::eval_storage_class_interval_changes(
            &info,
            storage_class_interval_now(),
        )
        .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
        if changes.to_ia.is_empty() {
            tidb_logutil::bg_logger()
                .info("storage class interval recalculation skipped, no partition changes", &table_fields);
            return Ok(finish_without_version(active, info));
        }
        let partitions = crate::storage_class_interval_recalc::apply_storage_class_interval_changes(&info, &changes);
        let [table_id, table] = table_fields;
        tidb_logutil::bg_logger().info(
            "storage class interval recalculation moves partitions to IA",
            &[
                table_id,
                table,
                Field::new("partitions", LogValue::Array(partitions.into_iter().map(LogValue::Str).collect())),
            ],
        );
    } else {
        // Keep the original string for SHOW CREATE TABLE.
        info.engine_attribute = engine_attribute;
        on_alter_table_storage_class_settings(attribute.storage_class.as_ref(), &mut info)
            .map_err(|error| cancel_ddl_job(active, error))?;
    }
    let write = update_version_and_table_info(txn, active, &mut info, true)?;
    if attribute.storage_class.is_some() && tidb_config_kerneltype::is_next_gen() {
        let mut pending = prepare_explicit_storage_class_transition(txn, &active.job, &info, old_state)?;
        pending.schema_version = write.schema_version;
        let step_ctx = std::sync::Arc::clone(&txn.session().step_ctx);
        let mut transitions =
            step_ctx.storage_class_transitions.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if pending.schema_version == 0 && super::multi_schema_change::skips_version(&active.job) {
            pending.schema_version = transitions.shared_multi_schema_version;
        }
        if pending.schema_version <= 0 {
            return Err(DdlPlanError::Encode("storage class transition schema version is unavailable".to_owned()));
        }
        if transitions.defer_staging {
            transitions.pending.push(pending);
        } else {
            drop(transitions);
            pending
                .stage(
                    &txn.sess().map_err(DdlPlanError::from_mysql_error)?,
                    step_ctx.storage_class_transition_manager.as_deref(),
                )
                .map_err(DdlPlanError::from_mysql_error)?;
        }
    }
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `prepareExplicitStorageClassTransition`.
fn prepare_explicit_storage_class_transition(
    txn: &mut JobTxn<'_>,
    job: &Job,
    tbl_info: &TableInfo,
    old: crate::storage_class_transition::PhysicalStorageClasses,
) -> Result<crate::storage_class_transition::PendingStorageClassTransition, DdlPlanError> {
    let start_ts = [job.real_start_ts, job.start_ts, txn.start_ts()]
        .into_iter()
        .find(|start_ts| *start_ts != 0)
        .ok_or_else(|| DdlPlanError::Encode("storage class transition start TSO is unavailable".to_owned()))?;
    let meta = txn.meta();
    let db_info = meta
        .database(job.schema_id)
        .map_err(|error| crate::job_txn::job_meta_error(&meta, error))?
        .ok_or_else(|| DdlPlanError::Encode(format!("database {} does not exist", job.schema_id)))?;
    Ok(crate::storage_class_transition::PendingStorageClassTransition {
        tbl_info: tbl_info.clone_like_go(),
        old,
        schema_version: 0,
        start_ts,
        schema_name: db_info.name.original().to_owned(),
    })
}

/// Go `onAlterTableStorageClassSettings`.
fn on_alter_table_storage_class_settings(
    storage_class: Option<&tidb_model::PersistedRawJson>,
    info: &mut TableInfo,
) -> Result<(), DdlPlanError> {
    use tidb_ddl_build::storage_class;
    let Some(storage_class) = storage_class else { return Ok(()) };
    let settings = storage_class::build_storage_class_settings_from_json(Some(&storage_class.bytes()))
        .map_err(driver_refusal)?;
    tidb_logutil::bg_logger().info(
        "storage class: alter table settings",
        &[Field::int("tableID", info.id), storage_class::settings_field(&settings)],
    );
    storage_class::build_storage_class_for_table(info, &settings);
    if let Some(partition) = &info.partition {
        let mut definitions = partition.read().definitions.snapshot();
        storage_class::build_storage_class_for_partitions(&mut definitions, info, &settings).map_err(driver_refusal)?;
        partition.write().definitions = definitions.into();
    }
    Ok(())
}
