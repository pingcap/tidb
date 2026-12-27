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
use super::table::{finish_without_version, job_args, revertible_point, update_table_and_finish_job};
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
        Field::new("tableID", LogValue::I64(info.id)),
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
    update_table_and_finish_job(txn, active, info)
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
        &[Field::new("tableID", LogValue::I64(info.id)), storage_class::settings_field(&settings)],
    );
    storage_class::build_storage_class_for_table(info, &settings);
    let Some(partition) = info.partition.as_ref().filter(|partition| !partition.read().definitions.is_empty()) else {
        return Ok(());
    };
    let spec = stored_partition_spec(info)?;
    let partition = partition.read();
    let stored = partition.definitions.snapshot();
    let classes = storage_class::build_storage_class_for_partitions(
        &settings,
        storage_class::StorageClassPartitionKey { kind: &spec.kind, expr: &partition.expr },
        &stored.iter().collect::<Vec<_>>(),
        &tidb_metabuild::Context::new_non_strict_context(),
    )
    .map_err(driver_refusal)?;
    for (ordinal, (tier, transitions)) in classes.into_iter().enumerate() {
        partition.definitions.update(ordinal, |definition| {
            definition.storage_class_tier = tier;
            definition.storage_class_transitions = transitions.into();
        });
    }
    Ok(())
}
