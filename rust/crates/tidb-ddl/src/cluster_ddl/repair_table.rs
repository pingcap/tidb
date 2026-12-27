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

//! `ADMIN REPAIR TABLE` as Go runs it: `executor.RepairTable` builds the
//! table from the statement's `CREATE TABLE`, takes over the IDs of the
//! table `domainutil.RepairInfo` holds and queues `ActionRepairTable`, whose
//! `onRepairTable` writes the table back in one step.

use super::add_index::action_step;
use super::executor_alter::{Executor, ExecutorResult};
use super::*;
use crate::executor::ExecutorStore;
use tidb_domainutil::REPAIR_INFO;

/// Go `dbterror.ErrRepairTableFail.GenWithStackByArgs(reason)`.
fn repair_table_fail(reason: String) -> DdlPlanError {
    DdlPlanError::from(tidb_dbterror::ERR_REPAIR_TABLE_FAIL.gen_with_stack_by_args(&[reason.into()]))
}

/// Go `checkAndOverridePartitionID`.
fn check_and_override_partition_id(
    new_table_info: &TableInfo,
    old_table_info: &TableInfo,
) -> Result<(), DdlPlanError> {
    // If any old partitionInfo has lost, that means the partition ID lost
    // too, so did the data, repair failed.
    let Some(new_partition) = new_table_info.partition.as_ref() else {
        return Ok(());
    };
    let Some(old_partition) = old_table_info.partition.as_ref() else {
        return Err(repair_table_fail(
            "Old table doesn't have partitions".to_owned(),
        ));
    };
    let new_partition = new_partition.write();
    let old_partition = old_partition.read();
    if new_partition.partition_type != old_partition.partition_type {
        return Err(repair_table_fail(
            "Partition type should be the same".to_owned(),
        ));
    }
    if new_partition.partition_type == tidb_ast::PartitionType::HASH
        && new_partition.num != old_partition.num
    {
        return Err(repair_table_fail(
            "Hash partition num should be the same".to_owned(),
        ));
    }
    let old_definitions = old_partition.definitions.snapshot();
    for index in 0..new_partition.definitions.len() {
        let name = new_partition.definitions.get(index).name.clone();
        let Some(old_one) = old_definitions
            .iter()
            .find(|old_one| old_one.name.lowercase() == name.lowercase())
        else {
            return Err(repair_table_fail(format!(
                "Partition {} has lost",
                name.lowercase()
            )));
        };
        new_partition
            .definitions
            .update(index, |definition| definition.id = old_one.id);
    }
    Ok(())
}

/// Go `getIndexInfoByNameAndColumn` with its `indexColumnSliceEqual`.
fn get_index_info_by_name_and_column(
    old_table_info: &TableInfo,
    new_one: &tidb_model::IndexInfo,
) -> Option<GoShared<tidb_model::IndexInfo>> {
    old_table_info.indices.iter_deref().find(|old_one| {
        let old_one = old_one.read();
        let same_name = new_one.name.lowercase() == old_one.name.lowercase();
        if same_name && new_one.columns.is_empty() && old_one.columns.is_empty() {
            tidb_ddl_logutil::ddl_logger().warn("admin repair table : index's columns length equal to 0", &[]);
        }
        same_name
            && new_one.columns.len() == old_one.columns.len()
            && new_one
                .columns
                .iter_deref()
                .zip(old_one.columns.iter_deref())
                .all(|(new_column, old_column)| {
                    new_column.read().name.lowercase() == old_column.read().name.lowercase()
                })
    })
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.RepairTable`.
    pub(crate) fn repair_table(&mut self, statement: &tidb_ast::RepairTableStmt) -> ExecutorResult {
        // Existence of DB and table has been checked in the preprocessor,
        // which hands Go's executor both through the session's values.
        let (schema, table) = split_name(&statement.table, self.current_db, "table")?;
        let (schema, table) = (schema.go_to_lower(), table.go_to_lower());
        let repair_fail = |message: &str| tidb_dbterror::ERR_REPAIR_TABLE_FAIL.gen_with_stack(message);
        let (old_table_info, old_db_info) = REPAIR_INFO.get_repaired_table_info_by_table_name(&schema, &table);
        let old_table_info = old_table_info.ok_or_else(|| repair_fail("Failed to get the repaired table"))?;
        let old_db_info = old_db_info.ok_or_else(|| repair_fail("Failed to get the repaired database"))?;
        let (job, args) = self.repair_table_job(statement, &old_table_info.read(), &old_db_info.read())?;
        self.do_ddl_job2(job, args)?;
        // Remove the old TableInfo from repairInfo before domain reload.
        REPAIR_INFO.remove_from_repair_info(&schema, &table);
        Ok(())
    }

    /// The table written by the statement, with the identities of the one it
    /// repairs.
    fn repair_table_job(
        &self,
        statement: &tidb_ast::RepairTableStmt,
        old_table_info: &TableInfo,
        old_db_info: &DBInfo,
    ) -> ExecutorResult<(Job, JobArgsValue)> {
        // By now only support same DB repair.
        let create = &statement.create;
        let (create_schema, _) = split_name(&create.name, self.current_db, "table")?;
        if create_schema.go_to_lower() != old_db_info.name.lowercase() {
            return Err(tidb_dbterror::ERR_REPAIR_TABLE_FAIL
                .gen_with_stack("Repaired table should in same database with the old one")
                .into());
        }
        let mut new_table_info = self.build_table_info_with_check(create, &create_schema, old_table_info)?;
        partition::rewrite_partition_query_string(self.context, create.partitioning.as_ref(), &new_table_info)?;
        // Override newTableInfo with oldTableInfo's element necessary.
        new_table_info.id = old_table_info.id;
        check_and_override_partition_id(&new_table_info, &old_table_info)?;
        new_table_info.auto_inc_id = old_table_info.auto_inc_id;
        // If any old columnInfo has lost, that means the old column ID lost too,
        // repair failed. FULLTEXT field references are recorded by the freshly
        // built column IDs, so they are remapped together with the columns.
        let mut column_ids = std::collections::HashMap::new();
        for new_one in new_table_info.columns.iter_deref() {
            let mut new_one = new_one.write();
            let Some(old) = old_table_info.find_public_column_by_name(new_one.name.lowercase()) else {
                return Err(repair_table_fail(format!(
                    "Column {} has lost",
                    new_one.name.lowercase()
                )).into());
            };
            let old = old.read();
            if new_one.get_type() != old.get_type() {
                return Err(repair_table_fail(format!(
                    "Column {} type should be the same",
                    new_one.name.lowercase()
                )).into());
            }
            if new_one.get_flen() != old.get_flen() {
                tidb_ddl_logutil::ddl_logger().warn(
                    &format!(
                        "admin repair table : Column {} flen is not equal to the old one",
                        new_one.name.lowercase()
                    ),
                    &[],
                );
            }
            column_ids.insert(new_one.id, old.id);
            new_one.id = old.id;
        }
        for index in new_table_info.indices.iter_deref() {
            if let Some(info) = &index.read().full_text_info {
                for field in info.write().index_fields.iter_mut().flatten() {
                    if let Some(&old_id) = column_ids.get(&field.column_id) {
                        field.column_id = old_id;
                    }
                }
            }
        }
        // If any old indexInfo has lost, that means the index ID lost too, so
        // did the data, repair failed.
        for new_one in new_table_info.indices.iter_deref() {
            let mut new_one = new_one.write();
            let Some(old) = get_index_info_by_name_and_column(&old_table_info, &new_one) else {
                return Err(repair_table_fail(format!(
                    "Index {} has lost",
                    new_one.name.lowercase()
                )).into());
            };
            let old = old.read();
            if new_one.tp != old.tp {
                return Err(repair_table_fail(format!(
                    "Index {} type should be the same",
                    new_one.name.lowercase()
                )).into());
            }
            new_one.id = old.id;
        }

        new_table_info.state = SchemaState::PUBLIC;
        check_table_info_valid(&mut new_table_info)?;
        new_table_info.state = SchemaState::NONE;

        let mut job = session_job(self.context, ActionType::ACTION_REPAIR_TABLE);
        job.schema_id = old_db_info.id;
        job.table_id = new_table_info.id;
        job.schema_name = old_db_info.name.lowercase().into();
        job.table_name = new_table_info.name.lowercase().into();
        let args = tidb_model::RepairTableArgs {
            table_info: GoField::new(Some(GoShared::new(new_table_info))),
        };
        Ok((job, JobArgsValue::RepairTable(Some(GoShared::new(args)))))
    }

    /// Go `buildTableInfoWithCheck`, under the charset, collation and
    /// placement policy of the table being repaired.
    fn build_table_info_with_check(
        &self,
        create: &CreateTableStmt,
        schema: &str,
        old_table_info: &TableInfo,
    ) -> ExecutorResult<TableInfo> {
        let mb_ctx = self.context.metabuild_context();
        let mut info = tidb_ddl_build::table_info_build::build_table_info_with_stmt(
            create,
            schema,
            &old_table_info.charset,
            &old_table_info.collate,
            old_table_info.placement_policy_ref.as_ref(),
            &mb_ctx,
            self.context.enable_check_constraint(),
        )?;
        tidb_ddl_build::table_info_build::check_table_info_valid_with_stmt(
            &mb_ctx,
            &info,
            schema,
            &create.columns,
            false,
        )?;
        check_table_info_valid_extra(self.context, &|| self.store.tiflash_store_count(), schema, &mut info)?;
        Ok(info)
    }
}

/// Go `onRepairTable`.
pub(super) fn on_repair_table(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let schema_id = active.job.schema_id;
    // Invalid arguments, cancel this job.
    let args = match tidb_model::get_repair_table_args(&mut active.job) {
        Ok(Some(args)) => args,
        Ok(None) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::Encode("repair table job has nil args".to_owned()),
            ))
        }
        Err(error) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::Encode(error.to_string()),
            ))
        }
    };
    let Some(table) = args.read().table_info.get() else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::Encode("repair table job has a nil table".to_owned()),
        ));
    };
    table.write().state = SchemaState::NONE;

    // Check the old DB and old table exist.
    checked_job_table(txn, active, true)?;

    // When in repair mode, the repaired table in a server is not access to
    // user, the table after repairing will be removed from repair list.
    // Other server left behind alive may need to restart to get the latest
    // schema version.
    let meta = txn.meta();
    let diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id,
        table_id: active.job.table_id,
        ..SchemaDiff::default()
    };
    let (schema_version, diff) = update_schema_version(&meta, active, diff)?;
    // none -> public
    {
        let mut info = table.write();
        info.state = SchemaState::PUBLIC;
        info.update_ts = start_ts;
        // Go `repairTableOrViewWithCheck`.
        if let Err(error) = check_table_info_valid(&mut info) {
            drop(info);
            return Err(cancel_ddl_job(active, error));
        }
        meta.update_table(schema_id, &mut info)
            .map_err(|error| job_meta_error(&meta, error))?;
    }
    // Finish this job.
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        schema_version,
        Some(table),
    );
    Ok(action_step(versioned_write(active.job.id, Vec::new(), schema_version, diff)))
}
