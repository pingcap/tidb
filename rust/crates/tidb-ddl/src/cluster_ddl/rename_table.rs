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

//! RENAME TABLE as Go runs it: one pair is `ActionRenameTable`
//! (`executor.renameTable`), several are one `ActionRenameTables` job
//! (`renameTables`). The owner moves every table and re-points the foreign
//! keys that name it in one schema version (`onRenameTable(s)`), then
//! finishes the job with a second (`finishJobRenameTable(s)`), as TiCDC
//! requires.

use super::executor_alter::{Executor, ExecutorResult};
use super::add_index::action_step;
use super::table::{
    finish_table_job, get_table_info, get_table_info_and_cancel_fault_job, is_not_exists, job_args, update_table,
};
use super::*;
use crate::executor::ExecutorStore;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use tidb_model::Ident;

/// Go `ExtractTblInfos` over the `tables` map that carries earlier pairs'
/// moves: the old and new schema ids and the table, or `None` for an
/// ALTER TABLE ... RENAME to its own name.
fn extract_tbl_infos(
    catalog: &SessionExtendedInfoSchema,
    old: &Ident,
    new: &Ident,
    is_alter: bool,
    tables: &mut BTreeMap<String, Option<i64>>,
) -> Result<Option<(i64, CiString, i64, CiString, i64)>, DdlPlanError> {
    let key =
        |schema: &str, table: &str| format!("{}.{}", schema.go_to_lower(), table.go_to_lower());
    let table_id = |tables: &BTreeMap<String, Option<i64>>, schema: &str, table: &str| match tables
        .get(&key(schema, table))
    {
        Some(id) => *id,
        None => catalog.table_info_by_name(schema, table).map(|(_, table)| table.read().id),
    };
    let source_id = table_id(tables, old.schema.original(), old.name.original());
    let target_exists = table_id(tables, new.schema.original(), new.name.original()).is_some();
    let old_database = catalog.schema_by_name(old.schema.original());
    let new_database = catalog.schema_by_name(new.schema.original());
    let source_is_view = catalog
        .table_info_by_name(old.schema.original(), old.name.original())
        .is_some_and(|(_, table)| table.read().view.is_some());
    use tidb_ddl_build::table_lifecycle::{check_rename, RenameAdmission};
    let admitted = check_rename(RenameAdmission {
        source: (old.schema.original(), old.name.original()),
        target: (new.schema.original(), new.name.original()),
        source_exists: old_database.is_some() && source_id.is_some(),
        target_schema_exists: new_database.is_some(),
        target_exists,
        source_is_view,
        is_alter,
    })
    .map_err(|error| match error.code {
        tidb_mysql::errors::errcode::ErrNoSuchTable => DdlPlanError::from(
            tidb_infoschema::err_table_not_exists(old.schema.original(), old.name.original()),
        ),
        tidb_mysql::errors::errcode::ErrTableExists => DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS.gen_with_stack_by_args(&[
                format!("{}.{}", new.schema.original(), new.name.original()).into(),
            ]),
        ),
        _ => DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error)),
    })?;
    if !admitted {
        return Ok(None);
    }
    let (old_database, new_database) = (
        old_database.expect("admitted source schema"),
        new_database.expect("admitted target schema"),
    );
    let table_id = source_id.expect("admitted source table");
    tables.insert(key(old.schema.original(), old.name.original()), None);
    tables.insert(key(new.schema.original(), new.name.original()), Some(table_id));
    let (old_id, old_name) = (old_database.read().id, old_database.read().name.clone());
    let (new_id, new_name) = (new_database.read().id, new_database.read().name.clone());
    Ok(Some((old_id, old_name, new_id, new_name, table_id)))
}

/// Go's checks on the table a rename moves: not cached, normal mode.
fn check_renamable(
    catalog: &SessionExtendedInfoSchema,
    table_id: i64,
    operation: &str,
) -> Result<(), DdlPlanError> {
    let Some(table) = catalog.table_info_by_id(table_id) else {
        return Ok(());
    };
    let table = table.read();
    // Go master `checkTableMaterializedViewConstraints`.
    super::materialized_view::check_table_materialized_view_constraints(&table, "RENAME TABLE")
        .map_err(DdlPlanError::from_mysql_error)?;
    check_not_cached(&table, operation)?;
    check_table_mode_is_normal(&table)
}

/// Go `renameTable` / `renameTables`: NextGen refuses to move a built-in
/// `mysql` table.
fn check_rename_system_table(schema: &str, table: &str, source: &str) -> Result<(), DdlPlanError> {
    Ok(tidb_ddl_build::ddl_executor::check_system_table_in_next_gen(schema, table, || {
        format!("Rename system table '{schema}.{source}'")
    })?)
}

/// Go `dbutil.CheckTableModeIsNormal(tableInfo.Name, tableInfo.Mode)`.
pub(super) fn check_table_mode_is_normal(table: &TableInfo) -> Result<(), DdlPlanError> {
    tidb_infoschema::check_table_mode_is_normal(table.name.original(), table.mode)
        .map_err(DdlPlanError::from)
}

/// One renamed table's row in a job's `InvolvingSchemaInfo`.
fn involving_table(schema: &CiString, table: &CiString) -> tidb_model::InvolvingSchemaInfo {
    tidb_model::InvolvingSchemaInfo {
        database: schema.lowercase().to_owned().into(),
        table: table.lowercase().to_owned().into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.renameTable`.
    pub(crate) fn rename_table(&mut self, old: &Ident, new: &Ident, is_alter_table: bool) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let Some((old_schema_id, old_schema_name, new_schema_id, new_schema_name, table_id)) =
            extract_tbl_infos(&catalog, old, new, is_alter_table, &mut BTreeMap::new())?
        else {
            return Ok(());
        };
        check_renamable(&catalog, table_id, "Rename Table")?;
        // Go classifies the stored table's name.
        if let Some(table) = catalog.table_info_by_id(table_id) {
            check_rename_system_table(
                old_schema_name.lowercase(),
                table.read().name.lowercase(),
                old.name.lowercase(),
            )?;
        }
        let mut job = session_job(self.context, ActionType::ACTION_RENAME_TABLE);
        job.schema_id = new_schema_id;
        job.table_id = table_id;
        job.schema_name = new_schema_name.lowercase().to_owned().into();
        job.table_name = old.name.lowercase().to_owned().into();
        job.involving_schema_info = GoSharedSlice::from_vec(vec![
            involving_table(&old_schema_name, &old.name),
            involving_table(&new_schema_name, &new.name),
        ]);
        self.do_ddl_job2(
            job,
            JobArgsValue::RenameTable(Some(GoShared::new(tidb_model::RenameTableArgs {
                old_schema_id,
                old_schema_name,
                new_table_name: new.name.clone(),
                ..tidb_model::RenameTableArgs::default()
            }))),
        )
    }

    /// Go `executor.renameTables`.
    pub(crate) fn rename_tables(&mut self, pairs: &[(Ident, Ident)]) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let mut tables = BTreeMap::new();
        let mut infos = Vec::with_capacity(pairs.len());
        let mut involving = Vec::with_capacity(pairs.len() * 2);
        let mut last_schema = (0, CiString::default());
        for (old, new) in pairs {
            let (old_schema_id, old_schema_name, new_schema_id, new_schema_name, table_id) =
                extract_tbl_infos(&catalog, old, new, false, &mut tables)?
                    .expect("RENAME TABLE never names its own source as the target");
            check_renamable(&catalog, table_id, "Rename Tables")?;
            // Go classifies each pair by its source name: the catalog is the
            // pre-statement snapshot, so an earlier pair can leave a different
            // table under this pair's source name.
            if catalog.table_info_by_id(table_id).is_some() {
                check_rename_system_table(old_schema_name.lowercase(), old.name.lowercase(), old.name.lowercase())?;
            }
            involving.push(involving_table(&old_schema_name, &old.name));
            involving.push(involving_table(&new_schema_name, &new.name));
            infos.push(tidb_model::RenameTableArgs {
                old_schema_id,
                old_schema_name,
                old_table_name: old.name.clone(),
                new_schema_id,
                new_table_name: new.name.clone(),
                table_id,
                ..tidb_model::RenameTableArgs::default()
            });
            last_schema = (new_schema_id, new_schema_name);
        }
        let mut job = session_job(self.context, ActionType::ACTION_RENAME_TABLES);
        job.schema_id = last_schema.0;
        job.table_id = infos[0].table_id;
        job.schema_name = last_schema.1.lowercase().to_owned().into();
        job.involving_schema_info = GoSharedSlice::from_vec(involving);
        self.do_ddl_job2(
            job,
            JobArgsValue::RenameTables(Some(GoShared::new(tidb_model::RenameTablesArgs {
                rename_table_infos: GoField::new(GoSharedPointerSlice::from(infos)),
            }))),
        )
    }
}

/// Go `foreignKeyHelper`: the tables a foreign key change loaded, by the
/// schema and table name they were found under.
#[derive(Default)]
struct ForeignKeyHelper {
    loaded: Vec<((String, String), i64, GoShared<TableInfo>)>,
}

impl ForeignKeyHelper {
    /// Go `addLoadedTable`.
    fn add_loaded_table(&mut self, schema: &str, table: &str, schema_id: i64, info: GoShared<TableInfo>) {
        self.loaded.retain(|((loaded_schema, loaded_table), ..)| loaded_schema != schema || loaded_table != table);
        self.loaded.push(((schema.to_owned(), table.to_owned()), schema_id, info));
    }

    /// Go `getLoadedTables`, each as `updateSchemaVersion` takes it.
    fn get_loaded_tables(&self) -> Vec<(i64, i64)> {
        self.loaded.iter().map(|(_, schema_id, info)| (*schema_id, info.read().id)).collect()
    }

    /// Go `getTableFromStorage`; `None` is its table- or database-not-exists
    /// error, which the caller skips.
    fn get_table_from_storage(
        &mut self,
        catalog: &SessionExtendedInfoSchema,
        txn: &mut JobTxn<'_>,
        schema: &CiString,
        table: &CiString,
    ) -> Result<Option<GoShared<TableInfo>>, DdlPlanError> {
        let (schema, table) = (schema.lowercase(), table.lowercase());
        if let Some((.., info)) = self.loaded.iter().find(|((name, of), ..)| name == schema && of == table) {
            return Ok(Some(info.clone()));
        }
        let Some((database, info)) = catalog.table_info_by_name(schema, table) else {
            return Ok(None);
        };
        let (schema_id, table_id) = (database.read().id, info.read().id);
        let info = match get_table_info(txn, table_id, schema_id) {
            Ok(info) => GoShared::new(info),
            Err(error) if is_not_exists(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        self.add_loaded_table(schema, table, schema_id, info.clone());
        Ok(Some(info))
    }
}

/// Go `infoschema.ErrDatabaseNotExists.GenWithStackByArgs("schema-ID: %v")`.
fn err_no_schema_id(schema_id: i64) -> DdlPlanError {
    tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
        .gen_with_stack_by_args(&[format!("schema-ID: {schema_id}").into()])
        .into()
}

/// Go `onRenameTable`.
pub(super) fn on_rename_table(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_rename_table_args)?;
    txn.set_job_args(&args);
    if active.job.schema_state == SchemaState::PUBLIC {
        return finish_job_rename_table(txn, active, &args);
    }
    let args = args.read();
    let new_schema_id = active.job.schema_id;
    super::table::check_table_not_exists(catalog, new_schema_id, args.new_table_name.lowercase())
        .map_err(|error| cancel_ddl_job(active, error))?;

    let mut info = get_table_info_and_cancel_fault_job(txn, args.old_schema_id, active)?;
    let old_table_name = info.name.clone();
    let mut label_rules = LabelRuleSteps::new();
    check_and_rename_tables(txn, active, &mut info, &args, &mut label_rules)?;
    let table_id = info.id;
    let mut fkh = ForeignKeyHelper::default();
    adjust_foreign_key_child_table_info_after_rename_table(
        catalog,
        txn,
        active,
        &mut fkh,
        GoShared::new(info),
        &args,
        &old_table_name,
        new_schema_id,
    )?;
    update_masking_policy_names(txn, catalog, active, table_id, new_schema_id, &args.new_table_name)?;
    publish_rename(txn, active, &fkh, label_rules)
}

/// Go `onRenameTables`.
pub(super) fn on_rename_tables(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_rename_tables_args)?;
    txn.set_job_args(&args);
    let infos: Vec<_> = args.read().rename_table_infos.get().iter_deref().collect();
    if active.job.schema_state == SchemaState::PUBLIC {
        return finish_job_rename_tables(txn, active, &infos);
    }

    let mut label_rules = LabelRuleSteps::new();
    let mut renamed: Vec<RenamedTable> = Vec::new();
    for rename in infos {
        let args = rename.read();
        active.job.table_id = args.table_id;
        active.job.table_name = args.old_table_name.lowercase().to_owned().into();
        let mut info = get_table_info_and_cancel_fault_job(txn, args.old_schema_id, active)?;
        check_and_rename_tables(txn, active, &mut info, &args, &mut label_rules)?;
        let info = GoShared::new(info);
        match renamed.iter_mut().find(|table| table.first_rename.read().table_id == args.table_id) {
            Some(table) => (table.final_rename, table.info) = (rename.clone(), info),
            None => renamed.push(RenamedTable {
                first_rename: rename.clone(),
                final_rename: rename.clone(),
                info,
            }),
        }
    }
    let mut fkh = ForeignKeyHelper::default();
    adjust_foreign_key_child_table_info_after_rename_tables(catalog, txn, &mut fkh, &renamed)?;
    // A table can be renamed more than once in one statement. Policy rows are
    // keyed by table ID, so each table's final schema and table name is
    // written once.
    for table in &renamed {
        let rename = table.final_rename.read();
        update_masking_policy_names(txn, catalog, active, rename.table_id, rename.new_schema_id, &rename.new_table_name)?;
    }
    publish_rename(txn, active, &fkh, label_rules)
}

/// Go `onRenameTables`' `firstRenameByTableID`, `finalRenameByTableID` and
/// `renamedTableByID` for one table.
struct RenamedTable {
    first_rename: GoShared<tidb_model::RenameTableArgs>,
    final_rename: GoShared<tidb_model::RenameTableArgs>,
    info: GoShared<TableInfo>,
}

/// How both first steps end: the version with the foreign key helper's
/// tables, and a second step to finish the job.
fn publish_rename(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    fkh: &ForeignKeyHelper,
    label_rules: LabelRuleSteps,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut write = update_schema_version(txn, active, &fkh.get_loaded_tables())?;
    active.job.schema_state = SchemaState::PUBLIC;
    write.label_rules = label_rules.steps;
    Ok(action_step(write))
}

/// Go `updateMaskingPolicyNamesAfterRename` as both handlers call it.
fn update_masking_policy_names(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    table_id: i64,
    new_schema_id: i64,
    new_table_name: &CiString,
) -> Result<(), DdlPlanError> {
    let new_database = catalog
        .schema_by_id(new_schema_id)
        .ok_or_else(|| cancel_ddl_job(active, err_no_schema_id(new_schema_id)))?;
    let new_schema_name = new_database.read().name.clone();
    super::masking_policy::update_masking_policy_names_after_rename(txn, table_id, &new_schema_name, new_table_name)
        // Go `errors.Wrapf`: a coded error keeps its own text in the job.
        .map_err(|error| match error.identity() {
            Some(_) => error,
            None => DdlPlanError::plain_refusal(format!(
                "failed to update masking policy names after table rename: {error}"
            )),
        })
}

/// Go `checkAndRenameTables`.
fn check_and_rename_tables(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &mut TableInfo,
    args: &tidb_model::RenameTableArgs,
    label_rules: &mut LabelRuleSteps,
) -> Result<(), DdlPlanError> {
    let meta = txn.meta();
    meta.drop_table_or_view(args.old_schema_id, info.id)
        .map_err(|error| cancel_ddl_job(active, job_meta_error(&meta, error)))?;
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/renameTableErr") {
        if val.as_string().is_some_and(|name| args.new_table_name.lowercase() == name) {
            return Err(cancel_ddl_job(active, DdlPlanError::plain_refusal("occur an error after renaming table")));
        }
    }

    let label_table = LabelRuleTable::from_table_info(info);
    let old_rules = label_rules::get_old_label_rules(
        label_rules.manager(),
        label_rules.codec(),
        &label_table,
        &label_table.ids(),
        args.old_schema_name.lowercase(),
        info.name.lowercase(),
    )
    .map_err(|error| cancel_ddl_job(active, pd_step_error(Some("failed to get old label rules from PD"), error)))?;

    if info.auto_id_schema_id == 0 && args.new_schema_id != args.old_schema_id {
        // The auto id is referenced by a schema id + table id. The table ID
        // is not changed between renames, but the schema id can change. To
        // allow concurrent use of the auto id during rename, keep the auto id
        // by always referencing it with the schema id it was originally
        // created in.
        info.auto_id_schema_id = args.old_schema_id;
    }
    if args.new_schema_id == info.auto_id_schema_id {
        // Back to the original schema id, no longer needed.
        info.auto_id_schema_id = 0;
    }

    info.name = args.new_table_name.clone();
    // Renaming preserves the table ID, so advance its revision to invalidate
    // cached plans that depend on the previous name-to-ID binding.
    info.revision += 1;
    let new_database = meta
        .create_table_or_view(args.new_schema_id, info)
        .and_then(|()| meta.database(args.new_schema_id))
        .map_err(|error| cancel_ddl_job(active, job_meta_error(&meta, error)))?
        .ok_or_else(|| cancel_ddl_job(active, err_no_schema_id(args.new_schema_id)))?;
    label_rules
        .push(
            label_rules::update_label_rules(
                label_rules.codec(),
                new_database.name.lowercase(),
                &LabelRuleTable::from_table_info(info),
                &old_rules,
                &old_rules.old_rule_ids(),
                info.id,
            ),
            Some("failed to update the label rule to PD"),
        )
        .map_err(|error| cancel_ddl_job(active, error))
}

/// Go `adjustForeignKeyChildTableInfoAfterRenameTable`.
#[allow(clippy::too_many_arguments)]
fn adjust_foreign_key_child_table_info_after_rename_table(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    fkh: &mut ForeignKeyHelper,
    info: GoShared<TableInfo>,
    args: &tidb_model::RenameTableArgs,
    old_table_name: &CiString,
    new_schema_id: i64,
) -> Result<(), DdlPlanError> {
    // A rename into another database changes the reference too, whatever the
    // table's name (f9b84cb9289).
    if !tidb_vardef::snapshot::current().enable_foreign_key().load(std::sync::atomic::Ordering::SeqCst) {
        return Ok(());
    }
    let new_database = catalog
        .schema_by_id(new_schema_id)
        .ok_or_else(|| cancel_ddl_job(active, err_no_schema_id(new_schema_id)))?;
    let (old_schema, old_table) = (args.old_schema_name.lowercase(), old_table_name.lowercase());
    let referred = catalog.get_table_referred_foreign_keys(old_schema, old_table);
    if referred.is_empty() {
        return Ok(());
    }
    let (new_database_id, new_schema_name) = {
        let database = new_database.read();
        (database.id, database.name.clone())
    };
    fkh.add_loaded_table(old_schema, old_table, new_database_id, info);
    adjust_referred_foreign_keys_after_rename(catalog, txn, fkh, &referred, &new_schema_name, &args.new_table_name)?;
    update_loaded_foreign_key_tables(txn, fkh)
}

/// Go `adjustForeignKeyChildTableInfoAfterRenameTables`.
fn adjust_foreign_key_child_table_info_after_rename_tables(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    fkh: &mut ForeignKeyHelper,
    renamed: &[RenamedTable],
) -> Result<(), DdlPlanError> {
    if !tidb_vardef::snapshot::current().enable_foreign_key().load(std::sync::atomic::Ordering::SeqCst) {
        return Ok(());
    }
    // The infoschema's referred-FK map describes table names before the
    // statement. Register each renamed object under its original name, but
    // point to the table at its final location, so child tables renamed
    // earlier in the same statement are updated in place.
    for table in renamed {
        let first = table.first_rename.read();
        fkh.add_loaded_table(
            first.old_schema_name.lowercase(),
            first.old_table_name.lowercase(),
            table.final_rename.read().new_schema_id,
            table.info.clone(),
        );
    }
    for table in renamed {
        let first = table.first_rename.read();
        let referred =
            catalog.get_table_referred_foreign_keys(first.old_schema_name.lowercase(), first.old_table_name.lowercase());
        if referred.is_empty() {
            continue;
        }
        let last = table.final_rename.read();
        let new_database =
            catalog.schema_by_id(last.new_schema_id).ok_or_else(|| err_no_schema_id(last.new_schema_id))?;
        let new_schema_name = new_database.read().name.clone();
        adjust_referred_foreign_keys_after_rename(catalog, txn, fkh, &referred, &new_schema_name, &last.new_table_name)?;
    }
    update_loaded_foreign_key_tables(txn, fkh)
}

/// Go `adjustReferredForeignKeysAfterRename`.
fn adjust_referred_foreign_keys_after_rename(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    fkh: &mut ForeignKeyHelper,
    referred: &[tidb_model::table::ReferredFKInfo],
    new_schema_name: &CiString,
    new_table_name: &CiString,
) -> Result<(), DdlPlanError> {
    for referred in referred {
        let Some(child) = fkh.get_table_from_storage(catalog, txn, &referred.child_schema, &referred.child_table)?
        else {
            continue;
        };
        let child = child.read();
        let name = referred.child_fk_name.lowercase();
        if let Some(fk) = child.foreign_keys.iter_deref().find(|fk| fk.read().name.lowercase() == name) {
            let mut fk = fk.write();
            fk.ref_schema = new_schema_name.clone();
            fk.ref_table = new_table_name.clone();
        }
    }
    Ok(())
}

/// Go `updateLoadedForeignKeyTables`.
fn update_loaded_foreign_key_tables(txn: &mut JobTxn<'_>, fkh: &ForeignKeyHelper) -> Result<(), DdlPlanError> {
    for (_, schema_id, info) in &fkh.loaded {
        update_table(txn, *schema_id, &mut info.write(), false)?;
    }
    Ok(())
}

/// Go `finishJobRenameTable`. Renaming a table is two steps: the rename under
/// a new schema version, then the job's state. TiCDC requires this: it takes
/// the job's state for the end of the DDL, and cannot handle DMLs on the old
/// schema that commit after it.
fn finish_job_rename_table(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    args: &GoShared<tidb_model::RenameTableArgs>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (table_id, schema_id) = (active.job.table_id, active.job.schema_id);
    let info = get_table_info(txn, table_id, schema_id).map_err(|error| cancel_ddl_job(active, error))?;
    // Before updating the schema version, the old schema ID is reset to the
    // new one, so that `ApplyDiff` can drop the table info normally: renaming
    // a table takes two schema versions.
    args.write().old_schema_id_for_schema_diff = schema_id;
    let write = update_schema_version(txn, active, &[])?;
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `finishJobRenameTables`.
fn finish_job_rename_tables(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    infos: &[GoShared<tidb_model::RenameTableArgs>],
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let table_schema_ids: BTreeMap<i64, i64> = infos
        .iter()
        .map(|info| {
            let info = info.read();
            (info.table_id, info.new_schema_id)
        })
        .collect();
    let mut tables = Vec::with_capacity(infos.len());
    for info in infos {
        let table_id = info.read().table_id;
        tables.push(
            get_table_info(txn, table_id, table_schema_ids[&table_id])
                .map_err(|error| cancel_ddl_job(active, error))?,
        );
    }
    // See `finish_job_rename_table`.
    for info in infos {
        let mut info = info.write();
        info.old_schema_id_for_schema_diff = info.new_schema_id;
    }
    let write = update_schema_version(txn, active, &[])?;
    active.job.finish_multiple_table_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        write.schema_version,
        &GoSharedPointerSlice::from(tables),
    );
    Ok(action_step(write))
}
