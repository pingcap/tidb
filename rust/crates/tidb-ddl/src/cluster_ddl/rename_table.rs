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

use super::add_index::AddIndexSubmission;
use super::*;

/// Go `ExtractTblInfos` over the `tables` map that carries earlier pairs'
/// moves: the old and new schema ids and the table, or `None` for an
/// ALTER TABLE ... RENAME to its own name.
fn extract_tbl_infos(
    catalog: &SessionExtendedInfoSchema,
    pair: &RenameTablePair,
    is_alter: bool,
    tables: &mut BTreeMap<String, Option<i64>>,
) -> Result<Option<(i64, CiString, i64, CiString, i64)>, DdlPlanError> {
    let key =
        |schema: &str, table: &str| format!("{}.{}", schema.go_to_lower(), table.go_to_lower());
    let table_id = |tables: &BTreeMap<String, Option<i64>>, schema: &str, table: &str| match tables
        .get(&key(schema, table))
    {
        Some(id) => *id,
        None => catalog
            .table_info_by_name(schema, table)
            .map(|(_, table)| table.read().id),
    };
    let source_id = table_id(tables, &pair.from_schema, &pair.from_table);
    let target_exists = table_id(tables, &pair.to_schema, &pair.to_table).is_some();
    let old_database = find_database(catalog, &pair.from_schema);
    let new_database = find_database(catalog, &pair.to_schema);
    let source_is_view = catalog
        .table_info_by_name(&pair.from_schema, &pair.from_table)
        .is_some_and(|(_, table)| table.read().view.is_some());
    use tidb_ddl_build::table_lifecycle::{check_rename, RenameAdmission};
    let admitted = check_rename(RenameAdmission {
        source: (&pair.from_schema, &pair.from_table),
        target: (&pair.to_schema, &pair.to_table),
        source_exists: old_database.is_some() && source_id.is_some(),
        target_schema_exists: new_database.is_some(),
        target_exists,
        source_is_view,
        is_alter,
    })
    .map_err(|error| match error.code {
        tidb_mysql::errors::errcode::ErrNoSuchTable => DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.gen_with_stack_by_args(&[
                (pair.from_schema.clone()).into(),
                (pair.from_table.clone()).into(),
            ]),
        ),
        tidb_mysql::errors::errcode::ErrTableExists => DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS.gen_with_stack_by_args(&[
                format!("{}.{}", (pair.to_schema.clone()), (pair.to_table.clone())).into(),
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
    tables.insert(key(&pair.from_schema, &pair.from_table), None);
    tables.insert(key(&pair.to_schema, &pair.to_table), Some(table_id));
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
    if table.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_OPT_ON_CACHE_TABLE,
            format!("'{operation}' is unsupported on cache tables."),
        ));
    }
    check_table_mode_is_normal(&table)
}

/// Go `renameTable` / `renameTables`: NextGen refuses to move a built-in
/// `mysql` table.
fn check_rename_system_table(schema: &str, table: &str, source: &str) -> Result<(), DdlPlanError> {
    if tidb_ddl_build::ddl_executor::is_system_table_in_next_gen(schema, table) {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_FORBIDDEN_DDL
                .fast_gen_by_args(&[format!("Rename system table '{schema}.{source}'").into()]),
        ));
    }
    Ok(())
}

/// Go `dbutil.CheckTableModeIsNormal(tableInfo.Name, tableInfo.Mode)`.
pub(super) fn check_table_mode_is_normal(table: &TableInfo) -> Result<(), DdlPlanError> {
    tidb_infoschema::check_table_mode_is_normal(table.name.original(), table.mode)
        .map_err(DdlPlanError::from)
}

/// Go `executor.renameTable` / `executor.renameTables` through `doDDLJob2`.
pub fn rename_tables<S: MetaSnapshot>(
    snapshot: &mut S,
    pairs: &[RenameTablePair],
    is_alter: bool,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let catalog = tidb_infoschema::cluster_catalog::load_executor_info_schema(snapshot)?;
    let built = rename_tables_job(&catalog, pairs, is_alter, job_context)?;
    submit_built_job(snapshot, built, start_ts, upgrading)
}

/// Go `executor.renameTable` / `renameTables` before `doDDLJob2`.
pub(crate) fn rename_tables_job(
    catalog: &SessionExtendedInfoSchema,
    pairs: &[RenameTablePair],
    is_alter: bool,
    job_context: &dyn DdlSessionContext,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut tables = BTreeMap::new();
    let (job, args) = if pairs.len() == 1 {
        // Go `renameTable`.
        let pair = &pairs[0];
        let Some((old_schema_id, old_schema_name, new_schema_id, new_schema_name, table_id)) =
            extract_tbl_infos(&catalog, pair, is_alter, &mut tables)?
        else {
            return Ok(Some(AddIndexSubmission::AlreadySatisfied {
                detail: format!(
                    "table `{}`.`{}` already has its requested name",
                    pair.from_schema, pair.from_table
                ),
                warnings: Vec::new(),
            }));
        };
        check_renamable(&catalog, table_id, "Rename Table")?;
        // Go `renameTable` classifies the stored table's name.
        if let Some(table) = catalog.table_info_by_id(table_id) {
            check_rename_system_table(
                old_schema_name.lowercase(),
                table.read().name.lowercase(),
                &pair.from_table.go_to_lower(),
            )?;
        }
        let mut job = session_job(job_context, ActionType::ACTION_RENAME_TABLE);
        job.schema_id = new_schema_id;
        job.table_id = table_id;
        job.schema_name = new_schema_name.lowercase().to_owned().into();
        job.table_name = pair.from_table.go_to_lower().into();
        job.involving_schema_info = GoSharedSlice::from_vec(vec![
            tidb_model::InvolvingSchemaInfo {
                database: old_schema_name.lowercase().to_owned().into(),
                table: pair.from_table.go_to_lower().into(),
                ..tidb_model::InvolvingSchemaInfo::default()
            },
            tidb_model::InvolvingSchemaInfo {
                database: new_schema_name.lowercase().to_owned().into(),
                table: pair.to_table.go_to_lower().into(),
                ..tidb_model::InvolvingSchemaInfo::default()
            },
        ]);
        let args = JobArgsValue::RenameTable(Some(GoShared::new(tidb_model::RenameTableArgs {
            old_schema_id,
            old_schema_name,
            new_table_name: CiString::new(pair.to_table.clone()),
            ..tidb_model::RenameTableArgs::default()
        })));
        (job, args)
    } else {
        // Go `renameTables`.
        let mut infos = Vec::with_capacity(pairs.len());
        let mut involving = Vec::with_capacity(pairs.len() * 2);
        let mut last_schema = (0, CiString::default());
        for pair in pairs {
            let (old_schema_id, old_schema_name, new_schema_id, new_schema_name, table_id) =
                extract_tbl_infos(&catalog, pair, false, &mut tables)?
                    .expect("RENAME TABLE never names its own source as the target");
            check_renamable(&catalog, table_id, "Rename Tables")?;
            // Go `renameTables` classifies each pair by its source name:
            // the catalog is the pre-statement snapshot, so an earlier pair
            // can leave a different table under this pair's source name.
            if catalog.table_info_by_id(table_id).is_some() {
                let source = pair.from_table.go_to_lower();
                check_rename_system_table(old_schema_name.lowercase(), &source, &source)?;
            }
            involving.push(tidb_model::InvolvingSchemaInfo {
                database: old_schema_name.lowercase().to_owned().into(),
                table: pair.from_table.go_to_lower().into(),
                ..tidb_model::InvolvingSchemaInfo::default()
            });
            involving.push(tidb_model::InvolvingSchemaInfo {
                database: new_schema_name.lowercase().to_owned().into(),
                table: pair.to_table.go_to_lower().into(),
                ..tidb_model::InvolvingSchemaInfo::default()
            });
            infos.push(tidb_model::RenameTableArgs {
                old_schema_id,
                old_schema_name,
                old_table_name: CiString::new(pair.from_table.clone()),
                new_schema_id,
                new_table_name: CiString::new(pair.to_table.clone()),
                table_id,
                ..tidb_model::RenameTableArgs::default()
            });
            last_schema = (new_schema_id, new_schema_name);
        }
        let mut job = session_job(job_context, ActionType::ACTION_RENAME_TABLES);
        job.schema_id = last_schema.0;
        job.table_id = infos[0].table_id;
        job.schema_name = last_schema.1.lowercase().to_owned().into();
        job.involving_schema_info = GoSharedSlice::from_vec(involving);
        let args = JobArgsValue::RenameTables(Some(GoShared::new(tidb_model::RenameTablesArgs {
            rename_table_infos: GoField::new(GoSharedPointerSlice::from(infos)),
        })));
        (job, args)
    };
    Ok(Some(AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args,
            id_allocated: true,
        }),
        Vec::new(),
    )))
}

/// The tables as the job's earlier moves left them, keyed by id, with Go's
/// meta writes in the order the job made them.
struct EvolvingTables {
    tables: BTreeMap<i64, (i64, TableInfo)>,
    writes: Vec<TableWrite>,
}

/// One of Go's meta writes of a renamed table or a foreign-key child.
enum TableWrite {
    /// `DropTableOrView(schemaID, tableID)`.
    Drop(i64, i64),
    /// `CreateTableOrView(schemaID, tblInfo)`.
    Create(i64, TableInfo),
    /// `UpdateTable(schemaID, tblInfo)`, which advances the revision it
    /// stores.
    Update(i64, TableInfo),
}

impl EvolvingTables {
    fn new() -> Self {
        Self {
            tables: BTreeMap::new(),
            writes: Vec::new(),
        }
    }

    /// Go `meta.GetTable(schemaID, tableID)`.
    fn get(
        &mut self,
        txn: &mut JobTxn<'_>,
        schema_id: i64,
        table_id: i64,
    ) -> Result<Option<TableInfo>, DdlPlanError> {
        if let Some((schema, table)) = self.tables.get(&table_id) {
            return Ok((*schema == schema_id).then(|| table.clone_like_go()));
        }
        let Some(table) = stored_table_by_ids(txn, schema_id, table_id)? else {
            return Ok(None);
        };
        let table = table.read().clone_like_go();
        self.tables
            .insert(table_id, (schema_id, table.clone_like_go()));
        Ok(Some(table))
    }

    /// Go `DropTableOrView`.
    fn drop_table(&mut self, schema_id: i64, table_id: i64) {
        self.tables.remove(&table_id);
        self.writes.push(TableWrite::Drop(schema_id, table_id));
    }

    /// Go `CreateTableOrView`.
    fn create(&mut self, schema_id: i64, table: TableInfo) {
        self.writes
            .push(TableWrite::Create(schema_id, table.clone_like_go()));
        self.tables.insert(table.id, (schema_id, table));
    }

    /// A change to a table Go holds by pointer (the foreign-key helper's
    /// loaded tables) and writes later with `UpdateTable`.
    fn put(&mut self, schema_id: i64, table: TableInfo) {
        self.tables.insert(table.id, (schema_id, table));
    }

    /// Go `UpdateTable`: what it stores, and a later `GetTable` reads, has
    /// the revision advanced.
    fn update(&mut self, schema_id: i64, mut table: TableInfo) {
        self.writes
            .push(TableWrite::Update(schema_id, table.clone_like_go()));
        table.revision = table.revision.wrapping_add(1);
        self.tables.insert(table.id, (schema_id, table));
    }

    /// Go's writes, replayed in order on the job's transaction.
    fn write(&self, txn: &mut JobTxn<'_>) -> Result<(), DdlPlanError> {
        let meta = txn.meta();
        let meta_error = |error| job_meta_error(&meta, error);
        for write in &self.writes {
            match write {
                TableWrite::Drop(schema_id, table_id) => {
                    meta.drop_table_or_view(*schema_id, *table_id)
                        .map_err(meta_error)?;
                }
                TableWrite::Create(schema_id, table) => {
                    meta.create_table_or_view(*schema_id, &table.clone_like_go())
                        .map_err(meta_error)?;
                }
                TableWrite::Update(schema_id, table) => {
                    meta.update_table(*schema_id, &mut table.clone_like_go())
                        .map_err(meta_error)?;
                }
            }
        }
        Ok(())
    }
}

/// Go `foreignKeyHelper`: the tables the rename's foreign-key adjustment
/// loaded, keyed by `schema.table` (Go `schemaAndTable`), each its schema id
/// and table id in [`EvolvingTables`]; `updateSchemaVersion` lists them as
/// affected.
#[derive(Default)]
struct ForeignKeyHelper {
    loaded: Vec<(String, i64, i64)>,
}

impl ForeignKeyHelper {
    /// Go `addLoadedTable`.
    fn add_loaded_table(
        &mut self,
        schema_name: &str,
        table_name: &str,
        schema_id: i64,
        table_id: i64,
    ) {
        let key = format!("{schema_name}.{table_name}");
        match self.loaded.iter_mut().find(|(loaded, ..)| *loaded == key) {
            Some(entry) => *entry = (key, schema_id, table_id),
            None => self.loaded.push((key, schema_id, table_id)),
        }
    }

    /// Go `getTableFromStorage`: a loaded table, else the catalog's (the
    /// names before the statement); `None` is Go's table- or
    /// database-not-exists error, which the caller skips.
    fn get_table_from_storage(
        &mut self,
        catalog: &SessionExtendedInfoSchema,
        schema: &str,
        table: &str,
    ) -> Option<(i64, i64)> {
        let key = format!("{schema}.{table}");
        if let Some((_, schema_id, table_id)) =
            self.loaded.iter().find(|(loaded, ..)| *loaded == key)
        {
            return Some((*schema_id, *table_id));
        }
        let (database, info) = catalog.table_info_by_name(schema, table)?;
        let ids = (database.read().id, info.read().id);
        self.loaded.push((key, ids.0, ids.1));
        Some(ids)
    }
}

/// Go `GetTableReferredForeignKeys` over the catalog the job started from.
fn referred_foreign_keys(
    catalog: &SessionExtendedInfoSchema,
    schema: &str,
    table: &str,
) -> Vec<(String, String, String)> {
    crate::foreign_key_build::get_table_referred_foreign_keys(catalog, schema, table)
        .into_iter()
        .map(|referred| {
            (
                referred.child_schema.lowercase().to_owned(),
                referred.child_table.lowercase().to_owned(),
                referred.child_fk_name.lowercase().to_owned(),
            )
        })
        .collect()
}

/// Go `GetTableInfoAndCancelFaultJob` and `checkAndRenameTables` for one
/// entry: the table's stored name before this move.
#[allow(clippy::too_many_arguments)]
fn rename_one(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    tables: &mut EvolvingTables,
    label_rules: &mut LabelRuleSteps,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &tidb_model::RenameTableArgs,
    new_schema_id: i64,
) -> Result<CiString, DdlPlanError> {
    let not_exists = || {
        DdlPlanError::from(
            tidb_dbterror::CLASS_SCHEMA
                .new_std(tidb_errno::errcode::ErrNoSuchTable)
                .generate(format!(
                    "Table '{}.{}' doesn't exist",
                    info.old_schema_name.original(),
                    info.old_table_name.original()
                )),
        )
    };
    // Go `GetTableInfoAndCancelFaultJob(t, job, oldSchemaID)` by the job's
    // table id.
    let Some(mut table) = tables.get(txn, info.old_schema_id, active.job.table_id)? else {
        return Err(cancel_ddl_job(active, not_exists()));
    };
    if table.state != SchemaState::PUBLIC {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                    FormatArg::from("table"),
                    FormatArg::new(
                        table.state.to_string(),
                        table.state.0.to_string(),
                        "model.SchemaState",
                    ),
                ]),
            ),
        ));
    }
    tables.drop_table(info.old_schema_id, table.id);
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/renameTableErr") {
        if val
            .as_string()
            .is_some_and(|name| info.new_table_name.lowercase() == name)
        {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::plain_refusal("occur an error after renaming table"),
            ));
        }
    }
    let old_table_name = table.name.clone();
    let old_rules = label_rules::get_old_label_rules(
        label_rules.manager(),
        &LabelRuleTable::from_table_info(&table),
        info.old_schema_name.lowercase(),
        old_table_name.lowercase(),
    )
    .map_err(|error| {
        cancel_ddl_job(
            active,
            pd_step_error(Some("failed to get old label rules from PD"), error),
        )
    })?;
    if table.auto_id_schema_id == 0 && new_schema_id != info.old_schema_id {
        table.auto_id_schema_id = info.old_schema_id;
    }
    if new_schema_id == table.auto_id_schema_id {
        table.auto_id_schema_id = 0;
    }
    table.name = info.new_table_name.clone();
    // Go master #73233: "Renaming preserves the table ID, so advance its
    // revision to invalidate cached plans that depend on the previous
    // name-to-ID binding."
    table.revision += 1;
    let Some(new_database) = catalog.schema_by_id(new_schema_id) else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrBadDB)
                    .generate(format!("Unknown database '(Schema ID {new_schema_id})'")),
            ),
        ));
    };
    label_rules
        .push(
            label_rules::update_label_rules(
                new_database.read().name.lowercase(),
                &LabelRuleTable::from_table_info(&table),
                &old_rules,
                old_rules.old_rule_ids(),
                table.id,
            ),
            Some("failed to update the label rule to PD"),
        )
        .map_err(|error| cancel_ddl_job(active, error))?;
    tables.create(new_schema_id, table.clone_like_go());
    Ok(old_table_name)
}

/// Go `adjustForeignKeyChildTableInfoAfterRenameTable` (`RENAME TABLE`).
#[allow(clippy::too_many_arguments)]
fn adjust_foreign_key_child_table_info_after_rename_table(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    tables: &mut EvolvingTables,
    helper: &mut ForeignKeyHelper,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &tidb_model::RenameTableArgs,
    old_table_name: &CiString,
    new_schema_id: i64,
) -> Result<(), DdlPlanError> {
    if !tidb_ddl_build::table_lifecycle::rename_changes_fk_reference(
        old_table_name.original(),
        info.new_table_name.original(),
    ) {
        return Ok(());
    }
    let Some(new_database) = catalog.schema_by_id(new_schema_id) else {
        return Err(cancel_ddl_job(active, unknown_schema_id(new_schema_id)));
    };
    let referred = referred_foreign_keys(
        catalog,
        info.old_schema_name.lowercase(),
        old_table_name.lowercase(),
    );
    if referred.is_empty() {
        return Ok(());
    }
    let new_database_id = new_database.read().id;
    helper.add_loaded_table(
        info.old_schema_name.lowercase(),
        old_table_name.lowercase(),
        new_database_id,
        info.table_id,
    );
    let new_schema_name = new_database.read().name.clone();
    adjust_referred_foreign_keys_after_rename(
        catalog,
        txn,
        tables,
        helper,
        &referred,
        &new_schema_name,
        &info.new_table_name,
    )?;
    update_loaded_foreign_key_tables(txn, tables, helper)
}

/// Go `adjustForeignKeyChildTableInfoAfterRenameTables` (3a025027921): the
/// catalog's referred-FK map names tables as they were before the
/// statement, so each renamed table is registered under its first old name
/// but at its final location, and its children are pointed at its final
/// name -- a child renamed earlier in the same statement is updated in
/// place.
fn adjust_foreign_key_child_table_info_after_rename_tables(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    tables: &mut EvolvingTables,
    helper: &mut ForeignKeyHelper,
    first_rename_by_table_id: &[(i64, &tidb_model::RenameTableArgs)],
    final_rename_by_table_id: &BTreeMap<i64, &tidb_model::RenameTableArgs>,
) -> Result<(), DdlPlanError> {
    if !tidb_vardef::ENABLE_FOREIGN_KEY.load(std::sync::atomic::Ordering::SeqCst) {
        return Ok(());
    }
    for (table_id, first_rename) in first_rename_by_table_id {
        let final_rename = final_rename_by_table_id[table_id];
        helper.add_loaded_table(
            first_rename.old_schema_name.lowercase(),
            first_rename.old_table_name.lowercase(),
            final_rename.new_schema_id,
            *table_id,
        );
    }
    for (table_id, first_rename) in first_rename_by_table_id {
        let referred = referred_foreign_keys(
            catalog,
            first_rename.old_schema_name.lowercase(),
            first_rename.old_table_name.lowercase(),
        );
        if referred.is_empty() {
            continue;
        }
        let final_rename = final_rename_by_table_id[table_id];
        let Some(new_database) = catalog.schema_by_id(final_rename.new_schema_id) else {
            return Err(unknown_schema_id(final_rename.new_schema_id));
        };
        let new_schema_name = new_database.read().name.clone();
        adjust_referred_foreign_keys_after_rename(
            catalog,
            txn,
            tables,
            helper,
            &referred,
            &new_schema_name,
            &final_rename.new_table_name,
        )?;
    }
    update_loaded_foreign_key_tables(txn, tables, helper)
}

/// Go `adjustReferredForeignKeysAfterRename`: each child's foreign key now
/// references `new_schema_name.new_table_name`, in memory until
/// [`update_loaded_foreign_key_tables`] writes it.
fn adjust_referred_foreign_keys_after_rename(
    catalog: &SessionExtendedInfoSchema,
    txn: &mut JobTxn<'_>,
    tables: &mut EvolvingTables,
    helper: &mut ForeignKeyHelper,
    referred: &[(String, String, String)],
    new_schema_name: &CiString,
    new_table_name: &CiString,
) -> Result<(), DdlPlanError> {
    for (child_schema, child_table, child_fk) in referred {
        let Some((schema_id, table_id)) =
            helper.get_table_from_storage(catalog, child_schema, child_table)
        else {
            continue;
        };
        let Some(child) = tables.get(txn, schema_id, table_id)? else {
            continue;
        };
        let Some(fk) = child
            .foreign_keys
            .iter_deref()
            .find(|fk| fk.read().name.lowercase() == child_fk)
        else {
            continue;
        };
        {
            let mut fk = fk.write();
            fk.ref_schema = new_schema_name.clone();
            fk.ref_table = new_table_name.clone();
        }
        tables.put(schema_id, child);
    }
    Ok(())
}

/// Go `updateLoadedForeignKeyTables`: `updateTable` for every loaded table.
fn update_loaded_foreign_key_tables(
    txn: &mut JobTxn<'_>,
    tables: &mut EvolvingTables,
    helper: &ForeignKeyHelper,
) -> Result<(), DdlPlanError> {
    for (_, schema_id, table_id) in &helper.loaded {
        if let Some(table) = tables.get(txn, *schema_id, *table_id)? {
            tables.update(*schema_id, table);
        }
    }
    Ok(())
}

/// Go `infoschema.ErrDatabaseNotExists.GenWithStackByArgs("schema-ID: %v")`.
fn unknown_schema_id(schema_id: i64) -> DdlPlanError {
    DdlPlanError::from(
        tidb_dbterror::CLASS_SCHEMA
            .new_std(tidb_errno::errcode::ErrBadDB)
            .generate(format!("Unknown database '(Schema ID {schema_id})'")),
    )
}

/// Go `onRenameTable` / `onRenameTables` and their finishing steps.
pub(super) fn on_rename_table(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    _start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let single = active.job.type_ == ActionType::ACTION_RENAME_TABLE;
    let infos: Vec<tidb_model::RenameTableArgs> = if single {
        let args = tidb_model::get_rename_table_args(&mut active.job)
            .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
            .ok_or_else(|| DdlPlanError::Encode("RENAME TABLE job has nil args".to_owned()))?;
        let mut info = args.read().clone();
        info.new_schema_id = active.job.schema_id;
        info.table_id = active.job.table_id;
        vec![info]
    } else {
        let args = tidb_model::get_rename_tables_args(&mut active.job)
            .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
            .ok_or_else(|| DdlPlanError::Encode("RENAME TABLES job has nil args".to_owned()))?;
        let infos = args.read().rename_table_infos.get();
        infos.iter_deref().map(|info| info.read().clone()).collect()
    };
    // Go `updateSchemaVersion`'s `setSchemaVersion`; its `SetSchemaDiff` is
    // `push_version` once the diff is complete.
    let schema_version = super::set_schema_version(&txn.session(), active.job.id)?;
    let mut diff = SchemaDiff {
        version: schema_version,
        action_type: active.job.type_,
        schema_id: active.job.schema_id,
        ..SchemaDiff::default()
    };
    let mut mutations = Vec::new();
    let mut label_rules = LabelRuleSteps::new();
    if active.job.schema_state == SchemaState::PUBLIC {
        // Go `finishJobRenameTable(s)`: the old schema ids pinned to the new
        // ones, a second version, done.
        // Go `tblSchemaIDs`: a table renamed more than once in one
        // statement is read from its final schema.
        let table_schema_ids: BTreeMap<i64, i64> = infos
            .iter()
            .map(|info| (info.table_id, info.new_schema_id))
            .collect();
        let mut finished = Vec::with_capacity(infos.len());
        for info in &infos {
            let table = stored_table_by_ids(txn, table_schema_ids[&info.table_id], info.table_id)?;
            let Some(table) = table else {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::from(
                        tidb_dbterror::CLASS_SCHEMA
                            .new_std(tidb_errno::errcode::ErrNoSuchTable)
                            .generate(format!(
                                "Table '{}' doesn't exist",
                                info.new_table_name.original()
                            )),
                    ),
                ));
            };
            finished.push(table.read().clone_like_go());
        }
        set_rename_diff(&mut diff, single, &infos, |info| info.new_schema_id, active);
        push_version(txn, &diff)?;
        active.job.last_schema_version = schema_version;
        if single {
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::PUBLIC,
                schema_version,
                Some(GoShared::new(finished.remove(0))),
            );
        } else {
            active.job.finish_multiple_table_job(
                JobState::DONE,
                SchemaState::PUBLIC,
                schema_version,
                &GoSharedPointerSlice::from(finished),
            );
        }
        let mut write = job_only_write(active.job.id, mutations);
        write.schema_version = schema_version;
        write.diff = diff;
        return Ok(PersistedDdlActionStep {
            write,
            update_raw_args: true,
            run_error: None,
            reorg: None,
        });
    }
    if single {
        // Go `checkTableNotExists(newSchemaID, tableName)`.
        let info = &infos[0];
        let Some(database) = catalog.schema_by_id(info.new_schema_id) else {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_dbterror::CLASS_SCHEMA
                        .new_std(tidb_errno::errcode::ErrBadDB)
                        .generate(format!(
                            "Unknown database '(Schema ID {})'",
                            info.new_schema_id
                        )),
                ),
            ));
        };
        if catalog.table_exists(
            database.read().name.original(),
            info.new_table_name.original(),
        ) {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_dbterror::CLASS_SCHEMA
                        .new_std(tidb_errno::errcode::ErrTableExists)
                        .generate(format!(
                            "Table '{}' already exists",
                            info.new_table_name.original()
                        )),
                ),
            ));
        }
    }
    let mut tables = EvolvingTables::new();
    let mut helper = ForeignKeyHelper::default();
    let mut first_rename_by_table_id: Vec<(i64, &tidb_model::RenameTableArgs)> = Vec::new();
    let mut final_rename_by_table_id: BTreeMap<i64, &tidb_model::RenameTableArgs> = BTreeMap::new();
    for info in &infos {
        if !single {
            active.job.table_id = info.table_id;
            active.job.table_name = info.old_table_name.lowercase().to_owned().into();
        }
        let old_table_name = rename_one(
            catalog,
            txn,
            &mut tables,
            &mut label_rules,
            active,
            info,
            info.new_schema_id,
        )?;
        if single {
            adjust_foreign_key_child_table_info_after_rename_table(
                catalog,
                txn,
                &mut tables,
                &mut helper,
                active,
                info,
                &old_table_name,
                info.new_schema_id,
            )?;
        } else {
            if !first_rename_by_table_id
                .iter()
                .any(|(table_id, _)| *table_id == info.table_id)
            {
                first_rename_by_table_id.push((info.table_id, info));
            }
            final_rename_by_table_id.insert(info.table_id, info);
        }
    }
    if !single {
        adjust_foreign_key_child_table_info_after_rename_tables(
            catalog,
            txn,
            &mut tables,
            &mut helper,
            &first_rename_by_table_id,
            &final_rename_by_table_id,
        )?;
    }
    // Go `updateMaskingPolicyNamesAfterRename`. A table can be renamed more
    // than once in one statement; policy rows are keyed by table ID, so each
    // table's final schema and table name is written once. `rename_one`
    // already cancelled the job over a missing target database.
    let final_renames: Vec<&tidb_model::RenameTableArgs> = if single {
        vec![&infos[0]]
    } else {
        final_rename_by_table_id.values().copied().collect()
    };
    for info in final_renames {
        if let Some(new_database) = catalog.schema_by_id(info.new_schema_id) {
            super::masking_policy::update_masking_policy_names_after_rename(
                txn,
                info.table_id,
                &new_database.read().name,
                &info.new_table_name,
            )?;
        }
    }
    tables.write(txn)?;
    set_rename_diff(&mut diff, single, &infos, |info| info.old_schema_id, active);
    // Go `SetSchemaDiffForMultiInfos` over the foreign-key helper's tables.
    let mut seen: Vec<i64> = std::iter::once(diff.table_id)
        .chain(
            diff.affected_options
                .iter_deref()
                .map(|affected| affected.read().table_id),
        )
        .collect();
    let mut affected: Vec<AffectedOption> = diff
        .affected_options
        .iter_deref()
        .map(|affected| affected.read().clone())
        .collect();
    for (_, schema_id, table_id) in &helper.loaded {
        if seen.contains(table_id) {
            continue;
        }
        seen.push(*table_id);
        affected.push(AffectedOption {
            schema_id: *schema_id,
            old_schema_id: *schema_id,
            table_id: *table_id,
            old_table_id: *table_id,
            ..AffectedOption::default()
        });
    }
    diff.affected_options = GoSharedPointerSlice::from(affected);
    push_version(txn, &diff)?;
    active.job.last_schema_version = schema_version;
    active.job.schema_state = SchemaState::PUBLIC;
    let mut write = job_only_write(active.job.id, mutations);
    write.schema_version = schema_version;
    write.diff = diff;
    write.label_rules = label_rules.steps;
    Ok(PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: None,
        reorg: None,
    })
}

/// Go `SetSchemaDiffForRenameTable(s)`, with `old_schema` giving each
/// entry's adjusted old schema id.
fn set_rename_diff(
    diff: &mut SchemaDiff,
    single: bool,
    infos: &[tidb_model::RenameTableArgs],
    old_schema: impl Fn(&tidb_model::RenameTableArgs) -> i64,
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) {
    if single {
        diff.old_schema_id = old_schema(&infos[0]);
        diff.table_id = active.job.table_id;
        return;
    }
    let affected: Vec<AffectedOption> = infos
        .iter()
        .skip(1)
        .map(|info| AffectedOption {
            schema_id: info.new_schema_id,
            table_id: info.table_id,
            old_table_id: info.table_id,
            old_schema_id: old_schema(info),
            ..AffectedOption::default()
        })
        .collect();
    diff.table_id = infos[0].table_id;
    diff.schema_id = infos[0].new_schema_id;
    diff.old_schema_id = old_schema(&infos[0]);
    diff.affected_options = GoSharedPointerSlice::from(affected);
}

/// Go `updateSchemaVersion`'s `SetSchemaDiff`.
fn push_version(txn: &mut JobTxn<'_>, diff: &SchemaDiff) -> Result<(), DdlPlanError> {
    let meta = txn.meta();
    meta.set_schema_diff(diff)
        .map_err(|error| job_meta_error(&meta, error))
}
