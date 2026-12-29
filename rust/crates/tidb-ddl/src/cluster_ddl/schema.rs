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

//! Go `ddl/schema.go`, the owner's steps for CREATE, ALTER and DROP DATABASE,
//! with the executor methods that queue those jobs (`CreateSchemaWithInfo`,
//! `AlterSchema`, `DropSchema`).

use super::add_index::action_step;
use super::executor_alter::{Executor, ExecutorError, ExecutorResult};
use super::table::job_args;
use super::*;
use crate::executor::ExecutorStore;
use crate::OnExist;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use tidb_infoschema::infoschema_errors::{
    ERR_DATABASE_DROP_EXISTS, ERR_DATABASE_EXISTS, ERR_DATABASE_NOT_EXISTS,
};

/// Go `executor.AlterSchema`'s resolved local state, before any job runs.
pub struct AlterSchemaOptions {
    /// Go `isAlterCharsetAndCollate`, `toCharset`, `toCollate`.
    pub charset_collate: Option<(String, String)>,
    /// Go `placementPolicyRef`.
    pub placement_policy: Option<String>,
    /// Go `tiflashReplica`.
    pub tiflash_replica: Option<(u64, Vec<String>)>,
    /// Go `modifyReadOnlyOption` and `readOnly` (bf712cf67f6): `READ ONLY
    /// = 1` asks for read-only, `0` or `DEFAULT` for read-write.
    pub read_only: Option<bool>,
}

/// Go `executor.AlterSchema`: validate every option before the first job.
pub fn resolve_schema_options(
    options: &[tidb_ast::DatabaseOption],
    context: &dyn DdlSessionContext,
) -> Result<AlterSchemaOptions, DdlPlanError> {
    use tidb_ast::DatabaseOption;
    if options
        .iter()
        .filter(|o| matches!(o, DatabaseOption::SetTiFlashReplica { .. }))
        .count()
        > 1
    {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_RUN_MULTI_SCHEMA_CHANGES
                .gen_with_stack_by_args(&["set tiflash replica".into()]),
        ));
    }
    let mut charset = String::new();
    let mut collate = String::new();
    let mut alter_charset = false;
    let mut placement_policy = None;
    let mut tiflash_replica = None;
    let mut read_only = None;
    for option in options {
        let selected = match option {
            DatabaseOption::CharacterSet(value) => {
                alter_charset = true;
                Some(value.clone())
            }
            DatabaseOption::Collate(value) => {
                let info = tidb_datatype::get_collation_by_name(value).map_err(DdlPlanError::from)?;
                collate = info.name;
                alter_charset = true;
                Some(info.charset_name)
            }
            DatabaseOption::PlacementPolicy(value) => {
                placement_policy = Some(value.clone());
                None
            }
            DatabaseOption::SetTiFlashReplica { count, labels } => {
                tiflash_replica = Some((*count, labels.clone()));
                None
            }
            DatabaseOption::ReadOnly(value) => {
                // Go `databaseReadOnly`: "1" is read-only, "0" or "default"
                // read-write.
                read_only = Some(value == "1");
                None
            }
            DatabaseOption::Encryption(_) => None,
        };
        if let Some(selected) = selected {
            if charset.is_empty() {
                charset = selected;
            } else if charset != selected {
                return Err(DdlPlanError::from(
                    tidb_dbterror::ERR_CONFLICTING_DECLARATIONS
                        .gen_with_stack_by_args(&[charset.into(), selected.into()]),
                ));
            }
        }
    }
    let charset_collate = if alter_charset {
        if collate.is_empty() {
            collate = tidb_ddl_build::column_types::get_default_collation(
                &charset,
                context.default_collation_for_utf8mb4(),
            )
            .map_err(DdlPlanError::from_mysql_error)?;
        }
        Some((charset, collate))
    } else {
        None
    };
    Ok(AlterSchemaOptions {
        charset_collate,
        placement_policy,
        tiflash_replica,
        read_only,
    })
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.CreateSchema`.
    pub(crate) fn create_schema(
        &mut self,
        name: &str,
        if_not_exists: bool,
        options: &[tidb_ast::DatabaseOption],
    ) -> ExecutorResult {
        let (charset, collate) = database_charset_collation(options, self.context)?;
        let policy = options.iter().rev().find_map(|option| match option {
            tidb_ast::DatabaseOption::PlacementPolicy(policy) => policy_ref_named(policy),
            _ => None,
        });
        self.create_schema_with_info(
            DBInfo {
                name: CiString::new(name),
                charset,
                collate,
                placement_policy_ref: policy,
                ..DBInfo::default()
            },
            OnExist::if_not_exists(if_not_exists),
        )
    }

    /// Go `executor.CreateSchemaWithInfo`.
    pub(crate) fn create_schema_with_info(&mut self, mut info: DBInfo, on_exist: OnExist) -> ExecutorResult {
        if self.info_schema()?.schema_by_name(info.name.original()).is_some() {
            // Go keeps the stack: the error may be seen as an error.
            let error = ERR_DATABASE_EXISTS.gen_with_stack_by_args(&[info.name.original().into()]);
            return match on_exist {
                OnExist::Ignore => {
                    self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
                    Ok(())
                }
                // Go: "can we implement MariaDB's CREATE OR REPLACE SCHEMA?"
                OnExist::Error | OnExist::Replace => Err(error.into()),
            };
        }
        // Go (bf712cf67f6, 8419665a010): a read-only database (BR restore
        // carries the flag) needs every node to enforce it, checked after an
        // existing schema has answered.
        if info.read_only {
            check_schema_read_only_compatibility()?;
        }
        // Go `checkTooLongSchema`.
        tidb_ddl_build::check_too_long_identifier(info.name.lowercase())?;
        tidb_ddl_build::table_info_build::check_charset_and_collation(&info.charset, &info.collate)?;
        self.handle_database_placement(&mut info)?;
        let mut job = session_job(self.context, ActionType::ACTION_CREATE_SCHEMA);
        job.schema_name = info.name.lowercase().into();
        job.involving_schema_info = involving_schema(info.name.lowercase(), info.placement_policy_ref.as_ref());
        // `assignGIDsForJobs` draws the schema id.
        let args = tidb_model::CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(info))),
        };
        let submitted = self.do_ddl_job2(job, JobArgsValue::CreateSchema(Some(GoShared::new(args))));
        self.ignore_job_error(submitted, on_exist == OnExist::Ignore, &ERR_DATABASE_EXISTS)
    }

    /// Go `executor.DropSchema`.
    pub(crate) fn drop_schema(&mut self, name: &str, if_exists: bool) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let not_exists = || {
            if if_exists {
                return Ok(());
            }
            Err(ERR_DATABASE_DROP_EXISTS.gen_with_stack_by_args(&[name.into()]).into())
        };
        let Some(schema) = catalog.schema_by_name(name) else {
            return not_exists();
        };
        let fk_check = self.context.foreign_key_checks();
        let job = {
            let schema = schema.read();
            let lower = schema.name.lowercase();
            if tidb_ddl_build::ddl_executor::is_system_schema_in_next_gen(lower) {
                return Err(tidb_dbterror::ERR_FORBIDDEN_DDL
                    .fast_gen_by_args(&[format!("Drop '{lower}' database").into()])
                    .into());
            }
            super::foreign_key::check_database_has_foreign_key_referred(&catalog, schema.name.original(), fk_check)?;
            let mut job = session_job(self.context, ActionType::ACTION_DROP_SCHEMA);
            job.schema_id = schema.id;
            job.schema_name = lower.into();
            job.schema_state = schema.state;
            job.involving_schema_info = involving_schema(lower, None);
            job
        };
        let args = tidb_model::DropSchemaArgs {
            fk_check: GoField::new(fk_check),
            ..tidb_model::DropSchemaArgs::default()
        };
        match self.do_ddl_job2(job, JobArgsValue::DropSchema(Some(GoShared::new(args)))) {
            // The owner answers a database another job dropped with
            // `ErrDatabaseDropExists` (`checkSchemaExistAndCancelNotExistJob`).
            Err(ExecutorError::Job(error))
                if error.equal(&ERR_DATABASE_NOT_EXISTS) || error.equal(&ERR_DATABASE_DROP_EXISTS) =>
            {
                not_exists()
            }
            result => result,
        }
    }

    /// Go `executor.AlterSchema`; the session runs the TiFlash replica loop
    /// (`ModifySchemaSetTiFlashReplica`).
    pub(crate) fn alter_schema(&mut self, name: &str, options: &[tidb_ast::DatabaseOption]) -> ExecutorResult {
        let options = resolve_schema_options(options, self.context)?;
        if let Some((charset, collate)) = &options.charset_collate {
            self.modify_schema_charset_and_collate(name, charset, collate)?;
        }
        if let Some(policy) = &options.placement_policy {
            self.modify_schema_default_placement(name, policy)?;
        }
        if let Some(read_only) = options.read_only {
            self.modify_schema_read_only_state(name, read_only)?;
        }
        Ok(())
    }

    /// The `action` job on the whole database `schema`, which refers to
    /// `args`' placement policy.
    fn modify_schema(
        &mut self,
        action: ActionType,
        schema: &GoShared<DBInfo>,
        args: tidb_model::ModifySchemaArgs,
    ) -> ExecutorResult {
        let mut job = session_job(self.context, action);
        {
            let schema = schema.read();
            job.schema_id = schema.id;
            job.schema_name = schema.name.lowercase().into();
            job.involving_schema_info =
                involving_schema(schema.name.lowercase(), args.policy_ref.get().as_ref());
        }
        self.do_ddl_job2(job, JobArgsValue::ModifySchema(Some(GoShared::new(args))))
    }

    /// Go `executor.ModifySchemaCharsetAndCollate`.
    fn modify_schema_charset_and_collate(&mut self, name: &str, charset: &str, collate: &str) -> ExecutorResult {
        let schema = self.schema_by_name(name)?;
        if schema.read().charset == charset && schema.read().collate == collate {
            return Ok(());
        }
        self.modify_schema(
            ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE,
            &schema,
            tidb_model::ModifySchemaArgs {
                to_charset: GoField::new(charset.into()),
                to_collate: GoField::new(collate.into()),
                ..tidb_model::ModifySchemaArgs::default()
            },
        )
    }

    /// Go `executor.ModifySchemaDefaultPlacement`.
    fn modify_schema_default_placement(&mut self, name: &str, placement_policy: &str) -> ExecutorResult {
        let schema = self.schema_by_name(name)?;
        if self.check_ignore_placement_ddl() {
            return Ok(());
        }
        let policy_ref = check_and_normalize_placement_policy(self.snapshot()?, policy_ref_named(placement_policy))?;
        self.modify_schema(
            ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT,
            &schema,
            tidb_model::ModifySchemaArgs {
                policy_ref: GoField::new(policy_ref),
                ..tidb_model::ModifySchemaArgs::default()
            },
        )
    }

    /// Go `executor.modifySchemaReadOnlyState` (bf712cf67f6): a job over the
    /// whole database, submitted even when the flag already matches, since a
    /// pending transition publishes its flag before existing transactions
    /// drain.
    fn modify_schema_read_only_state(&mut self, name: &str, read_only: bool) -> ExecutorResult {
        let lower = name.go_to_lower();
        if tidb_metadef::is_mem_or_sys_db(&lower) {
            return Err(tidb_dbterror::ERR_ACCESS_SYSTEM_DB_REJECTED
                .gen_with_stack_by_args(&[lower.into()])
                .into());
        }
        if read_only {
            check_schema_read_only_compatibility()?;
        }
        let schema = self.schema_by_name(name)?;
        self.modify_schema(
            ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY,
            &schema,
            tidb_model::ModifySchemaArgs {
                read_only: GoField::new(read_only),
                // Go `TxnCtx.StartTS`: a DDL statement here runs outside a
                // session transaction, so no transaction of its own is
                // excluded from the drain.
                ddl_start_ts: GoField::new(0),
                ..tidb_model::ModifySchemaArgs::default()
            },
        )
    }
}

/// Go `onCreateSchema`: publishes the job's database in one step.
pub(super) fn on_create_schema(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_create_schema_args)?;
    let db_info = args
        .read()
        .db_info
        .get()
        .ok_or_else(|| DdlPlanError::Encode("CREATE SCHEMA job has nil db_info".to_owned()))?;
    {
        let mut db_info = db_info.write();
        db_info.id = active.job.schema_id;
        db_info.state = SchemaState::NONE;
    }
    check_schema_not_exists(catalog, &db_info.read()).map_err(|error| cancel_ddl_job(active, error))?;
    // Go (bf712cf67f6, 8419665a010): a read-only database needs every node to
    // enforce the flag.
    if db_info.read().read_only {
        check_schema_read_only_compatibility().map_err(|error| cancel_ddl_job(active, error))?;
    }
    let mut write = update_schema_version(txn, active, &[])?;
    // none -> public
    db_info.write().state = SchemaState::PUBLIC;
    let meta = txn.meta();
    meta.create_database(&db_info.read()).map_err(|error| job_meta_error(&meta, error))?;
    active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, write.schema_version, Some(db_info));
    write.created_id = Some(active.job.schema_id);
    Ok(action_step(write))
}

/// Go `checkSchemaNotExists`: neither the name nor the ID is taken. See
/// [`super::table::check_table_not_exists`] for why the info schema alone
/// answers.
fn check_schema_not_exists(catalog: &SessionExtendedInfoSchema, db_info: &DBInfo) -> Result<(), DdlPlanError> {
    let name = db_info.name.original();
    if catalog.schema_by_name(name).is_some() || catalog.schema_by_id(db_info.id).is_some() {
        return Err(ERR_DATABASE_EXISTS.gen_with_stack_by_args(&[name.into()]).into());
    }
    Ok(())
}

/// Go `onModifySchemaCharsetAndCollate` / `onModifySchemaDefaultPlacement`.
pub(super) fn on_modify_schema_charset_and_collate(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_modify_schema_args)?;
    let database = check_schema_exist_and_cancel_not_exist_job(txn, active)?;
    let mut info = database.read().clone();
    let unchanged = if active.job.type_ == ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE {
        let (charset, collate) = {
            let args = args.read();
            (
                args.to_charset.get().to_string(),
                args.to_collate.get().to_string(),
            )
        };
        let unchanged = info.charset == charset && info.collate == collate;
        info.charset = charset;
        info.collate = collate;
        unchanged
    } else {
        let reference = args.read().policy_ref.get();
        // Double check the policy still exists while the job runs.
        placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(txn, active, &reference)?;
        let wanted = reference.as_ref().map(|reference| reference.read().clone());
        let current = info
            .placement_policy_ref
            .as_ref()
            .map(|reference| reference.read().clone());
        let unchanged = wanted.is_some() && current == wanted;
        info.placement_policy_ref = reference;
        unchanged
    };
    if unchanged {
        active.job.finish_db_job(
            JobState::DONE,
            SchemaState::PUBLIC,
            0,
            Some(GoShared::new(database.read().clone())),
        );
        return Ok(action_step(job_only_write(active.job.id, Vec::new())));
    }
    // Go: `UpdateDatabase`, then `updateSchemaVersion`.
    let meta = txn.meta();
    meta.update_database(&info)
        .map_err(|error| job_meta_error(&meta, error))?;
    let write = update_schema_version(txn, active, &[])?;
    active.job.finish_db_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        write.schema_version,
        Some(GoShared::new(info)),
    );
    Ok(action_step(write))
}

/// Go `ModifySchemaSetTiFlashReplica`'s checks before its job loop, over the
/// latest schema: the database exists (1049), is not a memory or system
/// schema (8200), and holds a table (Go `ErrEmptyDatabase`). Answers the
/// database as stored and its tables (Go `SchemaTableInfos`).
///
/// # Errors
///
/// Those three refusals.
pub fn schema_tiflash_replica_tables<'catalog>(
    catalog: &'catalog SessionExtendedInfoSchema,
    name: &str,
) -> Result<(GoShared<DBInfo>, Vec<GoShared<TableInfo>>), DdlPlanError> {
    let Some(database) = catalog.schema_by_name(name) else {
        return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                .gen_with_stack_by_args(&[name.into()]),
        )));
    };
    if tidb_metadef::is_mem_or_sys_db(database.read().name.lowercase()) {
        return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_TI_FLASH_OPERATION_FOR_SYS_OR_MEM_TABLE
                .gen_with_stack_by_args(&[]),
        )));
    }
    // Go `is.SchemaTableInfos`.
    let tables = catalog
        .schema_table_infos(database.read().name.original())
        .map_err(DdlPlanError::Meta)?;
    if tables.is_empty() {
        return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_EMPTY_DATABASE
                .gen_with_stack(format!("Empty database '{name}'")),
        )));
    }
    Ok((database.clone(), tables))
}

/// Go `getPendingTiFlashTableCount`'s count: tables outside the memory and
/// system schemas whose TiFlash replica is not available yet.
#[must_use]
pub fn pending_tiflash_table_count(catalog: &SessionExtendedInfoSchema) -> u32 {
    // Go `is.ListTablesWithSpecialAttribute(TiFlashAttribute)`.
    let count = catalog
        .list_tables_with_special_attribute(|table| table.tiflash_replica.is_some())
        .into_iter()
        .filter(|(database, _)| !tidb_metadef::is_mem_or_sys_db(database.lowercase()))
        .flat_map(|(_, tables)| tables)
        .filter(|table| {
            table
                .read()
                .tiflash_replica
                .as_ref()
                .is_some_and(|replica| !replica.read().available)
        })
        .count();
    u32::try_from(count).unwrap_or(u32::MAX)
}

/// Go `checkSchemaReadOnlyCompatibility` (bf712cf67f6): every TiDB in the
/// cluster advertises `SchemaReadOnly`, so none of them drops the flag.
pub(crate) fn check_schema_read_only_compatibility() -> Result<(), DdlPlanError> {
    let servers = tidb_domain_infosync::info_syncer::get_all_server_info()
        .map_err(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)))?;
    if servers.is_empty() {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
            "cannot determine whether all TiDB nodes support database read-only mode".to_owned(),
        )));
    }
    if servers.values().any(|server| !server.static_info.schema_read_only) {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
            "some TiDB nodes do not support database read-only mode; finish upgrading all nodes before enabling it"
                .to_owned(),
        )));
    }
    Ok(())
}

/// Go `executeReadOnlyTxnQuery` requires a complete cluster transaction scan:
/// a node that cannot answer is a warning rather than an error of a cluster
/// information table.
fn execute_read_only_txn_query(
    ctx: &tidb_gocontext::Context,
    session: &tidb_ddl_session::DdlSession,
    sql: &str,
    label: &str,
) -> Result<Vec<Vec<tidb_datatype::Datum>>, DdlPlanError> {
    let rows = session
        .execute(ctx, sql, label, &[])
        .map(Option::unwrap_or_default)
        .map_err(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::of_cause(&*error)))?;
    let mut scan = ReadOnlyTxnScan { sql: sql.to_owned(), rows, warnings: session.session().statement_warnings() };
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterReadOnlyTxnQuery", &mut scan);
    match scan.warnings.first() {
        Some(warning) => Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(format!(
            "incomplete transaction scan for database read-only transition: {}",
            warning.err
        )))),
        None => Ok(scan.rows),
    }
}

/// What the `afterReadOnlyTxnQuery` failpoint sees of a transaction scan.
pub struct ReadOnlyTxnScan {
    /// The statement.
    pub sql: String,
    /// Its rows.
    pub rows: Vec<Vec<tidb_datatype::Datum>>,
    /// Its warnings.
    pub warnings: Vec<tidb_context::SqlWarn>,
}

/// Go `getUncommittedTxnIDs`: the transactions other than the DDL's own,
/// started before now, that touched a table of the database.
fn get_uncommitted_txn_ids(
    ctx: &tidb_gocontext::Context,
    txn: &mut JobTxn<'_>,
    pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    session: &tidb_ddl_session::DdlSession,
    target_db_id: i64,
    trx_table_name: &str,
    ddl_start_ts: u64,
) -> Result<std::collections::BTreeSet<i64>, DdlPlanError> {
    let curr_ts = pool
        .current_version()
        .map_err(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error.to_string())))?;
    let sql = format!(
        "SELECT RELATED_TABLE_IDS, ID FROM INFORMATION_SCHEMA.{trx_table_name} WHERE ID != {ddl_start_ts} AND ID < {curr_ts}"
    );
    let started = std::time::Instant::now();
    let rows = execute_read_only_txn_query(ctx, session, &sql, "get uncommitted txn id")?;
    let query_dur = started.elapsed();
    let meta = txn.meta();
    let mut ids = std::collections::BTreeSet::new();
    for row in rows {
        let txn_id = row.get(1).map_or(0, tidb_datatype::Datum::get_int64);
        let related_table_ids = row
            .first()
            .map(|datum| String::from_utf8_lossy(datum.go_bytes()).into_owned())
            .unwrap_or_default();
        if related_table_ids.is_empty() {
            continue;
        }
        for table_id in related_table_ids.split(',') {
            let id: i64 = table_id.parse().map_err(|error: std::num::ParseIntError| {
                DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error.to_string()))
            })?;
            // A transaction can retain IDs dropped after MDL was disabled:
            // read the target database's authoritative metadata so those and
            // other databases' IDs are skipped without hiding storage errors.
            let table = meta.table(target_db_id, id).map_err(|error| job_meta_error(&meta, error))?;
            if table.is_some() {
                ids.insert(txn_id);
                break;
            }
        }
    }
    tidb_ddl_logutil::ddl_logger().info(
        "get uncommitted txn id",
        &[
            tidb_log::Field::new("txn count", tidb_log::Value::I64(ids.len() as i64)),
            tidb_log::Field::duration("query time", query_dur),
            tidb_log::Field::duration("parse time", started.elapsed().saturating_sub(query_dur)),
        ],
    );
    Ok(ids)
}

/// Go `worker.onModifySchemaReadOnly` (bf712cf67f6): read-write goes in one
/// step; read-only publishes the flag (`StatePendingReadOnly`), waits until
/// every transaction that touched the database before it has ended, then
/// publishes again and finishes.
pub(super) fn on_modify_schema_read_only(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sessions: &DdlStepWorker,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_modify_schema_args)?;
    let (read_only, ddl_start_ts) = {
        let args = args.read();
        (args.read_only.get(), args.ddl_start_ts.get())
    };
    let database = check_schema_exist_and_cancel_not_exist_job(txn, active)?;
    let mut info = database.read().clone();

    if active.job.schema_state == SchemaState::NONE && info.read_only == read_only {
        active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, 0, Some(GoShared::new(info)));
        return Ok(action_step(job_only_write(active.job.id, Vec::new())));
    }
    // A failed step discards its metadata writes but persists job progress.
    // Retry publication if that happened before the flag became effective.
    if active.job.schema_state == SchemaState::PENDING_READ_ONLY && info.read_only != read_only {
        active.job.schema_state = SchemaState::NONE;
    }
    // Go `UpdateDatabase`, then `updateSchemaVersion`.
    let publish = |txn: &mut JobTxn<'_>, active: &mut ActiveDdlJob, info: &tidb_model::DBInfo| {
        let meta = txn.meta();
        meta.update_database(info).map_err(|error| job_meta_error(&meta, error))?;
        update_schema_version(txn, active, &[])
    };
    // If the database is set to read-write from read-only, no middle state.
    if info.read_only && !read_only {
        // Record progress before any metadata mutation.
        active.job.schema_state = SchemaState::PENDING_READ_ONLY;
        info.read_only = read_only;
        let write = publish(txn, active, &info)?;
        let mut injected = Ok(());
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnly2ReadWrite", |_| {
            injected = Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                "mock error at read only to read write".to_owned(),
            )));
        });
        injected?;
        active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, write.schema_version, Some(GoShared::new(info)));
        return Ok(action_step(write));
    }
    let mut trx_table_name = "CLUSTER_TIDB_TRX";
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", |_| {
        trx_table_name = "TIDB_TRX";
    });

    match active.job.schema_state {
        SchemaState::NONE => {
            if let Err(error) = check_schema_read_only_compatibility() {
                return Err(cancel_ddl_job(active, error));
            }
            // In-flight physical ingestion may continue writing after the
            // database becomes read-only: IMPORT INTO checks read-only mode
            // only at statement entry. Rollback can skip StateNone only
            // because all mutations follow this assignment.
            active.job.schema_state = SchemaState::PENDING_READ_ONLY;
            info.read_only = read_only;
            let write = publish(txn, active, &info).map_err(|error| cancel_ddl_job(active, error))?;
            let mut injected = Ok(());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStateNone", |_| {
                injected = Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                    "mock error at StateNone".to_owned(),
                )));
            });
            injected?;
            Ok(action_step(write))
        }
        SchemaState::PENDING_READ_ONLY => {
            let pool = sessions.sess_pool.as_ref();
            let session = pool.open_sql_session().map_err(DdlPlanError::from_mysql_error)?;
            let job_id = active.job.id;
            crate::real_tikv_ddl::add_index_reorg::with_step_ctx(pool, job_id, sessions.check_owner.as_ref(), |ctx| {
                let mut uncommitted = get_uncommitted_txn_ids(ctx, txn, pool, &session, info.id, trx_table_name, ddl_start_ts);
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStatePendingReadOnly", |_| {
                    uncommitted = Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                        "mock error at StatePendingReadOnly".to_owned(),
                    )));
                });
                let mut uncommitted = uncommitted?;
                // Check and wait for every uncommitted transaction.
                while !uncommitted.is_empty() {
                    if ctx.sleep(std::time::Duration::from_millis(300)) {
                        let error = ctx.err().map_or_else(String::new, |error| error.to_string());
                        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)));
                    }
                    // The cluster table enumerates all connections even with an
                    // ID predicate, so confirm the whole pending set in one scan.
                    let ids = uncommitted.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
                    let rows = execute_read_only_txn_query(
                        ctx,
                        &session,
                        &format!("SELECT ID FROM INFORMATION_SCHEMA.{trx_table_name} WHERE ID IN ({ids})"),
                        "check if txns committed",
                    )?;
                    let active_ids: std::collections::BTreeSet<i64> = rows
                        .iter()
                        .filter_map(|row| row.first().map(tidb_datatype::Datum::get_int64))
                        .collect();
                    uncommitted.retain(|txn_id| {
                        let still_active = active_ids.contains(txn_id);
                        if still_active {
                            tidb_ddl_logutil::ddl_logger().info(
                                "uncommitted txn block read only ddl",
                                &[
                                    tidb_log::Field::new("txn ID", tidb_log::Value::I64(*txn_id)),
                                    tidb_log::Field::new("job ID", tidb_log::Value::I64(job_id)),
                                ],
                            );
                        }
                        still_active
                    });
                    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", &mut uncommitted);
                }
                Ok::<_, DdlPlanError>(())
            })?;
            let write = publish(txn, active, &info)?;
            active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, write.schema_version, Some(GoShared::new(info)));
            Ok(action_step(write))
        }
        _ => Ok(action_step(job_only_write(active.job.id, Vec::new()))),
    }
}

/// Go `rollbackModifySchemaReadOnly` (bf712cf67f6): a job cancelled before
/// any metadata write is just cancelled; otherwise the database gets the
/// opposite of the requested flag back.
pub(super) fn rollback_modify_schema_read_only(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // The execution path records progress before writing database metadata:
    // a cancelled queued job must not undo a preceding job's change.
    if active.job.schema_state == SchemaState::NONE {
        return Err(super::cancelled_ddl_job(active));
    }
    let meta = txn.meta();
    let database = meta
        .database(active.job.schema_id)
        .map_err(|error| job_meta_error(&meta, error))?;
    let args = tidb_model::get_modify_schema_args(&mut active.job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?
        .ok_or_else(|| DdlPlanError::Encode("ALTER DATABASE READ ONLY job has nil args".to_owned()))?;
    let mut info = database.unwrap_or_default();
    info.read_only = !args.read().read_only.get();
    meta.update_database(&info).map_err(|error| job_meta_error(&meta, error))?;
    let write = update_schema_version(txn, active, &[])?;
    active.job.state = JobState::ROLLBACK_DONE;
    active.job.schema_state = SchemaState::NONE;
    if active.job.error.is_none() {
        active.job.error = Some(GoShared::new(
            tidb_dbterror::ERR_CANCELLED_DDL_JOB.generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
        ));
    }
    Ok(action_step(write))
}

/// Go `checkSchemaReadOnlyBeforeJob` (bf712cf67f6): closes the gap between
/// statement preprocessing and a queued DDL's execution. Shared dependencies
/// are read sources; a missing database is left to the operation's own
/// error.
pub(super) fn check_schema_read_only_before_job(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    job: &tidb_model::Job,
) -> Result<(), DdlPlanError> {
    for target in job.get_involving_schema_info().snapshot() {
        let database = target.database.to_string();
        if target.mode != tidb_model::InvolvingSchemaInfoMode::EXCLUSIVE
            || database == tidb_model::job::INVOLVING_NONE
            || database == tidb_model::job::INVOLVING_ALL
        {
            continue;
        }
        let Some(latest) = catalog.schema_by_name(&database) else {
            continue;
        };
        let id = latest.read().id;
        let meta = txn.meta();
        let stored = meta.database(id).map_err(|error| job_meta_error(&meta, error));
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/afterSchemaReadOnlyPrecheckRead",
            &mut (job.id, stored.is_err()),
        );
        if let Some(stored) = stored? {
            if stored.read_only {
                return Err(DdlPlanError::from(
                    tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE
                        .gen_with_stack_by_args(&[stored.name.original().to_owned().into()]),
                ));
            }
        }
    }
    Ok(())
}

/// Go `labelRuleLookupBatchSize`: the number of label rule IDs sent to PD in
/// one lookup request.
const LABEL_RULE_LOOKUP_BATCH_SIZE: usize = 10000;
/// Go `maxDropSchemaEventSize`: the size in bytes of the encoded tables and
/// partitions above which a drop schema event is split, to keep the events
/// small since each one is stored as a single row. An event with a single
/// table can still be larger.
const MAX_DROP_SCHEMA_EVENT_SIZE: usize = 2 * 1024 * 1024;

/// Go `existingLabelRuleIDs` (aa35ae3bb3d): the IDs in `rule_ids` that have
/// a label rule in PD. PD persists the deletion of every rule ID in a patch
/// whether or not the rule exists, which takes seconds for a schema with
/// many partitions, while label rules are rare. So look up the existing
/// rules first, to only delete those.
fn existing_label_rule_ids(
    manager: &dyn tidb_domain_infosync::label_manager::LabelRuleManager,
    rule_ids: &[String],
) -> Result<Vec<String>, String> {
    let mut existing = Vec::new();
    for batch in rule_ids.chunks(LABEL_RULE_LOOKUP_BATCH_SIZE) {
        let rules = manager.get_label_rules(batch)?;
        // Go through the requested IDs instead of the returned rules, to
        // keep the order of the IDs and to never delete a rule that was not
        // asked for.
        existing.extend(batch.iter().filter(|id| rules.contains_key(*id)).cloned());
    }
    Ok(existing)
}

/// Go `dropSchemaEventBatchEnd` (aa35ae3bb3d): the end (exclusive) of the
/// batch of tables starting at `start` that goes into one drop schema
/// event. A batch has at most `max_tables` tables and at most `max_size`
/// bytes of encoded tables, but always at least one table.
fn drop_schema_event_batch_end(
    tables: &[tidb_ddl_notifier::MiniTableInfoForSchemaEvent],
    start: usize,
    max_tables: usize,
    max_size: usize,
) -> Result<usize, DdlPlanError> {
    let (mut end, mut size) = (start, 0);
    while end < tables.len() && end - start < max_tables {
        // The size depends on the number of partitions and on the names,
        // which can take several bytes per character, so measure the
        // encoded table.
        let data = tidb_model::serde_helpers::to_go_json(&tables[end])
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
        size += data.len();
        if end > start && size > max_size {
            break;
        }
        end += 1;
    }
    Ok(end)
}

/// Go `worker.onDropSchema`: public, write only, delete only, gone, one
/// version for each; the tables' rows are left to the delete range.
pub(super) fn on_drop_schema(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut db_info = check_schema_exist_and_cancel_not_exist_job(txn, active)?.read().clone();
    if db_info.state == SchemaState::PUBLIC {
        super::foreign_key::check_database_has_foreign_key_referred_in_owner(catalog, active)?;
    }
    let mut write = update_schema_version(txn, active, &[])?;
    match db_info.state {
        SchemaState::PUBLIC => {
            // public -> write only
            let tables = job_schema_tables(txn, active.job.schema_id)?
                .iter()
                .map(LabelRuleTable::from_table_info)
                .collect::<Vec<_>>();
            let rule_ids = label_rules::drop_schema_label_rule_ids(txn.keyspace(), &active.job.schema_name.to_string(), &tables);
            let mut label_rules = LabelRuleSteps::new();
            let mut rule_ids = existing_label_rule_ids(label_rules.manager(), &rule_ids)
                .map_err(|error| cancel_ddl_job(active, pd_step_error(None, error)))?;
            db_info.state = SchemaState::WRITE_ONLY;
            update_database(txn, &db_info)?;
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/dropSchemaDeleteLabelRules", &mut rule_ids);
            label_rules.push(label_rules::drop_schema_label_rules(rule_ids), None)?;
            write.label_rules = label_rules.steps;
        }
        SchemaState::WRITE_ONLY => {
            // write only -> delete only
            db_info.state = SchemaState::DELETE_ONLY;
            update_database(txn, &db_info)?;
        }
        SchemaState::DELETE_ONLY => {
            db_info.state = SchemaState::NONE;
            drop_database(txn, active, &db_info)?;
            active.job.finish_db_job(
                JobState::DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(db_info.clone())),
            );
        }
        // We can't enter here.
        state => return Err(DdlPlanError::plain_refusal(format!("invalid db state {state}"))),
    }
    active.job.schema_state = db_info.state;
    Ok(action_step(write))
}

/// Go `metaMut.UpdateDatabase(dbInfo)`.
fn update_database(txn: &mut JobTxn<'_>, db_info: &DBInfo) -> Result<(), DdlPlanError> {
    let meta = txn.meta();
    meta.update_database(db_info).map_err(|error| job_meta_error(&meta, error))
}

/// `onDropSchema`'s last step: the database's metadata goes, with what else
/// names its tables, and the job records their IDs for the delete range.
fn drop_database(txn: &mut JobTxn<'_>, active: &mut ActiveDdlJob, db_info: &DBInfo) -> Result<(), DdlPlanError> {
    let tables = job_schema_tables(txn, active.job.schema_id)?;
    // Keep affinity groups until delete-range GC so flashback/recover can
    // retain the dropped database's affinity groups. `doGCAffinityGroups`
    // removes them later.
    let has_affinity_tables = tables.iter().any(|table| table.affinity.is_some());
    update_database(txn, db_info)?;
    masking_policy::drop_masking_policies_by_db_name(txn, db_info.name.lowercase())
        .map_err(DdlPlanError::from_mysql_error)?;
    // The tables' own meta keys go with the database's hash.
    {
        let meta = txn.meta();
        meta.drop_database(db_info.id).map_err(|error| job_meta_error(&meta, error))?;
    }

    // Refresh and purge records drive MView and MLog maintenance, so their
    // cleanup must roll back DROP DATABASE on failure. Refresh alerts are
    // advisory state, so retaining stale alerts is preferable to blocking DDL.
    let mview_ids: Vec<i64> =
        tables.iter().filter(|table| table.materialized_view.is_some()).map(|table| table.id).collect();
    for id in &mview_ids {
        materialized_view::delete_create_materialized_view_refresh_info(txn, *id)?;
    }
    let alerts = mview_ids
        .iter()
        .try_for_each(|id| materialized_view::delete_create_materialized_view_refresh_alert(txn, *id));
    if let Err(error) = alerts {
        tidb_ddl_logutil::ddl_logger().warn(
            "drop schema: failed to delete materialized view refresh alerts",
            &[
                tidb_log::Field::new("schemaName", tidb_log::Value::Str(active.job.schema_name.to_string())),
                tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
            ],
        );
    }
    for table in tables.iter().filter(|table| table.materialized_view_log.is_some()) {
        materialized_view::delete_materialized_view_log_purge_info(txn, table.id)?;
    }

    // Split tables into multiple jobs to avoid too big records in the
    // notifier.
    const TOO_MANY_TABLES_THRESHOLD: usize = 100_000;
    let tables_per_job = if tables.len() > TOO_MANY_TABLES_THRESHOLD { 500 } else { 100 };
    let mut max_event_size = MAX_DROP_SCHEMA_EVENT_SIZE;
    // Zero means that the size of an entry is not limited.
    let entry_size_limit = tidb_kv::txn_entry_size_limit();
    if entry_size_limit > 0 {
        max_event_size = max_event_size.min(usize::try_from(entry_size_limit / 2).unwrap_or(usize::MAX));
    }
    let mini_tables: Vec<_> = tables.iter().map(tidb_ddl_notifier::MiniTableInfoForSchemaEvent::new).collect();
    let (mut start, mut sub_job_id) = (0, 0);
    while start < mini_tables.len() {
        let end = drop_schema_event_batch_end(&mini_tables, start, tables_per_job, max_event_size)?;
        let event = SchemaChangeEvent::new_drop_schema_event(db_info, &mini_tables[start..end]);
        async_notify_event(txn, event, &active.job, sub_job_id)?;
        start = end;
        sub_job_id += 1;
    }

    // Go `appendPhysicalTableIDs`: each table's ID, then its partitions'.
    let dropped_ids: Vec<i64> = tables
        .iter()
        .flat_map(|table| std::iter::once(table.id).chain(add_index::partition_ids(table)))
        .collect();
    active.job.fill_finished_args(Some(GoShared::new(tidb_model::DropSchemaArgs {
        all_dropped_table_ids: GoField::new(GoSharedSlice::from_vec(dropped_ids)),
        has_affinity_tables: GoField::new(Some(has_affinity_tables)),
        ..tidb_model::DropSchemaArgs::default()
    })));
    Ok(())
}

/// Go `executor.CreateSchema`: the pair the options name, the last one of a
/// kind winning, over `@@character_set_server` and `@@collation_server`. When
/// the collation is not of the charset, the one the statement did not name
/// gives way.
pub fn database_charset_collation(
    options: &[DatabaseOption],
    context: &dyn DdlSessionContext,
) -> Result<(String, String), DdlAdmissionError> {
    let vars = context.ddl_reorg_vars();
    let default_utf8mb4 = context.default_collation_for_utf8mb4();
    let mut charset = vars.server_charset.as_str();
    let mut collate = vars.server_collation.as_str();
    let mut explicit_charset = false;
    let mut explicit_collation = false;
    for option in options {
        match option {
            DatabaseOption::CharacterSet(value) => {
                charset = value;
                explicit_charset = true;
            }
            DatabaseOption::Collate(value) => {
                collate = value;
                explicit_collation = true;
            }
            // Resolved when the statement is planned.
            DatabaseOption::PlacementPolicy(_) => {}
            // Go's loop has no case for them.
            DatabaseOption::Encryption(_)
            | DatabaseOption::SetTiFlashReplica { .. }
            | DatabaseOption::ReadOnly(_) => {}
        }
    }
    // The parser keeps the charset as written; Go's gives its registered name.
    let canonical = tidb_charset::charset::charset_names(charset).map(|(name, _)| name);
    if let Ok(name) = &canonical {
        charset = name;
    }
    if !collate.is_empty() {
        let owner = tidb_datatype::get_collation_by_name(collate)
            .map_err(|error| DdlAdmissionError::from_terror(&error))?
            .charset_name;
        if owner != charset {
            if explicit_collation && !explicit_charset {
                charset = "";
            }
            if !explicit_collation && explicit_charset {
                collate = "";
            }
        }
    }
    if !explicit_collation && explicit_charset {
        let default =
            tidb_ddl_build::column_types::get_default_collation_for_utf8mb4(charset, default_utf8mb4);
        if !default.is_empty() {
            collate = default;
        }
    }
    resolve_charset_collation(&[(charset, collate)], default_utf8mb4)
        .map_err(DdlAdmissionError::from_mysql_error)
}

#[cfg(test)]
#[path = "schema_internal_tests.rs"]
mod schema_internal_tests;

/// Go `meta.Mutator.ListTables` over `jobCtx.metaMut`.
fn job_schema_tables(
    txn: &mut JobTxn<'_>,
    schema_id: i64,
) -> Result<Vec<TableInfo>, DdlPlanError> {
    let meta = txn.meta();
    meta.tables(schema_id)
        .map_err(|error| job_meta_error(&meta, error))
}

/// Go `meta.Mutator.GetDatabase` over `jobCtx.metaMut`.
pub(super) fn job_schema(
    txn: &mut JobTxn<'_>,
    schema_id: i64,
) -> Result<Option<GoShared<DBInfo>>, DdlPlanError> {
    let meta = txn.meta();
    meta.database(schema_id)
        .map(|database| database.map(GoShared::new))
        .map_err(|error| job_meta_error(&meta, error))
}

/// Go `checkSchemaExistAndCancelNotExistJob`.
pub(super) fn check_schema_exist_and_cancel_not_exist_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<GoShared<DBInfo>, DdlPlanError> {
    job_schema(txn, active.job.schema_id)?.ok_or_else(|| {
        cancel_ddl_job(
            active,
            tidb_infoschema::infoschema_errors::ERR_DATABASE_DROP_EXISTS.gen_with_stack_by_args(&["".into()]),
        )
    })
}

#[cfg(test)]
mod keyspace_member_tests {
    use std::sync::Arc;

    use tidb_domain_infosync::info_syncer::{enter, InfoSyncer};
    use tidb_domain_serverinfo::serverinfo::ServerInfo;
    use tidb_domain_serverinfo::serverinfo_syncer::{set_global_syncer, StaticMembers, Syncer};

    use super::check_schema_read_only_compatibility;

    fn member(id: &str, schema_read_only: bool) -> ServerInfo {
        let mut info = ServerInfo::default();
        id.clone_into(&mut info.static_info.id);
        info.static_info.schema_read_only = schema_read_only;
        info
    }

    /// One keyspace's info syncer, over a server-info syncer whose members
    /// are `members` (this node first).
    fn keyspace(members: Vec<ServerInfo>) -> Arc<InfoSyncer> {
        let syncer = Syncer::new(
            members[0].clone(),
            Some(Arc::new(StaticMembers::new(members))),
        );
        let info_syncer = Arc::new(InfoSyncer::default());
        info_syncer.init_server_info_syncer(Some(Arc::new(syncer)));
        info_syncer
    }

    /// A mixed fleet: this node serves keyspaces A (the process's) and B,
    /// and an older TiDB without read-only support serves only B. B's
    /// ALTER DATABASE READ ONLY (its submission and its job step both enter
    /// B's info syncer) must see that member; A's must not.
    #[test]
    fn schema_read_only_checks_the_statement_keyspaces_members() {
        let a = keyspace(vec![member("node", true)]);
        let b = keyspace(vec![member("node", true), member("b-only-old", false)]);
        set_global_syncer(a.server_info_syncer());
        let in_a = {
            let _entered = enter(Arc::clone(&a));
            check_schema_read_only_compatibility()
        };
        let in_b = {
            let _entered = enter(Arc::clone(&b));
            check_schema_read_only_compatibility()
        };
        set_global_syncer(None);
        in_a.expect("every member of A supports read-only mode");
        let error = in_b.expect_err("B's older member does not support read-only mode");
        assert!(
            format!("{error:?}").contains("do not support database read-only"),
            "{error:?}"
        );
    }
}
