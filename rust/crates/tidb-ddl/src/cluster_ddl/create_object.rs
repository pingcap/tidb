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

//! CREATE VIEW, CREATE / ALTER SEQUENCE and CREATE TABLE LIKE as Go runs
//! them. The executor builds the table info and `createTableWithInfoJob`
//! queues an `ActionCreateView`, `ActionCreateSequence` or `ActionCreateTable`
//! job whose ids `assignGIDsForJobs` draws; the owner's `onCreateView` and
//! `onCreateSequence` publish the object in one step, and a LIKE table runs
//! through `onCreateTable`. `ALTER SEQUENCE` queues `ActionAlterSequence`,
//! applied by `onAlterSequence`.

use super::add_index::{action_step, update_version_and_table_info};
use super::executor_alter::{Executor, ExecutorResult};
use super::*;
use crate::executor::ident_of;

use crate::executor::ExecutorStore;
use crate::{CreateTableConfig, OnExist};

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.CreateView`, whose caller built the view's `TableInfo`.
    pub(crate) fn create_view(&mut self, schema: &str, or_replace: bool, info: &TableInfo) -> ExecutorResult {
        self.create_table_with_info(
            schema,
            info.clone(),
            &[],
            CreateTableConfig {
                on_exist: if or_replace { OnExist::Replace } else { OnExist::Error },
                ..CreateTableConfig::default()
            },
        )
    }

    /// Go `executor.CreateSequence`.
    pub(crate) fn create_sequence(&mut self, statement: &tidb_ast::CreateSequenceStmt) -> ExecutorResult {
        let (schema, name) = split_name(&statement.name, self.current_db, "sequence")?;
        let (sequence, comment) = tidb_ddl_build::sequence::build_create_sequence(statement, &schema, &name)?;
        self.create_table_with_info(
            &schema,
            build_sequence_table_info(&name, sequence, comment),
            &[],
            CreateTableConfig {
                on_exist: OnExist::if_not_exists(statement.if_not_exists),
                ..CreateTableConfig::default()
            },
        )
    }

    /// Go `executor.AlterSequence`.
    pub(crate) fn alter_sequence(&mut self, statement: &tidb_ast::AlterSequenceStmt) -> ExecutorResult {
        let (schema, name) = split_name(&statement.name, self.current_db, "sequence")?;
        // Go's preprocessor resolves the name before the executor runs, so a
        // missing sequence or database is 1146, IF EXISTS or not.
        let (database, stored) = self
            .info_schema()?
            .table_info_by_name(&schema, &name)
            .ok_or_else(|| tidb_infoschema::err_table_not_exists(&schema, &name))?;
        let job = {
            let stored = stored.read();
            let Some(old) = stored.sequence.as_ref().map(|sequence| sequence.read().clone()) else {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_WRONG_OBJECT,
                    format!("'{schema}.{name}' is not SEQUENCE"),
                )
                .into());
            };
            // Validate the new sequence option value in old sequenceInfo.
            tidb_ddl_build::sequence::alter_sequence_options(old, &statement.options, &schema, &name)?;
            let mut job = session_job(self.context, ActionType::ACTION_ALTER_SEQUENCE);
            job.table_id = stored.id;
            job.table_name = stored.name.lowercase().into();
            let database = database.read();
            job.schema_id = database.id;
            job.schema_name = database.name.lowercase().into();
            job
        };
        let args = tidb_model::AlterSequenceArgs {
            ident: ident_of(&schema, &name),
            seq_options: statement
                .options
                .iter()
                .map(tidb_ast::JobSequenceOption::from_option)
                .collect(),
        };
        self.do_ddl_job2(job, JobArgsValue::AlterSequence(Some(GoShared::new(args))))
    }
}

/// Go `is.TableByName` of a `CREATE TABLE ... LIKE` source (its temporary
/// checks, `checkCreateTableGrammar` and `checkReferInfoForTemporaryTable`,
/// are the preprocess walk's).
pub fn resolve_like_source<'catalog>(
    catalog: &'catalog SessionExtendedInfoSchema,
    source_schema: &str,
    source_table: &str,
) -> Result<GoShared<TableInfo>, DdlPlanError> {
    // Go `is.TableByName`: a missing source database is reported as a
    // missing table.
    let (_, source) = catalog
        .table_info_by_name(source_schema, source_table)
        .ok_or_else(|| tidb_infoschema::err_table_not_exists(&source_schema, &source_table))?;
    Ok(source)
}

/// Go `BuildSessionTemporaryTableInfo` (`create_table.go`): a LOCAL
/// temporary table's `TableInfo` in `database` -- copied from `like`'s
/// source (resolved by [`resolve_like_source`]), or built from the statement
/// under the database's charset -- then, for either branch,
/// `checkTableInfoValidWithStmt` and `checkTableInfoValidExtra`. The id is the
/// caller's to draw (`newTemporaryTableFromTableInfo`).
pub fn build_session_temporary_table_info(
    database: &tidb_model::db::DBInfo,
    create: &CreateTableStmt,
    table: &str,
    like: Option<(&str, &TableInfo)>,
    context: &dyn DdlSessionContext,
) -> Result<TableInfo, DdlPlanError> {
    let mb_ctx = context.metabuild_context();
    let mut info = match like {
        Some((_, source)) => tidb_ddl_build::table_info_build::build_table_info_with_like(
            database.name.original(),
            table,
            source,
            create.temporary,
            create.on_commit_delete,
        )
        .map_err(DdlPlanError::Admission)?,
        None => tidb_ddl_build::table_info_build::build_table_info_with_stmt(
            create,
            database.name.original(),
            &database.charset,
            &database.collate,
            None,
            &mb_ctx,
            context.enable_check_constraint(),
        )
        .map_err(DdlPlanError::Admission)?,
    };
    tidb_ddl_build::table_info_build::check_table_info_valid_with_stmt(
        &mb_ctx,
        &info,
        database.name.original(),
        &create.columns,
        false,
    )
    .map_err(DdlPlanError::Admission)?;
    tidb_ddl_build::storage_class::check_storage_class_admission(&info.engine_attribute, Some(&info))
        .map_err(|error| DdlPlanError::Admission(tidb_ddl_build::table_info_build::DdlAdmissionError::from_mysql_error(error)))?;
    // Go hands `e.store` over; `isTableTiFlashSupported` refuses a temporary
    // table before the store is read.
    check_table_info_valid_extra(context, &|| Ok(0), database.name.original(), &mut info)?;
    Ok(info)
}

/// The arguments of a CREATE VIEW / SEQUENCE job.
fn create_table_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<(GoShared<TableInfo>, bool, i64), DdlPlanError> {
    let args = tidb_model::get_create_table_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("CREATE job has nil args".to_owned()),
            )
        })?;
    let args = args.read();
    let info = args
        .table_info
        .get()
        .ok_or_else(|| DdlPlanError::Encode("CREATE job has nil table_info".to_owned()))?;
    Ok((
        info,
        args.on_exist_replace.get(),
        args.old_view_table_id.get(),
    ))
}

/// The job's database, or the job cancelled as Go's
/// `checkSchemaExistAndCancelNotExistJob` cancels it.
fn job_database(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<GoShared<DBInfo>, DdlPlanError> {
    job_schema_with_tables(txn, active.job.schema_id)?.ok_or_else(|| {
        cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrBadDB)
                    .generate(format!(
                        "Unknown database '(Schema ID {})'",
                        active.job.schema_id
                    )),
            ),
        )
    })
}

fn table_exists_in_owner(schema: &str, name: &str) -> DdlPlanError {
    DdlPlanError::from(
        tidb_dbterror::CLASS_SCHEMA
            .new_std(tidb_errno::errcode::ErrTableExists)
            .generate(format!("Table '{schema}.{name}' already exists")),
    )
}

/// One step publishing a new object under a new version.
fn object_step(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    diff: SchemaDiff,
    info: &TableInfo,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (schema_version, diff) = update_schema_version(&txn.meta(), active, diff)?;
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        schema_version,
        Some(GoShared::new(info.clone())),
    );
    let mut write = versioned_write(active.job.id, Vec::new(), schema_version, diff);
    write.created_id = Some(info.id);
    Ok(action_step(write))
}

/// Go `onCreateView`.
pub(super) fn on_create_view(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (handle, or_replace, old_view_id) = create_table_args(active)?;
    let database = job_database(txn, active)?;
    let database_id = database.read().id;
    let schema = database.read().name.original().to_owned();
    let mut info = handle.read().clone();
    info.state = SchemaState::NONE;
    let old = database
        .read().deprecated_tables
        .iter_deref()
        .find(|table| table.read().name.lowercase() == info.name.lowercase())
        .map(|table| table.read().id);
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/onDDLCreateView", &mut active.job);
    if old.is_some() && !or_replace {
        return Err(cancel_ddl_job(
            active,
            table_exists_in_owner(&schema, info.name.original()),
        ));
    }
    info.state = SchemaState::PUBLIC;
    info.update_ts = start_ts;
    let meta = txn.meta();
    let meta_error = |error| job_meta_error(&meta, error);
    if let Some(old) = old.filter(|_| or_replace) {
        // Go `DropTableOrView` and `GetAutoIDAccessors(...).Del()`.
        meta.drop_table_or_view(database_id, old).map_err(meta_error)?;
        meta.auto_ids(database_id, old).delete().map_err(meta_error)?;
    }
    // Go `createTableOrViewWithCheck`.
    check_table_info_or_cancel(active, &mut info)?;
    meta.create_table_or_view(database_id, &info).map_err(meta_error)?;
    *handle.write() = info.clone();
    // Go `SetSchemaDiffForCreateView`.
    let diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id: database_id,
        table_id: info.id,
        old_table_id: if or_replace && old_view_id > 0 {
            old_view_id
        } else {
            0
        },
        ..SchemaDiff::default()
    };
    object_step(txn, active, diff, &info)
}

/// Go `createSequenceWithCheck`, which `onCreateSequence` and
/// `onCreateTables` share.
pub(super) fn create_sequence_with_check(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    database_id: i64,
    info: &mut TableInfo,
    start_ts: u64,
) -> Result<(), DdlPlanError> {
    let state = info.state;
    if !matches!(state, SchemaState::NONE | SchemaState::PUBLIC) {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("sequence"),
                FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
            ]),
        ));
    }
    info.state = SchemaState::PUBLIC;
    info.update_ts = start_ts;
    check_table_info_or_cancel(active, info)?;
    let increment_and_start = info
        .sequence
        .as_ref()
        .map(|sequence| {
            let sequence = sequence.read();
            (sequence.increment, sequence.start)
        })
        .ok_or_else(|| DdlPlanError::Encode("CREATE SEQUENCE has no sequence".to_owned()))?;
    // Go `CreateSequenceAndSetSeqValue`.
    let meta = txn.meta();
    meta.create_sequence_and_set_seq_value(
        database_id,
        info,
        sequence_base_for(increment_and_start.0, increment_and_start.1),
    )
    .map_err(|error| job_meta_error(&meta, error))
}

/// Go `onCreateSequence`.
pub(super) fn on_create_sequence(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (handle, _, _) = create_table_args(active)?;
    let database = job_database(txn, active)?;
    let database_id = database.read().id;
    let schema = database.read().name.original().to_owned();
    let mut info = handle.read().clone();
    // Go `checkTableNotExists`.
    if database
        .read().deprecated_tables
        .iter_deref()
        .any(|table| table.read().name.lowercase() == info.name.lowercase())
    {
        return Err(cancel_ddl_job(
            active,
            table_exists_in_owner(&schema, info.name.original()),
        ));
    }
    create_sequence_with_check(txn, active, database_id, &mut info, start_ts)?;
    *handle.write() = info.clone();
    let diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id: database_id,
        table_id: info.id,
        ..SchemaDiff::default()
    };
    object_step(txn, active, diff, &info)
}

/// Go `onAlterSequence`.
pub(super) fn on_alter_sequence(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = tidb_model::get_alter_sequence_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("ALTER SEQUENCE job has nil args".to_owned()),
            )
        })?;
    let (ident, options) = {
        let args = args.read();
        let options: Vec<tidb_ast::SequenceOption> = args
            .seq_options
            .iter()
            .filter_map(tidb_ast::JobSequenceOption::to_option)
            .collect();
        (args.ident.clone(), options)
    };
    let mut info = checked_job_table(txn, active, false)?.read().clone();
    let database_id = active.job.schema_id;
    let Some(old) = info.sequence.as_ref().map(|shared| shared.read().clone()) else {
        return Err(cancel_ddl_job(
            active,
            coded_refusal(
                &tidb_dbterror::ERR_WRONG_OBJECT,
                format!(
                    "'{}.{}' is not SEQUENCE",
                    ident.schema.original(),
                    ident.name.original()
                ),
            ),
        ));
    };
    let (altered, restart) = tidb_ddl_build::sequence::alter_sequence_options(
        tidb_model::table::SequenceInfo::clone(&old),
        &options,
        ident.schema.original(),
        ident.name.original(),
    )
    .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
    // The options apply over the stored ones, so the comment rides along.
    // Go: nothing changes and nothing restarts -- done, nothing published.
    if altered == old && restart.is_none() {
        active.job.state = JobState::DONE;
        return Ok(job_control_step(&active.job));
    }
    let increment = altered.increment;
    info.sequence = Some(GoShared::new(altered));
    let mut restart_write = Vec::new();
    if let Some(value) = restart {
        // Go `restartSequenceValue`.
        restart_write.push(BufferMutation::set(
            sequence_value_kv_key(database_id, info.id),
            value::encode_int_value(sequence_base_for(increment, value)),
        )?);
    }
    let mut write = update_version_and_table_info(txn, active, database_id, &mut info, true, start_ts)?;
    write.mutations.extend(restart_write);
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        write.schema_version,
        Some(GoShared::new(info.clone())),
    );
    Ok(action_step(write))
}
