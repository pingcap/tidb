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

//! CREATE TABLE as Go runs it: `executor.CreateTable` builds the table and
//! queues a job whose ids `assignGIDsForJobs` draws, and the owner's
//! `onCreateTable` publishes it (`createTable`), through delete-only first
//! when it has foreign keys (`createTableWithForeignKeys`).

use super::executor_alter::{Executor, ExecutorError, ExecutorResult};
use super::add_index::action_step;
use super::table::{
    check_constraint_names_not_exists, check_table_not_exists, err_database_not_exists, err_table_exists,
    finish_table_job, job_args, update_version_and_table_info,
};
use super::*;
use tidb_terror::MysqlError;
use crate::executor::ExecutorStore;
use crate::{CreateTableConfig, OnExist};
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS;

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

    /// Go `executor.CreateTable`.
    pub(crate) fn create_table(&mut self, statement: &CreateTableStmt) -> ExecutorResult {
        if statement.temporary == tidb_ast::CreateTableTemporary::Local {
            return Err(MysqlError::unknown("LOCAL temporary-table DDL belongs to the session catalog").into());
        }
        let (schema_name, name) = split_name(&statement.name, self.current_db, "table")?;
        let catalog = self.info_schema()?;
        // Go's preprocessor finds the LIKE source before the executor looks
        // for the database.
        let like = match &statement.like_table {
            Some(source) => {
                let (source_schema, source) = split_name(source, self.current_db, "table")?;
                let table = resolve_like_source(&catalog, &source_schema, &source)?;
                Some((source_schema, source, table))
            }
            None => None,
        };
        let schema = self.schema_by_name(&schema_name)?;
        let context = self.context;
        let mb_ctx = context.metabuild_context();
        let mut info = {
            let schema = schema.read();
            match &like {
                Some((_, _, source)) => {
                    let mut info = tidb_ddl_build::table_info_build::build_table_info_with_like(
                        &schema_name,
                        &name,
                        &source.read(),
                        statement.temporary,
                        statement.on_commit_delete,
                    )?;
                    // `assignGIDsForJobs` draws the table's and its
                    // partitions' ids.
                    info.id = 0;
                    info.state = SchemaState::NONE;
                    info
                }
                None => tidb_ddl_build::table_info_build::build_table_info_with_stmt(
                    statement,
                    &schema_name,
                    &schema.charset,
                    &schema.collate,
                    schema.placement_policy_ref.as_ref(),
                    &mb_ctx,
                    context.enable_check_constraint(),
                )?,
            }
        };
        partition::rewrite_partition_query_string(context, statement.partitioning.as_ref(), &info)?;
        let referred = info.ttl_info.is_some()
            && !catalog.get_table_referred_foreign_keys(&schema_name, &name).is_empty();
        tidb_ddl_build::table_info_build::check_table_info_valid_with_stmt(
            &mb_ctx,
            &info,
            &schema_name,
            &statement.columns,
            referred,
        )?;
        tidb_ddl_build::storage_class::check_storage_class_admission(&info.engine_attribute, Some(&info))?;
        if like.is_none() {
            // Go master (74567244061): CREATE TABLE ... LIKE copies a rule
            // that was validated when it was set; this is the statement form.
            tidb_ddl_build::storage_class_interval::check_storage_class_less_than_partition_key(
                &info.engine_attribute,
                &info,
            )?;
            tidb_ddl_build::storage_class_interval::check_storage_class_interval_compatibility(&info.engine_attribute)?;
        }
        tidb_ddl_build::table_info_build::set_create_table_split_policies(
            statement,
            &mut info,
            &tidb_exprctx::Columns::time_zone(mb_ctx.get_expr_ctx().get_eval_ctx()),
        )?;
        crate::foreign_key_build::check_table_foreign_keys_valid(
            &catalog,
            &schema_name,
            &info,
            context.foreign_key_checks(),
        )?;
        // Go: the LIKE source is involved, shared.
        let involving_ref: Vec<_> = like
            .iter()
            .map(|(source_schema, source, _)| tidb_model::InvolvingSchemaInfo {
                database: source_schema.go_to_lower().into(),
                table: source.go_to_lower().into(),
                mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
                ..tidb_model::InvolvingSchemaInfo::default()
            })
            .collect();
        self.create_table_with_info(
            &schema_name,
            info,
            &involving_ref,
            CreateTableConfig {
                on_exist: OnExist::if_not_exists(statement.if_not_exists),
                ..CreateTableConfig::default()
            },
        )
    }

    /// Go `executor.createTableWithInfoJob`: the job that creates `info`, or
    /// `None` when the table exists and `on_exist` ignores it.
    fn create_table_with_info_job(
        &mut self,
        db_name: &str,
        mut info: TableInfo,
        involving_ref: &[tidb_model::InvolvingSchemaInfo],
        config: CreateTableConfig,
    ) -> ExecutorResult<Option<tidb_ddl_jobsubmit::JobSpec>> {
        let on_exist = config.on_exist;
        let schema = self.schema_by_name(db_name)?;
        self.handle_table_placement(&mut info)?;
        let (schema_id, schema_name) = {
            let schema = schema.read();
            (schema.id, schema.name.clone())
        };
        let mut old_view_id = 0;
        if let Some((_, existing)) = self.info_schema()?.table_info_by_name(db_name, info.name.original()) {
            let existing = existing.read();
            let exists = ERR_TABLE_EXISTS
                .gen_with_stack_by_args(&[format!("{}.{}", schema_name.original(), info.name.original()).into()]);
            match on_exist {
                OnExist::Ignore => {
                    self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(exists));
                    // A restoring table must find the existing one restoring
                    // as well.
                    if info.mode == tidb_model::TableMode::RESTORE && existing.mode != tidb_model::TableMode::RESTORE {
                        return Err(tidb_infoschema::infoschema_errors::ERR_INVALID_TABLE_MODE_SET
                            .gen_with_stack_by_args(&[
                                existing.mode.to_string().into(),
                                info.mode.to_string().into(),
                                info.name.original().into(),
                            ])
                            .into());
                    }
                    return Ok(None);
                }
                // Only CREATE OR REPLACE VIEW replaces, and only a view.
                OnExist::Replace if info.view.is_some() => {
                    if existing.view.is_none() {
                        return Err(coded_refusal(
                            &tidb_dbterror::ERR_WRONG_OBJECT,
                            format!("'{db_name}.{}' is not VIEW", info.name.original()),
                        )
                        .into());
                    }
                    old_view_id = existing.id;
                }
                _ => return Err(exists.into()),
            }
        }
        check_table_info_valid_extra(self.context, &|| self.store.tiflash_store_count(), db_name, &mut info)?;
        alter_table::check_columnar_storage_enabled_for_new_table(&info, &|name| self.context.get_global_var(name))?;
        let mut job = session_job(
            self.context,
            if info.view.is_some() {
                ActionType::ACTION_CREATE_VIEW
            } else if info.sequence.is_some() {
                ActionType::ACTION_CREATE_SEQUENCE
            } else {
                ActionType::ACTION_CREATE_TABLE
            },
        );
        job.schema_id = schema_id;
        job.schema_name = schema_name.lowercase().into();
        job.table_name = info.name.lowercase().into();
        let shared = get_shared_involving_schema_info(&info);
        if !involving_ref.is_empty() || !shared.is_empty() {
            let mut involving = vec![tidb_model::InvolvingSchemaInfo {
                database: job.schema_name.clone(),
                table: job.table_name.clone(),
                ..tidb_model::InvolvingSchemaInfo::default()
            }];
            involving.extend_from_slice(involving_ref);
            involving.extend(shared);
            job.involving_schema_info = GoSharedSlice::from_vec(involving);
        }
        add_scatter_region(&mut job, self.context);
        Ok(Some(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::CreateTable(Some(GoShared::new(tidb_model::CreateTableArgs {
                table_info: GoField::new(Some(GoShared::new(info))),
                on_exist_replace: GoField::new(on_exist == OnExist::Replace),
                old_view_table_id: GoField::new(old_view_id),
                fk_check: GoField::new(self.context.foreign_key_checks()),
            }))),
            // Unless BR allocated them, `assignGIDsForJobs` draws the
            // object's (and partitions') ids.
            id_allocated: config.id_allocated,
        }))
    }

    /// Go `executor.createTableWithInfoPost` of each created table; the
    /// submission wrote the drawn ids into them.
    fn create_table_with_info_post(&self, schema_id: i64, created: &[GoShared<TableInfo>]) -> ExecutorResult {
        let scatter_scope = &self.context.ddl_reorg_vars().scatter_region;
        for table in created {
            let table = table.read().clone();
            self.store
                .create_table_with_info_post(self.context, &table, schema_id, scatter_scope)
                .map_err(ExecutorError::Job)?;
        }
        Ok(())
    }

    /// Go master's `DoDDLJobWrapper` then `createTableWithInfoPost` of a job
    /// that creates one table: a materialized view, its log or its shadow.
    pub(crate) fn submit_create_table(&mut self, job: tidb_ddl_jobsubmit::JobSpec) -> ExecutorResult {
        let created = created_table(&job.args);
        self.submit_create_tables(job, &[created], OnExist::Error)
    }

    /// Go master's IF NOT EXISTS for CREATE MATERIALIZED VIEW [LOG]: an
    /// existing table, found by the precheck or by the job ("A concurrent
    /// creator may have won after the existence precheck"), is a note.
    pub(crate) fn note_table_exists(&self, if_not_exists: bool, result: ExecutorResult) -> ExecutorResult {
        let error = match &result {
            Err(ExecutorError::Refused(error)) if if_not_exists => MysqlError::from(error.to_sql_error()),
            Err(ExecutorError::Job(error)) if if_not_exists => error.clone(),
            _ => return result,
        };
        if !error.equal(&ERR_TABLE_EXISTS) {
            return result;
        }
        self.context
            .append_sql_warn(crate::real_tikv_ddl::ddl_note(ERR_TABLE_EXISTS.generate(error.message)));
        Ok(())
    }

    /// Submits a job creating `created`, then Go's `else` branch: table
    /// exists, but the if-not-exists flag is true, so the error is ignored.
    fn submit_create_tables(
        &mut self,
        job: tidb_ddl_jobsubmit::JobSpec,
        created: &[GoShared<TableInfo>],
        on_exist: OnExist,
    ) -> ExecutorResult {
        let schema_id = job.job.schema_id;
        match self.do_ddl_job_wrapper(job) {
            Ok(()) => self.create_table_with_info_post(schema_id, created),
            failed => self.ignore_job_error(failed, on_exist == OnExist::Ignore, &ERR_TABLE_EXISTS),
        }
    }

    /// Go `executor.CreateTableWithInfo`.
    pub(crate) fn create_table_with_info(
        &mut self,
        db_name: &str,
        info: TableInfo,
        involving_ref: &[tidb_model::InvolvingSchemaInfo],
        config: CreateTableConfig,
    ) -> ExecutorResult {
        let Some(job) = self.create_table_with_info_job(db_name, info, involving_ref, config)? else {
            return Ok(());
        };
        let created = created_table(&job.args);
        self.submit_create_tables(job, &[created], config.on_exist)
    }

    /// Go `executor.BatchCreateTableWithInfo`: one `ActionCreateTables` job
    /// over every table that does not exist yet.
    pub(crate) fn batch_create_table_with_info(
        &mut self,
        db_name: &str,
        infos: Vec<TableInfo>,
        config: CreateTableConfig,
    ) -> ExecutorResult {
        let mut entry_too_large = false;
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/ddl/RestoreBatchCreateTableEntryTooLarge",
            |value| entry_too_large = infos.len() as i64 > value.int(),
        );
        if entry_too_large {
            return Err(tidb_kv::kv_errors::ERR_ENTRY_TOO_LARGE.fast_gen_by_args(&[]).into());
        }
        let mut job = session_job(self.context, ActionType::ACTION_CREATE_TABLES);
        add_scatter_region(&mut job, self.context);
        // Check if there are any duplicated table names.
        let mut duplication = std::collections::HashSet::new();
        for info in &infos {
            if !duplication.insert(info.name.lowercase().to_owned()) {
                let error =
                    ERR_TABLE_EXISTS.fast_gen_by_args(&["can not batch create tables with same name".into()]);
                if config.on_exist != OnExist::Ignore {
                    return Err(error.into());
                }
                self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            }
        }
        let mut tables = Vec::with_capacity(infos.len());
        let mut created = Vec::with_capacity(infos.len());
        let mut involving = Vec::new();
        for info in infos {
            let Some(item) = self.create_table_with_info_job(db_name, info, &[], config)? else {
                continue;
            };
            job.schema_id = item.job.schema_id;
            job.schema_name = item.job.schema_name;
            let table = created_table(&item.args);
            involving.push(tidb_model::InvolvingSchemaInfo {
                database: db_name.go_to_lower().into(),
                table: item.job.table_name,
                ..tidb_model::InvolvingSchemaInfo::default()
            });
            involving.extend(get_shared_involving_schema_info(&table.read()));
            created.push(table);
            let JobArgsValue::CreateTable(Some(args)) = item.args else {
                unreachable!("createTableWithInfoJob builds CreateTableArgs");
            };
            tables.push(args.read().clone());
        }
        if tables.is_empty() {
            return Ok(());
        }
        job.involving_schema_info = GoSharedSlice::from_vec(involving);
        let job = tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::BatchCreateTable(Some(GoShared::new(tidb_model::BatchCreateTableArgs {
                tables: GoField::new(tables.into()),
            }))),
            id_allocated: config.id_allocated,
        };
        self.submit_create_tables(job, &created, config.on_exist)
    }
}

/// The table a CREATE job's arguments share with the submitter, which draws
/// its ids.
fn created_table(args: &JobArgsValue) -> GoShared<TableInfo> {
    match args {
        JobArgsValue::CreateTable(Some(args)) => args.read().table_info.get(),
        JobArgsValue::CreateMaterializedView(Some(args)) => args.read().table_info.clone(),
        JobArgsValue::CreateMaterializedViewLog(Some(args)) => args.read().table_info.clone(),
        _ => None,
    }
    .expect("a CREATE job carries its table")
}

/// Go `getSharedInvolvingSchemaInfo`.
pub(super) fn get_shared_involving_schema_info(
    info: &TableInfo,
) -> Vec<tidb_model::InvolvingSchemaInfo> {
    let mut involving: Vec<_> = info
        .foreign_keys
        .iter_deref()
        .map(|fk| {
            let fk = fk.read();
            tidb_model::InvolvingSchemaInfo {
                database: fk.ref_schema.lowercase().to_owned().into(),
                table: fk.ref_table.lowercase().to_owned().into(),
                mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
                ..tidb_model::InvolvingSchemaInfo::default()
            }
        })
        .collect();
    if let Some(policy) = &info.placement_policy_ref {
        involving.push(tidb_model::InvolvingSchemaInfo {
            policy: policy.read().name.lowercase().to_owned().into(),
            mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
            ..tidb_model::InvolvingSchemaInfo::default()
        });
    }
    involving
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

/// Go `createTable`, which `onCreateTable`, `onCreateTables` and the
/// materialized view jobs share. The
/// owner's checks, then the table public with its allocator rebases. It
/// neither bumps the schema version nor finishes the job, and returns the
/// placement bundles to send before the version is published.
pub(super) fn create_table(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    info: &mut TableInfo,
    fk_check: bool,
    start_ts: u64,
) -> Result<Vec<tidb_placement::Bundle>, DdlPlanError> {
    let schema_id = active.job.schema_id;
    // CREATE TABLE, CREATE TABLE LIKE and BR's batch are checked again here.
    let pool = txn.session().pool;
    super::alter_table::check_columnar_storage_enabled_for_new_table(info, &|name| pool.get_global_var(name))
        .map_err(|error| cancel_ddl_job(active, error))?;

    info.state = SchemaState::NONE;
    check_table_not_exists(catalog, schema_id, info.name.lowercase())
        .map_err(|error| cancel_ddl_job(active, error))?;
    check_constraint_names_not_exists(txn, active, &info.constraints.iter_deref().collect::<Vec<_>>())?;
    crate::foreign_key_build::check_table_foreign_key_valid_in_owner(
        catalog,
        &active.job.schema_name.to_string(),
        info,
        fk_check,
    )
    .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;

    // none -> public
    info.state = SchemaState::PUBLIC;
    info.update_ts = start_ts;
    create_table_or_view_with_check(txn, active, info)?;
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/checkOwnerCheckAllVersionsWaitTime").is_some_and(|val| val.bool()) {
        return Err(DdlPlanError::plain_refusal("mock create table error"));
    }

    // Build table & partition bundles if any.
    super::placement_policy::check_all_table_placement_policies_exist_and_cancel_non_exist_job(txn, active, info)?;
    if let Some((count, labels)) = tiflash_replica_spec(info) {
        if let Some(partition) = info.get_partition_info() {
            let (definitions, adding) = {
                let partition = partition.read();
                (partition.definitions.snapshot(), partition.adding_definitions.snapshot())
            };
            tidb_ddl_logutil::ddl_logger().info(
                "Set TiFlash replica pd rule for partitioned table when creating",
                &[tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id))],
            );
            configure_tiflash_pd_for_partitions(false, &definitions, count, &labels, info.id)
                .map_err(|error| cancel_ddl_job(active, error))?;
            // Partitions in the adding state have high priorities, so their
            // PD rules are set accordingly.
            configure_tiflash_pd_for_partitions(true, &adding, count, &labels, info.id)
                .map_err(|error| cancel_ddl_job(active, error))?;
        } else {
            tidb_ddl_logutil::ddl_logger().info(
                "Set TiFlash replica pd rule when creating",
                &[tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id))],
            );
            configure_tiflash_pd_for_table(info.id, count, &labels).map_err(|error| cancel_ddl_job(active, error))?;
        }
    }
    let bundles = if info.placement_policy_ref.is_some()
        || info.partition.as_ref().is_some_and(|partition| partition_has_placement(&partition.read()))
    {
        tidb_placement::new_full_table_bundles(&load_policies(txn)?, info).map_err(|error| {
            cancel_ddl_job(active, DdlPlanError::Admission(DdlAdmissionError::plain(error.to_string())))
        })?
    } else {
        Vec::new()
    };
    // If the job is cancelled, `deleteAffinityGroupsOfCancelledJob` deletes
    // the groups of the table, including groups PD created before it failed.
    crate::ddl_affinity::create_table_affinity_groups_in_pd(txn.keyspace(), info, &[])
        .map_err(|error| cancel_ddl_job(active, pd_step_error(Some(CREATE_TABLE_AFFINITY_ERROR), error)))?;
    // Go: "Updating auto id meta kv is done in a separate txn"; here it is
    // the job's, the ids being bound to a table no one reads before the
    // version publishes.
    let meta = txn.meta();
    handle_auto_inc_id(&meta, schema_id, info).map_err(|error| job_meta_error(&meta, error))?;
    Ok(bundles)
}

/// Go `createTableOrViewWithCheck`.
fn create_table_or_view_with_check(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &mut TableInfo,
) -> Result<(), DdlPlanError> {
    check_table_info_or_cancel(active, info)?;
    let meta = txn.meta();
    meta.create_table_or_view(active.job.schema_id, info).map_err(|error| job_meta_error(&meta, error))
}

/// The table a CREATE job's arguments carry on to its next step.
pub(super) fn args_table(args: &tidb_model::CreateTableArgs) -> Result<GoShared<TableInfo>, DdlPlanError> {
    args.table_info.get().ok_or_else(|| DdlPlanError::Encode("CREATE job has nil table_info".to_owned()))
}

/// How the job of a new object ends: Go's `updateSchemaVersion`, then
/// `job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbInfo)`.
pub(super) fn publish_new_object(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &TableInfo,
    old_table_id: i64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id: active.job.schema_id,
        table_id: info.id,
        old_table_id,
        ..SchemaDiff::default()
    };
    let mut write = schema_version_write(txn, active, diff, Vec::new())?;
    write.created_id = Some(info.id);
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info.clone()))
}

/// Go `onCreateTable`.
pub(super) fn on_create_table(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockExceedErrorLimit").is_some_and(|val| val.bool()) {
        return Err(DdlPlanError::plain_refusal("mock do job error"));
    }
    let args = job_args(active, tidb_model::get_create_table_args)?;
    let (handle, fk_check) = {
        let args = args.read();
        (args_table(&args)?, args.fk_check.get())
    };
    let mut info = handle.read().clone();
    if !info.foreign_keys.is_empty() {
        return create_table_with_foreign_keys(txn, catalog, active, &handle, fk_check, start_ts);
    }
    let bundles = create_table(txn, catalog, active, &mut info, fk_check, start_ts)?;
    let mut step = publish_new_object(txn, active, &info, 0)?;
    step.write.placement_bundles = bundles;
    async_notify_event(txn, SchemaChangeEvent::create_table(info.clone_like_go()), &active.job, NO_SUB_JOB)?;
    *handle.write() = info;
    Ok(step)
}

/// Go `worker.createTableWithForeignKeys`: in the delete-only state no SQL
/// statement can use the table, but a cascading action still reaches it.
fn create_table_with_foreign_keys(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    handle: &GoShared<TableInfo>,
    fk_check: bool,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let schema_id = active.job.schema_id;
    let mut info = handle.read().clone();
    let mut step = match info.state {
        // When BR restores a table, its state is public.
        SchemaState::NONE | SchemaState::PUBLIC => {
            let bundles = create_table(txn, catalog, active, &mut info, fk_check, start_ts)?;
            info.state = SchemaState::DELETE_ONLY;
            let mut write = update_version_and_table_info(txn, active, schema_id, &mut info, true, start_ts)?;
            write.placement_bundles = bundles;
            active.job.schema_state = SchemaState::DELETE_ONLY;
            action_step(write)
        }
        // `WriteOnly` is the state older versions left mid-job.
        SchemaState::DELETE_ONLY | SchemaState::WRITE_ONLY => {
            info.state = SchemaState::PUBLIC;
            let write = update_version_and_table_info(txn, active, schema_id, &mut info, true, start_ts)?;
            async_notify_event(txn, SchemaChangeEvent::create_table(info.clone_like_go()), &active.job, NO_SUB_JOB)?;
            finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info.clone())
        }
        state => {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_JOB.gen_with_stack_by_args(&["table".into(), schema_state_arg(state)]),
            ))
        }
    };
    step.write.created_id = Some(info.id);
    *handle.write() = info;
    Ok(step)
}

/// Go `worker.onCreateTables`: every table of the batch public under one
/// schema version. A stub job per table runs `createSequenceWithCheck` or
/// `createTable`, and any failure cancels the batch.
pub(super) fn on_create_tables(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_batch_create_table_args)?;
    let schema_id = active.job.schema_id;
    let batch: Vec<_> = args.read().tables.get().iter_deref().collect();
    let mut placement_bundles = Vec::new();
    let mut table_infos = Vec::with_capacity(batch.len());
    for table_args in batch {
        let (handle, fk_check) = {
            let args = table_args.read();
            (args_table(&args).map_err(|error| cancel_ddl_job(active, error))?, args.fk_check.get())
        };
        let mut info = handle.read().clone();
        if info.sequence.is_some() {
            super::sequence::create_sequence_with_check(txn, active, &mut info, start_ts)
        } else {
            create_table(txn, catalog, active, &mut info, fk_check, start_ts)
                .map(|bundles| placement_bundles.extend(bundles))
        }
        .map_err(|error| cancel_ddl_job(active, error))?;
        *handle.write() = info.clone();
        table_infos.push(info);
    }
    // Go `SetSchemaDiffForCreateTables`: one `AffectedOption` per created
    // table, through which every peer's infoschema applies the batch.
    let affected_options: Vec<_> = table_infos
        .iter()
        .map(|info| AffectedOption {
            schema_id,
            old_schema_id: schema_id,
            table_id: info.id,
            old_table_id: info.id,
            ..AffectedOption::default()
        })
        .collect();
    let diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id,
        table_id: active.job.table_id,
        affected_options: affected_options.into(),
        ..SchemaDiff::default()
    };
    let mut write = schema_version_write(txn, active, diff, Vec::new())?;
    write.placement_bundles = placement_bundles;
    for (position, info) in table_infos.iter().enumerate() {
        async_notify_event(txn, SchemaChangeEvent::create_table(info.clone_like_go()), &active.job, position as i64)?;
    }

    active.job.state = JobState::DONE;
    active.job.schema_state = SchemaState::PUBLIC;
    active
        .job
        .binlog_info
        .as_ref()
        .ok_or_else(|| DdlPlanError::Encode("CREATE TABLES job has nil BinlogInfo".to_owned()))?
        .write()
        .set_table_infos(write.schema_version, &GoSharedPointerSlice::from(table_infos));
    Ok(action_step(write))
}

/// Go `onCreateView`.
pub(super) fn on_create_view(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let schema_id = active.job.schema_id;
    let args = job_args(active, tidb_model::get_create_table_args)?;
    let (handle, or_replace, old_view_id) = {
        let args = args.read();
        (args_table(&args)?, args.on_exist_replace.get(), args.old_view_table_id.get())
    };
    let mut info = handle.read().clone();
    let old_table_id = find_table_id_by_name(catalog, schema_id, info.name.lowercase());
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/onDDLCreateView", &mut active.job);
    let old_table_id = old_table_id.map_err(|error| cancel_ddl_job(active, error))?;
    if let Some(old_table_id) = old_table_id {
        if !or_replace {
            return Err(cancel_ddl_job(active, err_table_exists(info.name.original())));
        }
        let meta = txn.meta();
        meta.drop_table_or_view(schema_id, old_table_id)
            .and_then(|()| meta.auto_ids(schema_id, old_table_id).delete())
            .map_err(|error| cancel_ddl_job(active, job_meta_error(&meta, error)))?;
    }
    info.state = SchemaState::PUBLIC;
    info.update_ts = start_ts;
    create_table_or_view_with_check(txn, active, &mut info).map_err(|error| cancel_ddl_job(active, error))?;
    // Go `SetSchemaDiffForCreateView`.
    let replaced = if or_replace && old_view_id > 0 { old_view_id } else { 0 };
    let step = publish_new_object(txn, active, &info, replaced)?;
    *handle.write() = info;
    Ok(step)
}

/// Go `findTableIDByName`: the step's schema is always at the version its
/// transaction reads, so the name is never looked up in the store.
fn find_table_id_by_name(
    catalog: &SessionExtendedInfoSchema,
    schema_id: i64,
    table_name: &str,
) -> Result<Option<i64>, DdlPlanError> {
    let schema = catalog.schema_by_id(schema_id).ok_or_else(err_database_not_exists)?;
    let schema = schema.read();
    Ok(catalog
        .table_info_by_name(schema.name.original(), table_name)
        .map(|(_, table)| table.read().id))
}

/// Go `config.TableColumnCountLimit`.
pub(super) fn table_column_count_limit() -> usize {
    tidb_config::config_tree::config::get_global_config().table_column_count_limit as usize
}

/// Go `checkTableInfoValidExtra`, its `ec` warnings the statement's.
pub(super) fn check_table_info_valid_extra(
    context: &dyn DdlSessionContext,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
    db_name: &str,
    info: &mut TableInfo,
) -> Result<(), DdlPlanError> {
    tidb_ddl_build::table_info_build::check_table_info_valid_extra(
        &mut |warning| {
            context.append_sql_warn(tidb_context::SqlWarn::new(WarningLevel::Warning, warning));
        },
        Some(tiflash_stores),
        db_name,
        info,
    )?;
    Ok(())
}

/// Go `checkTableInfoValid` (see [`tidb_ddl_build::table_info_build::check_table_info_valid`]).
pub(super) fn check_table_info_valid(info: &mut TableInfo) -> Result<(), DdlPlanError> {
    Ok(tidb_ddl_build::table_info_build::check_table_info_valid(info)?)
}

/// Go `handleAutoIncID`: each allocator `NewAllocatorsFromTblInfo` gives the
/// table is rebased, without allocating, to the first id the table option
/// asks for; a rebase only moves a counter forward.
pub(crate) fn handle_auto_inc_id<T: tidb_meta::transaction::MetaTransaction>(
    meta: &tidb_meta::transaction::Mutator<T>,
    db_id: i64,
    info: &TableInfo,
) -> Result<(), tidb_meta::MetaError> {
    let has_row_id = !info.pk_is_handle && !info.is_common_handle;
    let has_auto_inc_id = info.get_auto_increment_col_info().is_some();
    let sep_auto_inc = info.sep_auto_inc();
    let auto_ids = meta.auto_ids(db_id, info.id);
    let row_id = (has_row_id || (has_auto_inc_id && !sep_auto_inc)).then(|| auto_ids.row_id());
    let increment = (has_auto_inc_id && sep_auto_inc).then(|| auto_ids.increment_id(info.version));
    let random = info.contains_auto_random_bits().then(|| auto_ids.random_id());
    let auto_inc_unsigned = info.is_auto_inc_col_unsigned();
    let mut rebases = Vec::new();
    if info.auto_inc_id > 1 {
        let allocator = if sep_auto_inc { &increment } else { &row_id };
        rebases.push((allocator, info.auto_inc_id - 1, auto_inc_unsigned));
    }
    if info.auto_inc_id_extra != 0 {
        rebases.push((&row_id, info.auto_inc_id_extra - 1, auto_inc_unsigned));
    }
    if info.auto_rand_id > 1 {
        rebases.push((&random, info.auto_rand_id - 1, info.is_auto_random_bit_col_unsigned()));
    }
    for (allocator, end, unsigned) in rebases {
        let Some(allocator) = allocator else {
            continue;
        };
        let current = allocator.get()?;
        let behind = if unsigned {
            (current as u64) < (end as u64)
        } else {
            current < end
        };
        if behind {
            allocator.put(end)?;
        }
    }
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/handleAutoIncID", &mut ());
    Ok(())
}
