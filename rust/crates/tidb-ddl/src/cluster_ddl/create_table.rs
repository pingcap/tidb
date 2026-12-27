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
use super::*;
use tidb_terror::MysqlError;
use crate::executor::ExecutorStore;
use crate::{CreateTableConfig, OnExist};
use tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS;

impl<E: ExecutorStore> Executor<'_, E> {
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
                let table = create_object::resolve_like_source(&catalog, &source_schema, &source)?;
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

/// Go `createTable`, which `onCreateTable` and `onCreateTables` share: the
/// owner's checks, then the table public with its placement bundles,
/// affinity groups and allocator rebases. It neither bumps the schema version
/// nor finishes the job.
#[allow(clippy::too_many_arguments)]
pub(super) fn create_table(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    database: &GoShared<tidb_model::db::DBInfo>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
    fk_check: bool,
    start_ts: u64,
    placement_bundles: &mut Vec<tidb_placement::Bundle>,
) -> Result<(), DdlPlanError> {
    let database_id = database.read().id;
    let schema = database.read().name.original().to_owned();
    // CREATE TABLE, CREATE TABLE LIKE and BR's batch are checked again here.
    let pool = txn.session().pool;
    super::alter_table::check_columnar_storage_enabled_for_new_table(info, &|name| pool.get_global_var(name))
        .map_err(|error| cancel_ddl_job(active, error))?;
    // Go: `checkTableNotExists`, then `checkConstraintNamesNotExists`, then
    // `checkTableForeignKeyValidInOwner` and `allocateFKIndexID`.
    info.state = SchemaState::NONE;
    if database
        .read().deprecated_tables
        .iter_deref()
        .any(|table| {
            let table = table.read();
            table.name.lowercase() == info.name.lowercase() || table.id == info.id
        })
    {
        // Go `checkTableNotExists(..., tbInfo.Name.L)`: the name alone.
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                    .gen_with_stack_by_args(&[info.name.lowercase().to_owned().into()]),
            ),
        ));
    }
    for constraint in info.constraints.iter_deref() {
        let wanted = constraint.read().name.lowercase().to_owned();
        if database.read().deprecated_tables.iter_deref().any(|table| {
            let table = table.read();
            table
                .constraints
                .iter_deref()
                .any(|existing| existing.read().name.lowercase() == wanted)
        }) {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_dbterror::CLASS_SCHEMA
                        .new_std(tidb_errno::errcode::ErrCheckConstraintDupName)
                        .gen_with_stack_by_args(&[FormatArg::from(wanted.as_str())]),
                ),
            ));
        }
    }
    crate::foreign_key_build::check_table_foreign_key_valid_in_owner(
        catalog, &schema, info, fk_check,
    )
    .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
    // Go: the TiFlash replica's PD rules; a refusal cancels.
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
    info.state = SchemaState::PUBLIC;
    apply_create_table(txn, active, database_id, info, start_ts, placement_bundles)
}

/// Go `onCreateTable`.
pub(super) fn on_create_table(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockExceedErrorLimit").is_some_and(|val| val.bool()) {
        return Err(DdlPlanError::plain_refusal("mock do job error"));
    }
    let args = tidb_model::get_create_table_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("CREATE TABLE job has nil args".to_owned()),
            )
        })?;
    let (table_handle, fk_check) = {
        let args = args.read();
        (
            args.table_info.get().ok_or_else(|| {
                DdlPlanError::Encode("CREATE TABLE job has nil table_info".to_owned())
            })?,
            args.fk_check.get(),
        )
    };
    let mut info = table_handle.read().clone();
    let database = job_schema_with_tables(txn, active.job.schema_id)?
        .ok_or_else(|| {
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
        })?;
    let database_id = database.read().id;
    let schema = database.read().name.original().to_owned();
    let has_foreign_keys = !info.foreign_keys.is_empty();
    let mutations = Vec::new();
    let mut placement_bundles = Vec::new();
    let finished = match info.state {
        SchemaState::NONE | SchemaState::PUBLIC => {
            create_table(
                txn,
                catalog,
                &database,
                active,
                &mut info,
                fk_check,
                start_ts,
                &mut placement_bundles,
            )?;
            // Go `createTableWithForeignKeys`: the table goes delete-only
            // first (`updateVersionAndTableInfo`, whose version is the one
            // below), so a cascading action reaches it before any statement
            // can.
            if has_foreign_keys {
                info.state = SchemaState::DELETE_ONLY;
                let meta = txn.meta();
                meta.update_table(database_id, &mut info)
                    .map_err(|error| job_meta_error(&meta, error))?;
                active.job.schema_state = SchemaState::DELETE_ONLY;
            }
            !has_foreign_keys
        }
        // `WriteOnly` is the state older versions left mid-job.
        SchemaState::DELETE_ONLY | SchemaState::WRITE_ONLY => {
            info.state = SchemaState::PUBLIC;
            info.update_ts = start_ts;
            let meta = txn.meta();
            meta.update_table(database_id, &mut info)
                .map_err(|error| job_meta_error(&meta, error))?;
            true
        }
        state => {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_JOB.gen_with_stack_by_args(&[
                    FormatArg::from("table"),
                    FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
                ]),
            ))
        }
    };
    let action_type = active.job.type_;
    let (schema_version, diff) = update_schema_version(
        &txn.meta(),
        active,
        SchemaDiff {
            action_type,
            schema_id: database_id,
            table_id: info.id,
            ..SchemaDiff::default()
        },
    )?;
    // The args carry the table on to the next step (Go mutates the pointer
    // the job re-encodes).
    *table_handle.write() = info.clone();
    if finished {
        if !tidb_metadef::is_mem_or_sys_db(&schema.go_to_lower()) {
            append_schema_change_mutations(txn, active.job.id, &[(-1, SchemaChangeEvent::create_table(info.clone_like_go()))])?;
        }
        active.job.finish_table_job(
            JobState::DONE,
            SchemaState::PUBLIC,
            schema_version,
            Some(GoShared::new(info.clone())),
        );
    }
    let mut write = versioned_write(active.job.id, mutations, schema_version, diff);
    write.created_id = Some(info.id);
    write.placement_bundles = placement_bundles;
    Ok(PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: None,
        reorg: None,
    })
}
