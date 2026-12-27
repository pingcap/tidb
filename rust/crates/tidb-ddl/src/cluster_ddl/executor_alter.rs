// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go `pkg/ddl/executor.go`: `executor` for one statement -- the schema its
//! methods read, `doDDLJob2` and `MultiSchemaInfo` -- with `alterTable`,
//! which calls one method for each specification, and `multiSchemaChange`.

use std::sync::Arc;

use super::add_index::AddIndexSubmission;
use super::*;
use crate::executor::{ExecutorStore, StatementMeta};
use crate::real_tikv_ddl::ClusterDdlReport;
use tidb_ast::{AlterPartitionAction, AlterTableAction, PartitionMaintenanceOp, TableOption};
use tidb_ddl_jobsubmit::JobSpec;
use tidb_model::Ident;
use tidb_terror::MysqlError;

/// Why an executor method failed.
#[derive(Debug)]
pub(crate) enum ExecutorError {
    /// The method's own checks refused the statement.
    Refused(DdlPlanError),
    /// `DoDDLJobWrapper` answered it: the job was not submitted, or failed.
    Job(MysqlError),
}

/// What an executor method answers.
pub(crate) type ExecutorResult<T = ()> = Result<T, ExecutorError>;

impl From<DdlPlanError> for ExecutorError {
    fn from(error: DdlPlanError) -> Self {
        Self::Refused(error)
    }
}

impl From<DdlAdmissionError> for ExecutorError {
    fn from(error: DdlAdmissionError) -> Self {
        Self::Refused(error.into())
    }
}

impl From<TerrorError> for ExecutorError {
    fn from(error: TerrorError) -> Self {
        Self::Refused(error.into())
    }
}

impl From<MysqlError> for ExecutorError {
    fn from(error: MysqlError) -> Self {
        Self::Refused(DdlPlanError::from_mysql_error(error))
    }
}

/// Go `executor` while it runs one statement.
pub(crate) struct Executor<'a, E: ExecutorStore> {
    pub(super) store: &'a E,
    pub(super) context: &'a DdlContext,
    pub(super) current_db: &'a str,
    /// The metadata the methods read, opened by the first read and given up
    /// by a submission, after which the next method reads the schema anew.
    meta: Option<(StatementMeta<E::Snapshot>, Arc<SessionExtendedInfoSchema>)>,
    /// Go `StmtCtx.MultiSchemaInfo`: while set, a job is collected into it
    /// instead of submitted.
    pub(super) multi_schema_info: Option<Vec<JobSpec>>,
    /// The last submitted job's report.
    report: Option<ClusterDdlReport>,
}

impl<'a, E: ExecutorStore> Executor<'a, E> {
    /// Runs the methods `statement` calls and answers the last job's report.
    pub(crate) fn run(
        store: &'a E,
        current_db: &'a str,
        context: &'a DdlContext,
        statement: impl FnOnce(&mut Self) -> ExecutorResult,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let mut executor = Self {
            store,
            context,
            current_db,
            meta: None,
            multi_schema_info: None,
            report: None,
        };
        let result = statement(&mut executor);
        let report = executor.report;
        drop(executor.meta);
        match result {
            Ok(()) => Ok(report.unwrap_or_else(|| ClusterDdlReport::AlreadySatisfied {
                detail: "the statement changed nothing".to_owned(),
                warnings: Vec::new(),
            })),
            Err(ExecutorError::Refused(error)) => Err(store.refuse(error)),
            Err(ExecutorError::Job(error)) => Err(error),
        }
    }

    fn meta(
        &mut self,
    ) -> ExecutorResult<&mut (StatementMeta<E::Snapshot>, Arc<SessionExtendedInfoSchema>)> {
        if self.meta.is_none() {
            let mut meta = self.store.open_meta().map_err(ExecutorError::Job)?;
            let catalog = tidb_infoschema::cluster_catalog::load_executor_info_schema(&mut meta.snapshot)
                .map_err(DdlPlanError::from)?;
            self.meta = Some((meta, catalog));
        }
        Ok(self.meta.as_mut().expect("opened above"))
    }

    /// The metadata snapshot of the schema the methods read.
    pub(super) fn snapshot(&mut self) -> ExecutorResult<&mut E::Snapshot> {
        Ok(&mut self.meta()?.0.snapshot)
    }

    /// Go `e.infoCache.GetLatest()`.
    pub(super) fn info_schema(&mut self) -> ExecutorResult<Arc<SessionExtendedInfoSchema>> {
        Ok(Arc::clone(&self.meta()?.1))
    }

    /// Go `executor.getSchemaAndTableByIdent`.
    pub(super) fn get_schema_and_table_by_ident(
        &mut self,
        ident: &Ident,
    ) -> ExecutorResult<(GoShared<DBInfo>, GoShared<TableInfo>)> {
        Ok(crate::executor::get_schema_and_table_by_ident(
            &*self.info_schema()?,
            ident.schema.original(),
            ident.name.original(),
        )?)
    }

    /// The job of `action` on `table` (Go's `model.Job` literal).
    pub(super) fn table_job(
        &self,
        action: ActionType,
        schema: &GoShared<DBInfo>,
        table: &TableInfo,
    ) -> Job {
        let schema = schema.read();
        table_job(self.context.as_ref(), action, schema.id, schema.name.original(), table)
    }

    /// Go `executor.doDDLJob2`.
    pub(super) fn do_ddl_job2(&mut self, job: Job, args: JobArgsValue) -> ExecutorResult {
        self.do_ddl_job_wrapper(JobSpec {
            job,
            args,
            id_allocated: false,
        })
    }

    /// Go `executor.DoDDLJobWrapper`: a job of a multi-schema change is
    /// collected (`appendToSubJobs`), any other is submitted and waited for.
    pub(super) fn do_ddl_job_wrapper(&mut self, job: JobSpec) -> ExecutorResult {
        if let Some(info) = &mut self.multi_schema_info {
            return Ok(multi_schema::append_to_sub_jobs(info, job)?);
        }
        self.meta()?;
        let (mut meta, _) = self.meta.take().expect("opened above");
        let mut jobs = [job];
        tidb_ddl_jobsubmit::prepare_submit_batch(&mut meta.snapshot, &mut jobs, meta.start_ts, meta.upgrading)
            .map_err(DdlPlanError::from)?;
        drop(meta);
        let [job] = jobs;
        let mut report = self
            .store
            .submit_job(self.context.as_ref(), job)
            .map_err(ExecutorError::Job)?;
        let (ClusterDdlReport::Applied { warnings, .. }
        | ClusterDdlReport::AlreadySatisfied { warnings, .. }) = &mut report;
        for warning in std::mem::take(warnings) {
            self.context.append_sql_warn(warning);
        }
        self.report = Some(report);
        Ok(())
    }

    /// Submits what a job builder answered, its warnings first.
    fn do_built_job(&mut self, built: Option<AddIndexSubmission>) -> ExecutorResult {
        let (job, warnings) = match built {
            Some(AddIndexSubmission::Job(job, warnings)) => (Some(job), warnings),
            Some(AddIndexSubmission::AlreadySatisfied { warnings, .. }) => (None, warnings),
            None => (None, Vec::new()),
        };
        for warning in warnings {
            self.context.append_sql_warn(warning);
        }
        match job {
            Some(job) => self.do_ddl_job_wrapper(*job),
            None => Ok(()),
        }
    }

    /// Go's `if errXxx.Equal(err) && ifExists { AppendNote(err); return nil }`
    /// around `DoDDLJobWrapper`: another job made the change since the check.
    pub(super) fn ignore_job_error(
        &self,
        result: ExecutorResult,
        ignore: bool,
        ignored: &TerrorError,
    ) -> ExecutorResult {
        match result {
            Err(ExecutorError::Job(error)) if ignore => {
                let note = crate::executor::note_of_job_error(error, ignored).map_err(ExecutorError::Job)?;
                self.context.append_sql_warn(note);
                Ok(())
            }
            result => result,
        }
    }

    /// Go `executor.AlterTable` / `alterTable`; ALTER MATERIALIZED VIEW's own
    /// COMMENT passes `allow_materialized_view_related`.
    pub(crate) fn alter_table(
        &mut self,
        statement: &AlterTableStmt,
        allow_materialized_view_related: bool,
    ) -> ExecutorResult {
        let mut alter = resolve_alter_table_spec(statement, self.context)?;
        let (schema, name) = split_name(&alter.name, self.current_db, "table")?;
        let ident = Ident {
            schema: CiString::new(schema),
            name: CiString::new(name),
        };
        let (_, table) = self.get_schema_and_table_by_ident(&ident)?;
        {
            let table = table.read();
            refuse_non_base_table(&table, ident.schema.original(), ident.name.original())?;
            if !allow_materialized_view_related {
                super::materialized_view::check_alter_table_materialized_view_constraints(
                    &*self.info_schema()?,
                    &table,
                    &alter.actions,
                    "ALTER TABLE",
                )?;
            }
            if table.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
                && !matches!(alter.actions.as_slice(), [AlterTableAction::Cache(_)])
            {
                return Err(tidb_dbterror::ERR_OPT_ON_CACHE_TABLE
                    .gen_with_stack_by_args(&["Alter Table".into()])
                    .into());
            }
        }
        tidb_ddl_build::storage_class::check_storage_class_conflict_in_alter_table_specs(
            alter.actions.iter().flat_map(|action| match action {
                AlterTableAction::SetTableOptions { options } => options.as_slice(),
                _ => &[],
            }),
        )?;
        if alter.actions.len() > 1
            && (self.context.enable_row_level_checksum()
                || tidb_vardef::ENABLE_ROW_LEVEL_CHECKSUM.load(Ordering::SeqCst))
        {
            return Err(tidb_dbterror::ERR_RUN_MULTI_SCHEMA_CHANGES
                .gen_with_stack("Unsupported multi schema change when row level checksum is enabled")
                .into());
        }
        // Set name for anonymous foreign key.
        let mut max_foreign_key_id = table.read().max_foreign_key_id;
        for action in &mut alter.actions {
            if let AlterTableAction::AddForeignKey(definition) = action {
                if definition.name.as_deref().is_none_or(str::is_empty) {
                    max_foreign_key_id += 1;
                    definition.name = Some(format!("fk_{max_foreign_key_id}"));
                }
            }
        }
        if alter.actions.len() > 1 {
            self.multi_schema_info = Some(Vec::new());
        }
        for action in &alter.actions {
            match action {
                AlterTableAction::AddColumn { if_not_exists, column, position } => {
                    self.add_column(&ident, *if_not_exists, column, None, position)?;
                }
                AlterTableAction::Partition(action) => self.alter_table_partition_spec(&ident, action)?,
                AlterTableAction::DropColumn { if_exists, name } => {
                    self.drop_column(&ident, *if_exists, name.last().map_or("", |name| name.as_str()))?;
                }
                AlterTableAction::DropIndex { if_exists, name } => {
                    self.drop_index(&ident, name, *if_exists, false)?;
                }
                AlterTableAction::DropPrimaryKey(_) => {
                    self.drop_index(&ident, tidb_mysql::consts::PrimaryKeyName, false, false)?;
                }
                AlterTableAction::RenameIndex(rename) => {
                    self.rename_index(&ident, &rename.from, &rename.to)?;
                }
                AlterTableAction::ReadOnly(read_only) => {
                    if !tidb_config::config_tree::config::table_lock_enabled() {
                        return Ok(());
                    }
                    self.alter_table_writeable(&alter, *read_only)?;
                }
                AlterTableAction::AddIndexConstraint(index) if index.kind == IndexConstraintKind::PrimaryKey => {
                    self.create_primary_key(&ident, index)?;
                }
                AlterTableAction::AddIndexConstraint(index) => {
                    let kind = match index.kind {
                        IndexConstraintKind::Key | IndexConstraintKind::Index => tidb_ast::IndexKind::Ordinary,
                        IndexConstraintKind::Unique
                        | IndexConstraintKind::UniqueKey
                        | IndexConstraintKind::UniqueIndex
                        | IndexConstraintKind::PrimaryKey => tidb_ast::IndexKind::Unique,
                        IndexConstraintKind::Fulltext => tidb_ast::IndexKind::Fulltext,
                        IndexConstraintKind::Vector => tidb_ast::IndexKind::Vector,
                        IndexConstraintKind::Columnar => tidb_ast::IndexKind::Columnar,
                        IndexConstraintKind::Spatial => tidb_ast::IndexKind::Spatial,
                    };
                    self.create_index(&index_statement(&ident, index, kind))?;
                }
                AlterTableAction::AddForeignKey(definition) => self.create_foreign_key(&ident, definition)?,
                AlterTableAction::AddCheck(definition) => {
                    if self.context.enable_check_constraint() {
                        self.create_check_constraint(&ident, definition)?;
                    } else {
                        self.append_check_constraint_is_off();
                    }
                }
                AlterTableAction::DropForeignKey(drop) => self.drop_foreign_key(&ident, &drop.name)?,
                AlterTableAction::MaskingPolicy(action) => {
                    if self.multi_schema_info.is_some() {
                        return Err(go_unsupported_multi_schema_change("masking policy").into());
                    }
                    let job = crate::worker::executor_masking::alter_table_masking_policy_job(
                        &self.store.latest_schema(),
                        self.store.sess_pool(),
                        &alter,
                        action,
                        self.current_db,
                        self.context.as_ref(),
                    )?;
                    if let Some(job) = job {
                        self.do_ddl_job_wrapper(job)?;
                    }
                }
                AlterTableAction::ModifyColumn { if_exists, column, position } => {
                    self.modify_column(&ident, *if_exists, column, position)?;
                }
                AlterTableAction::ChangeColumn { if_exists, old_name, column, position } => {
                    self.change_column(&ident, *if_exists, old_name, column, position)?;
                }
                AlterTableAction::RenameColumn(rename) => {
                    self.rename_column(&ident, &rename.from, &rename.to)?;
                }
                AlterTableAction::AlterColumnDefault(action) => {
                    let Some(column) = action.name.last() else {
                        return Err(DdlAdmissionError::plain("ALTER COLUMN needs a column name").into());
                    };
                    self.alter_column(&ident, column.as_str(), action.default_value.as_ref())?;
                }
                AlterTableAction::RenameTable { new_name } => {
                    let (schema, name) = split_name(new_name, self.current_db, "new table name")?;
                    let new_ident = Ident {
                        schema: CiString::new(schema),
                        name: CiString::new(name),
                    };
                    self.rename_table(&ident, &new_ident, true)?;
                }
                AlterTableAction::SetTableOptions { options } => self.alter_table_options(&ident, options)?,
                AlterTableAction::ConvertCharacterSet { charset, collation } => {
                    // Go keeps the empty name of `CONVERT TO CHARACTER SET
                    // DEFAULT`, which no charset has.
                    let Some(charset) = charset else {
                        return Err(MysqlError::unknown("Unknown charset ").into());
                    };
                    // The grammar takes any identifier, a collation name say.
                    if tidb_charset::get_charset_info(charset).is_err() {
                        return Err(tidb_dbterror::ERR_UNKNOWN_CHARACTER_SET
                            .gen_with_stack_by_args(&[charset.into()])
                            .into());
                    }
                    self.alter_table_charset_and_collate(
                        &ident,
                        charset,
                        collation.as_deref().unwrap_or_default(),
                        true,
                    )?;
                }
                AlterTableAction::SetTiFlashReplica { hypo, count, labels } => {
                    self.alter_table_set_ti_flash_replica(&ident, *count, labels, *hypo, false)?;
                }
                AlterTableAction::OrderByColumns { .. } => self.order_by_columns(&ident)?,
                AlterTableAction::AlterIndexVisibility(action) => {
                    self.alter_index_visibility(&ident, &action.name, action.visibility)?;
                }
                AlterTableAction::AlterCheck(action) => {
                    if self.context.enable_check_constraint() {
                        self.alter_check_constraint(&ident, &action.name, action.enforced)?;
                    } else {
                        self.append_check_constraint_is_off();
                    }
                }
                AlterTableAction::DropCheck(drop) => self.drop_check_constraint(&ident, &drop.name)?,
                AlterTableAction::WithValidation => {
                    self.append_unsupported("ALTER TABLE WITH VALIDATION is currently unsupported");
                }
                AlterTableAction::WithoutValidation => {
                    self.append_unsupported("ALTER TABLE WITHOUT VALIDATION is currently unsupported");
                }
                // Go `AlterTableAddStatistics` / `AlterTableDropStatistics`.
                AlterTableAction::AddStatistics { .. } | AlterTableAction::DropStatistics { .. } => {
                    return Err(MysqlError::unknown("Extended statistics feature has been removed").into());
                }
                AlterTableAction::SetAttributes(attributes) => self.alter_table_attributes(&ident, attributes)?,
                AlterTableAction::SetAffinityPolicy { policy, .. } => {
                    self.alter_table_affinity_policy(&ident, None, policy)?;
                }
                AlterTableAction::Cache(tidb_ast::AlterTableCacheMode::Cache) => self.alter_table_cache(&ident)?,
                AlterTableAction::Cache(_) => self.alter_table_no_cache(&ident)?,
                // MyISAM specific.
                AlterTableAction::SetKeysEnabled(_) => {}
                AlterTableAction::SplitRegion { target, option } => {
                    self.alter_table_set_region_split_policy(&ident, target, option)?;
                }
                AlterTableAction::RemoveTtl(_) => self.alter_table_remove_ttl(&ident)?,
                AlterTableAction::SetStatsOptions(_)
                | AlterTableAction::Force
                | AlterTableAction::SecondaryLoad(_)
                | AlterTableAction::TablespaceImport(_)
                // `resolve_alter_table_spec` leaves none of these.
                | AlterTableAction::AddColumns { .. }
                | AlterTableAction::Algorithm(_)
                | AlterTableAction::Lock(_) => return Err(unsupported_alter_table_spec()),
            }
        }
        self.multi_schema_change(&ident)
    }

    /// The partition specifications of Go `alterTable`'s switch.
    fn alter_table_partition_spec(&mut self, ident: &Ident, action: &AlterPartitionAction) -> ExecutorResult {
        match action {
            AlterPartitionAction::Add { .. } | AlterPartitionAction::LastPartitionLessThan { .. } => {
                self.add_table_partitions(ident, action)?;
            }
            AlterPartitionAction::Coalesce { count, .. } => self.coalesce_partitions(ident, *count)?,
            AlterPartitionAction::Reorganize { names, definitions, .. } => {
                self.reorganize_partitions(ident, names, definitions)?;
            }
            AlterPartitionAction::MergeFirstPartitionLessThan { .. } => {
                return Err(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                    .gen_with_stack_by_args(&["MERGE FIRST PARTITION".into()])
                    .into());
            }
            AlterPartitionAction::SplitMaxValuePartition { .. } => {
                return Err(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                    .gen_with_stack_by_args(&["SPLIT LAST PARTITION".into()])
                    .into());
            }
            AlterPartitionAction::Check { .. } => {
                return Err(tidb_dbterror::ERR_UNSUPPORTED_CHECK_PARTITION.gen_with_stack_by_args(&[]).into());
            }
            AlterPartitionAction::Maintain { operation, .. } => {
                let unsupported = match operation {
                    PartitionMaintenanceOp::Rebuild => &tidb_dbterror::ERR_UNSUPPORTED_REBUILD_PARTITION,
                    PartitionMaintenanceOp::Optimize => &tidb_dbterror::ERR_UNSUPPORTED_OPTIMIZE_PARTITION,
                    PartitionMaintenanceOp::Repair => &tidb_dbterror::ERR_UNSUPPORTED_REPAIR_PARTITION,
                };
                return Err(unsupported.gen_with_stack_by_args(&[]).into());
            }
            AlterPartitionAction::RemovePartitioning => self.remove_partitioning(ident)?,
            AlterPartitionAction::Drop { .. } | AlterPartitionAction::FirstPartitionLessThan { .. } => {
                self.drop_table_partition(ident, action)?;
            }
            AlterPartitionAction::Truncate { all, names } => {
                self.truncate_table_partition(ident, *all, names)?;
            }
            AlterPartitionAction::Exchange { partition, table, with_validation } => {
                let (schema, name) = split_name(table, self.current_db, "exchange table")?;
                let table = Ident {
                    schema: CiString::new(schema),
                    name: CiString::new(name),
                };
                self.exchange_table_partition(ident, partition, &table, *with_validation)?;
            }
            AlterPartitionAction::Repartition(partitioning) => {
                self.alter_table_partitioning(ident, partitioning)?;
            }
            AlterPartitionAction::SetAttributes { partition, attributes } => {
                self.alter_table_partition_attributes(ident, partition, attributes)?;
            }
            AlterPartitionAction::SetAffinityPolicy { partition, policy, .. } => {
                self.alter_table_affinity_policy(ident, Some(partition), policy)?;
            }
            AlterPartitionAction::SetOptions { partition, options } => {
                self.alter_table_partition_options(ident, partition, options)?;
            }
            AlterPartitionAction::ImportTablespace { .. } | AlterPartitionAction::DiscardTablespace { .. } => {
                return Err(unsupported_alter_table_spec());
            }
        }
        Ok(())
    }

    /// Go `alterTable`'s `ast.AlterTableOption` case: each option is its own
    /// job, in order; the storage class and then the last placement policy
    /// follow them.
    fn alter_table_options(&mut self, ident: &Ident, options: &[TableOption]) -> ExecutorResult {
        let engine_attribute =
            tidb_ddl_build::storage_class::get_engine_attribute_from_storage_class_table_options(options)?;
        // Check before other options in this statement can submit a job.
        if let Some(engine_attribute) = &engine_attribute {
            tidb_ddl_build::storage_class::check_storage_class_admission(engine_attribute, None)?;
        }
        // Only COMPRESSION='NONE', and no option takes effect for a statement
        // with another value.
        if options.iter().any(|option| {
            matches!(option, TableOption::Compression(value) if !value.eq_ignore_ascii_case("none"))
        }) {
            return Err(unsupported_alter_table_option());
        }
        let mut placement_policy = None;
        let (mut handled_charset_or_collate, mut ttl_options_handled) = (false, false);
        for (i, option) in options.iter().enumerate() {
            match option {
                TableOption::ShardRowIdBits(value) => {
                    let bits = uint_value(value, "SHARD_ROW_ID_BITS")?;
                    self.shard_row_id(ident, bits.min(tidb_vardef::tidb_vars::MAX_SHARD_ROW_ID_BITS))?;
                }
                TableOption::AutoIncrement(value) | TableOption::ForceAutoIncrement(value) => self.rebase_auto_id(
                    ident,
                    uint_value(value, "AUTO_INCREMENT")? as i64,
                    alter_table::AutoIdKind::Increment,
                    matches!(option, TableOption::ForceAutoIncrement(_)),
                )?,
                TableOption::AutoIdCache(value) => {
                    let new_cache = i64::try_from(uint_value(value, "AUTO_ID_CACHE")?)
                        .map_err(|_| DdlAdmissionError::plain("table option auto_id_cache overflows int64"))?;
                    self.alter_table_auto_id_cache(ident, new_cache)?;
                }
                TableOption::AutoRandomBase(value) | TableOption::ForceAutoRandomBase(value) => self.rebase_auto_id(
                    ident,
                    uint_value(value, "AUTO_RANDOM_BASE")? as i64,
                    alter_table::AutoIdKind::Random,
                    matches!(option, TableOption::ForceAutoRandomBase(_)),
                )?,
                TableOption::Comment(comment) => self.alter_table_comment(ident, comment)?,
                TableOption::CharacterSet(_) | TableOption::Collate(_) => {
                    // The last charset and collation of the options, once.
                    if std::mem::replace(&mut handled_charset_or_collate, true) {
                        continue;
                    }
                    let (charset, collate) = tidb_ddl_build::column_types::get_charset_and_collate_in_table_option(
                        i,
                        options,
                        self.context.default_collation_for_utf8mb4(),
                    )?;
                    self.alter_table_charset_and_collate(ident, &charset, &collate, false)?;
                }
                TableOption::PlacementPolicy(policy) => placement_policy = Some(policy),
                TableOption::Engine(_)
                | TableOption::EngineAttribute(_)
                | TableOption::StorageClass(_)
                | TableOption::RowFormat(_)
                | TableOption::Compression(_) => {}
                TableOption::Ttl { .. } | TableOption::TtlEnable(_) | TableOption::TtlJobInterval(_) => {
                    if std::mem::replace(&mut ttl_options_handled, true) {
                        continue;
                    }
                    let ttl_info = tidb_ddl_build::ttl_info_from_options(options)?;
                    let ttl_enable = options.iter().rev().find_map(|option| match option {
                        TableOption::TtlEnable(enabled) => Some(*enabled),
                        _ => None,
                    });
                    let ttl_job_interval = options.iter().rev().find_map(|option| match option {
                        TableOption::TtlJobInterval(interval) => Some(interval.clone()),
                        _ => None,
                    });
                    self.alter_table_ttl_info_or_enable(ident, ttl_info, ttl_enable, ttl_job_interval)?;
                }
                TableOption::Affinity(level) => self.alter_table_affinity(ident, level)?,
                _ => return Err(unsupported_alter_table_option()),
            }
        }
        if let Some(engine_attribute) = engine_attribute {
            self.alter_table_engine_attribute(ident, engine_attribute)?;
        }
        match placement_policy {
            Some(policy) => self.alter_table_placement(ident, policy),
            None => Ok(()),
        }
    }

    /// Go `alterTable`'s `AlterTableWriteable` case: READ ONLY takes a READ
    /// ONLY table lock, READ WRITE cleans the table's locks up.
    fn alter_table_writeable(&mut self, alter: &AlterTableStmt, read_only: bool) -> ExecutorResult {
        if self.multi_schema_info.is_some() {
            let job = if read_only { ActionType::ACTION_LOCK_TABLE } else { ActionType::ACTION_UNLOCK_TABLE };
            return Err(go_unsupported_multi_schema_change(&job.to_string()).into());
        }
        let report = if read_only {
            crate::executor::lock_tables(
                self.store,
                &[tidb_ast::TableLock {
                    table: alter.name.clone(),
                    lock_type: tidb_ast::TableLockType::READ_ONLY,
                }],
                self.current_db,
                self.context.as_ref(),
            )
        } else {
            crate::executor::cleanup_table_lock(
                self.store,
                std::slice::from_ref(&alter.name),
                self.current_db,
                self.context.as_ref(),
            )
        };
        self.report = Some(report.map_err(ExecutorError::Job)?);
        Ok(())
    }

    /// Go `errCheckConstraintIsOff`.
    fn append_check_constraint_is_off(&self) {
        self.context
            .append_warning_parts(tidb_errno::errcode::ErrUnknown, "tidb_enable_check_constraint is off");
    }

    /// Go `ErrUnsupportedAlterTableWithValidation` and its negation.
    fn append_unsupported(&self, message: &str) {
        self.context
            .append_warning_parts(tidb_errno::errcode::ErrUnsupportedDDLOperation, message);
    }

    /// Go `executor.multiSchemaChange` over the collected jobs.
    fn multi_schema_change(&mut self, ident: &Ident) -> ExecutorResult {
        let Some(jobs) = self.multi_schema_info.take().filter(|jobs| !jobs.is_empty()) else {
            return Ok(());
        };
        let catalog = self.info_schema()?;
        let job = crate::executor::with_reorg_store(self.store, |reorg_store| {
            multi_schema::build_multi_schema_job(
                &catalog,
                ident.schema.original(),
                ident.name.original(),
                jobs,
                self.context.as_ref(),
                reorg_store,
            )
        })?;
        self.do_ddl_job_wrapper(job)
    }

    /// Go master `executor.addMaterializedViewLogColumns`: an ADD COLUMN of
    /// the log per base column, typed as the log keeps it
    /// (`FieldTypeForMaterializedViewLogColumn`), after `after` (the last
    /// tracked column) or first. Several run as one multi-schema change whose
    /// sub-jobs are submitted in reverse, so the public order is the list's.
    pub(crate) fn add_materialized_view_log_columns(
        &mut self,
        mlog: &Ident,
        base_columns: &[tidb_model::ColumnInfo],
        after: Option<&str>,
    ) -> ExecutorResult {
        let position = after.map_or(tidb_ast::ColumnPosition::First, |after| {
            tidb_ast::ColumnPosition::After([after].into())
        });
        if base_columns.len() > 1 {
            self.multi_schema_info = Some(Vec::new());
        }
        for base in base_columns.iter().rev() {
            self.add_column(
                mlog,
                false,
                &tidb_ddl_build::materialized_view::built_type_column_def(base.name.original()),
                Some(&tidb_ddl_build::materialized_view::field_type_for_materialized_view_log_column(base)),
                &position,
            )?;
        }
        self.multi_schema_change(mlog)
    }

    /// Go `executor.AddColumn`; `built_type` is the type of a column that is
    /// not written as SQL.
    fn add_column(
        &mut self,
        ident: &Ident,
        if_not_exists: bool,
        column: &tidb_ast::ColumnDef,
        built_type: Option<&FieldType>,
        position: &tidb_ast::ColumnPosition,
    ) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let context = self.context;
        let built = add_column::add_column_with_info(
            self.snapshot()?,
            &catalog,
            ident.schema.original(),
            ident.name.original(),
            if_not_exists,
            column,
            built_type,
            position,
            &DdlStatementContext(context.clone()),
            context.as_ref(),
        )?;
        self.do_built_job(built)
    }

    /// Go `executor.DropColumn`.
    fn drop_column(&mut self, ident: &Ident, if_exists: bool, column: &str) -> ExecutorResult {
        let built = drop_column::drop_column_by_name(
            &*self.info_schema()?,
            ident.schema.original(),
            ident.name.original(),
            if_exists,
            column,
            self.context.allow_remove_auto_inc(),
            self.context.as_ref(),
        )?;
        self.do_built_job(built)
    }

    /// Go `executor.dropIndex`.
    pub(crate) fn drop_index(&mut self, ident: &Ident, index: &str, if_exists: bool, is_hypo: bool) -> ExecutorResult {
        let built = drop_index::drop_index_by_name(
            &*self.info_schema()?,
            ident.schema.original(),
            ident.name.original(),
            index,
            if_exists,
            is_hypo,
            self.context.as_ref(),
            self.multi_schema_info.is_some(),
        )?;
        self.do_built_job(built)
    }

    /// Go `executor.CreatePrimaryKey`.
    fn create_primary_key(&mut self, ident: &Ident, index: &IndexConstraintDefinition) -> ExecutorResult {
        if index.options.condition.is_some() {
            return Err(tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
                .gen_with_stack_by_args(&["create an primary key with partial index is not supported".into()])
                .into());
        }
        if matches!(
            index.options.primary_key_storage,
            Some(tidb_ast::PrimaryKeyStorage::Clustered)
        ) {
            return Err(tidb_dbterror::ERR_UNSUPPORTED_MODIFY_PRIMARY_KEY
                .gen_with_stack(
                    "Adding clustered primary key is not supported. Please consider adding NONCLUSTERED primary key instead",
                )
                .into());
        }
        let mut statement = index_statement(ident, index, tidb_ast::IndexKind::Unique);
        if statement.name.is_empty() {
            statement.name = tidb_mysql::consts::PrimaryKeyName.to_owned();
        }
        let built = self.build_index_job(&statement, true)?;
        self.do_built_job(built)
    }

    /// Go `executor.createIndex` / `createColumnarIndex`.
    pub(crate) fn create_index(&mut self, statement: &CreateIndexStmt) -> ExecutorResult {
        let built = self.build_index_job(statement, false)?;
        let result = self.do_built_job(built);
        // Go passes `false` for a unique index of ALTER TABLE.
        self.ignore_job_error(result, statement.if_not_exists, &tidb_dbterror::ERR_DUP_KEY_NAME)
    }

    fn build_index_job(
        &mut self,
        statement: &CreateIndexStmt,
        primary: bool,
    ) -> ExecutorResult<Option<AddIndexSubmission>> {
        let catalog = self.info_schema()?;
        let (store, context, current_db) = (self.store, self.context, self.current_db);
        let snapshot = self.snapshot()?;
        Ok(crate::executor::with_reorg_store(store, |reorg_store| {
            create_index_job(snapshot, &catalog, statement, current_db, primary, context, reorg_store)
        })?)
    }

    /// Go `executor.ModifyColumn`.
    fn modify_column(
        &mut self,
        ident: &Ident,
        if_exists: bool,
        column: &tidb_ast::ColumnDef,
        position: &tidb_ast::ColumnPosition,
    ) -> ExecutorResult {
        self.modify_or_change_column(ident, if_exists, None, column, position)
    }

    /// Go `executor.ChangeColumn`.
    fn change_column(
        &mut self,
        ident: &Ident,
        if_exists: bool,
        old_name: &tidb_ast::NamePath,
        column: &tidb_ast::ColumnDef,
        position: &tidb_ast::ColumnPosition,
    ) -> ExecutorResult {
        let Some((old, old_qualifier)) = old_name.split_last() else {
            return Err(DdlAdmissionError::plain("CHANGE COLUMN names no column").into());
        };
        tidb_ddl_build::column_changes::check_change_column_qualifiers(
            &column.qualifier,
            old_qualifier,
            ident.schema.original(),
            ident.name.original(),
        )?;
        self.modify_or_change_column(ident, if_exists, Some(old.as_str()), column, position)
    }

    /// What Go's `ModifyColumn` and `ChangeColumn` share once the column's
    /// qualifiers are checked: `getModifiableColumnJob`, the masking policy
    /// check and the submission.
    fn modify_or_change_column(
        &mut self,
        ident: &Ident,
        if_exists: bool,
        rename_from: Option<&str>,
        column: &tidb_ast::ColumnDef,
        position: &tidb_ast::ColumnPosition,
    ) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let (store, context) = (self.store, self.context);
        let snapshot = self.snapshot()?;
        let built = crate::executor::with_reorg_store(store, |reorg_store| {
            modify_column::modify_column_with_info(
                snapshot,
                &catalog,
                ident.schema.original(),
                ident.name.original(),
                column,
                position,
                &DdlStatementContext(context.clone()),
                rename_from,
                if_exists,
                context.as_ref(),
                reorg_store,
                &mut |schema, table, column_id| store.has_null_value(schema, table, column_id),
            )
        })?;
        if let Some(AddIndexSubmission::Job(..)) = &built {
            crate::worker::executor_masking::check_masking_policy_on_modify_column(
                &catalog,
                ident,
                rename_from.unwrap_or(&column.name),
                column,
            )?;
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob", &mut ());
        }
        let result = self.do_built_job(built);
        self.ignore_job_error(
            result,
            if_exists,
            &tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS,
        )
    }

    /// Go `executor.RenameColumn`.
    fn rename_column(&mut self, ident: &Ident, from: &str, to: &str) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let (store, context) = (self.store, self.context);
        let built = crate::executor::with_reorg_store(store, |reorg_store| {
            modify_column::rename_column(
                &catalog,
                ident.schema.original(),
                ident.name.original(),
                from,
                to,
                context.as_ref(),
                reorg_store,
            )
        })?;
        self.do_built_job(built)
    }
}

/// The CREATE INDEX an ADD CONSTRAINT specification of an index stands for.
/// Go passes no IF NOT EXISTS for a unique index.
fn index_statement(ident: &Ident, index: &IndexConstraintDefinition, kind: tidb_ast::IndexKind) -> CreateIndexStmt {
    CreateIndexStmt {
        kind,
        if_not_exists: index.if_not_exists && kind != tidb_ast::IndexKind::Unique,
        name: index.name.clone().unwrap_or_default(),
        table: tidb_ast::name_path([ident.schema.original(), ident.name.original()]),
        parts: index.parts.clone(),
        options: index.options.clone(),
        online: Default::default(),
    }
}

/// A table option's `UintValue`.
fn uint_value(value: &str, option: &str) -> Result<u64, DdlAdmissionError> {
    value
        .parse()
        .map_err(|_| DdlAdmissionError::plain(format!("{option} needs an integer value")))
}

fn unsupported_alter_table_option() -> ExecutorError {
    tidb_dbterror::ERR_UNSUPPORTED_ALTER_TABLE_OPTION
        .gen_with_stack_by_args(&[])
        .into()
}

fn unsupported_alter_table_spec() -> ExecutorError {
    tidb_dbterror::ERR_UNSUPPORTED_ALTER_TABLE_SPEC
        .gen_with_stack_by_args(&[])
        .into()
}
