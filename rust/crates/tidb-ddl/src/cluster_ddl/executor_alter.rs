// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go `pkg/ddl/executor.go`: `executor` for one statement -- the schema its
//! methods read, `doDDLJob2` and `MultiSchemaInfo` -- with `alterTable`,
//! which calls one method for each specification, and `multiSchemaChange`.

use tidb_ddl_build::ddl_executor::{PartitionSpec, PartitionSpecType};
use std::sync::Arc;

use super::*;
use crate::executor::{ExecutorStore, StatementMeta};
use crate::real_tikv_ddl::ClusterDdlReport;
use tidb_ast::{AlterPartitionAction, AlterTableAction, PartitionMaintenanceOp, TableOption};
use tidb_ddl_jobsubmit::JobSpec;
use tidb_model::Ident;
use tidb_terror::MysqlError;
use super::multi_schema_change_planner::{MultiSchemaBuildCtx, MultiSchemaPlanner};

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
    pub(super) context: &'a dyn DdlSessionContext,
    pub(super) current_db: &'a str,
    /// The metadata the methods read, opened by the first read and given up
    /// by a submission, after which the next method reads the schema anew.
    meta: Option<(StatementMeta<E::Snapshot>, Arc<SessionExtendedInfoSchema>)>,
    /// Go passes `bctx` to every builder: while set, the jobs they make are
    /// collected into it instead of submitted.
    pub(super) bctx: Option<MultiSchemaBuildCtx>,
    /// The last submitted job's report.
    report: Option<ClusterDdlReport>,
}

impl<'a, E: ExecutorStore> Executor<'a, E> {
    /// Runs the methods `statement` calls and answers the last job's report.
    pub(crate) fn run(
        store: &'a E,
        current_db: &'a str,
        context: &'a dyn DdlSessionContext,
        statement: impl FnOnce(&mut Self) -> ExecutorResult,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let mut executor = Self {
            store,
            context,
            current_db,
            meta: None,
            bctx: None,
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
    pub(crate) fn snapshot(&mut self) -> ExecutorResult<&mut E::Snapshot> {
        Ok(&mut self.meta()?.0.snapshot)
    }

    /// Go `e.infoCache.GetLatest()`.
    pub(crate) fn info_schema(&mut self) -> ExecutorResult<Arc<SessionExtendedInfoSchema>> {
        Ok(Arc::clone(&self.meta()?.1))
    }

    /// Go's `is.SchemaByName(name)`, else `infoschema.ErrDatabaseNotExists`.
    pub(super) fn schema_by_name(&mut self, name: &str) -> ExecutorResult<GoShared<DBInfo>> {
        Ok(self.info_schema()?.schema_by_name(name).ok_or_else(|| {
            tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS.gen_with_stack_by_args(&[name.into()])
        })?)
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
        table_job(self.context, action, schema.id, schema.name.original(), table)
    }

    /// Go `executor.doDDLJob2`.
    pub(super) fn do_ddl_job2(&mut self, job: Job, args: JobArgsValue) -> ExecutorResult {
        self.do_ddl_job_wrapper(JobSpec {
            job,
            args,
            id_allocated: false,
        })
    }

    /// Go `executor.DoDDLJobWrapper`: the job is submitted and waited for.
    pub(crate) fn do_ddl_job_wrapper(&mut self, job: JobSpec) -> ExecutorResult {
        self.meta()?;
        let (mut meta, _) = self.meta.take().expect("opened above");
        let mut jobs = [job];
        tidb_ddl_jobsubmit::prepare_submit_batch(&mut meta.snapshot, &mut jobs, meta.start_ts, meta.upgrading)
            .map_err(DdlPlanError::from)?;
        drop(meta);
        let [job] = jobs;
        let mut report = self
            .store
            .submit_job(self.context, job)
            .map_err(ExecutorError::Job)?;
        let (ClusterDdlReport::Applied { warnings, .. }
        | ClusterDdlReport::AlreadySatisfied { warnings, .. }) = &mut report;
        for warning in std::mem::take(warnings) {
            self.context.append_sql_warn(warning);
        }
        self.report = Some(report);
        Ok(())
    }

    /// Go `initJobReorgMetaFromVariables`.
    pub(super) fn init_job_reorg_meta_from_variables(&self, job: &mut Job, table: &TableInfo) -> ExecutorResult {
        Ok(crate::executor::with_reorg_store(self.store, |reorg_store| {
            crate::reorg_util::init_job_reorg_meta_from_variables(self.context, job, table, reorg_store)
        })?)
    }

    /// Go's `if errXxx.Equal(err) && ifExists { AppendNote(err); return nil }`
    /// around `DoDDLJobWrapper`: another job made the change since the check.
    pub(crate) fn ignore_job_error(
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
        let planner = {
            let stored = table.read();
            refuse_non_base_table(&stored, ident.schema.original(), ident.name.original())?;
            if !allow_materialized_view_related {
                super::materialized_view::check_alter_table_materialized_view_constraints(
                    &*self.info_schema()?,
                    &stored,
                    &alter.actions,
                    "ALTER TABLE",
                )?;
            }
            let planner = if alter.actions.len() > 1 {
                let mut planner = MultiSchemaPlanner::new(table.clone());
                planner.prepare(&alter.actions, self.context.enable_check_constraint())?;
                Some(planner)
            } else {
                None
            };
            if stored.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
                && !matches!(alter.actions.as_slice(), [AlterTableAction::Cache(_)])
            {
                return Err(tidb_dbterror::ERR_OPT_ON_CACHE_TABLE
                    .gen_with_stack_by_args(&["Alter Table".into()])
                    .into());
            }
            planner
        };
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
        match planner {
            Some(planner) => planner.execute(self, &ident, &alter),
            None => self.alter_table_specs(&ident, &alter, alter.actions.iter()),
        }
    }

    /// Go `alterTableSpecs`: runs the builder of each of `specs`, which are
    /// of `alter`.
    pub(super) fn alter_table_specs<'s>(
        &mut self,
        ident: &Ident,
        alter: &'s AlterTableStmt,
        specs: impl Iterator<Item = &'s AlterTableAction>,
    ) -> ExecutorResult {
        for action in specs {
            match action {
                AlterTableAction::AddColumn { if_not_exists, column, position } => {
                    self.add_column(ident, *if_not_exists, column, None, position)?;
                }
                AlterTableAction::Partition(action) => self.alter_table_partition_spec(ident, action)?,
                AlterTableAction::DropColumn { if_exists, name } => {
                    self.drop_column(ident, *if_exists, name.last().map_or("", |name| name.as_str()))?;
                }
                AlterTableAction::DropIndex { if_exists, name } => {
                    self.drop_index(ident, name, *if_exists, false)?;
                }
                AlterTableAction::DropPrimaryKey(_) => {
                    self.drop_index(ident, tidb_mysql::consts::PrimaryKeyName, false, false)?;
                }
                AlterTableAction::RenameIndex(rename) => {
                    self.rename_index(ident, &rename.from, &rename.to)?;
                }
                AlterTableAction::ReadOnly(read_only) => {
                    if !tidb_config::config_tree::config::table_lock_enabled() {
                        return Ok(());
                    }
                    self.alter_table_writeable(alter, *read_only)?;
                }
                AlterTableAction::AddIndexConstraint(index) if index.kind == IndexConstraintKind::PrimaryKey => {
                    self.create_primary_key(ident, &index_statement(ident, index, tidb_ast::IndexKind::Unique))?;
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
                    self.create_index(&index_statement(ident, index, kind))?;
                }
                AlterTableAction::AddForeignKey(definition) => self.create_foreign_key(ident, definition)?,
                AlterTableAction::AddCheck(definition) => {
                    // The planner admits CHECK only when disabled. A flag
                    // change must not start a standalone CHECK job.
                    if self.bctx.is_none() && self.context.enable_check_constraint() {
                        self.create_check_constraint(ident, definition)?;
                    } else {
                        self.append_check_constraint_is_off();
                    }
                }
                AlterTableAction::DropForeignKey(drop) => self.drop_foreign_key(ident, &drop.name)?,
                AlterTableAction::MaskingPolicy(action) => {
                    let job = crate::worker::executor_masking::alter_table_masking_policy_job(
                        &self.store.latest_schema(),
                        self.store.sess_pool(),
                        alter,
                        action,
                        self.current_db,
                        self.context,
                    )?;
                    if let Some(job) = job {
                        self.do_ddl_job_wrapper(job)?;
                    }
                }
                AlterTableAction::ModifyColumn { if_exists, column, position } => {
                    self.modify_column(ident, *if_exists, column, position)?;
                }
                AlterTableAction::ChangeColumn { if_exists, old_name, column, position } => {
                    self.change_column(ident, *if_exists, old_name, column, position)?;
                }
                AlterTableAction::RenameColumn(rename) => {
                    self.rename_column(ident, &rename.from, &rename.to)?;
                }
                AlterTableAction::AlterColumnDefault(action) => {
                    let Some(column) = action.name.last() else {
                        return Err(DdlAdmissionError::plain("ALTER COLUMN needs a column name").into());
                    };
                    self.alter_column(ident, column.as_str(), action.default_value.as_ref())?;
                }
                AlterTableAction::RenameTable { new_name } => {
                    let (schema, name) = split_name(new_name, self.current_db, "new table name")?;
                    let new_ident = Ident {
                        schema: CiString::new(schema),
                        name: CiString::new(name),
                    };
                    self.rename_table(ident, &new_ident, true)?;
                }
                AlterTableAction::SetTableOptions { options } => self.alter_table_options(ident, options)?,
                AlterTableAction::ConvertCharacterSet { charset, collation } => {
                    // Go keeps the empty name of `CONVERT TO CHARACTER SET
                    // DEFAULT`, which no charset has.
                    let Some(charset) = charset else {
                        return Err(MysqlError::unknown("Unknown charset ").into());
                    };
                    let options = [Some(TableOption::CharacterSet(charset.clone())), collation.clone().map(TableOption::Collate)];
                    let (charset, collate) = tidb_ddl_build::column_types::get_charset_and_collate_in_table_option(
                        0,
                        &options.into_iter().flatten().collect::<Vec<_>>(),
                        self.context.default_collation_for_utf8mb4(),
                    )?;
                    self.alter_table_charset_and_collate(ident, &charset, &collate, true)?;
                }
                AlterTableAction::SetTiFlashReplica { hypo, count, labels } => {
                    self.alter_table_set_ti_flash_replica(ident, *count, labels, *hypo, false)?;
                }
                AlterTableAction::OrderByColumns { .. } => self.order_by_columns(ident)?,
                AlterTableAction::AlterIndexVisibility(action) => {
                    self.alter_index_visibility(ident, &action.name, action.visibility)?;
                }
                AlterTableAction::AlterCheck(action) => {
                    if self.bctx.is_none() && self.context.enable_check_constraint() {
                        self.alter_check_constraint(ident, &action.name, action.enforced)?;
                    } else {
                        self.append_check_constraint_is_off();
                    }
                }
                AlterTableAction::DropCheck(drop) => self.drop_check_constraint(ident, &drop.name)?,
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
                AlterTableAction::SetAttributes(attributes) => self.alter_table_attributes(ident, attributes)?,
                AlterTableAction::SetAffinityPolicy { policy, .. } => {
                    self.alter_table_affinity_policy(ident, None, policy)?;
                }
                AlterTableAction::Cache(tidb_ast::AlterTableCacheMode::Cache) => self.alter_table_cache(ident)?,
                AlterTableAction::Cache(_) => self.alter_table_no_cache(ident)?,
                // MyISAM specific.
                AlterTableAction::SetKeysEnabled(_) => {}
                AlterTableAction::SplitRegion { target, option } => {
                    self.alter_table_set_region_split_policy(ident, target, option)?;
                }
                AlterTableAction::RemoveTtl(_) => self.alter_table_remove_ttl(ident)?,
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
        Ok(())
    }

    /// The partition specifications of Go `alterTable`'s switch.
    fn alter_table_partition_spec(&mut self, ident: &Ident, action: &AlterPartitionAction) -> ExecutorResult {
        match action {
            AlterPartitionAction::Add { if_not_exists, spec, .. } => {
                let (definitions, num) = match spec {
                    tidb_ast::AddPartitionSpec::Definitions(definitions) => (definitions.as_slice(), 0),
                    tidb_ast::AddPartitionSpec::Count(count) => (&[][..], *count),
                };
                let spec = PartitionSpec { tp: PartitionSpecType::AddPartitions, definitions, num };
                self.add_table_partitions(ident, &spec, *if_not_exists)?;
            }
            AlterPartitionAction::LastPartitionLessThan { expr, .. } => {
                let spec =
                    PartitionSpec { tp: PartitionSpecType::AddLastPartition(expr), definitions: &[], num: 0 };
                self.add_table_partitions(ident, &spec, false)?;
            }
            AlterPartitionAction::Coalesce { count, .. } => self.coalesce_partitions(ident, *count)?,
            AlterPartitionAction::Reorganize { names, definitions, .. } => {
                let spec = PartitionSpec { tp: PartitionSpecType::ReorganizePartition, definitions, num: 0 };
                self.reorganize_partitions(ident, names, &spec)?;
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
            AlterPartitionAction::Drop { if_exists, names } => {
                self.drop_table_partition(ident, names, None, *if_exists)?;
            }
            AlterPartitionAction::FirstPartitionLessThan { expr, if_exists } => {
                self.drop_table_partition(ident, &[], Some(expr), *if_exists)?;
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
        if read_only {
            self.lock_tables(&[tidb_ast::TableLock {
                table: alter.name.clone(),
                lock_type: tidb_ast::TableLockType::READ_ONLY,
            }])
        } else {
            self.cleanup_table_lock(std::slice::from_ref(&alter.name))
        }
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

    /// Go master `executor.addMaterializedViewLogColumns`: an ADD COLUMN of
    /// the log per base column (`materializedViewLogColumnSpec`), typed as the log keeps it
    /// (`FieldTypeForMaterializedViewLogColumn`), after `after` (the last
    /// tracked column) or first. Several run as one multi-schema change whose
    /// sub-jobs are built in reverse, so the public order is the list's; none
    /// depends on another, so the planner keeps that order.
    pub(crate) fn add_materialized_view_log_columns(
        &mut self,
        mlog: &Ident,
        base_columns: &[tidb_model::ColumnInfo],
        after: Option<&str>,
    ) -> ExecutorResult {
        let position = after.map_or(tidb_ast::ColumnPosition::First, |after| {
            tidb_ast::ColumnPosition::After([after].into())
        });
        let columns: Vec<_> = base_columns
            .iter()
            .rev()
            .map(|base| {
                (
                    tidb_ddl_build::materialized_view::built_type_column_def(base.name.original()),
                    tidb_ddl_build::materialized_view::field_type_for_materialized_view_log_column(base),
                )
            })
            .collect();
        if columns.len() > 1 {
            let specs: Vec<_> = columns
                .iter()
                .map(|(column, _)| AlterTableAction::AddColumn {
                    if_not_exists: false,
                    column: column.clone(),
                    position: position.clone(),
                })
                .collect();
            let (_, table) = self.get_schema_and_table_by_ident(mlog)?;
            let mut planner = MultiSchemaPlanner::new(table);
            planner.prepare(&specs, self.context.enable_check_constraint())?;
            self.bctx = Some(MultiSchemaBuildCtx::new(planner));
        }
        for (column, built_type) in &columns {
            self.add_column(mlog, false, column, Some(built_type), &position)?;
        }
        self.submit_multi_schema_change(mlog)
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

/// Go `ResolveAlterTableSpec`: drops the ignorable LOCK / ALGORITHM specs,
/// splits a grouped `ADD COLUMN (...)` (`resolveAlterTableAddColumns`: one
/// ADD COLUMN spec per column, then one ADD CONSTRAINT spec per table
/// constraint), and resolves the last ALGORITHM against every remaining
/// spec before any of them runs.
pub fn resolve_alter_table_spec(
    alter: &AlterTableStmt,
    context: &dyn DdlSessionContext,
) -> Result<AlterTableStmt, DdlAdmissionError> {
    use tidb_ast::{AlterTableAction, AlterTableAlgorithm};
    let mut algorithm = AlterTableAlgorithm::Default;
    let mut valid_specs = Vec::with_capacity(alter.actions.len());
    for action in &alter.actions {
        match action {
            AlterTableAction::Algorithm(specified) => algorithm = *specified,
            AlterTableAction::Lock(_) => {}
            AlterTableAction::AddColumns {
                if_not_exists,
                columns,
                constraints,
            } => {
                valid_specs.extend(columns.iter().map(|column| AlterTableAction::AddColumn {
                    if_not_exists: *if_not_exists,
                    column: column.clone(),
                    position: tidb_ast::ColumnPosition::Default,
                }));
                valid_specs.extend(constraints.iter().map(|constraint| match constraint {
                    tidb_ast::TableConstraint::Index(index) => {
                        AlterTableAction::AddIndexConstraint(index.clone())
                    }
                    tidb_ast::TableConstraint::Check(check) => {
                        AlterTableAction::AddCheck(check.clone())
                    }
                    tidb_ast::TableConstraint::ForeignKey(foreign_key) => {
                        AlterTableAction::AddForeignKey(foreign_key.clone())
                    }
                }));
            }
            other => valid_specs.push(other.clone()),
        }
    }
    for spec in &valid_specs {
        resolve_alter_algorithm(spec, algorithm, context)?;
    }
    let mut resolved = alter.clone();
    resolved.actions = valid_specs;
    Ok(resolved)
}

/// Go `checkIsDroppableColumn` (`pkg/ddl/executor.go`): one DROP COLUMN as
/// its submitter checks it against the table as it stands. `Ok(false)` is
/// IF EXISTS over a column that is not there, which Go skips with a 1091
/// note.
pub(super) fn check_is_droppable_column(
    catalog: &SessionExtendedInfoSchema,
    schema: &str,
    info: &TableInfo,
    column: &str,
    if_exists: bool,
    context: &dyn DdlSessionContext,
) -> Result<bool, DdlPlanError> {
    let col_name = column.go_to_lower();
    // Go `table.FindCol(t.VisibleCols(), colName.L)`: a hidden
    // expression-index column cannot be named.
    let Some(col) = info
        .columns
        .iter_deref()
        .map(|candidate| candidate.read().clone_like_go())
        .find(|candidate| !candidate.hidden && candidate.name.lowercase() == col_name)
    else {
        let error = tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.gen_with_stack_by_args(&[column.into()]);
        if if_exists {
            context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            return Ok(false);
        }
        return Err(error.into());
    };
    is_droppable_column(info, column, info.columns.len())?;
    check_drop_column_with_partition_constraint(info, &col_name)?;
    crate::foreign_key_build::check_drop_column_with_foreign_key_constraint(
        catalog, schema, info, &col_name,
    )
    .map_err(DdlPlanError::Admission)?;
    check_drop_column_with_ttl_config(info, &col_name)?;
    // Go `ErrUnsupportedPKHandle`.
    if col.is_pk_handle_column(info) {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_PK_HANDLE,
            "Unsupported drop integer primary key",
        ));
    }
    // Go `ErrCantDropColWithAutoInc`.
    if col.get_flag() & u64::from(tidb_datatype::FieldTypeFlags::AUTO_INCREMENT) != 0
        && !context.allow_remove_auto_inc()
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_CANT_DROP_COL_WITH_AUTO_INC,
            "Unsupported can't remove column with auto_increment when \
             @@tidb_allow_remove_auto_inc disabled",
        ));
    }
    check_column_referenced_by_partial_condition(info, col.name.original())?;
    Ok(true)
}

/// Go `checkDropColumnWithPartitionConstraint` (`pkg/ddl/executor.go`): a
/// column the partitioning reads (`GetPartitionColumnNames`) cannot go.
pub(super) fn check_drop_column_with_partition_constraint(
    info: &TableInfo,
    col_name: &str,
) -> Result<(), DdlPlanError> {
    let Some(partition) = &info.partition else {
        return Ok(());
    };
    let names = tidb_ddl_build::partition::get_partition_column_names(&partition.read(), info)?;
    if names.iter().any(|name| name.eq_ignore_ascii_case(col_name)) {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_DEPENDENT_BY_PARTITION_FUNCTIONAL,
            format!(
                "Column '{col_name}' has a partitioning function dependency and cannot be \
                 dropped or renamed"
            ),
        ));
    }
    Ok(())
}

/// Go `checkColumnReferencedByPartialCondition` (`pkg/ddl/executor.go`).
pub(super) fn check_column_referenced_by_partial_condition(
    info: &TableInfo,
    column: &str,
) -> Result<(), DdlPlanError> {
    let col_name = column.go_to_lower();
    for index in info.indices.iter_deref() {
        let index = index.read();
        if index
            .affect_column
            .iter_deref()
            .any(|affected| affected.read().name.lowercase() == col_name)
        {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_MODIFY_COLUMN_REFERENCED_BY_PARTIAL_CONDITION,
                format!(
                    "Cannot drop, change or modify column '{column}': it is referenced in \
                     partial index '{}'",
                    index.name.original()
                ),
            ));
        }
    }
    Ok(())
}

/// Go `checkVisibleColumnCnt` (`pkg/ddl/executor.go`).
pub(super) fn check_visible_column_cnt(
    info: &TableInfo,
    add_cnt: usize,
    drop_cnt: usize,
) -> Result<(), DdlPlanError> {
    let visible_column_cnt = info
        .columns
        .iter_deref()
        .filter(|column| !column.read().hidden)
        .count();
    if visible_column_cnt + add_cnt > drop_cnt {
        return Ok(());
    }
    if info.columns.len() > visible_column_cnt {
        // There are only invisible columns.
        return Err(coded_refusal(
            &tidb_dbterror::ERR_TABLE_MUST_HAVE_COLUMNS,
            "A table must have at least 1 column",
        ));
    }
    Err(coded_refusal(
        &tidb_dbterror::ERR_CANT_REMOVE_ALL_FIELDS,
        "You can't delete all columns with ALTER TABLE; use DROP TABLE instead",
    ))
}

/// Go `checkAndWarnMissingRegionSplitPolicy`: a new index on a table whose
/// indexes carry a region split policy draws a warning, read against the
/// table as the statement found it.
pub(super) fn check_and_warn_missing_region_split_policy(
    stored: &TableInfo,
    new_index_name: &CiString,
    context: &dyn DdlSessionContext,
) {
    if stored
        .indices
        .iter_deref()
        .any(|index| index.read().region_split_policy.is_some())
    {
        context.append_warning_parts(
            tidb_errno::errcode::ErrUnknown,
            &format!(
                "It is recommended to add a region split strategy to the new index \
                 '{}' to avoid write hotspots",
                new_index_name.original()
            ),
        );
    }
}

/// The job's query: the statement with the clause Go's INTERVAL partitioning
/// sugar replaces in `QueryString` replaced.
fn rewritten_query(query: &str, rewrite: Option<&(String, String)>) -> String {
    match rewrite {
        Some((original, replacement)) if !original.is_empty() => query.replacen(original.as_str(), replacement, 1),
        _ => query.to_owned(),
    }
}

/// The job fields Go's executor sets on every statement's job literal
/// (`Version`, `Type`, `BinlogInfo`, `CDCWriteSource`, `SQLMode`) and those
/// `DoDDLJobWrapper` adds: `TraceInfo` and `setDDLJobQuery`'s query.
pub(crate) fn session_job(context: &dyn DdlSessionContext, action: ActionType) -> Job {
    let mut job = Job::default();
    job.version = get_job_ver_in_use();
    job.type_ = action;
    job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
    job.query = rewritten_query(
        context.ddl_query(),
        context.ddl_query_rewrite().as_ref(),
    )
    .into();
    job.sql_mode = context.ddl_sql_mode();
    job.cdc_write_source = context.ddl_cdc_write_source();
    job.trace_info = Some(GoShared::new(TraceInfo {
        session_alias: context.ddl_session_alias().into(),
        trace_id: context.ddl_trace_id().into(),
        connection_id: context.ddl_connection_id(),
    }));
    job.session_vars = Some(GoShared::default());
    job
}

/// The whole database `schema`, and the placement policy it refers to, as a
/// job's `InvolvingSchemaInfo`.
pub(super) fn involving_schema(
    schema: &str,
    policy: Option<&GoShared<tidb_model::PolicyRefInfo>>,
) -> GoSharedSlice<tidb_model::InvolvingSchemaInfo> {
    let mut involving = vec![tidb_model::InvolvingSchemaInfo {
        database: schema.into(),
        table: tidb_model::job::INVOLVING_ALL.into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }];
    involving.extend(policy.map(|policy| tidb_model::InvolvingSchemaInfo {
        policy: policy.read().name.lowercase().into(),
        mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
        ..tidb_model::InvolvingSchemaInfo::default()
    }));
    GoSharedSlice::from_vec(involving)
}

/// Go's `len(t.Cols())`.
pub(super) fn public_column_count(table: &TableInfo) -> usize {
    table
        .columns
        .iter_deref()
        .filter(|column| column.read().state == SchemaState::PUBLIC)
        .count()
}

/// Go's `job.AddSystemVars(vardef.TiDBScatterRegion,
/// getScatterScopeFromSessionctx(ctx))`.
pub(crate) fn add_scatter_region(job: &mut Job, context: &dyn DdlSessionContext) {
    job.add_system_var(
        tidb_vardef::tidb_vars::TIDB_SCATTER_REGION,
        context.ddl_reorg_vars().scatter_region.clone(),
    );
}

/// The `job.AddSystemVars` of a job whose owner may analyze the table: the
/// session's `tidb_enable_ddl_analyze`, `tidb_analyze_version` and
/// `tidb_distsql_scan_concurrency`.
pub(super) fn add_ddl_analyze_vars(job: &mut Job, context: &dyn DdlSessionContext) {
    let vars = context.ddl_reorg_vars();
    job.add_system_var(tidb_vardef::tidb_vars::TIDB_ENABLE_DDL_ANALYZE, vars.enable_ddl_analyze.clone());
    job.add_system_var(tidb_vardef::tidb_vars::TIDB_ANALYZE_VERSION, vars.analyze_version.clone());
    job.add_system_var(
        tidb_vardef::tidb_vars::TIDB_DIST_SQL_SCAN_CONCURRENCY,
        vars.dist_sql_scan_concurrency.to_string(),
    );
}

/// [`session_job`] for a statement on one stored table.
pub(crate) fn table_job(
    context: &dyn DdlSessionContext,
    action: ActionType,
    schema_id: i64,
    schema: &str,
    table: &TableInfo,
) -> Job {
    let mut job = session_job(context, action);
    job.schema_id = schema_id;
    job.table_id = table.id;
    job.schema_name = schema.go_to_lower().into();
    job.table_name = table.name.lowercase().to_owned().into();
    job
}
