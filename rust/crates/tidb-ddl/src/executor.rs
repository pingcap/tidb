// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go `pkg/ddl/executor.go`: statement methods build jobs directly.

use crate::cluster_ddl::recover_table;
use crate::cluster_ddl::drop_object::ObjectType;
use crate::cluster_ddl::StatementRun;
use super::*;
use crate::cluster_ddl::split_name;
use tidb_infoschema::cluster_catalog::MetaSnapshot;
use crate::real_tikv_ddl::ddl_transaction_options;
use tidb_ddl_build::session_context::DdlSessionContext;
use tidb_infoschema_issyncer::real_tikv_catalog::SnapshotMetaSnapshot;

/// Go `appendDropMaterializedViewNotExistsNote`.
fn append_drop_materialized_view_not_exists_note(context: &dyn DdlSessionContext, qualified: &str) {
    context.append_sql_warn(crate::real_tikv_ddl::ddl_note(
        tidb_infoschema::infoschema_errors::ERR_TABLE_DROP_EXISTS.gen_with_stack_by_args(&[qualified.into()]),
    ));
}

/// Go `ddl.Executor`: the statements a DDL runs, each until its job is done.
pub trait Executor {
    /// Go `executor.UpdateTableReplicaInfo`.
    fn update_table_replica_info(
        &self,
        table_id: i64,
        available: bool,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterTable`.
    fn alter_table(
        &self,
        statement: &tidb_ast::AlterTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RecoverSchema`.
    fn recover_schema(
        &self,
        name: &str,
        new_name: &str,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RecoverTable`.
    fn recover_table(
        &self,
        table: &Option<tidb_ast::NamePath>,
        job_id: i64,
        new_name: &str,
        flashback: bool,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropIndex`.
    fn drop_index(
        &self,
        statement: &tidb_ast::DropIndexStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateIndex`.
    fn create_index(
        &self,
        statement: &tidb_ast::CreateIndexStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterTableSetTiFlashReplica`.
    fn alter_table_set_tiflash_replica(
        &self,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
        reset_available: bool,
        hypo: bool,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterSchema`.
    fn alter_schema(
        &self,
        name: &str,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropPlacementPolicy`.
    fn drop_placement_policy(
        &self,
        statement: &tidb_ast::DropPlacementPolicyStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterPlacementPolicy`.
    fn alter_placement_policy(
        &self,
        statement: &tidb_ast::AlterPlacementPolicyStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateAffinityTableGroup`.
    fn create_affinity_table_group(
        &self,
        stmt: &tidb_ast::CreateAffinityTableGroupStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropAffinityTableGroup`.
    fn drop_affinity_table_group(
        &self,
        stmt: &tidb_ast::DropAffinityTableGroupStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreatePlacementPolicy`.
    fn create_placement_policy(
        &self,
        statement: &tidb_ast::CreatePlacementPolicyStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RefreshMeta`.
    fn refresh_meta(
        &self,
        schema_id: i64,
        table_id: i64,
        involved_db: &str,
        involved_table: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterTableMode`.
    fn alter_table_mode(
        &self,
        table_mode: tidb_model::TableMode,
        schema_id: i64,
        table_id: i64,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.LockTables`: the session's locks change through
    /// `context.table_lock_context()`.
    fn lock_tables(
        &self,
        locks: &[tidb_ast::TableLock],
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.UnlockTables` over the session's held locks.
    fn unlock_tables(
        &self,
        unlock_tables: Vec<tidb_model::TableLockTpInfo>,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CleanupTableLock`.
    fn cleanup_table_lock(
        &self,
        tables: &[tidb_ast::NamePath],
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateMaskingPolicy`.
    fn create_masking_policy(
        &self,
        stmt: &tidb_ast::CreateMaskingPolicyStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.CreateMaterializedViewLog`.
    fn create_materialized_view_log(
        &self,
        stmt: &tidb_ast::CreateMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateView` after `DDLExec.executeCreateView` resolves its body.
    fn create_view(
        &self,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DoDDLJobWrapper` for an executor's already-built job.
    fn do_ddl_job_wrapper(
        &self,
        context: &dyn DdlSessionContext,
        job: crate::JobWrapper,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateSchemaWithInfo`.
    fn create_schema_with_info(
        &self,
        info: tidb_model::DBInfo,
        on_exist: crate::OnExist,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateTableWithInfo` (BR restore's entry point).
    fn create_table_with_info(
        &self,
        db_name: &str,
        info: tidb_model::TableInfo,
        involving_ref: &[tidb_model::InvolvingSchemaInfo],
        config: crate::CreateTableConfig,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.BatchCreateTableWithInfo` (BR restore's entry point).
    fn batch_create_table_with_info(
        &self,
        db_name: &str,
        infos: Vec<tidb_model::TableInfo>,
        config: crate::CreateTableConfig,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreatePlacementPolicyWithInfo` (BR restore's entry point).
    fn create_placement_policy_with_info(
        &self,
        policy: tidb_model::PolicyInfo,
        on_exist: crate::OnExist,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateSchema`.
    fn create_schema(
        &self,
        name: &str,
        if_not_exists: bool,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateTable`.
    fn create_table(
        &self,
        statement: &tidb_ast::CreateTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateSequence`.
    fn create_sequence(
        &self,
        statement: &tidb_ast::CreateSequenceStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterSequence`.
    fn alter_sequence(
        &self,
        statement: &tidb_ast::AlterSequenceStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RepairTable`.
    fn repair_table(
        &self,
        statement: &tidb_ast::RepairTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.TruncateTable`.
    fn truncate_table(
        &self,
        statement: &[tidb_ast::Name],
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropTable`.
    fn drop_table(
        &self,
        statement: &tidb_ast::DropTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.DropMaterializedViewLog`.
    fn drop_materialized_view_log(
        &self,
        statement: &tidb_ast::DropMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.AlterMaterializedView`.
    fn alter_materialized_view(
        &self,
        statement: &tidb_ast::AlterMaterializedViewStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.DropMaterializedView`.
    fn drop_materialized_view(
        &self,
        statement: &tidb_ast::DropMaterializedViewStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.CreateMaterializedViewShadowTable`.
    fn create_materialized_view_shadow_table(
        &self,
        schema_id: i64,
        schema_name: &str,
        shadow: tidb_model::TableInfo,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.DropMaterializedViewShadowTable`.
    fn drop_materialized_view_shadow_table(
        &self,
        schema_name: &str,
        shadow_name: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.RefreshMaterializedViewCompleteOutOfPlaceCutover`.
    fn refresh_materialized_view_complete_out_of_place_cutover(
        &self,
        schema_id: i64,
        schema_name: &str,
        view_name: &str,
        args: tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.CreateMaterializedView`.
    fn create_materialized_view(
        &self,
        statement: &tidb_ast::CreateMaterializedViewStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.AlterMaterializedViewLog`.
    fn alter_materialized_view_log(
        &self,
        statement: &tidb_ast::AlterMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropSequence`.
    fn drop_sequence(
        &self,
        statement: &tidb_ast::DropSequenceStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RenameTable`.
    fn rename_table(
        &self,
        statement: &tidb_ast::RenameTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropView`.
    fn drop_view(
        &self,
        names: &[tidb_ast::NamePath],
        if_exists: bool,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropSchema`.
    fn drop_schema(
        &self,
        name: &str,
        if_exists: bool,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `DDLExec.Next`: dispatch the AST to the owning executor method.
    fn execute_ddl(
        &self,
        statement: &tidb_ast::Stmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        if let tidb_ast::Stmt::Ddl(ddl) = statement {
            return match &**ddl {
                tidb_ast::DdlStmt::AlterTable(statement) => {
                    self.alter_table(statement, current_db, context)
                }
                // Go `DDLExec.executeLockTables` / `executeUnlockTables` /
                // `executeCleanupTableLock`: the executor changes the
                // session's locks through `context.table_lock_context()`.
                tidb_ast::DdlStmt::LockTables(locks) => {
                    self.lock_tables(locks, current_db, context)
                }
                tidb_ast::DdlStmt::UnlockTables => self.unlock_tables(
                    context
                        .table_lock_context()
                        .map(|locks| locks.get_all_table_locks())
                        .unwrap_or_default(),
                    context,
                ),
                tidb_ast::DdlStmt::CleanupTableLock(statement) => {
                    self.cleanup_table_lock(&statement.tables, current_db, context)
                }
                tidb_ast::DdlStmt::CreateMaskingPolicy(statement) => {
                    self.create_masking_policy(statement, current_db, context)
                }
                tidb_ast::DdlStmt::CreateMaterializedViewLog(statement) => {
                    self.create_materialized_view_log(statement, current_db, context)
                }
                tidb_ast::DdlStmt::DropMaterializedViewLog(statement) => {
                    self.drop_materialized_view_log(statement, current_db, context)
                }
                tidb_ast::DdlStmt::AlterMaterializedViewLog(statement) => {
                    self.alter_materialized_view_log(statement, current_db, context)
                }
                tidb_ast::DdlStmt::CreateMaterializedView(statement) => {
                    self.create_materialized_view(statement, current_db, context)
                }
                tidb_ast::DdlStmt::DropMaterializedView(statement) => {
                    self.drop_materialized_view(statement, current_db, context)
                }
                tidb_ast::DdlStmt::AlterMaterializedView(statement) => {
                    self.alter_materialized_view(statement, current_db, context)
                }
                tidb_ast::DdlStmt::RecoverTable(statement) => self.recover_table(
                    &statement.table,
                    statement.job_id,
                    "",
                    false,
                    current_db,
                    context,
                ),
                tidb_ast::DdlStmt::FlashbackTable(statement) => self.recover_table(
                    &statement.table,
                    0,
                    &statement.new_name,
                    true,
                    current_db,
                    context,
                ),
                tidb_ast::DdlStmt::FlashbackDatabase(statement) => self.recover_schema(
                    &statement.name,
                    statement.new_name.as_deref().unwrap_or(""),
                    current_db,
                    context,
                ),

                tidb_ast::DdlStmt::DropIndex(statement) => {
                    self.drop_index(statement, current_db, context)
                }
                tidb_ast::DdlStmt::CreateIndex(statement) => {
                    self.create_index(statement, current_db, context)
                }
                tidb_ast::DdlStmt::AlterDatabase { name, options } => {
                    self.alter_schema(name.as_deref().unwrap_or(current_db), options, context)
                }
                tidb_ast::DdlStmt::DropPlacementPolicy(statement) => {
                    self.drop_placement_policy(statement, context)
                }
                tidb_ast::DdlStmt::AlterPlacementPolicy(statement) => {
                    self.alter_placement_policy(statement, context)
                }
                tidb_ast::DdlStmt::CreatePlacementPolicy(statement) => {
                    self.create_placement_policy(statement, context)
                }
                tidb_ast::DdlStmt::CreateAffinityTableGroup(stmt) => self.create_affinity_table_group(stmt, context),
                tidb_ast::DdlStmt::DropAffinityTableGroup(stmt) => self.drop_affinity_table_group(stmt, context),
                tidb_ast::DdlStmt::CreateDatabase {
                    name,
                    if_not_exists,
                    options,
                } => self.create_schema(name, *if_not_exists, options, context),
                tidb_ast::DdlStmt::CreateTable(statement) => {
                    self.create_table(statement, current_db, context)
                }
                tidb_ast::DdlStmt::CreateSequence(statement) => {
                    self.create_sequence(statement, current_db, context)
                }
                tidb_ast::DdlStmt::AlterSequence(statement) => {
                    self.alter_sequence(statement, current_db, context)
                }
                tidb_ast::DdlStmt::RepairTable(statement) => {
                    self.repair_table(statement, current_db, context)
                }
                tidb_ast::DdlStmt::TruncateTable(statement) => {
                    self.truncate_table(statement, current_db, context)
                }
                tidb_ast::DdlStmt::DropTable(statement) => {
                    self.drop_table(statement, current_db, context)
                }
                tidb_ast::DdlStmt::DropSequence(statement) => {
                    self.drop_sequence(statement, current_db, context)
                }
                tidb_ast::DdlStmt::RenameTable(statement) => {
                    self.rename_table(statement, current_db, context)
                }
                tidb_ast::DdlStmt::DropView { names, if_exists } => {
                    self.drop_view(names, *if_exists, current_db, context)
                }
                tidb_ast::DdlStmt::DropDatabase { name, if_exists } => {
                    self.drop_schema(name, *if_exists, context)
                }
                _ => Err(MysqlError::unknown(
                    "statement has no DDL executor method",
                )),
            };
        }
        Err(MysqlError::unknown(
            "statement has no DDL executor method",
        ))
    }
}

impl<E: ExecutorStore> Executor for E {
    fn update_table_replica_info(
        &self,
        table_id: i64,
        available: bool,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.update_table_replica_info(table_id, available))
    }

    fn alter_table(
        &self,
        statement: &tidb_ast::AlterTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.alter_table(statement, false))
    }

    /// Go `executor.RecoverSchema` through its snapshot history lookup.
    fn recover_schema(
        &self,
        name: &str,
        new_name: &str,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let (store, session_pool) = (self.store()?, self.session_pool()?);
        StatementRun::run(self, current_db, context, |executor| {
            let catalog = executor.info_schema()?;
            let safe_point = recover_table::get_gc_safe_point(session_pool)?;
            let job = recover_table::recover_schema(
                executor.snapshot()?,
                &catalog,
                &name.to_owned(),
                &new_name.to_owned(),
                context,
                safe_point,
                store,
            )?;
            executor.do_ddl_job_wrapper(job)
        })
    }

    /// Go `executor.RecoverTable` through its snapshot history lookup.
    fn recover_table(
        &self,
        table: &Option<tidb_ast::NamePath>,
        job_id: i64,
        new_name: &str,
        flashback: bool,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let (store, session_pool) = (self.store()?, self.session_pool()?);
        StatementRun::run(self, current_db, context, |executor| {
            let table = table
                .as_ref()
                .map(|path| split_name(path, current_db))
                .transpose()?;
            let catalog = executor.info_schema()?;
            let source = recover_table::RecoverSource {
                catalog: &catalog,
                gc_safe_point: &|| recover_table::get_gc_safe_point(session_pool),
                store,
            };
            let snapshot = executor.snapshot()?;
            let job = match &table {
                Some(table) if flashback => {
                    recover_table::execute_flashback_table(snapshot, &source, table, new_name, context)?
                }
                table => recover_table::execute_recover_table(snapshot, &source, table.as_ref(), job_id, context)?,
            };
            executor.do_ddl_job_wrapper(job)
        })
    }

    fn drop_index(
        &self,
        statement: &tidb_ast::DropIndexStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| {
            let (schema, table) = split_name(&statement.table, current_db)?;
            executor.drop_index(&ident_of(&schema, &table), &statement.name, statement.if_exists, statement.is_hypo)
        })
    }

    fn create_index(
        &self,
        statement: &tidb_ast::CreateIndexStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.create_index(statement))
    }

    fn alter_table_set_tiflash_replica(
        &self,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
        reset_available: bool,
        hypo: bool,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let ident = ident_of(schema, table);
        StatementRun::run(self, schema, context, |executor| {
            executor.alter_table_set_ti_flash_replica(&ident, count, labels, hypo, reset_available)
        })
    }

    /// Go `executor.AlterSchema`: charset, then placement; the session runs the TiFlash loop.
    fn alter_schema(
        &self,
        name: &str,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.alter_schema(name, options))
    }

    fn drop_placement_policy(
        &self,
        statement: &tidb_ast::DropPlacementPolicyStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.drop_placement_policy(statement))
    }

    fn alter_placement_policy(
        &self,
        statement: &tidb_ast::AlterPlacementPolicyStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.alter_placement_policy(statement))
    }

    fn create_affinity_table_group(
        &self,
        stmt: &tidb_ast::CreateAffinityTableGroupStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.create_affinity_table_group(stmt))
    }

    fn drop_affinity_table_group(
        &self,
        stmt: &tidb_ast::DropAffinityTableGroupStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.drop_affinity_table_group(stmt))
    }

    fn create_placement_policy(
        &self,
        statement: &tidb_ast::CreatePlacementPolicyStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.create_placement_policy(statement))
    }

    fn refresh_meta(
        &self,
        schema_id: i64,
        table_id: i64,
        involved_db: &str,
        involved_table: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, involved_db, context, |executor| {
            executor.refresh_meta(schema_id, table_id, involved_db, involved_table)
        })
    }

    fn alter_table_mode(
        &self,
        table_mode: tidb_model::TableMode,
        schema_id: i64,
        table_id: i64,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.alter_table_mode(table_mode, schema_id, table_id))
    }

    fn lock_tables(
        &self,
        locks: &[tidb_ast::TableLock],
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.lock_tables(locks))
    }

    /// Go `executor.UnlockTables`: none to unlock submits no job.
    fn unlock_tables(
        &self,
        unlock_tables: Vec<tidb_model::TableLockTpInfo>,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.unlock_tables(unlock_tables))
    }

    /// Go `executor.CleanupTableLock`: no job when every named table is
    /// unlocked.
    fn cleanup_table_lock(
        &self,
        tables: &[tidb_ast::NamePath],
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.cleanup_table_lock(tables))
    }

    /// Go `executor.CreateMaskingPolicy`. An `IF NOT EXISTS` that loses the race
    /// to another creator answers the job's "exists" error as a note.
    fn create_masking_policy(
        &self,
        stmt: &tidb_ast::CreateMaskingPolicyStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let sess_pool = self.sess_pool();
        StatementRun::run(self, current_db, context, |executor| {
            let catalog = executor.info_schema()?;
            let job =
                super::executor_masking::create_masking_policy_job(&catalog, sess_pool, stmt, current_db, context)?;
            let Some(job) = job else {
                return Ok(());
            };
            let submitted = executor.do_ddl_job_wrapper(job);
            executor.ignore_job_error(
                submitted,
                stmt.if_not_exists,
                &tidb_meta::meta_errors::ERR_MASKING_POLICY_EXISTS,
            )
        })
    }

    /// Go master `executor.CreateMaterializedViewLog`: the job, then
    /// `createTableWithInfoPost` for the log table.
    fn create_materialized_view_log(
        &self,
        stmt: &tidb_ast::CreateMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| {
            let submitted = executor.info_schema().and_then(|catalog| {
                let (job, _) =
                    super::executor_mview::create_materialized_view_log_job(&catalog, stmt, current_db, context)?;
                executor.submit_create_table(job)
            });
            executor.note_table_exists(stmt.if_not_exists, submitted)
        })
    }

    /// Go `executor.CreateView` after its body has been preprocessed.
    fn create_view(
        &self,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        debug_assert_eq!(info.name.original(), name);
        StatementRun::run(self, schema, context, |executor| executor.create_view(schema, or_replace, info))
    }

    /// Go `executor.DoDDLJobWrapper`: admit the built job, submit, and wait.
    fn do_ddl_job_wrapper(
        &self,
        context: &dyn DdlSessionContext,
        job: crate::JobWrapper,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.do_ddl_job_wrapper(job))
    }

    fn create_schema_with_info(
        &self,
        info: tidb_model::DBInfo,
        on_exist: crate::OnExist,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.create_schema_with_info(info, on_exist))
    }

    fn create_table_with_info(
        &self,
        db_name: &str,
        info: tidb_model::TableInfo,
        involving_ref: &[tidb_model::InvolvingSchemaInfo],
        config: crate::CreateTableConfig,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, db_name, context, |executor| {
            executor.create_table_with_info(db_name, info, involving_ref, config)
        })
    }

    fn batch_create_table_with_info(
        &self,
        db_name: &str,
        infos: Vec<tidb_model::TableInfo>,
        config: crate::CreateTableConfig,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, db_name, context, |executor| {
            executor.batch_create_table_with_info(db_name, infos, config)
        })
    }

    fn create_placement_policy_with_info(
        &self,
        policy: tidb_model::PolicyInfo,
        on_exist: crate::OnExist,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.create_placement_policy_with_info(policy, on_exist))
    }

    fn create_schema(
        &self,
        name: &str,
        if_not_exists: bool,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.create_schema(name, if_not_exists, options))
    }

    fn create_table(
        &self,
        statement: &tidb_ast::CreateTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.create_table(statement))
    }

    fn create_sequence(
        &self,
        statement: &tidb_ast::CreateSequenceStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.create_sequence(statement))
    }

    fn alter_sequence(
        &self,
        statement: &tidb_ast::AlterSequenceStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.alter_sequence(statement))
    }

    fn repair_table(
        &self,
        statement: &tidb_ast::RepairTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| executor.repair_table(statement))
    }

    fn truncate_table(
        &self,
        name: &[tidb_ast::Name],
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| {
            let (schema, table) = split_name(name, current_db)?;
            executor.truncate_table(&ident_of(&schema, &table))
        })
    }

    fn drop_table(
        &self,
        statement: &tidb_ast::DropTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        drop_table_object(self, &statement.names, statement.if_exists, ObjectType::Table, current_db, context)
    }

    /// Go master `executor.DropMaterializedViewLog`: the log's checks, then
    /// `dropTableObject` of the log table (`materializedViewLogObject`).
    fn drop_materialized_view_log(
        &self,
        stmt: &tidb_ast::DropMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| {
            let catalog = executor.info_schema()?;
            match super::executor_mview::drop_materialized_view_log_target(&catalog, stmt, current_db)? {
                Ok(target) => {
                    executor.drop_table_object(vec![target], stmt.if_exists, ObjectType::MaterializedViewLog)
                }
                Err(missing) => {
                    append_drop_materialized_view_not_exists_note(context, &missing);
                    Ok(())
                }
            }
        })
    }

    /// Go master `executor.AlterMaterializedView`: the view's checks, every
    /// action validated, then each in order (COMMENT as the view's ALTER TABLE,
    /// REFRESH and ATTRIBUTES as their jobs, a refresh followed by its schedule
    /// row).
    fn alter_materialized_view(
        &self,
        stmt: &tidb_ast::AlterMaterializedViewStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let catalog = self.latest_schema();
        let steps = super::executor_mview::alter_materialized_view_steps(&catalog, stmt, current_db, context)?;
        let mut last = None;
        let mut warnings = Vec::new();
        for step in steps {
            let report = match step {
                super::executor_mview::AlterMaterializedViewStep::Comment(alter) => {
                    StatementRun::run(self, current_db, context, |executor| executor.alter_table(&alter, true))?
                }
                super::executor_mview::AlterMaterializedViewStep::Attributes(job) => {
                    self.do_ddl_job_wrapper(context, job)?
                }
                super::executor_mview::AlterMaterializedViewStep::Refresh { job, start_with, next, sql_mode, mview_id, names } => {
                    let report = self.do_ddl_job_wrapper(context, job)?;
                    let (next_unix_seconds, should_update) =
                        tidb_ddl_build::materialized_view::derive_materialized_schedule_next_unix_seconds(
                            &start_with,
                            &next,
                            sql_mode,
                            chrono::Utc::now(),
                            &|clause, start, next| {
                                crate::cluster_ddl::materialized_view::log_next_unix_seconds_update_null(
                                    (
                                        "alter materialized view refresh: automatic refresh schedule disabled because schedule expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL",
                                        "alter materialized view refresh: schedule expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL",
                                    ),
                                    ("refreshStartWith", "refreshNext"),
                                    (&names.0, &names.1),
                                    clause,
                                    start,
                                    next,
                                );
                            },
                        )?;
                    if should_update {
                        let updated = super::executor_mview::best_effort_update_materialized_schedule_info_next_unix_seconds(
                            self.session_pool()?,
                            &super::executor_mview::MVIEW_REFRESH_INFO_UPDATE_SPEC,
                            mview_id,
                            next_unix_seconds,
                            &mut warnings,
                        )?;
                        if updated && next_unix_seconds.is_none() {
                            // A failure is only logged.
                            if let Err(error) = super::executor_mview::delete_materialized_view_refresh_alert(
                                self.session_pool()?,
                                mview_id,
                            ) {
                                tidb_ddl_logutil::ddl_logger().warn(
                                    "alter materialized view refresh: failed to delete refresh alert after disabling schedule",
                                    &[
                                        tidb_log::Field::string("schemaName", names.0.as_str()),
                                        tidb_log::Field::string("tableName", names.1.as_str()),
                                        tidb_log::Field::new("mviewID", tidb_log::Value::I64(mview_id)),
                                        tidb_logutil::zap_error(error.to_string()),
                                    ],
                                );
                            }
                        }
                    }
                    report
                }
            };
            last = Some(report);
        }
        let mut report = last.expect("a statement has at least one action");
        match &mut report {
            ClusterDdlReport::Applied { warnings: report_warnings, .. }
            | ClusterDdlReport::AlreadySatisfied { warnings: report_warnings, .. } => report_warnings.extend(warnings),
        }
        Ok(report)
    }

    /// Go master `executor.DropMaterializedView`: the view's checks, then
    /// `dropTableObject` of the view (`materializedViewObject`).
    fn drop_materialized_view(
        &self,
        stmt: &tidb_ast::DropMaterializedViewStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| {
            let catalog = executor.info_schema()?;
            match super::executor_mview::drop_materialized_view_target(&catalog, stmt, current_db)? {
                Ok(target) => executor.drop_table_object(vec![target], stmt.if_exists, ObjectType::MaterializedView),
                Err(missing) => {
                    append_drop_materialized_view_not_exists_note(context, &missing);
                    Ok(())
                }
            }
        })
    }

    /// Go master `executor.CreateMaterializedViewShadowTable`: the shadow
    /// table's job, then `createTableWithInfoPost` for it.
    fn create_materialized_view_shadow_table(
        &self,
        schema_id: i64,
        schema_name: &str,
        shadow: tidb_model::TableInfo,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, schema_name, context, |executor| {
            let catalog = executor.info_schema()?;
            executor.submit_create_table(super::executor_mview::create_materialized_view_shadow_table_job(
                &catalog,
                schema_id,
                schema_name,
                shadow,
                context,
            )?)
        })
    }

    /// Go master `executor.DropMaterializedViewShadowTable`: `dropTableObject`
    /// of the shadow table (`materializedViewShadowObject`, IF EXISTS). The
    /// caller's context carries Go's query, `DROP TABLE IF EXISTS
    /// <schema>.<shadow>`.
    fn drop_materialized_view_shadow_table(
        &self,
        schema_name: &str,
        shadow_name: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, schema_name, context, |executor| {
            executor.drop_table_object(
                vec![(schema_name.to_owned(), shadow_name.to_owned())],
                true,
                ObjectType::MaterializedViewShadow,
            )
        })
    }

    fn refresh_materialized_view_complete_out_of_place_cutover(
        &self,
        schema_id: i64,
        schema_name: &str,
        view_name: &str,
        args: tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let catalog = self.latest_schema();
        let job = super::executor_mview::refresh_materialized_view_complete_out_of_place_cutover_job(
            &catalog, schema_id, schema_name, view_name, args, context,
        )?;
        self.do_ddl_job_wrapper(context, job)
    }

    /// Go master `executor.CreateMaterializedView`: the checks, the SELECT's
    /// output types, the job, then `createTableWithInfoPost` for the view.
    fn create_materialized_view(
        &self,
        stmt: &tidb_ast::CreateMaterializedViewStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let session_pool = self.session_pool()?;
        StatementRun::run(self, current_db, context, |executor| {
            let submitted = executor.info_schema().and_then(|catalog| {
                let plan = super::executor_mview::create_materialized_view_plan(&catalog, stmt, current_db, context)?;
                let field_types =
                    super::executor_mview::materialized_view_query_output_types(session_pool, &plan.select_sql, context)?;
                executor.submit_create_table(super::executor_mview::create_materialized_view_job(
                    plan,
                    stmt,
                    field_types,
                    context,
                )?)
            });
            executor.note_table_exists(stmt.if_not_exists, submitted)
        })
    }

    /// Go master `executor.AlterMaterializedViewLog`: the checks, then each
    /// action's job; a purge action then stores the log's next purge time
    /// (`alterMaterializedViewLogPurge`).
    fn alter_materialized_view_log(
        &self,
        stmt: &tidb_ast::AlterMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let catalog = self.latest_schema();
        let steps = super::executor_mview::alter_materialized_view_log_steps(&catalog, stmt, current_db, context)?;
        let mut last = None;
        let mut warnings = Vec::new();
        for step in steps {
            let report = match step {
                super::executor_mview::AlterMaterializedViewLogStep::Purge { job, start_with, next, sql_mode, mlog_id, names } => {
                    let report = self.do_ddl_job_wrapper(context, job)?;
                    // Go keeps the metadata change and the schedule row
                    // decoupled: an error below does not undo the finished job.
                    let (next_unix_seconds, should_update) =
                        tidb_ddl_build::materialized_view::derive_materialized_schedule_next_unix_seconds(
                            &start_with,
                            &next,
                            sql_mode,
                            chrono::Utc::now(),
                            &|clause, start, next| {
                                crate::cluster_ddl::materialized_view::log_next_unix_seconds_update_null(
                                    (
                                        "alter materialized view log purge: automatic purge schedule disabled because schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL",
                                        "alter materialized view log purge: schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL",
                                    ),
                                    ("purgeStartWith", "purgeNext"),
                                    (&names.0, &names.1),
                                    clause,
                                    start,
                                    next,
                                );
                            },
                        )?;
                    if should_update {
                        super::executor_mview::best_effort_update_materialized_schedule_info_next_unix_seconds(
                            self.session_pool()?,
                            &super::executor_mview::MLOG_PURGE_INFO_UPDATE_SPEC,
                            mlog_id,
                            next_unix_seconds,
                            &mut warnings,
                        )?;
                    }
                    report
                }
                super::executor_mview::AlterMaterializedViewLogStep::AddColumns { schema, mlog, base_columns, after } => {
                    StatementRun::run(self, current_db, context, |executor| {
                        executor.add_materialized_view_log_columns(&ident_of(&schema, &mlog), &base_columns, after.as_deref())
                    })?
                }
            };
            last = Some(report);
        }
        let mut report = last.expect("a statement has at least one action");
        match &mut report {
            ClusterDdlReport::Applied { warnings: report_warnings, .. }
            | ClusterDdlReport::AlreadySatisfied { warnings: report_warnings, .. } => report_warnings.extend(warnings),
        }
        Ok(report)
    }

    fn drop_sequence(
        &self,
        statement: &tidb_ast::DropSequenceStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        drop_table_object(self, &statement.names, statement.if_exists, ObjectType::Sequence, current_db, context)
    }

    fn rename_table(
        &self,
        statement: &tidb_ast::RenameTableStmt,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, current_db, context, |executor| {
            let mut pairs = Vec::with_capacity(statement.pairs.len());
            for (from, to) in &statement.pairs {
                let (from_schema, from_table) = split_name(from, current_db)?;
                let (to_schema, to_table) = split_name(to, current_db)?;
                pairs.push((ident_of(&from_schema, &from_table), ident_of(&to_schema, &to_table)));
            }
            match pairs.as_slice() {
                [(old, new)] => executor.rename_table(old, new, false),
                pairs => executor.rename_tables(pairs),
            }
        })
    }

    fn drop_view(
        &self,
        names: &[tidb_ast::NamePath],
        if_exists: bool,
        current_db: &str,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        drop_table_object(self, names, if_exists, ObjectType::View, current_db, context)
    }

    fn drop_schema(
        &self,
        name: &str,
        if_exists: bool,
        context: &dyn DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        StatementRun::run(self, "", context, |executor| executor.drop_schema(name, if_exists))
    }
}

/// Go's `if ErrXxx.Equal(err) { AppendNote(err) }` around `DoDDLJobWrapper`:
/// the note of a job that failed because another one made the change since the
/// check, or the error itself.
pub(crate) fn note_of_job_error(
    error: MysqlError,
    ignored: &tidb_terror::TerrorError,
) -> Result<tidb_context::SqlWarn, MysqlError> {
    if error.identity != Some(ignored.identity()) {
        return Err(error);
    }
    Ok(crate::real_tikv_ddl::ddl_note(ignored.fast_gen("%s", &[error.message.into()])))
}

/// The metadata snapshot one statement method reads, with the transaction it
/// belongs to: dropping the value ends the transaction.
pub struct StatementMeta<Snapshot> {
    /// The metadata snapshot.
    pub snapshot: Snapshot,
    /// The transaction the snapshot reads through, dropped after it.
    pub transaction: Option<Box<dyn std::any::Any>>,
}

/// What Go's `executor` statement methods read and call beyond the
/// statement: a metadata snapshot to check it against followed by the job
/// submission (`DoDDLJobWrapper`), the latest schema (`infoCache`), the
/// store, its TiKV and TiFlash store counts, the NOT NULL data check, the
/// `sessPool` and the DDL's `uuid`. [`RealClusterDdl`] is the server's; a
/// test supplies one over its own meta store.
pub trait ExecutorStore {
    /// The metadata snapshot a statement is checked against.
    type Snapshot: MetaSnapshot;

    /// Opens the metadata a statement method reads before its job.
    ///
    /// # Errors
    ///
    /// The transaction could not start.
    fn open_meta(&self) -> Result<StatementMeta<Self::Snapshot>, MysqlError>;

    /// Go `DoDDLJobWrapper` for a built job: submits it and waits for it.
    ///
    /// # Errors
    ///
    /// The refusal to submit it, or the job's error.
    fn submit_job(
        &self,
        context: &dyn DdlSessionContext,
        job: crate::JobWrapper,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// The answer to a statement its method refused.
    fn refuse(&self, error: DdlPlanError) -> MysqlError {
        cluster_ddl_error(error.into())
    }

    /// Go `executor.createTableWithInfoPost`, after the job that created
    /// `table`: its regions are split, or under `StartMode::Br` its
    /// auto-increment counter is set. A store without regions does nothing.
    ///
    /// # Errors
    ///
    /// The counter's transaction failed.
    fn create_table_with_info_post(
        &self,
        _context: &dyn DdlSessionContext,
        _table: &tidb_model::TableInfo,
        _schema_id: i64,
        _scatter_scope: &str,
    ) -> Result<(), MysqlError> {
        Ok(())
    }

    /// Go `e.infoCache.GetLatest()`.
    fn latest_schema(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema>;

    /// The number of TiKV stores (Go `store.(tikv.Storage).GetRegionCache().GetAllStores()`).
    fn store_count(&self) -> usize;

    /// The store's transaction codec for resolving PD group IDs.
    fn store_keyspace(&self) -> tikv_client::request::Keyspace {
        tikv_client::request::Keyspace::Disable
    }

    /// Go `store.GetKeyspace()`.
    fn keyspace(&self) -> String {
        String::new()
    }

    /// Go `getTableSizeByID(ctx, store, tbl)`: 0 for a store that is not a
    /// `helper.Storage`.
    fn table_size_by_id(&self, _table: &tidb_model::TableInfo) -> i64 {
        0
    }

    /// Go `infoschema.GetTiFlashStoreCount`.
    fn get_tiflash_store_count(&self) -> Result<u64, String>;

    /// Go `checkForNullValue` over the executor's session pool: whether the
    /// column holds a NULL.
    fn has_null_value(
        &self,
        schema: &str,
        table: &tidb_model::TableInfo,
        column_id: i64,
    ) -> Result<bool, DdlPlanError>;

    /// Go `e.uuid`, the DDL's owner-manager id.
    fn uuid(&self) -> &str;

    /// Go `e.sessPool`.
    ///
    /// # Errors
    ///
    /// The store has no sessions.
    fn session_pool(&self) -> Result<&dyn tidb_ddl_build::session_pool::DdlSessionPool, MysqlError> {
        Err(MysqlError::unknown("the DDL has no session pool"))
    }

    /// The internal sessions the executor's own restricted SQL runs on (Go
    /// `ctx.GetRestrictedSQLExecutor()`); `None` where no node is bound.
    fn sess_pool(&self) -> Option<Arc<tidb_ddl_session::DynPool>> {
        self.session_pool().ok()?.sess_pool()
    }

    /// Go `e.store`.
    ///
    /// # Errors
    ///
    /// The executor runs over bare metadata.
    fn store(&self) -> Result<&dyn tidb_kv::kv_storage::Storage, MysqlError> {
        Err(MysqlError::unknown("the DDL has no store"))
    }
}

impl<S: StoreClient> ExecutorStore for RealClusterDdl<S> {
    type Snapshot = SnapshotMetaSnapshot;

    fn session_pool(&self) -> Result<&dyn tidb_ddl_build::session_pool::DdlSessionPool, MysqlError> {
        Ok(self.scheduler.session_pool.as_ref())
    }

    fn store(&self) -> Result<&dyn tidb_kv::kv_storage::Storage, MysqlError> {
        Ok(&*self.opener)
    }

    fn open_meta(&self) -> Result<StatementMeta<SnapshotMetaSnapshot>, MysqlError> {
        let mut transaction = self
            .opener
            .begin()
            .map_err(crate::real_tikv_ddl::ClusterDdlError::from)
            .map_err(cluster_ddl_error)?;
        ddl_transaction_options().apply(&mut transaction);
        let snapshot = SnapshotMetaSnapshot::new(
            transaction.snapshot() as Arc<dyn tidb_kv::cluster_storage::ClusterSnapshot>,
        )
        .with_auto_ids_opt(self.auto_ids.as_ref())
        .with_latest_info_schema(self.latest_schema());
        Ok(StatementMeta {
            snapshot,
            transaction: Some(Box::new(transaction)),
        })
    }

    fn submit_job(
        &self,
        context: &dyn DdlSessionContext,
        mut job: crate::JobWrapper,
    ) -> Result<ClusterDdlReport, MysqlError> {
        // Go `DoDDLJobWrapper`: maintenance admission before a
        // persistent job is submitted. Local temporary-table DDL
        // submits no job and remains available.
        check_user_ddl_job_allowed(context, job.job.type_)?;
        add_default_week_format(&mut job, context);
        mark_check_schema_read_only(&mut job, context);
        let Err(job) = capture_job_for_test(job) else {
            return Ok(ClusterDdlReport::AlreadySatisfied {
                detail: "the job is captured for a test".into(),
                warnings: Vec::new(),
            });
        };
        crate::real_tikv_ddl::prepare_executor_job(
            &self.opener,
            &KvTableIndexBackfiller::new(
                &self.scheduler.row_ids,
                &self.scheduler.session_pool,
                &self.scheduler.schema_ver,
            )
            .with_region_store(self.scheduler.region_store.get().cloned())
            .with_start_mode(self.scheduler.start_mode()),
            &job,
        )
        .map_err(cluster_ddl_error)?;
        self.deliver_job_and_wait(context, job)
    }

    fn create_table_with_info_post(
        &self,
        context: &dyn DdlSessionContext,
        table: &tidb_model::TableInfo,
        schema_id: i64,
        scatter_scope: &str,
    ) -> Result<(), MysqlError> {
        if self.scheduler.start_mode() == crate::StartMode::Br {
            // BR applies its own split strategy while restoring table data.
            return tidb_kv::run_in_new_txn(&crate::job_ctx::internal_ddl_ctx(), &self.opener, true, |_, txn| {
                let meta = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn));
                Ok(crate::cluster_ddl::handle_auto_inc_id(&meta, schema_id, table)?)
            })
            .map_err(|error| MysqlError::of_cause(&*error));
        }
        if let Some(regions) = self.scheduler.region_store.get() {
            crate::pre_split::pre_split_and_scatter_table(
                regions,
                table,
                scatter_scope,
                &context.session_zone(),
                context.ddl_reorg_vars().split_region_timeout,
            );
        }
        Ok(())
    }

    fn latest_schema(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        self.schema_sync.catalog.get_latest()
    }

    fn store_count(&self) -> usize {
        self.opener
            .store()
            .store_addresses()
            .map_or(0, |stores| stores.len())
    }

    fn get_tiflash_store_count(&self) -> Result<u64, String> {
        self.opener.store().get_tiflash_store_count()
    }

    fn store_keyspace(&self) -> tikv_client::request::Keyspace {
        self.opener.store().store().keyspace()
    }

    fn keyspace(&self) -> String {
        self.opener.store().get_keyspace().to_owned()
    }

    fn table_size_by_id(&self, table: &tidb_model::TableInfo) -> i64 {
        crate::reorg_util::get_table_size_by_id(self.opener.store(), table)
    }

    fn has_null_value(
        &self,
        schema: &str,
        table: &tidb_model::TableInfo,
        column_id: i64,
    ) -> Result<bool, DdlPlanError> {
        KvTableIndexBackfiller::new(&self.scheduler.row_ids, &self.scheduler.session_pool, &self.scheduler.schema_ver)
            .with_region_store(self.scheduler.region_store.get().cloned())
            .with_start_mode(self.scheduler.start_mode())
            .has_null_value(schema, table, column_id)
            .map_err(|error| {
                DdlPlanError::from_mysql_error(
                    error
                )
            })
    }

    fn uuid(&self) -> &str {
        self.owner.id()
    }
}

fn drop_table_object<E: ExecutorStore>(
    executor: &E,
    names: &[tidb_ast::NamePath],
    if_exists: bool,
    object_type: ObjectType,
    current_db: &str,
    context: &dyn DdlSessionContext,
) -> Result<ClusterDdlReport, MysqlError> {
    StatementRun::run(executor, current_db, context, |executor| {
        executor.drop_table_object(executor.drop_targets(names)?, if_exists, object_type)
    })
}

/// Go `checkUserDDLJobAllowed`: in NextGen maintenance mode a user
/// statement submits no new DDL job.
pub(crate) fn check_user_ddl_job_allowed(
    context: &dyn DdlSessionContext,
    job_type: tidb_model::ActionType,
) -> Result<(), MysqlError> {
    // Releasing existing locks, including session-close cleanup, must remain
    // available during maintenance so other sessions are not left blocked.
    if job_type == tidb_model::ActionType::ACTION_UNLOCK_TABLE {
        return Ok(());
    }
    if tidb_config_kerneltype::is_next_gen()
        && tidb_config::config_tree::config::get_global_config().maintenance_mode
        && !context.in_restricted_sql()
    {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_exeerrors::ERR_MAINTENANCE_MODE.gen_with_stack_by_args(&["DDL".into()]),
        ));
    }
    Ok(())
}

/// Runs `build` with what an index's reorganization settings read from the
/// store.
pub(crate) fn with_reorg_store<E: ExecutorStore, T>(
    executor: &E,
    build: impl FnOnce(crate::reorg_util::ReorgStore<'_>) -> T,
) -> T {
    build(crate::reorg_util::ReorgStore {
        store_count: executor.store_count(),
        keyspace: &executor.keyspace(),
        table_size: &|table| executor.table_size_by_id(table),
    })
}

pub(crate) fn ident_of(schema: &str, name: &str) -> tidb_model::Ident {
    tidb_model::Ident {
        schema: tidb_ast::CiString::new(schema),
        name: tidb_ast::CiString::new(name),
    }
}

/// Go `executor.getSchemaAndTableByIdent` over the latest schema.
pub(crate) fn get_schema_and_table_by_ident(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    schema: &str,
    table: &str,
) -> Result<(tidb_model::GoShared<tidb_model::db::DBInfo>, tidb_model::GoShared<tidb_model::TableInfo>), tidb_terror::TerrorError> {
    if catalog.schema_by_name(schema).is_none() {
        return Err(tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
            .gen_with_stack_by_args(&[schema.into()]));
    }
    catalog
        .table_info_by_name(schema, table)
        .ok_or_else(|| tidb_infoschema::err_table_not_exists(schema, table))
}

thread_local! {
    /// [`capture_ddl_job_for_test`]'s slot: `Some` while capturing, holding
    /// the job once one is built.
    static CAPTURED_JOB: std::cell::RefCell<Option<Option<crate::JobWrapper>>> = const { std::cell::RefCell::new(None) };
}

/// Hands `spec` to an active [`capture_ddl_job_for_test`] on this thread.
fn capture_job_for_test(spec: crate::JobWrapper) -> Result<(), crate::JobWrapper> {
    CAPTURED_JOB.with(|slot| match slot.borrow_mut().as_mut() {
        Some(captured) => {
            *captured = Some(spec);
            Ok(())
        }
        None => Err(spec),
    })
}

/// Test support, Go's `ExecutorForTest` construction: the job the DDL
/// statement `run` executes on this thread builds is kept instead of
/// delivered, for a later `do_ddl_job_wrapper` (Go tests that build a job,
/// change the schema, and then run it).
pub fn capture_ddl_job_for_test<R>(run: impl FnOnce() -> R) -> (R, Option<crate::JobWrapper>) {
    CAPTURED_JOB.with(|slot| *slot.borrow_mut() = Some(None));
    let out = run();
    let job = CAPTURED_JOB.with(|slot| slot.borrow_mut().take().flatten());
    (out, job)
}

/// Go `DoDDLJobWrapper` (3189a0ef128): the submitting session's week mode,
/// for DDL replay consumers, which apply it before replaying the unchanged
/// `job.Query`.
pub(crate) fn add_default_week_format(spec: &mut tidb_ddl_jobsubmit::JobSpec, context: &dyn DdlSessionContext) {
    let job = &mut spec.job;
    if job.session_vars.is_none() {
        job.session_vars = Some(tidb_model::GoShared::new(std::collections::BTreeMap::new()));
    }
    job.add_system_var(
        tidb_vardef::sysvar::DEFAULT_WEEK_FORMAT,
        context.default_week_format().to_string(),
    );
}

/// Go `DoDDLJobWrapper`'s `job.CheckSchemaReadOnly` (bf712cf67f6): a job can
/// wait behind a read-only transition after its SQL passed preprocessing,
/// so the submitter's bypass decision is persisted for the owner, which
/// rechecks the job's exclusive databases before its first step.
fn mark_check_schema_read_only(spec: &mut tidb_ddl_jobsubmit::JobSpec, context: &dyn DdlSessionContext) {
    use tidb_model::ActionType;
    let job = &mut spec.job;
    job.check_schema_read_only = !matches!(
        job.type_,
        ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY
            | ActionType::ACTION_CREATE_SCHEMA
            | ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS
            // Restored metadata is published even in a read-only database.
            | ActionType::ACTION_REFRESH_META
            | ActionType::ACTION_UNLOCK_TABLE
    ) && !context.has_explicit_replica_writer_admin();
    if job.check_schema_read_only {
        job.check_schema_read_only = job.get_involving_schema_info().snapshot().iter().any(|target| {
            target.mode == tidb_model::InvolvingSchemaInfoMode::EXCLUSIVE
                && target.database.to_string() != tidb_model::job::INVOLVING_NONE
                && !context.can_write_read_only_schema(&target.database.to_string())
        });
    }
    if job.type_ == ActionType::ACTION_ALTER_TABLE_MODE {
        if let tidb_model::JobArgsValue::AlterTableMode(Some(args)) = &spec.args {
            if args.read().table_mode.get() == tidb_model::TableMode::NORMAL {
                // Completing an authorized import only publishes operational
                // metadata.
                spec.job.check_schema_read_only = false;
            }
        }
    }
}

#[cfg(test)]
mod concurrent_if_not_exists_tests {
    use super::*;
    use tidb_infoschema::cluster_catalog::{ClusterCatalogError, MetaPairs};
    use std::sync::Arc;

    /// A store whose database `test` holds `t1` and where every job fails
    /// with `error`.
    struct StubErrorExecutor {
        error: MysqlError,
    }

    /// An empty store carrying the schema.
    struct SchemaSnapshot(Arc<tidb_infoschema::SessionExtendedInfoSchema>);

    impl MetaSnapshot for SchemaSnapshot {
        fn get(&mut self, _: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
            Ok(None)
        }

        fn scan_prefix(&mut self, _: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
            Ok(Vec::new())
        }

        fn latest_info_schema(&self) -> Option<&Arc<tidb_infoschema::SessionExtendedInfoSchema>> {
            Some(&self.0)
        }
    }

    impl ExecutorStore for StubErrorExecutor {
        type Snapshot = SchemaSnapshot;

        fn open_meta(&self) -> Result<StatementMeta<Self::Snapshot>, MysqlError> {
            Ok(StatementMeta {
                snapshot: SchemaSnapshot(self.latest_schema()),
                transaction: None,
            })
        }

        fn submit_job(&self, _: &dyn DdlSessionContext, _: crate::JobWrapper) -> Result<ClusterDdlReport, MysqlError> {
            Err(self.error.clone())
        }

        fn latest_schema(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema> {
            let column = tidb_model::column::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("id"),
                field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Long),
                state: tidb_model::SchemaState::PUBLIC,
                ..Default::default()
            };
            let table = tidb_model::TableInfo {
                id: 2,
                name: tidb_ast::CiString::new("t1"),
                charset: "utf8mb4".into(),
                collate: "utf8mb4_bin".into(),
                columns: vec![column].into(),
                state: tidb_model::SchemaState::PUBLIC,
                ..Default::default()
            };
            let mut database = tidb_model::DBInfo {
                id: 1,
                name: tidb_ast::CiString::new("test"),
                state: tidb_model::SchemaState::PUBLIC,
                ..Default::default()
            };
            database.deprecated_tables = tidb_model::GoSharedPointerSlice::from_handles(vec![Some(tidb_model::GoShared::new(table))]);
            Arc::new(tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                vec![tidb_model::GoShared::new(database)],
                Vec::new(),
                Vec::new(),
                0,
            ))
        }

        fn store_count(&self) -> usize {
            1
        }

        fn get_tiflash_store_count(&self) -> Result<u64, String> {
            Ok(0)
        }

        fn has_null_value(
            &self,
            _schema: &str,
            _table: &tidb_model::TableInfo,
            _column_id: i64,
        ) -> Result<bool, DdlPlanError> {
            Ok(false)
        }

        fn uuid(&self) -> &str {
            "test-uuid"
        }
    }

    /// The level and code of what the statement noted.
    fn noted(context: &tidb_sessionctx::StmtContext) -> Vec<(String, u16)> {
        context.take_warnings().iter().map(|warning| (warning.level.to_string(), warning.code())).collect()
    }

    const EXISTS: u16 = tidb_errno::errcode::ErrTableExists;

    fn parse_create_table(sql: &str) -> tidb_ast::CreateTableStmt {
        let mut stmts = tidb_parser::parse_multi(sql).expect("parse CREATE TABLE");
        match stmts.pop().expect("statement") {
            tidb_ast::Stmt::Ddl(ddl) => match &*ddl {
                tidb_ast::DdlStmt::CreateTable(stmt) => (**stmt).clone(),
                other => panic!("expected CreateTable, got {other:?}"),
            },
            other => panic!("expected DDL, got {other:?}"),
        }
    }

    fn parse_create_sequence(sql: &str) -> tidb_ast::CreateSequenceStmt {
        let mut stmts = tidb_parser::parse_multi(sql).expect("parse CREATE SEQUENCE");
        match stmts.pop().expect("statement") {
            tidb_ast::Stmt::Ddl(ddl) => match &*ddl {
                tidb_ast::DdlStmt::CreateSequence(stmt) => (**stmt).clone(),
                other => panic!("expected CreateSequence, got {other:?}"),
            },
            other => panic!("expected DDL, got {other:?}"),
        }
    }

    fn persisted_error(terror: &tidb_terror::TerrorError) -> MysqlError {
        // Round-trip through JSON just like mysql.tidb_ddl_history does across nodes.
        let json = serde_json::to_string(terror).expect("serialize TerrorError");
        let decoded: tidb_terror::TerrorError =
            serde_json::from_str(&json).expect("deserialize TerrorError");
        MysqlError::from(tidb_ddl_build::plan_error::ddl_job_error_to_sql_error(
            &decoded,
        ))
    }

    #[test]
    fn create_table_if_not_exists_converts_concurrent_table_exists_job_error_to_note() {
        let exec = StubErrorExecutor {
            error: persisted_error(
                &tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                    .gen_with_stack_by_args(&["txn0".to_owned().into()]),
            ),
        };
        let ctx = tidb_sessionctx::StmtContext::default();
        let stmt = parse_create_table("CREATE TABLE IF NOT EXISTS txn0 (id INT PRIMARY KEY)");
        exec.create_table(&stmt, "test", &ctx)
            .expect("CREATE TABLE IF NOT EXISTS must ignore concurrent ErrTableExists");
        assert_eq!(noted(&ctx), [("Note".to_owned(), EXISTS)]);

        let strict_stmt = parse_create_table("CREATE TABLE txn0 (id INT PRIMARY KEY)");
        let err = exec.create_table(&strict_stmt, "test", &ctx)
            .expect_err("CREATE TABLE without IF NOT EXISTS must still fail");
        assert_eq!(err.code, tidb_errno::errcode::ErrTableExists);
    }

    #[test]
    fn create_table_like_and_sequence_if_not_exists_ignore_concurrent_table_exists() {
        let exec = StubErrorExecutor {
            error: persisted_error(
                &tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                    .gen_with_stack_by_args(&["t2".to_owned().into()]),
            ),
        };
        let ctx = tidb_sessionctx::StmtContext::default();
        let like_stmt = parse_create_table("CREATE TABLE IF NOT EXISTS t2 LIKE t1");
        exec.create_table(&like_stmt, "test", &ctx)
            .expect("CREATE TABLE IF NOT EXISTS ... LIKE must ignore concurrent ErrTableExists");
        assert_eq!(noted(&ctx), [("Note".to_owned(), EXISTS)]);

        let seq_stmt = parse_create_sequence("CREATE SEQUENCE IF NOT EXISTS s1");
        exec.create_sequence(&seq_stmt, "test", &ctx)
            .expect("CREATE SEQUENCE IF NOT EXISTS must ignore concurrent ErrTableExists");
        assert_eq!(noted(&ctx), [("Note".to_owned(), EXISTS)]);
    }

    #[test]
    fn drop_schema_if_exists_ignores_a_concurrent_drop() {
        let drop_exec = StubErrorExecutor {
            error: persisted_error(
                &tidb_infoschema::infoschema_errors::ERR_DATABASE_DROP_EXISTS
                    .gen_with_stack_by_args(&["".into()]),
            ),
        };
        let ctx = tidb_sessionctx::StmtContext::default();
        let report = drop_exec.drop_schema("test", true, &ctx)
            .expect("DROP DATABASE IF EXISTS must ignore concurrent ErrDatabaseDropExists");
        assert!(matches!(report, ClusterDdlReport::AlreadySatisfied { .. }));
        let err = drop_exec.drop_schema("test", false, &ctx)
            .expect_err("DROP DATABASE without IF EXISTS must fail");
        assert_eq!(err.code, tidb_errno::errcode::ErrDBDropExists);
    }
}
