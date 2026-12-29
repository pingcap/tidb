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

//! The DDL seam: this node's one route to the cluster's stored schema (Go's
//! `ddl` package from the submitting side's `DoDDLJob` to the owner's job
//! worker). It was split out of `tidb-server`'s `cluster_session_node` and now
//! sits below the session; see that module's doc comment for how a DDL
//! statement is routed here and what happens to the connection's own
//! catalog afterwards.

#[path = "executor.rs"]
pub mod executor;
#[path = "executor_masking.rs"]
pub(crate) mod executor_masking;
#[path = "executor_mview.rs"]
pub(crate) mod executor_mview;
pub use executor::ExecutorStore;

use tidb_ddl_build::partition_reorg::KvTablePartitionReorg;
use tidb_ddl_build::table_backfill::KvTableBackfill;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tidb_goruntime::chan::{unbounded, Receiver, Sender};
use std::sync::Arc;
use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_goruntime::proc::JoinHandle;
use std::time::Duration;
use tidb_store_driver_txn::transaction::StoreClient;

use tidb_ddl_serverstate::{EtcdSyncer, MemSyncer, Syncer};
use tidb_gocontext::Context as GoContext;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use crate::cluster_ddl::ExchangePartitionValidation;
use tidb_ddl_build::plan_error::DdlPlanError;
use crate::ddl_job_scheduler::{must_reload_schemas, SchemaLoader};
use tidb_ddl_systable::MinJobIdRefresher;
use tidb_terror::MysqlError;
use tidb_tracing::TraceCategory;
use tidb_infoschema_issyncer::real_tikv_catalog::reload;
use crate::real_tikv_ddl::{
    load_history_persisted_ddl_job, run_persisted_ddl_job,
    ClusterDdlReport,
    DdlSchemaSync, IndexBackfiller, PersistedDdlJobOutcome, SchemaVersionNotifier,
};

use tidb_store_driver_txn::transaction::TikvStorage;
use tidb_infoschema_isvalidator::SchemaValidator;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_store_driver_txn::cluster_storage::{ClusterTableStorage, MutationBuffer};
use tidb_datatype::Datum;
use tidb_table::tables::{RowDecodeContext, TableHandle};
use tidb_pd_client::EtcdClient;

use crate::real_tikv_ddl::cluster_ddl_error;
use tidb_table::table_from_meta::{cluster_table, AutoIdSource};

/// This node's one route to the cluster's stored schema.
///
/// The seam exists for the same reason `ClusterTransactions` does: the
/// routing decision -- which statements become catalog changes, what happens
/// to an open transaction, when the connection's tables are rebuilt -- is
/// exercised without a cluster. The production implementation is
/// [`RealClusterDdl`].
pub trait ClusterDdl: Send + Sync {
    /// Go `DDL.Stop`: the owner campaign is cancelled (its etcd lease
    /// revoked) and the DDL's workers stop. Idempotent; a DDL with no owner
    /// or workers has nothing to stop.
    fn stop(&self) {}

    /// Go `executor.UpdateTableReplicaInfo`.
    fn update_table_replica_info(
        &self,
        table_id: i64,
        available: bool,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterTable`.
    fn alter_table(
        &self,
        statement: &tidb_ast::AlterTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RecoverSchema`.
    fn recover_schema(
        &self,
        name: &str,
        new_name: &str,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RecoverTable`.
    fn recover_table(
        &self,
        table: &Option<tidb_ast::NamePath>,
        job_id: i64,
        new_name: &str,
        flashback: bool,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropIndex`.
    fn drop_index(
        &self,
        statement: &tidb_ast::DropIndexStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateIndex`.
    fn create_index(
        &self,
        statement: &tidb_ast::CreateIndexStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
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
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterSchema`.
    fn alter_schema(
        &self,
        name: &str,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropPlacementPolicy`.
    fn drop_placement_policy(
        &self,
        statement: &tidb_ast::DropPlacementPolicyStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterPlacementPolicy`.
    fn alter_placement_policy(
        &self,
        statement: &tidb_ast::AlterPlacementPolicyStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateAffinityTableGroup`.
    fn create_affinity_table_group(
        &self,
        stmt: &tidb_ast::CreateAffinityTableGroupStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropAffinityTableGroup`.
    fn drop_affinity_table_group(
        &self,
        stmt: &tidb_ast::DropAffinityTableGroupStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreatePlacementPolicy`.
    fn create_placement_policy(
        &self,
        statement: &tidb_ast::CreatePlacementPolicyStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RefreshMeta`.
    fn refresh_meta(
        &self,
        schema_id: i64,
        table_id: i64,
        involved_db: &str,
        involved_table: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterTableMode`.
    fn alter_table_mode(
        &self,
        table_mode: tidb_model::TableMode,
        schema_id: i64,
        table_id: i64,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.LockTables`: the session's locks change through
    /// `context.table_lock_context()`.
    fn lock_tables(
        &self,
        locks: &[tidb_ast::TableLock],
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.UnlockTables` over the session's held locks.
    fn unlock_tables(
        &self,
        unlock_tables: Vec<tidb_model::TableLockTpInfo>,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CleanupTableLock`.
    fn cleanup_table_lock(
        &self,
        tables: &[tidb_ast::NamePath],
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateMaskingPolicy`.
    fn create_masking_policy(
        &self,
        stmt: &tidb_ast::CreateMaskingPolicyStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.CreateMaterializedViewLog`.
    fn create_materialized_view_log(
        &self,
        stmt: &tidb_ast::CreateMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateView` after `DDLExec.executeCreateView` resolves its body.
    fn create_view(
        &self,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DoDDLJobWrapper` for an executor's already-built job.
    fn do_ddl_job_wrapper(
        &self,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
        job: crate::JobWrapper,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateSchemaWithInfo`.
    fn create_schema_with_info(
        &self,
        info: tidb_model::DBInfo,
        on_exist: crate::OnExist,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateTableWithInfo` (BR restore's entry point).
    fn create_table_with_info(
        &self,
        db_name: &str,
        info: tidb_model::TableInfo,
        involving_ref: &[tidb_model::InvolvingSchemaInfo],
        config: crate::CreateTableConfig,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.BatchCreateTableWithInfo` (BR restore's entry point).
    fn batch_create_table_with_info(
        &self,
        db_name: &str,
        infos: Vec<tidb_model::TableInfo>,
        config: crate::CreateTableConfig,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreatePlacementPolicyWithInfo` (BR restore's entry point).
    fn create_placement_policy_with_info(
        &self,
        policy: tidb_model::PolicyInfo,
        on_exist: crate::OnExist,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateSchema`.
    fn create_schema(
        &self,
        name: &str,
        if_not_exists: bool,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateTable`.
    fn create_table(
        &self,
        statement: &tidb_ast::CreateTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.CreateSequence`.
    fn create_sequence(
        &self,
        statement: &tidb_ast::CreateSequenceStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.AlterSequence`.
    fn alter_sequence(
        &self,
        statement: &tidb_ast::AlterSequenceStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RepairTable`.
    fn repair_table(
        &self,
        statement: &tidb_ast::RepairTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.TruncateTable`.
    fn truncate_table(
        &self,
        statement: &[tidb_ast::Name],
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropTable`.
    fn drop_table(
        &self,
        statement: &tidb_ast::DropTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.DropMaterializedViewLog`.
    fn drop_materialized_view_log(
        &self,
        statement: &tidb_ast::DropMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.AlterMaterializedView`.
    fn alter_materialized_view(
        &self,
        statement: &tidb_ast::AlterMaterializedViewStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.DropMaterializedView`.
    fn drop_materialized_view(
        &self,
        statement: &tidb_ast::DropMaterializedViewStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.CreateMaterializedViewShadowTable`.
    fn create_materialized_view_shadow_table(
        &self,
        _schema_id: i64,
        _schema_name: &str,
        _shadow: tidb_model::TableInfo,
        _context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        Err(MysqlError::unknown("materialized view complete out-of-place refresh is not supported"))
    }

    /// Go master `executor.DropMaterializedViewShadowTable`.
    fn drop_materialized_view_shadow_table(
        &self,
        _schema_name: &str,
        _shadow_name: &str,
        _context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        Err(MysqlError::unknown("materialized view complete out-of-place refresh is not supported"))
    }

    /// Go master `executor.RefreshMaterializedViewCompleteOutOfPlaceCutover`.
    fn refresh_materialized_view_complete_out_of_place_cutover(
        &self,
        _schema_id: i64,
        _schema_name: &str,
        _view_name: &str,
        _args: tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
        _context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        Err(MysqlError::unknown("materialized view complete out-of-place refresh is not supported"))
    }

    /// Go master `executor.CreateMaterializedView`.
    fn create_materialized_view(
        &self,
        statement: &tidb_ast::CreateMaterializedViewStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go master `executor.AlterMaterializedViewLog`.
    fn alter_materialized_view_log(
        &self,
        statement: &tidb_ast::AlterMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropSequence`.
    fn drop_sequence(
        &self,
        statement: &tidb_ast::DropSequenceStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.RenameTable`.
    fn rename_table(
        &self,
        statement: &tidb_ast::RenameTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropView`.
    fn drop_view(
        &self,
        names: &[tidb_ast::NamePath],
        if_exists: bool,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `executor.DropSchema`.
    fn drop_schema(
        &self,
        name: &str,
        if_exists: bool,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError>;

    /// Go `DDLExec.Next`: dispatch the AST to the owning executor method.
    fn execute_ddl(
        &self,
        statement: &tidb_ast::Stmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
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

    /// Go `do.DDL().OwnerManager().IsOwner()`: whether this node owns the DDL
    /// job queue right now.
    ///
    /// The domain's cluster-wide writers consult this on every round rather
    /// than once, because ownership moves while a server runs. A DDL that has
    /// not started owns nothing, which is also what Go answers before
    /// `ddl.Start`, so that is the default.
    fn is_owner(&self) -> bool {
        false
    }

    /// Go `do.DDL().OwnerManager()`, absent before a DDL starts.
    fn owner_manager(&self) -> Option<Arc<dyn tidb_owner::Manager>> {
        None
    }

    /// Go `do.DDL().StateSyncer()`, absent before a DDL starts.
    fn state_syncer(&self) -> Option<Arc<dyn Syncer>> {
        None
    }

    /// Go `Domain.Reload`: brings this node's schema up to the latest
    /// published version.
    fn reload_schema(&self) -> Result<(), String> {
        Ok(())
    }

    /// Go `store.Name()` of the store the DDL runs on: `TiKV`, or
    /// `mock-storage` for the embedded store.
    fn store_name(&self) -> &'static str {
        "TiKV"
    }

    /// Go `infoschema.GetTiFlashStoreCount(ctx.GetStore())`: the TiFlash
    /// stores PD lists, which `checkTiFlashReplicaCount` bounds a replica
    /// count by.
    fn tiflash_store_count(&self) -> Result<u64, MysqlError>;
}

pub(crate) use tidb_logutil::zap_error;

/// Go `jobV2FirstVer`: every TiDB at or above it runs job version 2.
const JOB_V2_FIRST_VER: &str = "8.4.0";
/// Go `globalIdxV1FirstVer`: every TiDB at or above it reads the global
/// index V1 key format (the partition ID in a non-unique global key).
const GLOBAL_IDX_V1_FIRST_VER: &str = "8.5.6";
/// Go `modernECDSASessionTokenVer`: every TiDB at or above it verifies only
/// digest-signed ECDSA session tokens.
const MODERN_ECDSA_SESSION_TOKEN_VER: &str = "8.5.9";
/// Go `detectClassicCompatibilityInterval`, a `var` its test shortens:
/// nanoseconds.
static DETECT_CLASSIC_COMPATIBILITY_INTERVAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(10_000_000_000);

/// Whether Go's detection has nothing left to wait for.
fn classic_compatibility_settled() -> bool {
    tidb_model::get_job_ver_in_use() == tidb_model::JobVersion::V2
        && tidb_model::index::get_global_index_v_1_supported()
        && tidb_vardef::is_legacy_ecdsa_session_token_disabled()
}

/// Go `ddl.detectAndUpdateClassicCompatibilityOnce`: job version 2 once every
/// TiDB in the cluster is at least 8.4.0, global index V1 once every one is
/// at least 8.5.6, read from the servers' registered versions. Legacy ECDSA
/// session tokens are permanently disabled once all instances are >= 8.5.9.
fn detect_and_update_classic_compatibility_once(
    server_info: &tidb_domain_serverinfo::serverinfo_syncer::Syncer,
    store: &dyn tidb_meta::MetaStore,
) -> Result<(), String> {
    if !tidb_vardef::is_legacy_ecdsa_session_token_disabled() {
        // Adopt a transition persisted by another node, even if this scan
        // cannot establish the cluster version. Once observed, it must never
        // be undone.
        let mut disabled = false;
        store.run_in_new_txn(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL, true, &mut |txn| {
            disabled = tidb_meta::transaction::Mutator::new(txn).get_legacy_ecdsa_session_token_disabled()?;
            Ok(())
        })?;
        if disabled {
            tidb_vardef::set_legacy_ecdsa_session_token_disabled(true);
        }
    }
    let infos = server_info.get_all_server_info()?;
    let mut all_support_v2 = true;
    let mut all_support_global_idx_v1 = true;
    let mut all_support_modern_ecdsa = !infos.is_empty();
    for info in infos.values() {
        let tidb_version = &info.static_info.version_info.version;
        let Some(index) = tidb_version.find(tidb_mysql::consts::VersionSeparator) else {
            all_support_v2 = false;
            all_support_global_idx_v1 = false;
            all_support_modern_ecdsa = false;
            // see https://github.com/pingcap/tidb/issues/31823
            tidb_ddl_logutil::sample_logger().warn(
                "unknown server version, might be changed directly in config",
                &[tidb_log::Field::string("version", tidb_version.to_string())],
            );
            break;
        };
        let release = tidb_version[index + tidb_mysql::consts::VersionSeparator.len()..]
            .trim_start_matches('v');
        let mut version = match tidb_go_semver::new_version(release) {
            Ok(version) => version,
            Err(error) => {
                all_support_v2 = false;
                all_support_global_idx_v1 = false;
                all_support_modern_ecdsa = false;
                tidb_ddl_logutil::sample_logger().warn(
                    "parse server version failed",
                    &[
                        tidb_log::Field::string("version", tidb_version.to_string()),
                        tidb_log::Field::string("err", error),
                    ],
                );
                break;
            }
        };
        // All compatibility checks ignore pre-release labels.
        version.pre_release.clear();
        let older_than = |first: &str| version.less_than(&tidb_go_semver::new(first));
        all_support_modern_ecdsa &= !older_than(MODERN_ECDSA_SESSION_TOKEN_VER);
        all_support_v2 &= !older_than(JOB_V2_FIRST_VER);
        all_support_global_idx_v1 &= !older_than(GLOBAL_IDX_V1_FIRST_VER);
        if !all_support_v2 && !all_support_global_idx_v1 {
            break;
        }
    }
    let target = if all_support_v2 {
        tidb_model::JobVersion::V2
    } else {
        tidb_model::JobVersion::V1
    };
    let logger = tidb_ddl_logutil::ddl_logger();
    if tidb_model::get_job_ver_in_use() != target {
        logger.info(
            "change job version in use",
            &[
                tidb_log::Field::string("old", tidb_model::get_job_ver_in_use().to_string()),
                tidb_log::Field::string("new", target.to_string()),
            ],
        );
        tidb_model::set_job_ver_in_use(target);
    }
    let global_idx_v1_supported = tidb_model::index::get_global_index_v_1_supported();
    if global_idx_v1_supported != all_support_global_idx_v1 {
        logger.info(
            "change global index V1 support",
            &[
                tidb_log::Field::new("old", tidb_log::Value::Bool(global_idx_v1_supported)),
                tidb_log::Field::new("new", tidb_log::Value::Bool(all_support_global_idx_v1)),
            ],
        );
        tidb_model::index::set_global_index_v_1_supported(all_support_global_idx_v1);
    }
    if all_support_modern_ecdsa && !tidb_vardef::is_legacy_ecdsa_session_token_disabled() {
        store.run_in_new_txn(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL, true, &mut |txn| {
            tidb_meta::transaction::Mutator::new(txn).set_legacy_ecdsa_session_token_disabled()
        })?;
        // Legacy timestamps are not authenticated, so this is a durable
        // one-way security transition rather than a token-lifetime grace
        // period.
        tidb_vardef::set_legacy_ecdsa_session_token_disabled(true);
        logger.info("disabled legacy ECDSA session tokens after cluster upgrade", &[]);
    }
    Ok(())
}

fn dead_table_lock_cleaner<S: StoreClient>(
    scheduler: &PersistedDdlScheduler<S>,
    submitter: crate::job_submitter::JobSubmitter,
    info_cache: Arc<InfoCache>,
) -> crate::dead_table_lock::DeadTableLockCleaner<S> {
    crate::dead_table_lock::DeadTableLockCleaner {
        ctx: scheduler.server_state_context.clone(),
        info_cache,
        submitter,
        ddl_job_done_ch_map: Arc::clone(&scheduler.ddl_job_done_ch_map),
        opener: Arc::clone(&scheduler.opener),
        session_pool: Arc::clone(&scheduler.session_pool),
    }
}

/// Go `CleanUpTempDirLoop`'s ticker.
const CLEAN_UP_TEMP_DIR_INTERVAL: Duration = Duration::from_secs(60);

/// Go `ddl.Start`'s ingest tail: `GenIngestTempDataDir`, then
/// `InitGlobalLightningEnv` and, when it succeeds, `CleanUpTempDirLoop`.
fn init_ingest_env(
    session_pool: &Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
) -> Option<(Sender<()>, JoinHandle<()>)> {
    let ingest_data_dir = match tidb_ddl_ingest::env::gen_ingest_temp_data_dir() {
        Ok(dir) => dir,
        Err(error) => {
            tidb_ddl_logutil::ddl_ingest_logger().warn(
                tidb_ddl_ingest::env::LIT_WARN_ENV_INIT_FAIL,
                &[zap_error(error)],
            );
            return None;
        }
    };
    if !tidb_ddl_ingest::env::init_global_lightning_env(&ingest_data_dir) {
        return None;
    }
    let (stop, stopped) = unbounded::<()>();
    let session_pool = Arc::clone(session_pool);
    let worker = tidb_worker_stack::sql_worker_thread("ddl-clean-up-temp-dir")
        .spawn(move || clean_up_temp_dir_loop(&stopped, session_pool.as_ref(), &ingest_data_dir))
        .ok()?;
    Some((stop, worker))
}

/// Go `ddl.CleanUpTempDirLoop`: every minute, `ingest.CleanUpTempDir` on a
/// session of the DDL pool, until the DDL stops.
fn clean_up_temp_dir_loop(
    stopped: &Receiver<()>,
    session_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    path: &std::path::Path,
) {
    loop {
        match stopped.recv_timeout(CLEAN_UP_TEMP_DIR_INTERVAL) {
            Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) => {}
            _ => return,
        }
        let se = match session_pool.open_sql_session() {
            Ok(se) => se,
            Err(error) => {
                tidb_ddl_logutil::ddl_logger()
                    .warn("get session from pool failed", &[zap_error(error)]);
                return;
            }
        };
        clean_up_temp_dir(&se, path);
    }
}

/// Go `ingest.CleanUpTempDir(ctx, se, path)`: its `filterProcessingJobIDs`
/// runs on `se`.
pub fn clean_up_temp_dir(se: &tidb_ddl_session::DdlSession, path: &std::path::Path) {
    tidb_ddl_ingest::env::clean_up_temp_dir(path, |job_ids| {
        tidb_ddl_build::session_pool::execute(
            se,
            &tidb_ddl_ingest::env::filter_processing_job_ids_sql(job_ids),
            "filter_processing_job_ids",
            &[],
        )
            .map(|rows| rows.iter().map(|row| row[0].get_int64()).collect())
            .map_err(|error| error.to_string())
    });
}

/// Go `ddl.detectAndUpdateClassicCompatibility`: checks server versions in
/// Classic clusters to select DDL job and global index formats and retire
/// legacy ECDSA session tokens. Without etcd (tests and unistore) job version
/// 2 and global index V1 hold at once, without polling; otherwise detect now
/// and, while a peer is older, re-detect every
/// `detectClassicCompatibilityInterval` until all three transitions are
/// complete. Downgrades are unsupported: once newer formats are in use or
/// legacy verification is permanently disabled, starting an older TiDB cannot
/// restore compatibility.
fn detect_and_update_classic_compatibility(
    has_etcd: bool,
    server_info: &Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
    store: Arc<dyn tidb_meta::MetaStore>,
) -> Option<(Sender<()>, JoinHandle<()>)> {
    if !has_etcd {
        tidb_model::set_job_ver_in_use(tidb_model::JobVersion::V2);
        tidb_model::index::set_global_index_v_1_supported(true);
        return None;
    }
    if let Err(error) = detect_and_update_classic_compatibility_once(server_info, store.as_ref()) {
        tidb_ddl_logutil::ddl_logger().warn(
            "detect Classic cluster compatibility failed",
            &[tidb_log::Field::new(
                "err",
                tidb_log::Value::Str(error.to_string()),
            )],
        );
    }
    if classic_compatibility_settled() {
        return None;
    }
    tidb_ddl_logutil::ddl_logger().info(
        "cluster compatibility checks remain pending, start detecting",
        &[
            tidb_log::Field::string("current", tidb_model::get_job_ver_in_use().to_string()),
            tidb_log::Field::new(
                "globalIndexV1Supported",
                tidb_log::Value::Bool(tidb_model::index::get_global_index_v_1_supported()),
            ),
            tidb_log::Field::new(
                "legacyECDSASessionTokenDisabled",
                tidb_log::Value::Bool(tidb_vardef::is_legacy_ecdsa_session_token_disabled()),
            ),
        ],
    );
    let (stop, stopped) = unbounded::<()>();
    let server_info = Arc::clone(server_info);
    let worker = tidb_worker_stack::sql_worker_thread("ddl-detect-job-version")
        .spawn(move || loop {
            match stopped.recv_timeout(Duration::from_nanos(
                DETECT_CLASSIC_COMPATIBILITY_INTERVAL.load(std::sync::atomic::Ordering::SeqCst),
            )) {
                Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) => {}
                _ => return,
            }
            if let Err(error) = detect_and_update_classic_compatibility_once(&server_info, store.as_ref()) {
                tidb_ddl_logutil::sample_logger().warn(
                    "detect Classic cluster compatibility failed",
                    &[tidb_log::Field::new(
                        "err",
                        tidb_log::Value::Str(error.to_string()),
                    )],
                );
            }
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterDetectAndUpdateClassicCompatibilityOnce", &mut ());
            if classic_compatibility_settled() {
                tidb_ddl_logutil::ddl_logger().info("cluster compatibility checks completed, stop detecting", &[]);
                return;
            }
        })
        .ok()?;
    Some((stop, worker))
}

use tidb_ddl_util::DDL_OWNER_KEY;
const ADDING_DDL_JOB_NOTIFY_KEY: &[u8] = tidb_ddl_util::ADDING_DDL_JOB_NOTIFY_KEY.as_bytes();
/// Go `schedulerLoopRetryInterval`.
const SCHEDULER_LOOP_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Go `dispatchLoopWaitingDuration` (job_scheduler.go). Its `init`: "In test
/// the wait duration can be reduced to make test case run faster".
fn dispatch_loop_waiting_duration() -> Duration {
    Duration::from_millis(if tidb_intest::in_test() { 50 } else { 1000 })
}

/// Go `WaitTimeWhenErrorOccurred` (job_worker.go): how long a job waits
/// before retrying a step that failed, in nanoseconds.
static WAIT_TIME_WHEN_ERROR_OCCURRED: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(1_000_000_000);

/// Go `GetWaitTimeWhenErrorOccurred`.
#[must_use]
pub fn get_wait_time_when_error_occurred() -> Duration {
    Duration::from_nanos(WAIT_TIME_WHEN_ERROR_OCCURRED.load(Ordering::Relaxed).max(0).unsigned_abs())
}

/// Go `SetWaitTimeWhenErrorOccurred`.
pub fn set_wait_time_when_error_occurred(dur: Duration) {
    WAIT_TIME_WHEN_ERROR_OCCURRED.store(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX), Ordering::Relaxed);
}

/// The `ddl.SetWaitTimeWhenErrorOccurred` of Go's ddl `main_test.go`s, for
/// the shared mock stores: a failed step is retried soon, unless the test
/// already chose its own wait.
pub fn shorten_wait_time_when_error_occurred_for_test() {
    let _ = WAIT_TIME_WHEN_ERROR_OCCURRED.compare_exchange(1_000_000_000, 10_000_000, Ordering::Relaxed, Ordering::Relaxed);
}

/// Go `generalWorkerCnt`.
const GENERAL_WORKER_CNT: usize = 10;
/// Go `reorgWorkerCnt`.
const REORG_WORKER_CNT: usize = 10;

/// Go `workerPool`: how many workers of one job type may run a job. A worker
/// is a thread of its own here, so the pool holds no idle ones and a lower
/// limit leaves the running ones alone, as Go's pool that only grows.
#[derive(Debug)]
struct WorkerPool {
    default_capacity: usize,
    /// The admission limit, read and written only by the scheduler.
    limit: AtomicUsize,
    running: AtomicUsize,
}

impl WorkerPool {
    fn new(size: usize) -> Arc<Self> {
        Arc::new(Self {
            default_capacity: size,
            limit: AtomicUsize::new(size),
            running: AtomicUsize::new(0),
        })
    }

    /// Go `available`.
    fn available(&self) -> usize {
        self.limit
            .load(Ordering::Acquire)
            .saturating_sub(self.running.load(Ordering::Acquire))
    }

    /// Go `resize`.
    fn resize(&self, limit: usize) {
        self.limit.store(self.default_capacity.max(limit), Ordering::Release);
    }

    /// Go `get`: only the scheduler takes workers, after `available`.
    fn get(&self) {
        self.running.fetch_add(1, Ordering::AcqRel);
    }

    /// Go `put`.
    fn put(&self) {
        self.running.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Go `jobScheduler.loadAndDeliverJobs`'s read: the queued jobs the
/// scheduler is not running, each with its row's `reorg` column.
fn load_ddl_jobs(
    se: &tidb_ddl_systable::DdlSession,
    min_job_id: i64,
    running_job_ids: &str,
) -> Result<Vec<(bool, tidb_model::JobW)>, crate::real_tikv_ddl::ClusterDdlError> {
    let encode = |error: String| {
        crate::real_tikv_ddl::ClusterDdlError::from(
            tidb_ddl_build::plan_error::DdlPlanError::Encode(error),
        )
    };
    let where_clause = if running_job_ids.is_empty() {
        String::new()
    } else {
        format!("and job_id not in ({running_job_ids})")
    };
    let sql = format!(
        "select reorg, job_meta from mysql.tidb_ddl_job where job_id >= {min_job_id} {where_clause} order by job_id"
    );
    let rows = se
        .execute(&tidb_sqlexec::BackgroundContext, &sql, "load_ddl_jobs", &[])
        .map_err(|error| encode(error.to_string()))?
        .unwrap_or_default();
    rows.iter()
        .map(|row| {
            let mut job = tidb_model::Job::default();
            job.decode(row[1].go_bytes())
                .map_err(|error| encode(error.to_string()))?;
            Ok((row[0].get_int64() == 1, tidb_model::JobW::new(
                Some(tidb_model::GoShared::new(job)),
                tidb_goruntime::go_runtime::GoSharedSlice::from_vec(row[1].go_bytes().to_vec()),
            )))
        })
        .collect()
}

/// Go `jobScheduler.processJobDuringUpgrade`: whether the job may run now.
/// During an upgrade every running job is paused by the system (a job on a
/// system database, or one already pausing, still runs to reach its
/// pause); afterwards a job the system paused is resumed.
fn process_job_during_upgrade(
    server_state: &dyn Syncer,
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    job: &tidb_model::Job,
) -> Result<bool, String> {
    use crate::job_control::{
        has_sys_db, pause_job_by_system, resume_job_by_system, JobCommandError,
    };
    let job_field = || tidb_log::Field::new("job", tidb_log::Value::Str(job.to_string()));
    if server_state.is_upgrading_state() {
        if job.is_paused() {
            return Ok(false);
        }
        // The 'pausing' job turns 'paused' in the worker, which also stops
        // its reorganization.
        if job.is_pausing() || has_sys_db(job) {
            return Ok(true);
        }
        // During binary upgrade, pause all running DDL jobs.
        let sess = sess_pool.open_sql_session().map_err(|error| error.to_string())?;
        match pause_job_by_system(&sess, job.id) {
            Err(error) => {
                let is_cannot_pause_ddl_job_err = matches!(
                    &error,
                    JobCommandError::Terror(terror)
                        if terror.code() == tidb_dbterror::ERR_CANNOT_PAUSE_DDL_JOB.code()
                );
                tidb_ddl_logutil::ddl_upgrading_logger().warn(
                    "pause the job failed",
                    &[
                        job_field(),
                        tidb_log::Field::new(
                            "isRunnable",
                            tidb_log::Value::Bool(is_cannot_pause_ddl_job_err),
                        ),
                        zap_error(&error),
                    ],
                );
                if is_cannot_pause_ddl_job_err {
                    return Ok(true);
                }
            }
            Ok(()) => tidb_ddl_logutil::ddl_upgrading_logger()
                .warn("pause the job successfully", &[job_field()]),
        }
        return Ok(false);
    }
    if job.is_paused_by_system() {
        if job.has_pause_reason(tidb_model::job::JOB_PAUSE_REASON_KV_DISK_FULL) {
            return Ok(false);
        }
        let sess = sess_pool.open_sql_session().map_err(|error| error.to_string())?;
        if let Err(error) = resume_job_by_system(&sess, job.id) {
            tidb_ddl_logutil::ddl_upgrading_logger().warn(
                "normal cluster state, resume the job failed",
                &[job_field(), zap_error(&error)],
            );
            return Err(error.to_string());
        }
        tidb_ddl_logutil::ddl_upgrading_logger()
            .warn("normal cluster state, resume the job successfully", &[job_field()]);
        return Err(format!("system paused job:{} need to be resumed", job.id));
    }
    Ok(!job.is_paused())
}

/// [`wait_ddl_retry`] for a job worker: the scheduler's stop flag ends the
/// wait.
fn wait_ddl_retry_until_stopped(stop: &AtomicBool, delay: Duration) -> Result<(), String> {
    let deadline = std::time::Instant::now() + delay;
    loop {
        if stop.load(Ordering::Acquire) {
            return Err("DDL worker stopped or ownership lost".to_owned());
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            return Ok(());
        }
        tidb_goruntime::proc::sleep((deadline - now).min(Duration::from_millis(10)));
    }
}

#[cfg(test)]
fn wait_ddl_retry(stopped: &Receiver<()>, delay: Duration) -> Result<(), String> {
    match stopped.recv_timeout(delay) {
        Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) => Ok(()),
        Ok(()) | Err(tidb_goruntime::chan::RecvTimeoutError::Disconnected) => {
            Err("DDL worker stopped or ownership lost".to_owned())
        }
    }
}

/// Go `jobScheduler.checkAndUpdateClusterState`: reads the cluster state if
/// there is a watch event or `need_update` is true. `true` when the state was
/// read without an active watch: the caller calls it again with `need_update`,
/// as a change made after the read and before the new watch is active emits no
/// event.
fn check_and_update_cluster_state(
    server_state: &dyn Syncer,
    context: &GoContext,
    owner: &dyn tidb_owner::Manager,
    need_update: bool,
) -> Result<bool, String> {
    use tidb_goruntime::chan::TryRecvError;
    // The channel is taken before the state is read; there is none until the
    // new watch is active.
    let mut watching = false;
    let mut event = false;
    if let Some(watch) = server_state.watch_chan() {
        watching = true;
        match watch.try_recv() {
            Err(TryRecvError::Empty) => {}
            // Go `resp.Err() == nil`.
            Ok(response) if !response.canceled && response.compact_revision == 0 => event = true,
            Ok(_) | Err(TryRecvError::Disconnected) => {
                server_state.rewatch(context);
                event = true;
                watching = false;
            }
        }
    }
    if !event && !need_update {
        return Ok(false);
    }
    let logger = tidb_ddl_logutil::ddl_logger();
    let old_state = server_state.is_upgrading_state();
    let state = server_state.get_global_state(context).map_err(|error| {
        logger.warn("get global state failed", &[zap_error(&error)]);
        error.to_string()
    })?;
    logger.info(
        "get global state and global state change",
        &[
            tidb_log::Field::new("oldState", tidb_log::Value::Bool(old_state)),
            tidb_log::Field::new("currState", tidb_log::Value::Bool(server_state.is_upgrading_state())),
        ],
    );
    let op = if state.state == tidb_ddl_serverstate::STATE_UPGRADING {
        tidb_owner::OpType::SYNC_UPGRADING_STATE
    } else {
        tidb_owner::OpType::NONE
    };
    owner.set_owner_op_value(&tidb_owner::Context::background(), op).inspect_err(|error| {
        logger.warn("the owner sets global state to owner operator value failed", &[zap_error(error)]);
    })?;
    logger.info("the owner sets owner operator value", &[tidb_log::Field::string("ownerOp", op.to_string())]);
    Ok(!watching)
}

struct ClusterSchemaSync<S>
where
    S: StoreClient,
{
    opener: Arc<TikvStorage<S>>,
    catalog: Arc<InfoCache>,
    /// The node's schema validator, renewed by this reload like the reload
    /// thread's own passes renew it.
    schema_validator: Arc<SchemaValidator>,
    timeout: Duration,
    notifier: Option<Arc<EtcdClient>>,
    schema_version_syncer: Option<Arc<dyn tidb_schemaver::Syncer>>,
    owner_id: String,
}

struct SchedulerWorker {
    stop: Arc<AtomicBool>,
    stop_tx: Sender<()>,
    handle: JoinHandle<()>,
    _adding_job_watcher: Option<tidb_pd_client::EtcdWatcher>,
}

struct PersistedDdlScheduler<S>
where
    S: StoreClient,
{
    opener: Arc<TikvStorage<S>>,
    notifier: Option<Arc<EtcdClient>>,
    schema_sync: Arc<ClusterSchemaSync<S>>,
    wake: Arc<(Mutex<u64>, Condvar)>,
    server_state: Arc<dyn Syncer>,
    server_state_context: GoContext,
    min_job_id_refresher: Arc<MinJobIdRefresher>,
    owner: Mutex<Option<Arc<dyn tidb_owner::Manager>>>,
    worker: Mutex<Option<SchedulerWorker>>,
    /// The node's row-ID allocators: Go's internal INSERTs into `mysql.*`
    /// tables allocate from them.
    row_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
    /// Go `delRange`'s emulator, on a store without delete-range support.
    del_range: Arc<std::sync::OnceLock<crate::real_tikv_ddl::delete_range::DelRangeEmulator>>,
    /// Go `ddlJobDoneChMap`, shared by this node's submitting sessions.
    ddl_job_done_ch_map: Arc<crate::real_tikv_ddl::DdlJobDoneChMap>,
    /// Go `pkg/ddl/session.Pool`: the sessions the node hands DDL.
    session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    /// Go `jobCtx.store`'s region cache and PD client, bound once the node
    /// has its region store.
    region_store: Arc<std::sync::OnceLock<Arc<dyn tidb_kv::region_map::RegionStore>>>,
    /// Go `ddlCtx.autoidCli`, bound once the node has its AutoID service.
    auto_ids: Arc<std::sync::OnceLock<Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>>,
    /// Go `ddlCtx.startMode`.
    start_mode: std::sync::OnceLock<crate::StartMode>,
    /// Go `ddlCtx.schemaVersionManager`.
    schema_ver: Arc<crate::SchemaVersionManager>,
    /// Go `ownerListener.ddlExecutor`'s job submitter, which the owner's
    /// storage class interval recalculator submits through; bound before the
    /// node campaigns.
    submitter: std::sync::OnceLock<crate::job_submitter::JobSubmitter>,
}

impl<S> PersistedDdlScheduler<S>
where
    S: StoreClient,
{
    /// Go `executor.startMode`, which `ddl.Start` sets.
    pub(crate) fn start_mode(&self) -> crate::StartMode {
        self.start_mode.get().copied().unwrap_or(crate::StartMode::Normal)
    }

    fn notify(&self) {
        let (generation, condvar) = &*self.wake;
        let mut generation = generation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *generation = generation.wrapping_add(1);
        condvar.notify_all();
    }

    fn stop(&self) {
        let worker = self
            .worker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(worker) = worker {
            worker.stop.store(true, Ordering::Release);
            let _ = worker.stop_tx.send(());
            self.notify();
            let _ = worker.handle.join();
            // Go `jobScheduler.close`, once its worker pools are closed.
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterSchedulerClose", &mut ());
        }
    }

    fn run_loop(
        opener: Arc<TikvStorage<S>>,
        notifier: Option<Arc<EtcdClient>>,
        schema_sync: Arc<ClusterSchemaSync<S>>,
        wake: Arc<(Mutex<u64>, Condvar)>,
        server_state: Arc<dyn Syncer>,
        server_state_context: GoContext,
        min_job_id_refresher: Arc<MinJobIdRefresher>,
        owner: Arc<dyn tidb_owner::Manager>,
        stop: Arc<AtomicBool>,
        stopped: Receiver<()>,
        row_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
        del_range: Arc<
            std::sync::OnceLock<crate::real_tikv_ddl::delete_range::DelRangeEmulator>,
        >,
        ddl_job_done_ch_map: Arc<crate::real_tikv_ddl::DdlJobDoneChMap>,
        session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
        region_store: Arc<std::sync::OnceLock<Arc<dyn tidb_kv::region_map::RegionStore>>>,
        auto_ids: Arc<std::sync::OnceLock<Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>>,
        start_mode: crate::StartMode,
        schema_ver: Arc<crate::SchemaVersionManager>,
        submitter: Option<crate::job_submitter::JobSubmitter>,
    ) {
        must_reload_schemas(schema_sync.as_ref(), &stopped, SCHEDULER_LOOP_RETRY_INTERVAL);
        if stop.load(Ordering::Acquire) {
            return;
        }
        // Go `jobScheduler.start`: the storage class interval recalculator
        // runs once this owner has loaded the current schema snapshot
        // (`markStorageClassTransitionReady`). Unlike the transition poller,
        // recalculation only submits DDL jobs, so it runs in both kernels.
        let (recalc_ctx, recalc_cancel) = GoContext::with_cancel(&server_state_context);
        let recalculator = submitter.zip(schema_sync.info_cache()).map(|(submitter, info_cache)| {
            let mut recalculator = crate::storage_class_interval_recalc::StorageClassIntervalRecalculator::new(
                info_cache,
                submitter,
                Arc::clone(&ddl_job_done_ch_map),
                Arc::clone(&opener),
                server_state_context.clone(),
            );
            let recalc_ctx = recalc_ctx.clone();
            tidb_goruntime::go::Builder::new()
                .name("ddl-storage-class-interval-recalc".to_owned())
                .stack_size(tidb_worker_stack::WORKER_STACK_BYTES)
                .spawn(move || recalculator.run(&recalc_ctx))
                .expect("spawning the storage class interval recalculator")
        });
        let check_state = |need_update| {
            check_and_update_cluster_state(server_state.as_ref(), &server_state_context, owner.as_ref(), need_update)
        };
        // Go `scheduleLoop`: a round whose first read fails starts again
        // after `retryInterval`.
        let mut need_update_state = loop {
            match check_state(true) {
                Ok(need_update) => break need_update,
                Err(error) => {
                    tidb_ddl_logutil::ddl_logger().warn("scheduleLoop failed, retrying", &[zap_error(error)]);
                    if stopped.recv_timeout(Duration::from_secs(3)) != Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) {
                        tidb_ddl_logutil::ddl_logger().info("scheduleLoop quit due to context done", &[]);
                        break true;
                    }
                }
            }
        };
        // Go `jobScheduler.runningJobs` and its worker pools: each job runs
        // on a worker of its own, beside jobs on other schema objects.
        let running_jobs = Arc::new(crate::ddl_running_jobs::RunningJobs::new());
        // Go `jobScheduler.seqAllocator`: a new scheduler, so a new count, on
        // every owner term.
        let seq_allocator: Arc<AtomicU64> = Arc::default();
        let unsynced_jobs = Arc::new(crate::ddl_job_scheduler::UnSyncedJobTracker::new());
        let reorg_cnt = (std::thread::available_parallelism().map_or(1, |n| n.get()) / 4)
            .clamp(1, REORG_WORKER_CNT);
        let reorg_worker_pool = WorkerPool::new(reorg_cnt);
        let general_ddl_worker_pool = WorkerPool::new(GENERAL_WORKER_CNT);
        let mut job_workers: Vec<tidb_goruntime::proc::JoinHandle<()>> = Vec::new();
        // Go `schedule`: the scheduler's one session of `s.sessPool`.
        let mut se: Option<(Arc<tidb_ddl_session::DynPool>, Arc<dyn tidb_ddl_session::SessionContext>)> =
            None;
        let trace_ctx = tidb_traceevent::recorded_context(&tikv_client::trace::TraceContext::new());
        let mut schedule = || while !stop.load(Ordering::Acquire) {
            // The wake generation is read BEFORE the jobs are loaded: a job
            // submitted while this pass runs bumps it, and the wait below then
            // returns at once instead of sleeping a whole interval with the
            // job queued (Go's buffered `ddlJobCh` keeps that notification).
            let mut observed = {
                let (generation, _) = &*wake;
                *generation
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            };
            job_workers.retain(|worker| !worker.is_finished());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/ownerResignAfterDispatchLoopCheck", |_| {
                if tidb_ddl_ingest::backend_mgr::RESIGN_OWNER_FOR_TEST.load(Ordering::SeqCst) {
                    if let Err(error) = owner.resign_owner(&tidb_owner::Context::background()) {
                        tidb_ddl_logutil::ddl_logger().info("resign meet error", &[zap_error(error)]);
                    }
                    tidb_ddl_ingest::backend_mgr::RESIGN_OWNER_FOR_TEST.store(false, Ordering::SeqCst);
                }
            });
            // Go `jobScheduler.schedule`, immediately before loadAndDeliverJobs.
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", &mut ());
            // Go `loadAndDeliverJobs`: nothing is loaded while both pools
            // are exhausted.
            reorg_worker_pool.resize(
                usize::try_from(tidb_vardef::DDL_REORG_TASK_CONCURRENCY_LIMIT.load(Ordering::SeqCst)).unwrap_or(0),
            );
            let exhausted = reorg_worker_pool.available() == 0
                && general_ddl_worker_pool.available() == 0;
            if se.is_none() {
                if let Some(pool) = session_pool.sess_pool() {
                    match pool.get() {
                        Ok(sess_ctx) => se = Some((pool, sess_ctx)),
                        Err(error) => tidb_ddl_logutil::sample_logger()
                            .warn("load and deliver jobs failed", &[zap_error(error)]),
                    }
                }
            }
            let min_job_id = min_job_id_refresher.get_curr_min_job_id();
            let loaded = if exhausted {
                Ok(Vec::new())
            } else {
                match &se {
                    Some((_, sess_ctx)) => tikv_client::trace::with_trace_context_blocking(trace_ctx.clone(), || {
                        load_ddl_jobs(
                            &tidb_ddl_session::Session::new(Arc::clone(sess_ctx)),
                            min_job_id,
                            &running_jobs.all_ids(),
                        )
                    }),
                    None => Err(crate::real_tikv_ddl::ClusterDdlError::NotCommitted(
                        "the DDL session pool has no sessions".to_owned(),
                    )),
                }
            };
            match loaded {
                Ok(jobs) => {
                    for (reorg_job, job_w) in jobs {
                        let job = job_w.job.as_ref().expect("loaded job").read().clone();
                        tidb_intest::assert_with_message(
                            job.version > tidb_model::JobVersion::default(),
                            "job version should be greater than 0",
                        );
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        let target_pool = if reorg_job {
                            &reorg_worker_pool
                        } else {
                            &general_ddl_worker_pool
                        };
                        let involving = job.get_involving_schema_info().snapshot();
                        if target_pool.available() == 0 {
                            running_jobs.add_pending(&involving);
                            continue;
                        }
                        // Go `processJobDuringUpgrade`; its error ends the
                        // round.
                        match process_job_during_upgrade(
                            server_state.as_ref(),
                            session_pool.as_ref(),
                            &job,
                        ) {
                            Ok(true) => {}
                            Ok(false) => {
                                running_jobs.add_pending(&involving);
                                continue;
                            }
                            Err(error) => {
                                tidb_ddl_logutil::sample_logger()
                                    .warn("load and deliver jobs failed", &[zap_error(error)]);
                                break;
                            }
                        }
                        if !running_jobs.check_runnable(job.id, &involving) {
                            running_jobs.add_pending(&involving);
                            continue;
                        }
                        target_pool.get();
                        // Go `deliveryJob`.
                        trace_delivery_job(&trace_ctx, &job);
                        running_jobs.add_running(job.id, &involving);
                        let running_count = tidb_metrics::ddl::DDL_RUNNING_JOB_COUNT
                            .with_label_values(&[if reorg_job { "reorg" } else { "general" }]);
                        running_count.inc();
                        let job_id = job.id;
                        // A job runs backfill and ingest, whose TiKV import client still blocks
                        // on tokio: an OS thread until those clients run on goroutines.
                        let worker = tidb_goruntime::proc::spawn_thread(std::thread::Builder::new()
                            .name("ddl-job-worker".to_owned())
                            .stack_size(tidb_worker_stack::WORKER_STACK_BYTES), {
                            let opener = Arc::clone(&opener);
                            let notifier = notifier.clone();
                            let schema_sync = Arc::clone(&schema_sync);
                            let wake = Arc::clone(&wake);
                            let stop = Arc::clone(&stop);
                            let owner = Arc::clone(&owner);
                            let row_ids = Arc::clone(&row_ids);
                            let del_range = Arc::clone(&del_range);
                            let ddl_job_done_ch_map = Arc::clone(&ddl_job_done_ch_map);
                            let session_pool = Arc::clone(&session_pool);
                            let region_store = region_store.get().cloned();
                            let auto_ids = auto_ids.get().cloned();
                            let running_jobs = Arc::clone(&running_jobs);
                            let schema_ver = Arc::clone(&schema_ver);
                            let seq_allocator = Arc::clone(&seq_allocator);
                            let unsynced_jobs = Arc::clone(&unsynced_jobs);
                            let pool = Arc::clone(target_pool);
                            let job_desc = job.to_string();
                            let running_count = running_count.clone();
                            move || {
                                let start = std::time::Instant::now();
                                let notifier_ref = notifier.as_ref().map(|client| {
                                    Arc::as_ref(client) as &dyn SchemaVersionNotifier
                                });
                                let check_owner = || {
                                    if stop.load(Ordering::Acquire) || !is_owner(owner.as_ref()) {
                                        Err("DDL worker stopped or ownership lost".to_owned())
                                    } else {
                                        Ok(())
                                    }
                                };
                                let backfiller =
                                    KvTableIndexBackfiller::new(&row_ids, &session_pool, &schema_ver)
                                        .with_seq_allocator(seq_allocator)
                                        .with_unsynced_jobs(unsynced_jobs)
                                        .with_region_store(region_store)
                                        .with_auto_ids(auto_ids)
                                        .with_start_mode(start_mode)
                                        .with_owner(Arc::clone(&owner), Arc::clone(&stop));
                                // Go `getJobRunCtx`: the job context carries
                                // the submitter's done signal, when this node
                                // has one.
                                let job_done = ddl_job_done_ch_map.load(job_id);
                                let finished = match run_persisted_ddl_job(
                                    Arc::clone(&opener),
                                    job_w,
                                    job_done.as_deref(),
                                    notifier_ref,
                                    &backfiller,
                                    schema_sync.as_ref(),
                                    &check_owner,
                                    &|delay| wait_ddl_retry_until_stopped(&stop, delay),
                                ) {
                                    Ok(PersistedDdlJobOutcome::Finished) => {
                                        // Go `addDelRangeJob` wakes the
                                        // emulator.
                                        if let Some(emulator) = del_range.get() {
                                            emulator.notify();
                                        }
                                        true
                                    }
                                    Ok(PersistedDdlJobOutcome::Paused | PersistedDdlJobOutcome::Rescheduled) => false,
                                    Err(error) => {
                                        tidb_ddl_logutil::ddl_logger().info(
                                            "transit one job step and wait sync failed",
                                            &[
                                                zap_error(error),
                                                tidb_log::Field::new(
                                                    "job",
                                                    tidb_log::Value::Str(job_desc),
                                                ),
                                            ],
                                        );
                                        false
                                    }
                                };
                                // An unfinished job keeps its objects pending
                                // so this round starts nothing else on them.
                                running_jobs.finish_or_pend_job(job_id, &involving, !finished);
                                // Go `asyncNotify(s.ddlJobNotifyCh)`.
                                let (generation, condvar) = &*wake;
                                let mut generation = generation
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                *generation = generation.wrapping_add(1);
                                condvar.notify_all();
                                drop(generation);
                                running_count.dec();
                                pool.put();
                                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterDDLWorkerReturned", &mut { reorg_job });
                                tidb_metrics::ddl::observe_ddl_worker_operation("run_job", "*", "*", start);
                            }
                        });
                        match worker {
                            Ok(worker) => job_workers.push(worker),
                            Err(error) => {
                                running_jobs.finish_or_pend_job(
                                    job_id,
                                    &job.get_involving_schema_info().snapshot(),
                                    true,
                                );
                                running_count.dec();
                                target_pool.put();
                                tidb_ddl_logutil::ddl_logger()
                                    .warn("spawning a DDL job worker failed", &[zap_error(error)]);
                            }
                        }
                        if reorg_worker_pool.available() == 0
                            && general_ddl_worker_pool.available() == 0
                        {
                            break;
                        }
                    }
                }
                Err(error) => tidb_ddl_logutil::sample_logger()
                    .warn("load and deliver jobs failed", &[zap_error(error)]),
            }
            // Go `defer s.runningJobs.resetAllPending()`.
            running_jobs.reset_all_pending();
            tidb_traceevent::discard_or_flush_client(&trace_ctx);

            loop {
                let (generation, condvar) = &*wake;
                let guard = generation
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let (guard, _) = condvar
                    .wait_timeout_while(guard, dispatch_loop_waiting_duration(), |generation| {
                        !stop.load(Ordering::Acquire) && *generation == observed
                    })
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                observed = *guard;
                drop(guard);
                if stop.load(Ordering::Acquire) {
                    break;
                }
                // A failed read loads no jobs. Its watch event may be consumed
                // already, so the next wake reads the state again.
                let checked = check_state(need_update_state);
                need_update_state = checked.clone().unwrap_or(true);
                if checked.is_ok() {
                    break;
                }
            }
        };
        // Go `s.wg.RunWithLog(s.scheduleLoop)`: a panic ends the loop alone;
        // the rest runs until `close`.
        tidb_logutil::run_with_log(|| {
            schedule();
            tidb_ddl_logutil::ddl_logger().info("scheduleLoop quit due to context canceled", &[]);
        });
        if !stop.load(Ordering::Acquire) {
            let _ = stopped.recv();
        }
        if let Some((pool, sess_ctx)) = se {
            pool.put(sess_ctx);
        }
        // Go `jobScheduler.close`: `s.cancel(...)` and `s.wg.Wait()` for the
        // job workers and the recalculator.
        recalc_cancel.cancel();
        for worker in job_workers {
            let _ = worker.join();
        }
        if let Some(recalculator) = recalculator {
            let _ = recalculator.join();
        }
    }
}

impl<S> tidb_owner::Listener for PersistedDdlScheduler<S>
where
    S: StoreClient,
{
    fn on_become_owner(&self) {
        let mut worker = self
            .worker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if worker.is_some() {
            return;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_tx, stopped) = unbounded();
        let adding_job_watcher = self.notifier.as_ref().and_then(|etcd| {
            let wake = Arc::clone(&self.wake);
            match etcd.watch_key(ADDING_DDL_JOB_NOTIFY_KEY, 0, move |_| {
                let (generation, condvar) = &*wake;
                let mut generation = generation
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *generation = generation.wrapping_add(1);
                condvar.notify_all();
            }) {
                Ok(watcher) => Some(watcher),
                Err(error) => {
                    // Not log content: Go's etcd watch cannot fail to start,
                    // so this degraded state has no Go line; kept on stderr.
                    eprintln!(
                        "{{\"level\":\"warning\",\"event\":\"ddl_job_notify_watch_failed\",\"error\":{}}}",
                        serde_json::to_string(&error.to_string())
                            .unwrap_or_else(|_| "\"unprintable\"".to_owned())
                    );
                    None
                }
            }
        });
        // The scheduler runs a job's whole course on this thread -- the
        // meta transaction's commit through client-rust's `block_on`, the
        // backfill's scans and evaluation -- the work a SQL worker does, on
        // the SQL worker's reserved stack. The default 2 MB overflowed in a
        // debug build when a job's commit had to resolve a leftover lock
        // (client-rust's `ResolveLock` retry chain on top of the commit
        // future): `ddl/constraint`, `ddl/bdr_mode` and `infoschema/tables`
        // aborted the whole-corpus replay over the embedded store.
        let handle = tidb_goruntime::go::Builder::new()
            .name("ddl-job-scheduler".to_owned())
            .stack_size(tidb_worker_stack::WORKER_STACK_BYTES)
            .spawn({
                let opener = Arc::clone(&self.opener);
                let notifier = self.notifier.clone();
                let schema_sync = Arc::clone(&self.schema_sync);
                let wake = Arc::clone(&self.wake);
                let stop = Arc::clone(&stop);
                let server_state = Arc::clone(&self.server_state);
                let server_state_context = self.server_state_context.clone();
                let min_job_id_refresher = Arc::clone(&self.min_job_id_refresher);
                let row_ids = Arc::clone(&self.row_ids);
                let del_range = Arc::clone(&self.del_range);
                let ddl_job_done_ch_map = Arc::clone(&self.ddl_job_done_ch_map);
                let session_pool = Arc::clone(&self.session_pool);
                let region_store = Arc::clone(&self.region_store);
                let auto_ids = Arc::clone(&self.auto_ids);
                let start_mode = self.start_mode();
                let schema_ver = Arc::clone(&self.schema_ver);
                let submitter = self.submitter.get().cloned();
                let owner = self
                    .owner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .as_ref()
                    .cloned()
                    .expect("DDL owner is bound before campaigning");
                move || {
                    Self::run_loop(
                        opener,
                        notifier,
                        schema_sync,
                        wake,
                        server_state,
                        server_state_context,
                        min_job_id_refresher,
                        owner,
                        stop,
                        stopped,
                        row_ids,
                        del_range,
                        ddl_job_done_ch_map,
                        session_pool,
                        region_store,
                        auto_ids,
                        start_mode,
                        schema_ver,
                        submitter,
                    )
                }
            })
            .expect("spawning the DDL owner scheduler");
        *worker = Some(SchedulerWorker {
            stop,
            stop_tx,
            handle,
            _adding_job_watcher: adding_job_watcher,
        });
    }

    fn on_retire_owner(&self) {
        self.stop();
    }
}

/// The production catalog writer: the optimistic 2PC over the node's one
/// process authority, followed by an inline reload of the node's own catalog.
pub struct RealClusterDdl<S = tikv_client::PdRpcClient>
where
    S: StoreClient,
{
    opener: Arc<TikvStorage<S>>,
    timeout: Duration,
    auto_ids: Option<Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>,
    /// The etcd client this node announces its catalog changes through, so
    /// peers' watches fire promptly. `None` leaves them to their lease tick;
    /// a failed announcement is a warning, never a failed DDL.
    notifier: Option<Arc<EtcdClient>>,
    schema_sync: Arc<ClusterSchemaSync<S>>,
    scheduler: Arc<PersistedDdlScheduler<S>>,
    owner: Arc<dyn tidb_owner::Manager>,
    /// Whether `owner` is the process's owner manager (Go
    /// `getOwnerManager`), whose session outlives this DDL.
    owner_is_global: bool,
    server_info: Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
    server_state: Arc<dyn Syncer>,
    /// Go `ddl.cancel` of the context the state syncer runs under.
    server_state_cancel: tidb_gocontext::CancelFunc,
    /// Go `d.ctx` (`executor.ctx`): cancelled by `ddl.close`, which ends a
    /// statement still waiting for its job (`DoDDLJobWrapper`).
    ctx: GoContext,
    min_job_id_refresher: Arc<MinJobIdRefresher>,
    /// Go `ddl.Start`'s `minJobIDRefresher.Start`.
    min_job_id_worker: Mutex<Option<(Sender<()>, JoinHandle<()>)>>,
    /// Go `ddl.Start`'s `CleanUpTempDirLoop`, while the ingest environment
    /// is initialized.
    clean_up_temp_dir_loop: Mutex<Option<(Sender<()>, JoinHandle<()>)>>,
    /// Go `startCleanDeadTableLock`'s goroutine, which ends with the DDL's
    /// context.
    clean_dead_table_lock_loop: Mutex<Option<JoinHandle<()>>>,
    /// Go `detectAndUpdateJobVersion`'s background re-detection, while some
    /// peer is still older than job version 2 / global index V1.
    job_version_detector: Mutex<Option<(Sender<()>, JoinHandle<()>)>>,
    /// Go `JobSubmitter`: every job this node's sessions submit.
    submitter: crate::job_submitter::JobSubmitter,
    /// Go `enableTiFlashPoll`: whether `PollTiFlashRoutine` polls.
    enable_tiflash_poll: AtomicBool,
}

/// Go `ddl.EnableDDL` and `ddl.DisableDDL` over the DDL's owner manager; a
/// DDL that is gone switches nothing.
fn ddl_switch(
    owner: &Arc<dyn tidb_owner::Manager>,
    server_info: Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
) -> tidb_variable::domain_slots::OwnerSwitch {
    let owner = Arc::downgrade(owner);
    Arc::new(move |enable| {
        let Some(owner) = owner.upgrade() else {
            return Ok(());
        };
        if enable {
            return owner.campaign_owner(&[]).map_err(tidb_terror::MysqlError::unknown);
        }
        if owner.is_owner() {
            // If there is only one node, we should NOT disable ddl.
            let servers = server_info.get_all_server_info().map_err(|error| {
                tidb_ddl_logutil::ddl_logger()
                    .error("error when GetAllServerInfo", &[tidb_logutil::zap_error(&error)]);
                tidb_terror::MysqlError::unknown(error)
            })?;
            if servers.len() <= 1 {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_DDL_SETTING.gen_with_stack_by_args(&[
                        "disabling".into(),
                        "can not disable ddl owner when it is the only one tidb instance".into(),
                    ]),
                ));
            }
        }
        // disable campaign by interrupting campaignLoop
        owner.campaign_cancel();
        Ok(())
    })
}

impl<S> RealClusterDdl<S>
where
    S: StoreClient,
{
    /// Go `newDelRangeManager` for a store without delete-range support
    /// (`SupportDeleteRange` false, the embedded store): the owner works off
    /// `mysql.gc_delete_range` itself.
    pub fn new_del_range_manager(&self) -> Result<(), String> {
        let emulator = crate::real_tikv_ddl::delete_range::start_del_range_emulator(
            Arc::clone(&self.opener),
            Arc::clone(&self.scheduler.session_pool),
        )?;
        let _ = self.scheduler.del_range.set(emulator);
        Ok(())
    }

    /// DDL rebases use the process AutoID service rather than stale IID metadata.
    pub fn with_auto_ids(mut self, client: Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>) -> Self {
        let _ = self.scheduler.auto_ids.set(Arc::clone(&client));
        self.auto_ids = Some(client);
        self
    }

    /// Go `jobCtx.store`'s region cache and PD client, which job steps read
    /// (`checkPartitionReplica`).
    #[must_use]
    pub fn with_region_store(self, store: Arc<dyn tidb_kv::region_map::RegionStore>) -> Self {
        let _ = self.scheduler.region_store.set(store);
        self
    }

    /// Go `newDDL`: the DDL of an already-connected store and the catalog slot
    /// the reload thread publishes into, which does nothing before
    /// [`Self::start`]. Go's domain owns one `MinJobIDRefresher`; both the
    /// scheduler and `refreshMDLCheckTableInfo` read that same monotonic lower
    /// bound.
    pub fn new(
        opener: TikvStorage<S>,
        catalog: Arc<InfoCache>,
        timeout: Duration,
        notifier: Option<Arc<EtcdClient>>,
        server_info: Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
        schema_version_syncer: Option<Arc<dyn tidb_schemaver::Syncer>>,
        schema_validator: Arc<SchemaValidator>,
        min_job_id_refresher: Arc<MinJobIdRefresher>,
        session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
        row_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
    ) -> Self {
        // Go Loader keeps the allocator requirement for every load caller.
        catalog.set_row_ids(Arc::clone(&row_ids));
        // Go `newDDL`: with etcd, the DDL campaigns through the process's
        // owner manager (`getOwnerManager`) and takes its ID.
        let global_owner = notifier
            .as_ref()
            .and_then(|_| crate::owner_mgr::get_owner_manager(opener.store().get_keyspace()));
        let owner_id = global_owner.as_ref().map_or_else(
            || server_info.get_local_server_info().static_info.id,
            |manager| manager.id().to_owned(),
        );
        let opener = Arc::new(opener);
        let (server_state_context, server_state_cancel) = GoContext::with_cancel(&GoContext::background());
        let server_state: Arc<dyn Syncer> = match notifier.as_ref() {
            Some(etcd) => Arc::new(EtcdSyncer::new(
                Arc::clone(etcd),
                tidb_ddl_serverstate::SERVER_GLOBAL_STATE,
            )),
            None => Arc::new(MemSyncer::new()),
        };
        let schema_sync = Arc::new(ClusterSchemaSync {
            opener: Arc::clone(&opener),
            catalog: Arc::clone(&catalog),
            schema_validator,
            timeout,
            notifier: notifier.clone(),
            schema_version_syncer,
            owner_id: owner_id.clone(),
        });
        let scheduler = Arc::new(PersistedDdlScheduler {
            opener: Arc::clone(&opener),
            notifier: notifier.clone(),
            schema_sync: Arc::clone(&schema_sync),
            wake: Arc::new((Mutex::new(0), Condvar::new())),
            server_state: Arc::clone(&server_state),
            server_state_context: server_state_context.clone(),
            min_job_id_refresher: Arc::clone(&min_job_id_refresher),
            owner: Mutex::new(None),
            worker: Mutex::new(None),
            row_ids,
            del_range: Arc::new(std::sync::OnceLock::new()),
            ddl_job_done_ch_map: Arc::default(),
            session_pool,
            region_store: Arc::default(),
            auto_ids: Arc::default(),
            start_mode: std::sync::OnceLock::new(),
            schema_ver: Arc::new(crate::SchemaVersionManager::new(Arc::new(
                tidb_store_driver_txn::meta_txn::MetaStore::new(Arc::clone(&opener), timeout),
            ))),
            submitter: std::sync::OnceLock::new(),
        });
        let submitter = crate::job_submitter::JobSubmitter::start(
            Arc::clone(&scheduler.opener),
            Arc::clone(&scheduler.session_pool),
            timeout,
            Arc::clone(&scheduler.ddl_job_done_ch_map),
            Arc::clone(&scheduler.server_state),
        );
        let _ = scheduler.submitter.set(submitter.clone());
        let owner: Arc<dyn tidb_owner::Manager> = match (global_owner.as_ref(), notifier.as_ref()) {
            (Some(manager), _) => manager.owner_manager(),
            (None, Some(etcd)) => Arc::new(tidb_owner::OwnerManager::new(
                tidb_owner::Context::background(),
                Arc::clone(etcd) as Arc<dyn tidb_owner::OwnerStore>,
                "ddl",
                owner_id.clone(),
                DDL_OWNER_KEY,
            )),
            (None, None) => Arc::new(local_ddl_owner(owner_id, opener.authority_id())),
        };
        *scheduler
            .owner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&owner));
        // The PD journal cutover checks a label rule's ranges against the
        // catalog's tables, read from a fresh snapshot.
        let journal_catalog: tidb_ddl_pdjournal::owner::CatalogTables = {
            let opener = Arc::clone(&opener);
            Arc::new(move |db: &str| {
                let mut txn = opener.begin().map_err(|error| error.to_string())?;
                let mut snapshot = tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot::new(&mut *txn, timeout);
                crate::real_tikv_ddl::pd_baseline::catalog_tables(&mut snapshot, db)
            })
        };
        owner.set_listener(tidb_ddl_pdjournal::owner::with_scheduler(Arc::new(tidb_store_driver_txn::meta_txn::MetaStore::new(Arc::clone(&opener), timeout)), { let pool = Arc::clone(&scheduler.session_pool); Arc::new(move || pool.info_syncer()) }, journal_catalog, &owner, scheduler.clone()));
        crate::real_tikv_ddl::add_index_reorg::dist::register_backfill_task(Arc::new(
            crate::real_tikv_ddl::add_index_reorg::dist::BackfillDdl {
                opener:opener.clone(),timeout,etcd:notifier.clone(),
                task_region_store:None,
                backfiller:Arc::new({let scheduler=Arc::downgrade(&scheduler);move |region_store| {
                    let scheduler=scheduler.upgrade().expect("DDL owns backfill task factories");
                    Arc::new(KvTableIndexBackfiller::new(&scheduler.row_ids,&scheduler.session_pool,&scheduler.schema_ver)
                        .with_start_mode(scheduler.start_mode()).with_region_store(region_store.or_else(||scheduler.region_store.get().cloned()))
                        .with_auto_ids(scheduler.auto_ids.get().cloned())) as Arc<dyn IndexBackfiller>
                }}),
            }
        ));
        if !tidb_keyspace::is_multi_keyspace_mode() {
            tidb_variable::domain_slots::set_ddl_switch(ddl_switch(&owner, Arc::clone(&server_info)));
        }
        Self {
            auto_ids: None,
            opener,
            timeout,
            notifier,
            schema_sync,
            submitter,
            scheduler,
            owner,
            owner_is_global: global_owner.is_some(),
            server_state,
            server_state_cancel,
            ctx: server_state_context.clone(),
            min_job_id_refresher,
            min_job_id_worker: Mutex::default(),
            clean_up_temp_dir_loop: Mutex::default(),
            clean_dead_table_lock_loop: Mutex::default(),
            job_version_detector: Mutex::default(),
            enable_tiflash_poll: AtomicBool::new(true),
            server_info,
        }
    }

    /// Go `ddl.Start`, once the session pool has sessions. `campaign_owner` is
    /// `Instance.TiDBEnableDDL` (`--run-ddl`): a node with it off submits its
    /// DDL to whichever node owns the cluster's queue.
    pub fn start(&self, mut start_mode: crate::StartMode, campaign_owner: bool) -> Result<(), String> {
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeDDLStart", &mut start_mode);
        let put = |slot: &Mutex<_>, worker| *slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = worker;
        // On the classic kernel, settle the job version and the global index
        // V1 key format before any job is submitted.
        if tidb_config_kerneltype::is_classic() {
            put(&self.job_version_detector, detect_and_update_classic_compatibility(
                self.notifier.is_some(),
                &self.server_info,
                Arc::new(tidb_store_driver_txn::meta_txn::MetaStore::new(Arc::clone(&self.opener), self.timeout)),
            ));
        }
        // An upgrading node runs the upgrade's DDL itself.
        if start_mode == crate::StartMode::Upgrade {
            if !campaign_owner {
                return Err("DDL must be enabled when upgrading".to_owned());
            }
            tidb_ddl_logutil::ddl_logger().info("DDL is in upgrade mode, force to be owner", &[]);
            self.owner.force_to_be_owner(&tidb_owner::Context::background())?;
        }
        tidb_ddl_logutil::ddl_logger().info(
            "start DDL",
            &[
                tidb_log::Field::string("ID", self.owner.id()),
                tidb_log::Field::new("runWorker", tidb_log::Value::Bool(campaign_owner)),
                tidb_log::Field::string("jobVersion", tidb_model::get_job_ver_in_use().to_string()),
                tidb_log::Field::string("startMode", start_mode.as_str()),
            ],
        );
        let mut executor_start_mode = start_mode;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockBRStartMode", |_| {
            executor_start_mode = crate::StartMode::Br;
        });
        let _ = self.scheduler.start_mode.set(executor_start_mode);

        // Go `MinJobIDRefresher.refresh`: `sysTblMgr.GetMinJobID` on a
        // session of `ddl.sessPool`.
        let (stop, stopped) = unbounded();
        let refresher = Arc::clone(&self.min_job_id_refresher);
        let session_pool = Arc::clone(&self.scheduler.session_pool);
        let worker = tidb_worker_stack::sql_worker_thread("ddl-min-job-id-refresher")
            .spawn(move || {
                refresher.start(&stopped, |previous| match session_pool.sess_pool() {
                    Some(pool) => tidb_ddl_systable::Manager::get_min_job_id(
                        &tidb_ddl_systable::SystemTableManager::new(pool),
                        previous,
                    )
                    .map_err(|error| error.to_string()),
                    None => Err("the DDL session pool has no sessions".to_owned()),
                });
            })
            .map_err(|error| error.to_string())?;
        put(&self.min_job_id_worker, Some((stop, worker)));

        tidb_ddl_logutil::ddl_logger().info(
            "start delRangeManager OK",
            &[tidb_log::Field::new("is a emulator", tidb_log::Value::Bool(self.scheduler.del_range.get().is_some()))],
        );
        self.server_state.init(&self.ctx).map_err(|error| {
            let error = error.to_string();
            tidb_ddl_logutil::ddl_logger().warn("start DDL init state syncer failed", &[zap_error(&error)]);
            error
        })?;
        if let Some(etcd) = self.notifier.as_ref().filter(|_| tidb_config::config_tree::config::table_lock_enabled()) {
            let cleaner =
                dead_table_lock_cleaner(&self.scheduler, self.submitter.clone(), Arc::clone(&self.schema_sync.catalog));
            let (owner, etcd) = (Arc::clone(&self.owner), Arc::clone(etcd));
            let worker = tidb_worker_stack::sql_worker_thread("ddl-clean-dead-table-lock")
                .spawn(tidb_util::misc::recovered("ddl", "startCleanDeadTableLock", move || cleaner.run(owner.as_ref(), &etcd)))
                .map_err(|error| error.to_string())?;
            *self.clean_dead_table_lock_loop.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(worker);
        }
        if campaign_owner {
            self.owner.campaign_owner(&[])?;
        }
        tidb_metrics::ddl::DDL_COUNTER.with_label_values(&["create_ddl_instance"]).inc();
        put(&self.clean_up_temp_dir_loop, init_ingest_env(&self.scheduler.session_pool));
        Ok(())
    }

    /// Test support: one round of Go `startCleanDeadTableLock` when only
    /// `alive_servers` are alive.
    pub fn clean_dead_table_lock_for_test(&self, alive_servers: &std::collections::HashSet<String>) {
        dead_table_lock_cleaner(&self.scheduler, self.submitter.clone(), Arc::clone(&self.schema_sync.catalog))
            .clean(alive_servers);
    }

    /// Go `EnableTiFlashPoll`.
    pub fn enable_tiflash_poll(&self) {
        self.enable_tiflash_poll.store(true, Ordering::SeqCst);
    }

    /// Go `DisableTiFlashPoll`.
    pub fn disable_tiflash_poll(&self) {
        self.enable_tiflash_poll.store(false, Ordering::SeqCst);
    }

    fn reload_catalog(&self) -> Result<(), String> {
        self.schema_sync.reload_catalog()
    }

    /// Runs one reload pass inline, on the statement's own thread.
    ///
    /// Go's DDL owner PUTs the new version to etcd so every *other* node's
    /// watch fires; this node is the one that just wrote the change, so it
    /// needs no notification -- it reloads at once instead of waiting up to
    /// `lease/2` for the reload thread's tick. Both publishers replace the
    /// catalog whole in the same slot, so neither can observe the other
    /// half-applied.
    ///
    /// A failed reload is not a failed DDL: the change is committed in the
    /// cluster, and the lease tick will pick it up. Reporting the statement as
    /// failed would be a lie about what the cluster now holds, so the failure
    /// is dropped and the statement stands. Go has no such inline reload and
    /// so no log line for it.
    fn refresh_catalog(&self) {
        let _ = self.reload_catalog();
    }

    fn notify_new_job_submitted(&self) {
        if self.owner.is_owner() {
            self.scheduler.notify();
            return;
        }
        let Some(etcd) = self.notifier.as_ref() else {
            return;
        };
        if let Err(error) = etcd.put(ADDING_DDL_JOB_NOTIFY_KEY, b"0") {
            tidb_ddl_logutil::ddl_logger()
                .info("notify new DDL job failed", &[zap_error(error)]);
        }
    }

    /// Go `DoDDLJobWrapper`'s wait: the done signal the scheduler closes
    /// once the job is done and its reorg handles are cleaned, or the check
    /// ticker (`getJobCheckInterval`, capped by ten leases), then the job's
    /// history. The signal is dropped when the wait ends (`delJobDoneCh`).
    /// Go `executor.DoDDLJobWrapper`: the job handed to the submit loop
    /// (`deliverJobTask`, whose result is the inserted job's id), then
    /// waited for in the history.
    fn deliver_job_and_wait(
        &self,
        job_context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
        spec: tidb_ddl_jobsubmit::JobSpec,
    ) -> Result<ClusterDdlReport, MysqlError> {
        if let Some(trace_info) = spec.job.trace_info.as_ref().filter(|_| tidb_traceevent::is_enabled(TraceCategory::DDL_JOB)) {
            let trace_info = trace_info.read();
            tidb_traceevent::trace_client_event(
                &tikv_client::trace::current_trace_context(),
                TraceCategory::DDL_JOB,
                "ddlDelieverJobTask",
                vec![
                    tidb_log::Field::new("ConnID", tidb_log::Value::U64(trace_info.connection_id)),
                    tidb_log::Field::new(
                        "SessionAlias",
                        tidb_log::Value::Str(trace_info.session_alias.to_utf8_lossy_go().to_string()),
                    ),
                ],
            );
        }
        let twice = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockParallelSameDDLJobTwice")
            .is_some_and(|val| val.bool())
            .then(|| spec.clone());
        let query = spec.job.query.to_utf8_lossy_go().to_string();
        let mut submitted = self
            .submitter
            .delivery_job(spec)
            .map_err(cluster_ddl_error)?;
        // Go: "The same job will be put to the DDL queue twice"; the second
        // job's result is the statement's.
        if let Some(spec) = twice {
            submitted = self.submitter.delivery_job(spec).map_err(cluster_ddl_error)?;
        }
        let mut fields = match &submitted.job {
            Some(job) => vec![tidb_log::Field::string("job", job.clone())],
            None => vec![tidb_log::Field::new("job_id", tidb_log::Value::I64(submitted.job_id))],
        };
        fields.push(tidb_log::Field::string("query", query));
        if submitted.job.is_none() {
            fields.push(tidb_log::Field::string("merged", "true"));
        }
        tidb_ddl_logutil::ddl_logger().info("DDL job submitted", &fields);
        self.notify_new_job_submitted();
        let mut report =
            self.wait_persisted_job(job_context, submitted.job_id, submitted.action)?;
        // A merged CREATE TABLE created this statement's table under the id
        // its submission assigned.
        if let (Some(table_id), ClusterDdlReport::Applied { created_id, .. }) =
            (submitted.merged_table_id, &mut report)
        {
            *created_id = Some(table_id);
        }
        self.refresh_catalog();
        Ok(report)
    }

    fn wait_persisted_job(
        &self,
        job_context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
        ddl_job_id: i64,
        action: tidb_model::ActionType,
    ) -> Result<ClusterDdlReport, MysqlError> {
        // Go `DoDDLJobWrapper`: once the job is queued the session's
        // `StmtCtx.IsDDLJobInQueue` is set, so the min-start-TS reporter
        // ignores the waiting session; `DDLExec.Next` clears it when the
        // statement ends, after `toErr` read it.
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", &mut ());
        job_context.set_ddl_job_in_queue(true);
        let result = self.wait_persisted_job_done(job_context, ddl_job_id, action);
        self.scheduler.ddl_job_done_ch_map.delete(ddl_job_id);
        result
    }

    /// The cancel Go `DoDDLJobWrapper` sends for a killed statement's job.
    /// Whether it is to be tried again.
    fn cancel_killed_job(&self, ddl_job_id: i64) -> bool {
        use crate::job_control::{cancel_job_by_system, JobCommandError};
        let error_field =
            |error: String| [tidb_log::Field::new("error", tidb_log::Value::Str(error))];
        let sess = match self.scheduler.session_pool.open_sql_session() {
            Ok(sess) => sess,
            Err(error) => {
                tidb_ddl_logutil::ddl_logger()
                    .error("get session failed, check again", &error_field(error.to_string()));
                return true;
            }
        };
        match cancel_job_by_system(&sess, ddl_job_id) {
            Ok(()) => false,
            Err(JobCommandError::Sql(error)) => {
                tidb_ddl_logutil::ddl_logger()
                    .warn("Kill command could not cancel DDL job", &error_field(error.to_string()));
                true
            }
            Err(JobCommandError::Terror(error)) => {
                tidb_ddl_logutil::ddl_logger()
                    .warn("error canceling DDL job", &error_field(error.to_string()));
                tidb_ddl_build::ddl_executor::is_retryable_ddl_cancel_err(&error)
            }
        }
    }

    /// Waits for the job as Go `DoDDLJobWrapper` does after submitting it,
    /// under the action's waiting gauge and duration.
    fn wait_persisted_job_done(
        &self,
        job_context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
        ddl_job_id: i64,
        action: tidb_model::ActionType,
    ) -> Result<ClusterDdlReport, MysqlError> {
        let start_time = std::time::Instant::now();
        let action_name = action.to_string();
        let jobs = tidb_metrics::ddl::JOBS_GAUGE.with_label_values(&[action_name.as_str()]);
        jobs.inc();
        let result = self.poll_persisted_job_done(job_context, ddl_job_id, action);
        jobs.dec();
        tidb_metrics::ddl::DDL_HANDLE_JOB_DURATION
            .with_label_values(&[action_name.as_str(), tidb_metrics::ret_label(&result)])
            .observe(start_time.elapsed().as_secs_f64());
        result
    }

    fn poll_persisted_job_done(
        &self,
        job_context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
        ddl_job_id: i64,
        action: tidb_model::ActionType,
    ) -> Result<ClusterDdlReport, MysqlError> {
        use crate::real_tikv_ddl::{choose_lease_time, get_job_check_interval};
        let lease = self.schema_sync.schema_validator.lease().saturating_mul(10);
        let mut tick = choose_lease_time(lease, get_job_check_interval(action, 0).0);
        let mut next_tick = std::time::Instant::now() + tick;
        let mut checks = 0;
        let mut notify = self.scheduler.ddl_job_done_ch_map.load(ddl_job_id);
        let sql_killer = job_context.sql_killer();
        // Go `StmtCtx.DDLJobID != 0`: the job is still to be cancelled when
        // the statement is killed.
        let mut cancellable = true;
        loop {
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/storeCloseInLoop", &mut ());
            match notify.as_ref() {
                // A closed signal is read once; later rounds wait on the
                // ticker alone.
                Some(done) if done.wait_until(next_tick) => notify = None,
                _ => {
                    if notify.is_none() {
                        let now = std::time::Instant::now();
                        if next_tick > now {
                            tidb_goruntime::proc::sleep(next_tick - now);
                        }
                    }
                    checks += 1;
                    // Go `updateTickerInterval`: a new interval restarts the
                    // ticker; an unchanged one keeps its period.
                    let (interval, changed) = get_job_check_interval(action, checks);
                    let now = std::time::Instant::now();
                    if changed {
                        tick = choose_lease_time(lease, interval);
                        next_tick = now + tick;
                    } else {
                        while next_tick <= now {
                            next_tick += tick;
                        }
                    }
                }
            }
            // Go `case <-e.ctx.Done()`: the DDL closed under the waiting
            // statement.
            if self.ctx.err().is_some() {
                tidb_ddl_logutil::ddl_logger().info("DoDDLJob will quit because context done", &[]);
                return Err(MysqlError::unknown("context canceled"));
            }
            // If the connection being killed, we need to CANCEL the DDL job.
            if let Some(killer) = sql_killer.as_ref().filter(|killer| {
                killer.handle_signal().is_some_and(|error| {
                    tidb_exeerrors::ERR_QUERY_INTERRUPTED.equal(Some(&error))
                })
            }) {
                if killer.is_connection_shutdown() {
                    tidb_ddl_logutil::ddl_logger().info("DoDDLJob will quit because context done", &[]);
                    return Err(MysqlError::unknown("context canceled"));
                }
                if cancellable {
                    if self.cancel_killed_job(ddl_job_id) {
                        continue;
                    }
                    // The wait goes on until the job is in history.
                    cancellable = false;
                }
            }
            let history = match load_history_persisted_ddl_job(Arc::clone(&self.opener), ddl_job_id) {
                Ok(history) => history,
                Err(error) => {
                    tidb_ddl_logutil::ddl_logger().error(
                        "get history DDL job failed, check again",
                        &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
                    );
                    continue;
                }
            };
            if let Some(job) = history {
                crate::sanity_check::check_history_job_in_test(
                    job_context,
                    self.scheduler.session_pool.as_ref(),
                    &job,
                );
                // Go `DoDDLJob`: a synced history job succeeded whatever
                // error a step recorded on it (a non-revertible sub-job that
                // failed and cancelled itself); only a rolled-back or
                // cancelled job answers its error.
                if job.state.is_synced() {
                    // TRUNCATE's new identity, which a session holding a lock
                    // on the old one moves its lock to and which is
                    // pre-split like a created table.
                    let created_id = matches!(
                        job.type_,
                        tidb_model::ActionType::ACTION_TRUNCATE_TABLE
                            | tidb_model::ActionType::ACTION_CREATE_TABLE
                    )
                    .then(|| {
                        job.binlog_info
                            .as_ref()
                            .and_then(|history| history.read().table_info.clone())
                            .map(|table| table.read().id)
                    })
                    .flatten();
                    let warnings = synced_job_warnings(&job);
                    tidb_ddl_logutil::ddl_logger().info(
                        "DDL job is finished",
                        &[tidb_log::Field::new("jobID", tidb_log::Value::I64(ddl_job_id))],
                    );
                    return Ok(ClusterDdlReport::Applied {
                        schema_version: job.last_schema_version,
                        created_id,
                        warnings,
                        seq_num: job.sequence_number,
                    });
                }
                if let Some(error) = job.error.as_ref() {
                    tidb_ddl_logutil::ddl_logger().info(
                        "DDL job is failed",
                        &[tidb_log::Field::new("jobID", tidb_log::Value::I64(ddl_job_id))],
                    );
                    return Err(persisted_job_error(&error.read()));
                }
                return Err(MysqlError::unknown(format!(
                    "DDL job {ddl_job_id} reached terminal state {} without an error",
                    job.state
                )));
            }
            // Go `historyJob == nil`: a job the system paused because a
            // storage node's disk is full answers its error.
            match crate::real_tikv_ddl::add_index_reorg::latest_job(self.scheduler.session_pool.as_ref(), ddl_job_id) {
                Ok(Some(current)) if current.is_paused_by_system_for_kv_disk_full() => {
                    tidb_ddl_logutil::ddl_logger().info(
                        "DDL job is auto-paused because a storage node disk is full",
                        &[tidb_log::Field::new("jobID", tidb_log::Value::I64(ddl_job_id))],
                    );
                    if let Some(error) = current.error.as_ref() {
                        return Err(persisted_job_error(&error.read()));
                    }
                    let message = current
                        .pause_reason
                        .as_ref()
                        .map(|reason| reason.read().message.to_string())
                        .unwrap_or_default();
                    return Err(persisted_job_error(
                        &tidb_dbterror::ERR_DDL_AUTO_PAUSED_BY_KV_DISK_FULL
                            .gen_with_stack_by_args(&[ddl_job_id.into(), message.into()]),
                    ));
                }
                Ok(_) => tidb_ddl_logutil::ddl_logger().debug(
                    "DDL job is not in history, maybe not run",
                    &[tidb_log::Field::new("jobID", tidb_log::Value::I64(ddl_job_id))],
                ),
                Err(error) => tidb_ddl_logutil::ddl_logger().warn(
                    "get current DDL job failed, check again",
                    &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
                ),
            }
        }
    }
}

fn persisted_job_error(error: &tidb_terror::TerrorError) -> MysqlError {
    let error = tidb_ddl_build::plan_error::ddl_job_error_to_sql_error(error);
    MysqlError::from(error)
}

fn local_ddl_owner(owner_id: String, authority_id: u64) -> tidb_owner::MockManager {
    // Go NewMockManager uses store.UUID(), not the nil-store fallback.
    // Embedded stores each own one read authority; clones retain its ID.
    let store_id = format!("embedded-authority-{authority_id}");
    tidb_owner::MockManager::new(
        tidb_owner::Context::background(),
        owner_id,
        Some(&store_id),
        DDL_OWNER_KEY,
    )
}

#[cfg(test)]
mod worker_pool_tests {
    use super::WorkerPool;

    /// Go `TestDDLWorkerPool` (`pkg/ddl/ddl_workerpool_test.go`): a lower
    /// limit admits no new worker until enough running ones have returned.
    #[test]
    fn test_ddl_worker_pool() {
        let pool = WorkerPool::new(1);
        pool.resize(2);
        pool.get();
        pool.get();
        assert_eq!(pool.available(), 0);
        pool.resize(0);
        pool.put();
        assert_eq!(pool.available(), 0);
        pool.put();
        assert_eq!(pool.available(), 1);
        pool.resize(0);
        assert_eq!(pool.available(), 1);
        pool.resize(2);
        assert_eq!(pool.available(), 2);
    }
}

#[cfg(test)]
mod schema_sync_tests {
    mod pd_journal_owner;

    use tidb_store_driver_txn::cluster_storage_test_util::CommitMutations;
    use super::*;

    /// A pooled session on the test's store (Go `testkit.CreateSession` /
    /// `w.sessPool`), for Go's own statements on the DDL tables.
    fn sql_pool<S: StoreClient>(
        opener: &TikvStorage<S>,
        timeout: Duration,
    ) -> Arc<tidb_session::ddl_session_pool::NodeDdlSessionPool> {
        tidb_session::ddl_session_pool::NodeDdlSessionPool::for_store(
            opener.clone(),
            timeout,
            Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
            true,
            Duration::from_millis(500),
        )
        .unwrap()
    }

    /// Go `tk.MustQuery` / `tk.MustExec` on the test's store.
    fn sql<S: StoreClient>(
        opener: &TikvStorage<S>,
        timeout: Duration,
        sql: &str,
    ) -> Vec<Vec<tidb_datatype::Datum>> {
        use tidb_ddl_build::session_pool::DdlSessionPool as _;
        sql_pool(opener, timeout).exec_restricted_sql(sql).unwrap()
    }

    /// Go `insertDDLJobs2Table` for one test job.
    fn insert_job_row<S: StoreClient>(
        opener: &TikvStorage<S>,
        timeout: Duration,
        job: &mut tidb_model::Job,
        reorg: bool,
        schema_ids: &str,
        table_ids: &str,
        processing: bool,
    ) {
        let encoded = job.encode(true).unwrap();
        sql(
            opener,
            timeout,
            &format!(
                "insert into mysql.tidb_ddl_job(job_id, reorg, schema_ids, table_ids, job_meta, type, processing) values ({}, {}, '{schema_ids}', '{table_ids}', {}, {}, {})",
                job.id,
                i32::from(reorg),
                tidb_ddl_jobsubmit::wrap_key_2_string(&encoded),
                job.type_.0,
                i32::from(processing),
            ),
        );
    }

    /// Go `updateDDLJob2Table` of the queued job `job_id` in `state`.
    fn set_job_row_state<S: StoreClient>(
        opener: &TikvStorage<S>,
        timeout: Duration,
        job_id: i64,
        state: tidb_model::JobState,
    ) {
        let rows = sql(opener, timeout, &format!("select job_meta from mysql.tidb_ddl_job where job_id = {job_id}"));
        let mut job = tidb_model::Job::default();
        job.decode(rows[0][0].go_bytes()).unwrap();
        job.state = state;
        let encoded = job.encode(false).unwrap();
        sql(
            opener,
            timeout,
            &format!(
                "update mysql.tidb_ddl_job set job_meta = {} where job_id = {job_id}",
                tidb_ddl_jobsubmit::wrap_key_2_string(&encoded),
            ),
        );
    }

    fn run_persisted_ddl_job<S: StoreClient>(
        opener: Arc<TikvStorage<S>>,
        job_id: i64,
        job_done: Option<&crate::real_tikv_ddl::JobDoneCh>,
        notifier: Option<&dyn SchemaVersionNotifier>,
        backfiller: &dyn IndexBackfiller,
        sync: &dyn DdlSchemaSync,
        check_owner: &(dyn Fn() -> Result<(), String> + Sync),
        wait_retry: &dyn Fn(Duration) -> Result<(), String>,
    ) -> Result<PersistedDdlJobOutcome, crate::real_tikv_ddl::ClusterDdlError> {
        let job_w = crate::real_tikv_ddl::get_job_by_id(backfiller, job_id)
            .map_err(|error| crate::real_tikv_ddl::ClusterDdlError::NotCommitted(error.to_string()))?;
        // These worker tests stop the scheduler context at a held barrier
        // or a paused job to inspect the durable checkpoint. Go delivery
        // itself retains the worker and retries until its context ends.
        struct StopAtBarrier<'a> {
            inner: &'a dyn DdlSchemaSync,
            stopped: Mutex<Option<String>>,
        }
        impl DdlSchemaSync for StopAtBarrier<'_> {
            fn owner_id(&self) -> &str { self.inner.owner_id() }
            fn wait_version_synced(&self, id: i64, version: i64, check_assumed_server: bool) -> Result<(), String> {
                let result = self.inner.wait_version_synced(id, version, check_assumed_server);
                if let Err(error) = &result { *self.stopped.lock().unwrap() = Some(error.clone()); }
                result
            }
            fn clean_job_versions(&self, id: i64) -> Result<(), String> { self.inner.clean_job_versions(id) }
            fn info_cache(&self) -> Option<Arc<InfoCache>> { self.inner.info_cache() }
        }
        let sync = StopAtBarrier { inner: sync, stopped: Mutex::new(None) };
        let paused = || crate::real_tikv_ddl::get_job_by_id(backfiller, job_id)
            .is_ok_and(|job| job.job.as_ref().unwrap().read().is_paused());
        let check = || {
            check_owner()?;
            if let Some(error) = sync.stopped.lock().unwrap().clone() { return Err(error); }
            if paused() { return Err("worker test stopped at pause".to_owned()); }
            Ok(())
        };
        let wait = |delay| {
            let result = wait_retry(delay);
            // Go's retry select returns when schCtx ends. The same
            // cancellation must remain visible to the subsequent refresh.
            if let Err(error) = &result { *sync.stopped.lock().unwrap() = Some(error.clone()); }
            result
        };
        let result = crate::real_tikv_ddl::run_persisted_ddl_job(
            Arc::clone(&opener), job_w, job_done, notifier, backfiller,
            &sync, &check, &wait,
        );
        if result.is_err() && paused() {
            Ok(PersistedDdlJobOutcome::Paused)
        } else {
            result
        }
    }


    /// A DDL over its own embedded store, not started.
    fn new_ddl(
        session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    ) -> RealClusterDdl<impl StoreClient> {
        let (_pd, opener) = crate::embedded_store::in_process_write_stack().unwrap();
        let mut info = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        info.static_info.id = tidb_domain_serverinfo::serverinfo_syncer::new_node_id();
        RealClusterDdl::new(
            opener,
            Arc::new(InfoCache::new(tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 0))),
            Duration::from_secs(20),
            None,
            Arc::new(tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(info, None)),
            None,
            Arc::new(SchemaValidator::new(Duration::from_secs(45))),
            Arc::new(MinJobIdRefresher::new()),
            session_pool,
            Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
        )
    }

    fn becomes_owner(owner: &dyn tidb_owner::Manager, within: Duration) -> bool {
        let deadline = std::time::Instant::now() + within;
        while !owner.is_owner() && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(Duration::from_millis(10));
        }
        owner.is_owner()
    }

    /// Go `ddl.Start`: an upgrade needs a DDL-enabled node, which it makes
    /// the owner; otherwise only a DDL-enabled node campaigns.
    #[test]
    fn upgrade_mode_requires_and_takes_the_ddl_owner() {
        let new_ddl = || new_ddl(Arc::new(tidb_session::ddl_session_pool::NodeDdlSessionPool::default()));
        let refused = new_ddl();
        assert_eq!(
            refused.start(crate::StartMode::Upgrade, false),
            Err("DDL must be enabled when upgrading".to_owned())
        );
        assert!(!refused.owner.is_owner());

        let upgrading = new_ddl();
        upgrading.start(crate::StartMode::Upgrade, true).unwrap();
        assert!(becomes_owner(upgrading.owner.as_ref(), Duration::from_secs(10)));

        let normal = new_ddl();
        normal.start(crate::StartMode::Normal, false).unwrap();
        assert!(!normal.owner.is_owner());
    }

    /// Go `newDDL` only builds the DDL: nothing asks for a session of the
    /// pool, which has none yet, until `ddl.Start` gets the domain's.
    #[test]
    fn a_ddl_takes_no_session_before_it_starts() {
        #[derive(Debug, Default)]
        struct Asked(AtomicBool);
        impl tidb_ddl_build::session_pool::DdlSessionPool for Asked {
            fn keyspace_id(&self) -> u32 {
                u32::MAX
            }

            fn sess_pool(&self) -> Option<Arc<tidb_ddl_session::DynPool>> {
                self.0.store(true, Ordering::SeqCst);
                None
            }
            fn system_session(&self) -> Box<dyn tidb_ddl_build::session_context::DdlSessionContext> {
                panic!("no session is taken")
            }
            fn restricted_sql_executor(&self) -> Arc<dyn tidb_sqlexec::RestrictedSqlExecutor> {
                panic!("no statement is run")
            }
        }
        let pool = Arc::new(Asked::default());
        let ddl = new_ddl(Arc::clone(&pool) as _);
        assert!(!becomes_owner(ddl.owner.as_ref(), Duration::from_millis(300)));
        assert!(!pool.0.load(Ordering::SeqCst));

        ddl.start(crate::StartMode::Normal, true).unwrap();
        assert!(becomes_owner(ddl.owner.as_ref(), Duration::from_secs(10)));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !pool.0.load(Ordering::SeqCst) {
            assert!(std::time::Instant::now() < deadline, "the min job ID refresher asks for a session");
            tidb_goruntime::proc::sleep(Duration::from_millis(10));
        }
    }

    /// Go `GetAllDDLJobs` in the store-level worker harness.
    fn load_active_persisted_ddl_jobs<S: StoreClient>(
        opener: Arc<TikvStorage<S>>, _timeout: Duration, min_job_id: i64,
    ) -> Result<Vec<tidb_model::Job>, crate::real_tikv_ddl::ClusterDdlError> {
        let backfiller = test_backfiller(&opener);
        let pool = backfiller.session_pool().unwrap();
        crate::ddl_history::with_pool_session(pool.as_ref(), |se| {
            crate::ddl_job_scheduler::get_jobs_by_sql(se, &format!("job_id >= {min_job_id} order by job_id"))
                .map_err(|error| error.to_string())
        }).map_err(crate::real_tikv_ddl::ClusterDdlError::NotCommitted)
    }

    /// The backfiller the node builds, using real system-session SQL.
    fn test_backfiller<S: StoreClient>(opener: &Arc<TikvStorage<S>>) -> KvTableIndexBackfiller {
        let row_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds> =
            Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default());
        let pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool> =
            tidb_session::ddl_session_pool::NodeDdlSessionPool::for_store(
                (**opener).clone(), Duration::from_secs(20), Arc::clone(&row_ids), true,
                Duration::from_millis(500), // Go testkit's schema lease.
            ).unwrap();
        let schema_ver = Arc::new(crate::SchemaVersionManager::new(Arc::new(
            tidb_store_driver_txn::meta_txn::MetaStore::new(Arc::clone(opener), Duration::from_secs(20)),
        )));
        KvTableIndexBackfiller::new(&row_ids, &pool, &schema_ver)
    }

    #[test]
    fn persisted_history_preserves_source_sqlstate() {
        use tidb_terror::{TerrorClass, TerrorCode, TerrorError};
        for (code, state) in [
            (1049, *b"42000"),
            (1146, *b"42S02"),
            (1060, *b"42S21"),
            (3819, *b"HY000"),
        ] {
            // Read the same durable envelope as an owner replacement, including
            // legacy rows written before source RFC identities are preserved.
            for error in [
                TerrorError::compatible(TerrorCode::new(code), "original diagnostic"),
                TerrorError::registered(
                    if code == 3819 {
                        TerrorClass::Ddl
                    } else {
                        TerrorClass::Schema
                    },
                    TerrorCode::new(code),
                    "original diagnostic",
                ),
            ] {
                let encoded = serde_json::to_vec(&error).unwrap();
                let decoded = serde_json::from_slice(&encoded).unwrap();
                let actual = persisted_job_error(&decoded);
                assert_eq!(actual.code, code as u16);
                assert_eq!(actual.state, state);
                assert_eq!(actual.message, "original diagnostic");
            }
        }
        let unknown = TerrorError::synthesize(
            TerrorClass::Ddl,
            tidb_terror::CODE_UNKNOWN,
            "plain failure",
        );
        let actual = persisted_job_error(&unknown);
        assert_eq!((actual.code, actual.state), (1105, *b"HY000"));
        assert_eq!(actual.message, "plain failure");
    }

    #[test]
    fn check_validation_source_message() {
        let error = check_constraint_violated("MixedCheck");
        let DdlPlanError::Source(source) = error else {
            panic!("CHECK validation must return its typed source error");
        };
        assert_eq!(source.rfc_code(), "ddl:3819");
        assert_eq!(
            source.message(),
            "Check constraint 'mixedcheck' is violated."
        );
        assert!(source.stack().is_some());
        let sql = persisted_job_error(&source);
        assert_eq!(sql.code, 3819);
        assert_eq!(sql.message, source.message());
    }

    #[test]
    fn worker_retry_wait_uses_owner_retirement() {
        let (stop, stopped) = unbounded();
        assert!(wait_ddl_retry(&stopped, Duration::ZERO).is_ok());
        // A queued retirement and a disconnected owner both interrupt even
        // an arbitrarily long retry delay; no elapsed-time assertion is needed.
        stop.send(()).unwrap();
        assert!(wait_ddl_retry(&stopped, Duration::from_secs(3600)).is_err());
        drop(stop);
        assert!(wait_ddl_retry(&stopped, Duration::from_secs(3600)).is_err());
    }

    fn worker_without_mdl(recover: bool, remove_mdl_table: bool) {
        use tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot;
        use tidb_meta::{key, value};
        use tidb_model::{
            ActionType, CreateSchemaArgs, DBInfo, GoField, GoShared, HistoryInfo, Job, JobState,
            JobVersion, SchemaDiff, SchemaState,
        };
        use tidb_kv::transaction::BufferMutation;

        struct Barrier(Mutex<Vec<(i64, i64)>>, AtomicBool);
        impl DdlSchemaSync for Barrier {
            fn owner_id(&self) -> &str {
                "non-mdl-owner"
            }
            fn wait_version_synced(&self, id: i64, version: i64, _: bool) -> Result<(), String> {
                self.0.lock().unwrap().push((id, version));
                if self.1.load(Ordering::Relaxed) {
                    Err("pending schema version".into())
                } else {
                    Ok(())
                }
            }
            fn clean_job_versions(&self, _: i64) -> Result<(), String> {
                panic!("disabled MDL must not clean per-job acknowledgement keys")
            }
        }
        let (_pd, opener) = crate::embedded_store::in_process_write_stack().unwrap();
        let opener = Arc::new(opener);
        let timeout = Duration::from_secs(5);
        tidb_session::bootstrap_publish::publish_bootstrap(&opener, timeout).unwrap();
        tidb_vardef::set_enable_mdl(false);
        let mut tx = opener.begin().unwrap();
        let mut snapshot = TransactionMetaSnapshot::new(&mut *tx, timeout);
        let catalog = tidb_infoschema::cluster_catalog::load_info_schema(&mut snapshot).unwrap();
        let before = catalog.schema_meta_version();
        let mut job = Job::default();
        job.id = 600;
        job.schema_id = 601;
        job.schema_name = "without_mdl".into();
        job.type_ = ActionType::ACTION_CREATE_SCHEMA;
        job.state = if recover {
            JobState::DONE
        } else {
            JobState::QUEUEING
        };
        job.last_schema_version = if recover { before + 1 } else { 0 };
        job.version = JobVersion::V2;
        job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
        let database = DBInfo {
            id: 601,
            name: tidb_ast::CiString::new("without_mdl"),
            state: SchemaState::PUBLIC,
            ..Default::default()
        };
        job.fill_args(Some(GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(database.clone_like_go()))),
        })));
        let mut mutations = Vec::new();
        insert_job_row(&opener, timeout, &mut job, false, "601", "0", false);
        if remove_mdl_table {
            let (schema, table) = catalog.table_info_by_name("mysql", "tidb_mdl_info").unwrap();
            let table = table.read();
            mutations.push(BufferMutation::delete(key::table_kv_key(schema.read().id, table.id)).unwrap());
        }
        if recover {
            // Another job published a newer diff; the newest reserved version
            // is still empty. Go recovers GetSchemaVersionWithNonEmptyDiff.
            mutations.push(
                BufferMutation::set(
                    key::database_kv_key(601),
                    value::serialize_db_info(&database).unwrap(),
                )
                .unwrap(),
            );
            mutations.push(
                BufferMutation::set(key::schema_version_kv_key(), (before + 3).to_string())
                    .unwrap(),
            );
            let diff = SchemaDiff {
                version: before + 2,
                action_type: ActionType::ACTION_CREATE_SCHEMA,
                schema_id: 601,
                ..Default::default()
            };
            mutations.push(
                BufferMutation::set(
                    key::schema_diff_kv_key(before + 2),
                    value::serialize_schema_diff(&diff).unwrap(),
                )
                .unwrap(),
            );
        }
                    tx.commit_mutations(
                mutations,
                &tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), timeout).0
            )
            .unwrap();
        let barrier = Barrier(Mutex::new(Vec::new()), AtomicBool::new(true));
        struct FailedNotifier(Mutex<Vec<i64>>);
        impl SchemaVersionNotifier for FailedNotifier {
            fn notify(&self, version: i64) -> Result<(), String> {
                self.0.lock().unwrap().push(version);
                Err("notification unavailable".into())
            }
        }
        let notifier = FailedNotifier(Mutex::new(Vec::new()));
        let run = |job_id| {
            run_persisted_ddl_job(
                opener.clone(),
                job_id,
                None,
                Some(&notifier),
                &test_backfiller(&opener),
                &barrier,
                &|| Ok(()),
                &|_| panic!("no action error retry expected"),
            )
        };
        let outcome = run(job.id);
        assert_eq!(
            *barrier.0.lock().unwrap(),
            vec![(job.id, before + if recover { 2 } else { 1 })],
            "the worker must reach the schema-version barrier: {outcome:?}"
        );
        assert_eq!(
            *notifier.0.lock().unwrap(),
            vec![before + if recover { 2 } else { 1 }]
        );
        assert!(outcome.is_err());
        assert!(
            load_history_persisted_ddl_job(opener.clone(), job.id)
                .unwrap()
                .is_none()
        );
        if !remove_mdl_table {
            let backfiller = test_backfiller(&opener);
            let pool = backfiller.session_pool().unwrap().sess_pool().unwrap();
            assert!(matches!(tidb_ddl_systable::Manager::get_mdl_ver(
                &tidb_ddl_systable::SystemTableManager::new(pool), job.id,
            ), Err(tidb_ddl_systable::SystemTableManagerError::NotFound)),
                "disabled mode must never register an MDL row");
        }
        barrier.1.store(false, Ordering::Relaxed);
        run(job.id).unwrap();
        assert!(load_active_persisted_ddl_jobs(opener.clone(), timeout, 0)
            .unwrap()
            .is_empty());
        assert_eq!(
            load_history_persisted_ddl_job(opener.clone(), job.id)
                .unwrap()
                .unwrap()
                .state,
            JobState::SYNCED
        );
        // Every committed DROP phase waits in non-MDL mode too, while
        // notification errors do not prevent the self-version acknowledgement.
        // Each phase generates the version after the stored counter (Go
        // `GenSchemaVersion`), past any reserved version without a diff.
        let start = {
            let mut tx = opener.begin().unwrap();
            let raw = tidb_infoschema::cluster_catalog::MetaSnapshot::get(
                &mut TransactionMetaSnapshot::new(&mut *tx, timeout),
                &key::schema_version_kv_key(),
            )
                .unwrap()
                .unwrap();
            String::from_utf8(raw).unwrap().parse::<i64>().unwrap()
        };
        job.id = 602;
        job.type_ = ActionType::ACTION_DROP_SCHEMA;
        job.state = JobState::QUEUEING;
        job.schema_state = SchemaState::PUBLIC;
        job.last_schema_version = 0;
        job.fill_args(Some(GoShared::new(tidb_model::DropSchemaArgs::default())));
        let tx = opener.begin().unwrap();
        let mutations = Vec::new();
        insert_job_row(&opener, timeout, &mut job, false, "601", "0", false);
        tx.commit_mutations(
            mutations,
            &tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), timeout).0,
        )
        .unwrap();
        let before_waits = barrier.0.lock().unwrap().len();
        run(job.id).unwrap();
        // The second step waits for the first one's version once more: Go
        // calls `setAlreadyRunOnce` only for a job that had started.
        assert_eq!(
            &barrier.0.lock().unwrap()[before_waits..],
            &[(602, start + 1), (602, start + 1), (602, start + 2), (602, start + 3)]
        );
        assert!(
            load_history_persisted_ddl_job(opener.clone(), job.id)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn persisted_worker_without_mdl_skips_registration() {
        // Go `IsMDLEnabled` answers true on the NextGen kernel whatever was set.
        if tidb_config_kerneltype::is_next_gen() {
            return;
        }
        if crate::isolate_process_globals() {
            return;
        }
        worker_without_mdl(false, false);
    }

    #[test]
    fn persisted_worker_without_mdl_recovers_before_history() {
        // Go `IsMDLEnabled` answers true on the NextGen kernel whatever was set.
        if tidb_config_kerneltype::is_next_gen() {
            return;
        }
        if crate::isolate_process_globals() {
            return;
        }
        worker_without_mdl(true, false);
    }

    #[test]
    fn persisted_worker_without_mdl_needs_no_mdl_table() {
        // Go `IsMDLEnabled` answers true on the NextGen kernel whatever was set.
        if tidb_config_kerneltype::is_next_gen() {
            return;
        }
        if crate::isolate_process_globals() {
            return;
        }
        worker_without_mdl(false, true);
    }

    #[test]
    fn persisted_worker_recovers_schema_barriers_before_history() {
        if crate::isolate_process_globals() {
            return;
        }
        tidb_vardef::set_enable_mdl(true);
        use crate::real_tikv_ddl::ClusterDdlError;
        use tidb_model::{
            ActionType, CreateSchemaArgs, DBInfo, GoField, GoShared, HistoryInfo, Job, JobState,
            JobVersion, SchemaState,
        };
        struct Barrier {
            fail: AtomicBool,
            waits: Mutex<Vec<(i64, i64)>>,
            cleaned: Mutex<Vec<i64>>,
        }
        impl DdlSchemaSync for Barrier {
            fn owner_id(&self) -> &str {
                "replacement-owner"
            }
            fn wait_version_synced(&self, id: i64, version: i64, _: bool) -> Result<(), String> {
                self.waits.lock().unwrap().push((id, version));
                if self.fail.load(Ordering::Relaxed) {
                    Err("schema acknowledgement unavailable".into())
                } else {
                    Ok(())
                }
            }
            fn clean_job_versions(&self, id: i64) -> Result<(), String> {
                self.cleaned.lock().unwrap().push(id);
                Ok(())
            }
        }
        struct FailedNotifier;
        impl SchemaVersionNotifier for FailedNotifier {
            fn notify(&self, _: i64) -> Result<(), String> {
                Err("etcd unavailable".into())
            }
        }
        let (_pd, opener) = crate::embedded_store::in_process_write_stack().unwrap();
        let opener = Arc::new(opener);
        let timeout = Duration::from_secs(5);
        tidb_session::bootstrap_publish::publish_bootstrap(&opener, timeout).unwrap();
        let seed = |job: &mut Job| insert_job_row(&opener, timeout, job, false, "501", "0", false);
        let mut job = Job::default();
        job.id = 500;
        job.schema_id = 501;
        job.schema_name = "sync_database".into();
        job.type_ = ActionType::ACTION_CREATE_SCHEMA;
        job.state = JobState::QUEUEING;
        job.version = JobVersion::V2;
        job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
        job.fill_args(Some(GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(DBInfo {
                id: 501,
                name: tidb_ast::CiString::new("sync_database"),
                ..Default::default()
            }))),
        })));
        seed(&mut job);
        let barrier = Barrier {
            fail: AtomicBool::new(true),
            waits: Mutex::new(Vec::new()),
            cleaned: Mutex::new(Vec::new()),
        };
        let retry_waits = std::sync::atomic::AtomicUsize::new(0);
        let run = |id,
                   notifier: Option<&dyn SchemaVersionNotifier>,
                   check: &(dyn Fn() -> Result<(), String> + Sync)| {
            run_persisted_ddl_job(
                opener.clone(),
                id,
                None,
                notifier,
                &test_backfiller(&opener),
                &barrier,
                check,
                &|_| {
                    retry_waits.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                },
            )
        };
        let before = tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout)
            .unwrap()
            .schema_meta_version();
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let lost_before_commit = || {
            if checks.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(())
            } else {
                Err("owner lost".into())
            }
        };
        assert!(run(500, None, &lost_before_commit).is_err());
        assert_eq!(
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout)
                .unwrap()
                .schema_meta_version(),
            before
        );
        assert_eq!(
            load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap()[0].state,
            JobState::QUEUEING
        );
        assert_eq!(retry_waits.load(Ordering::Relaxed), 0);
        assert!(run(500, Some(&FailedNotifier), &|| Ok(())).is_err());
        assert_eq!(
            retry_waits.load(Ordering::Relaxed),
            1,
            "a step whose schema version was not synchronized waits before the next try"
        );
        // The attempt that lost ownership before committing had generated
        // its version in a transaction of its own (Go `setSchemaVersion`),
        // so the committed step takes the next one.
        assert_eq!(
            *barrier.waits.lock().unwrap(), vec![(500, before + 2)],
            "Go delivery refreshes after the notification failure and recovers the committed barrier"
        );
        assert!(matches!(
            run(500, Some(&FailedNotifier), &|| Ok(())),
            Err(ClusterDdlError::SchemaSync(_))
        ));
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].state, JobState::DONE);
        assert_eq!(active[0].last_schema_version, before + 2);
        assert!(load_history_persisted_ddl_job(opener.clone(), 500)
            .unwrap()
            .is_none());
        assert!(barrier.cleaned.lock().unwrap().is_empty());
        barrier.fail.store(false, Ordering::Relaxed);
        run(500, Some(&FailedNotifier), &|| Ok(())).unwrap();
        let history = load_history_persisted_ddl_job(opener.clone(), 500)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::SYNCED);
        assert_eq!(history.last_schema_version, before + 2);
        assert_eq!(history.schema_id, 501);
        assert_eq!(
            *barrier.waits.lock().unwrap(),
            vec![(500, before + 2), (500, before + 2), (500, before + 2)]
        );
        assert_eq!(*barrier.cleaned.lock().unwrap(), vec![500]);
        assert!(load_active_persisted_ddl_jobs(opener.clone(), timeout, 0)
            .unwrap()
            .is_empty());
        // Every DROP transition must wait, not only the final one.
        job.id = 502;
        job.type_ = ActionType::ACTION_DROP_SCHEMA;
        job.state = JobState::QUEUEING;
        job.schema_state = SchemaState::PUBLIC;
        job.fill_args(Some(GoShared::new(tidb_model::DropSchemaArgs::default())));
        seed(&mut job);
        barrier.fail.store(true, Ordering::Relaxed);
        assert!(run(502, None, &|| Ok(())).is_err());
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].schema_state, SchemaState::WRITE_ONLY);
        assert_eq!(active[0].state, JobState::RUNNING);
        barrier.fail.store(false, Ordering::Relaxed);
        run(502, None, &|| Ok(())).unwrap();
        let waits = barrier.waits.lock().unwrap();
        assert_eq!(
            &waits[3..],
            &[
                (502, before + 3),
                (502, before + 3),
                (502, before + 4),
                (502, before + 5)
            ]
        );
        assert_eq!(
            load_history_persisted_ddl_job(opener.clone(), 502)
                .unwrap()
                .unwrap()
                .state,
            JobState::SYNCED
        );
        let wait_count = waits.len();
        drop(waits);
        // A cancelled action also checks ownership before its single history
        // commit. Retrying after owner loss records the new failure only once
        // and must not publish or wait for an unchanged schema version.
        job.id = 503;
        job.state = JobState::QUEUEING;
        job.error_count = 2;
        seed(&mut job);
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let lost_before_cancel_commit = || {
            if checks.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(())
            } else {
                Err("owner lost".into())
            }
        };
        assert!(run(503, None, &lost_before_cancel_commit).is_err());
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].state, JobState::QUEUEING);
        assert_eq!(active[0].error_count, 2);
        assert!(load_history_persisted_ddl_job(opener.clone(), 503)
            .unwrap()
            .is_none());
        run(503, Some(&FailedNotifier), &|| Ok(())).unwrap();
        let history = load_history_persisted_ddl_job(opener.clone(), 503)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::CANCELLED);
        assert_eq!(history.error_count, 3);
        assert_eq!(
            history.error.as_ref().unwrap().read().code().value(),
            tidb_errno::errcode::ErrDBDropExists as isize
        );
        assert_eq!(barrier.waits.lock().unwrap().len(), wait_count);
        assert_eq!(
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout)
                .unwrap()
                .schema_meta_version(),
            before + 5
        );

        // Pausing releases the worker without finishing the SQL job. Owner
        // replacement must still observe PAUSED until an explicit resume.
        let mut paused_job = Job::default();
        paused_job.id = 504;
        paused_job.schema_id = 505;
        paused_job.schema_name = "pause_database".into();
        paused_job.type_ = ActionType::ACTION_CREATE_SCHEMA;
        paused_job.state = JobState::PAUSING;
        paused_job.version = JobVersion::V2;
        paused_job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
        paused_job.fill_args(Some(GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(DBInfo {
                id: 505,
                name: tidb_ast::CiString::new("pause_database"),
                ..Default::default()
            }))),
        })));
        seed(&mut paused_job);
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let lost_before_pause_commit = || {
            if checks.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(())
            } else {
                Err("owner lost".into())
            }
        };
        assert!(run(504, None, &lost_before_pause_commit).is_err());
        assert_eq!(
            load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap()[0].state,
            JobState::PAUSING
        );
        let clean_count = barrier.cleaned.lock().unwrap().len();
        assert_eq!(
            run(504, Some(&FailedNotifier), &|| Ok(())).unwrap(),
            PersistedDdlJobOutcome::Paused
        );
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].state, JobState::PAUSED);
        let pause_ts = active[0].real_start_ts;
        assert_ne!(pause_ts, 0);
        // A fresh worker has no in-memory continuation, so this also proves
        // the durable checkpoint drives recovery after owner replacement.
        assert_eq!(
            run(504, Some(&FailedNotifier), &|| Ok(())).unwrap(),
            PersistedDdlJobOutcome::Paused
        );
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].state, JobState::PAUSED);
        assert_eq!(active[0].real_start_ts, pause_ts);
        assert_eq!(barrier.waits.lock().unwrap().len(), wait_count);
        assert_eq!(barrier.cleaned.lock().unwrap().len(), clean_count);
        assert!(load_history_persisted_ddl_job(opener.clone(), 504)
            .unwrap()
            .is_none());
        let catalog =
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout).unwrap();
        assert_eq!(catalog.schema_meta_version(), before + 5);
        assert!(!catalog
            .stored_schemas()
            .iter()
            .any(|database| database.read().id == 505));

        // Another job can finish while the paused job remains in the queue.
        let mut other = paused_job.clone();
        other.id = 506;
        other.schema_id = 507;
        other.state = JobState::QUEUEING;
        other.schema_name = "other_database".into();
        other.fill_args(Some(GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(DBInfo {
                id: 507,
                name: tidb_ast::CiString::new("other_database"),
                ..Default::default()
            }))),
        })));
        seed(&mut other);
        assert_eq!(
            run(506, None, &|| Ok(())).unwrap(),
            PersistedDdlJobOutcome::Finished
        );
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!((active[0].id, active[0].state), (504, JobState::PAUSED));

        // Resume to QUEUEING as Go does (this job has no pause reason or
        // prior error to clear). The next worker reads the original arguments
        // and follows the normal schema barrier.
        set_job_row_state(&opener, timeout, 504, JobState::QUEUEING);
        assert_eq!(
            run(504, None, &|| Ok(())).unwrap(),
            PersistedDdlJobOutcome::Finished
        );
        let history = load_history_persisted_ddl_job(opener.clone(), 504)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::SYNCED);
        assert_eq!(history.real_start_ts, pause_ts);
        assert_eq!(history.error_count, 0);
        assert_eq!(barrier.waits.lock().unwrap().len(), wait_count + 2);
        assert_eq!(barrier.cleaned.lock().unwrap().len(), clean_count + 2);

        // A cancelling CREATE must never reach its valid forward arguments.
        let mut cancelled = paused_job.clone();
        cancelled.id = 600;
        cancelled.schema_id = 601;
        cancelled.schema_name = "never_created".into();
        cancelled.state = JobState::CANCELLING;
        cancelled.fill_args(Some(GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(DBInfo {
                id: 601,
                name: tidb_ast::CiString::new("never_created"),
                ..Default::default()
            }))),
        })));
        seed(&mut cancelled);
        run(600, Some(&FailedNotifier), &|| Ok(())).unwrap();
        let history = load_history_persisted_ddl_job(opener.clone(), 600)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::CANCELLED);
        assert_eq!(history.error_count, 1);
        assert_eq!(
            history.error.as_ref().unwrap().read().code().value(),
            tidb_errno::errcode::ErrCancelledDDLJob as isize
        );
        assert!(
            !tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout)
                .unwrap()
                .stored_schemas()
                .iter()
                .any(|db| db.read().id == 601)
        );

        // The stored GLOBAL value the worker's `loadGlobalVars` reads, written
        // by a statement on a pool session.
        let limit_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool> =
            tidb_session::ddl_session_pool::NodeDdlSessionPool::for_store(
                (*opener).clone(), Duration::from_secs(20),
                Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()), true,
                Duration::from_millis(500),
            ).unwrap();
        let set_limit = |limit: i64| {
            let limit = limit.to_string();
            // The helper pool's domain answers Go's 8027 when its schema
            // reload missed a lease (a starved reload tick under load, as
            // Go's testkit lease would); the next tick reloads, so retry.
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            loop {
                // The bootstrap stored every GLOBAL variable's row; updating
                // it in place takes no `_tidb_rowid` from this pool's allocator.
                match limit_pool.exec_restricted_sql_with(
                    "UPDATE HIGH_PRIORITY mysql.global_variables SET variable_value = %? WHERE variable_name = %?",
                    &[
                        tidb_sqlescape::SqlArg::String(limit.as_bytes()),
                        tidb_sqlescape::SqlArg::String(b"tidb_ddl_error_count_limit"),
                    ],
                ) {
                    Ok(_) => break,
                    Err(error) if error.code == 8027 && std::time::Instant::now() < deadline => {
                        tidb_goruntime::proc::sleep(Duration::from_millis(50));
                    }
                    Err(error) => panic!("{error:?}"),
                }
            }
        };
        set_limit(1);
        let mut failed = Job::default();
        failed.id = 602;
        failed.schema_id = 603;
        failed.version = JobVersion::V2;
        failed.type_ = ActionType::ACTION_CREATE_SCHEMA;
        failed.state = JobState::QUEUEING;
        failed.fill_v2_arg(serde_json::from_str("{}").unwrap());
        // Committing an action error is a successful worker step. The same
        // worker must carry it through cancellation and durable history.
        set_limit(0);
        failed.id = 604;
        seed(&mut failed);
        assert_eq!(
            run(604, None, &|| Ok(())).unwrap(),
            PersistedDdlJobOutcome::Finished
        );
        let history = load_history_persisted_ddl_job(opener.clone(), 604)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::CANCELLED);
        assert_eq!(history.error_count, 2);
        assert!(history.error.is_some());
        failed.id = 602;
        set_limit(1);
        seed(&mut failed);
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let lost_before_error_commit = || {
            if checks.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(())
            } else {
                Err("owner lost".into())
            }
        };
        assert!(run(602, None, &lost_before_error_commit).is_err());
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].error_count, 0);
        assert_eq!(active[0].state, JobState::QUEUEING);
        let run_until_error_count = |count| {
            run(602, None, &|| {
                let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
                if active
                    .iter()
                    .any(|job| job.id == 602 && job.error_count >= count)
                {
                    Err("owner retired after error checkpoint".into())
                } else {
                    Ok(())
                }
            })
        };
        assert!(matches!(
            run_until_error_count(1),
            Err(ClusterDdlError::SchemaSync(_))
        ));
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].error_count, 1);
        assert_eq!(active[0].state, JobState::RUNNING);
        // A peer changes the persisted limit; the next error refresh must
        // override even a different cached value, without restarting the node.
        set_limit(0);
        tidb_vardef::set_ddl_error_count_limit(100);
        assert!(matches!(
            run_until_error_count(2),
            Err(ClusterDdlError::SchemaSync(_))
        ));
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].error_count, 2);
        assert_eq!(active[0].state, JobState::CANCELLING);
        assert_eq!(tidb_vardef::ddl_error_count_limit(), 0);
        run(602, None, &|| Ok(())).unwrap();
        let history = load_history_persisted_ddl_job(opener.clone(), 602)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::CANCELLED);
        assert_eq!(history.error_count, 3);
        assert!(history
            .error
            .as_ref()
            .unwrap()
            .read()
            .message()
            .starts_with("DDL job rollback, error msg:"));

        // A retry wait sees the committed error and current count. Retiring
        // the owner in that wait leaves a replacement the same durable job.
        for (id, interrupt) in [(605, true), (606, false)] {
            set_limit(3);
            failed.id = id;
            seed(&mut failed);
            let waits = std::cell::Cell::new(0);
            let result = run_persisted_ddl_job(
                opener.clone(),
                id,
                None,
                None,
                &test_backfiller(&opener),
                &barrier,
                &|| Ok(()),
                &|delay| {
                    assert_eq!(delay, Duration::from_secs(1));
                    waits.set(waits.get() + 1);
                    let active =
                        load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
                    let active = active.iter().find(|job| job.id == id).unwrap();
                    assert_eq!(active.error_count, 1, "wait must follow the first commit");
                    assert!(active.error.is_some());
                    assert!(load_history_persisted_ddl_job(opener.clone(), id)
                        .unwrap()
                        .is_none());
                    if interrupt {
                        Err("owner retired during retry wait".into())
                    } else {
                        // The next step reloads the new process limit; it
                        // must not keep a per-job copy of the old budget.
                        set_limit(2);
                        Ok(())
                    }
                },
            );
            assert_eq!(waits.get(), 1);
            if interrupt {
                assert!(matches!(result, Err(ClusterDdlError::SchemaSync(_))));
                set_limit(0);
                assert_eq!(
                    run(id, None, &|| Ok(())).unwrap(),
                    PersistedDdlJobOutcome::Finished
                );
            } else {
                assert_eq!(result.unwrap(), PersistedDdlJobOutcome::Finished);
            }
            let history = load_history_persisted_ddl_job(opener.clone(), id)
                .unwrap()
                .unwrap();
            assert_eq!(history.state, JobState::CANCELLED);
            assert_eq!(history.error_count, if interrupt { 3 } else { 4 });
            assert!(history.error.is_some());
        }

        // An ADMIN pause committed during a step whose CHECK validation fails
        // must win over the stale error. A detached checkpoint would
        // overwrite PAUSING. The step validates stored rows with restricted
        // SQL on the worker's pool (Go `verifyRemainRecordsForCheckConstraint`),
        // and table 701 holds a row the constraint refuses.
        let constraint = tidb_model::table::ConstraintInfo {
            name: tidb_ast::CiString::new("c"),
            expr_string: "`a` > 0".to_owned(),
            state: SchemaState::WRITE_REORGANIZATION,
            enforced: true,
            ..Default::default()
        };
        let mut table = tidb_meta::value::parse_table_info(
            br#"{"id":701,"name":{"O":"pause_during_validation","L":"pause_during_validation"},"cols":[{"id":1,"name":{"O":"a","L":"a"},"offset":0,"type":{"Tp":3,"Flag":0,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary","Elems":null,"Array":false},"state":5,"version":2}],"index_info":null,"state":5,"pk_is_handle":false,"max_col_id":1,"version":5}"#,
            505,
        )
        .unwrap();
        // The row lands before the constraint does (an enforced constraint
        // in WRITE_REORGANIZATION already refuses it on write).
        let tx = opener.begin().unwrap();
        tx.commit_mutations(
            vec![tidb_kv::transaction::BufferMutation::set(
                tidb_meta::key::table_kv_key(505, 701),
                tidb_meta::value::serialize_table_info(&table).unwrap(),
            )
            .unwrap()],
            &tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), timeout).0,
        )
        .unwrap();
        {
            test_backfiller(&opener)
                .session_pool
                .exec_restricted_sql("insert into `pause_database`.`pause_during_validation` values (0)")
                .unwrap();
        }
        table.constraints = vec![constraint.clone()].into();
        let tx = opener.begin().unwrap();
                    tx.commit_mutations(
                vec![tidb_kv::transaction::BufferMutation::set(
                    tidb_meta::key::table_kv_key(505, 701),
                    tidb_meta::value::serialize_table_info(&table).unwrap(),
                )
                .unwrap()],
                &tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), timeout).0
            )
            .unwrap();
        let mut check_job = Job::default();
        check_job.id = 700;
        check_job.schema_id = 505;
        check_job.table_id = 701;
        check_job.type_ = ActionType::ACTION_ADD_CHECK_CONSTRAINT;
        check_job.state = JobState::RUNNING;
        check_job.schema_state = SchemaState::WRITE_REORGANIZATION;
        check_job.version = JobVersion::V2;
        check_job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
        let mut submitted = constraint;
        submitted.state = SchemaState::WRITE_ONLY;
        check_job.fill_args(Some(GoShared::new(tidb_model::AddCheckConstraintArgs {
            constraint: GoField::new(Some(GoShared::new(submitted))),
        })));
        seed(&mut check_job);
        // Go `onRunOneJobStep`: the pause commits while the step runs.
        let pause_once = {
            let opener = Arc::clone(&opener);
            let fired = AtomicBool::new(false);
            move |_: &mut dyn std::any::Any| {
                if !fired.swap(true, Ordering::SeqCst) {
                    set_job_row_state(&opener, timeout, 700, JobState::PAUSING);
                }
            }
        };
        let pause_during_step =
            tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", pause_once);
        // Go validates before `updateVersionAndTableInfo`: the refused step
        // generates no schema version.
        let raw_schema_version = || {
            use tidb_infoschema::cluster_catalog::MetaSnapshot;
            use tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot;
            let mut tx = opener.begin().unwrap();
            let raw = TransactionMetaSnapshot::new(&mut *tx, timeout)
                .get(&tidb_meta::key::schema_version_kv_key())
                .unwrap()
                .unwrap();
            String::from_utf8(raw).unwrap().parse::<i64>().unwrap()
        };
        let version_before_refusal = raw_schema_version();
        let result = run_persisted_ddl_job(
            opener.clone(),
            700,
            None,
            None,
            &test_backfiller(&opener),
            &barrier,
            &|| Ok(()),
            &|_| panic!("this job must not wait after an action error"),
        );
        drop(pause_during_step);
        assert_eq!(raw_schema_version(), version_before_refusal);
        assert_eq!(result.unwrap(), PersistedDdlJobOutcome::Paused);
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].state, JobState::PAUSED);
        assert_eq!(
            active[0].error_count, 0,
            "the losing error transaction must not count"
        );
        assert!(load_history_persisted_ddl_job(opener.clone(), 700)
            .unwrap()
            .is_none());
        set_job_row_state(&opener, timeout, 700, JobState::QUEUEING);
        // Without a racing control command, the very same error checkpoint
        // drives ordinary rollback and history, even with the retry limit 0.
        set_limit(0);
        // Go master 2098c6222d2: a rolling-back job's error sleeps before the
        // next step, as a non-rollbackable roll-forward does.
        let waits = std::sync::atomic::AtomicUsize::new(0);
        let result = run_persisted_ddl_job(
            opener.clone(),
            700,
            None,
            None,
            &test_backfiller(&opener),
            &barrier,
            &|| Ok(()),
            &|_| {
                waits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            },
        );
        assert_eq!(waits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(result.unwrap(), PersistedDdlJobOutcome::Finished);
        let history = load_history_persisted_ddl_job(opener.clone(), 700)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::ROLLBACK_DONE);
        assert_eq!(history.error_count, 1);
        assert_eq!(
            history.error.as_ref().unwrap().read().rfc_code(),
            "ddl:3819"
        );
        assert_eq!(
            history.error.as_ref().unwrap().read().code().value(),
            tidb_errno::errcode::ErrCheckConstraintViolated as isize
        );
        let sql_error = persisted_job_error(&history.error.as_ref().unwrap().read());
        assert_eq!(sql_error.code, 3819);
        assert_eq!(sql_error.message, "Check constraint 'c' is violated.");

        // Owner replacement between rollback publication and acknowledgement
        // must produce exactly the same worker outcome and SQL history error.
        set_limit(5);
        let tx = opener.begin().unwrap();
                    tx.commit_mutations(
                vec![tidb_kv::transaction::BufferMutation::set(
                    tidb_meta::key::table_kv_key(505, 701),
                    tidb_meta::value::serialize_table_info(&table).unwrap(),
                )
                .unwrap()],
                &tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), timeout).0,
            )
            .unwrap();
        check_job.id = 704;
        seed(&mut check_job);
        barrier.fail.store(true, Ordering::Relaxed);
        let result = run_persisted_ddl_job(
            opener.clone(),
            704,
            None,
            None,
            &test_backfiller(&opener),
            &barrier,
            &|| Ok(()),
            // Go master 2098c6222d2: the rolling-back job's error sleeps
            // after the commit, before the schema sync.
            &|_| Ok(()),
        );
        assert!(matches!(result, Err(ClusterDdlError::SchemaSync(_))));
        assert!(load_history_persisted_ddl_job(opener.clone(), 704)
            .unwrap()
            .is_none());
        barrier.fail.store(false, Ordering::Relaxed);
        assert_eq!(
            run(704, None, &|| Ok(())).unwrap(),
            PersistedDdlJobOutcome::Finished
        );
        let history = load_history_persisted_ddl_job(opener.clone(), 704)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::ROLLBACK_DONE);
        assert_eq!(history.error_count, 1);
        let recovered = persisted_job_error(&history.error.as_ref().unwrap().read());
        assert_eq!(
            history.error.as_ref().unwrap().read().rfc_code(),
            "ddl:3819"
        );
        assert_eq!(
            (recovered.code, recovered.state, recovered.message),
            (sql_error.code, sql_error.state, sql_error.message)
        );

        // Restore the CHECK intermediate state and panic in its step (Go
        // `onRunOneJobStep`, under runOneJobStep's recover). The worker must
        // discard the incomplete action and persist Go's cancellation outcome
        // under the current limit.
        let panic_count = tidb_metrics::panic::PANIC_TOTAL
            .with_label_values(&["ddl-worker"])
            .get();
        set_limit(0);
        let tx = opener.begin().unwrap();
                    tx.commit_mutations(
                vec![tidb_kv::transaction::BufferMutation::set(
                    tidb_meta::key::table_kv_key(505, 701),
                    tidb_meta::value::serialize_table_info(&table).unwrap(),
                )
                .unwrap()],
                &tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), timeout).0,
            )
            .unwrap();
        check_job.id = 702;
        seed(&mut check_job);
        let before_panic_version =
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout)
                .unwrap()
                .schema_meta_version();
        let panicking = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep",
            |_: &mut dyn std::any::Any| panic!("DDL step panic"),
        );
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let lost_owner = || {
            if checks.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(())
            } else {
                Err("owner lost after action panic".into())
            }
        };
        assert!(run_persisted_ddl_job(
            opener.clone(),
            702,
            None,
            None,
            &test_backfiller(&opener),
            &barrier,
            &lost_owner,
            &|_| panic!("lost owner must not wait"),
        )
        .is_err());
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].error_count, 0);
        assert_eq!(active[0].state, JobState::RUNNING);
        let result = run_persisted_ddl_job(
            opener.clone(),
            702,
            None,
            None,
            &test_backfiller(&opener),
            &barrier,
            &|| Ok(()),
            &|_| panic!("this job must not wait after an action error"),
        );
        assert_eq!(result.unwrap(), PersistedDdlJobOutcome::Finished);
        let history = load_history_persisted_ddl_job(opener.clone(), 702)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::CANCELLED);
        assert_eq!(history.error_count, 1);
        let error = history.error.as_ref().unwrap().read();
        assert_eq!(error.class(), tidb_terror::TerrorClass::Ddl);
        assert_eq!(error.code(), tidb_terror::CODE_UNKNOWN);
        drop(panicking);
        let after =
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout).unwrap();
        // Nothing was published: a version the panicking steps generated (in
        // its own transaction, Go `setSchemaVersion`) carries no diff.
        {
            use tidb_infoschema::cluster_catalog::MetaSnapshot;
            use tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot;
            let mut tx = opener.begin().unwrap();
            let mut snapshot = TransactionMetaSnapshot::new(&mut *tx, timeout);
            let raw = snapshot.get(&tidb_meta::key::schema_version_kv_key()).unwrap().unwrap();
            let raw = String::from_utf8(raw).unwrap().parse::<i64>().unwrap();
            for version in before_panic_version + 1..=raw {
                assert!(snapshot.get(&tidb_meta::key::schema_diff_kv_key(version)).unwrap().is_none(), "{version}");
            }
        }
        let stored_table = after
            .stored_schemas()
            .iter()
            .flat_map(|db| db.read().deprecated_tables.iter_deref())
            .find(|table| table.read().id == 701)
            .unwrap();
        let stored_table = stored_table.read();
        assert_eq!(
            stored_table.constraints.get(0).unwrap().read().state,
            SchemaState::WRITE_REORGANIZATION
        );

        // The same panic must not overwrite an ADMIN pause committed while
        // validation was running. Retry reads the new control row instead.
        set_limit(5);
        check_job.id = 703;
        seed(&mut check_job);
        let set_job_state = |state| {
            set_job_row_state(&opener, timeout, 703, state);
        };
        let pause_then_panic = {
            let opener = Arc::clone(&opener);
            // The hook runs first in every step, the pausing one included.
            let panicked = AtomicBool::new(false);
            move |_: &mut dyn std::any::Any| {
                if !panicked.swap(true, Ordering::SeqCst) {
                    set_job_row_state(&opener, timeout, 703, JobState::PAUSING);
                    panic!("DDL step panic");
                }
            }
        };
        let pause_then_panic =
            tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", pause_then_panic);
        // Go `waitBeforeRetry`: a panicked step waits before the next try,
        // saved or not (2135ef001d).
        let waits = std::cell::Cell::new(0);
        let count_wait = |_| {
            waits.set(waits.get() + 1);
            Ok(())
        };
        assert_eq!(
            run_persisted_ddl_job(
                opener.clone(),
                703,
                None,
                None,
                &test_backfiller(&opener),
                &barrier,
                &|| Ok(()),
                &count_wait,
            )
            .unwrap(),
            PersistedDdlJobOutcome::Paused
        );
        assert_eq!(waits.take(), 1);
        let active = load_active_persisted_ddl_jobs(opener.clone(), timeout, 0).unwrap();
        assert_eq!(active[0].state, JobState::PAUSED);
        assert_eq!(active[0].error_count, 0);
        assert!(load_history_persisted_ddl_job(opener.clone(), 703)
            .unwrap()
            .is_none());
        drop(pause_then_panic);
        set_job_state(JobState::QUEUEING);
        // The CHECK step panics once; the cancellation step after it runs.
        let panicked = AtomicBool::new(false);
        let panicking = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep",
            move |_: &mut dyn std::any::Any| {
                if !panicked.swap(true, Ordering::SeqCst) {
                    panic!("DDL step panic");
                }
            },
        );
        assert_eq!(
            run_persisted_ddl_job(
                opener.clone(),
                703,
                None,
                None,
                &test_backfiller(&opener),
                &barrier,
                &|| Ok(()),
                &count_wait,
            )
            .unwrap(),
            PersistedDdlJobOutcome::Finished
        );
        assert_eq!(waits.take(), 1);
        drop(panicking);
        let history = load_history_persisted_ddl_job(opener.clone(), 703)
            .unwrap()
            .unwrap();
        assert_eq!(history.state, JobState::CANCELLED);
        assert_eq!(
            history.error_count, 2,
            "one panic, then normal cancellation"
        );
        assert_eq!(
            history.error.as_ref().unwrap().read().code().value(),
            tidb_errno::errcode::ErrCancelledDDLJob as isize
        );
        let after =
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout).unwrap();
        let stored_table = after
            .stored_schemas()
            .iter()
            .flat_map(|db| db.read().deprecated_tables.iter_deref())
            .find(|table| table.read().id == 701)
            .unwrap();
        let stored_table = stored_table.read();
        assert!(
            stored_table.constraints.is_empty(),
            "cancellation must finish metadata rollback"
        );
        assert_eq!(
            tidb_metrics::panic::PANIC_TOTAL
                .with_label_values(&["ddl-worker"])
                .get(),
            panic_count + 4,
            "record every recovered action panic, including owner loss and a conflicting pause"
        );
    }

    /// Go `handleJobDone`: after the history commit the reorg handles are
    /// cleaned, and only then does the submitting session's done signal
    /// close, so a woken session never reads the job's leftover
    /// `mysql.tidb_ddl_reorg` row (`add_index_runs_as_a_persisted_job_like_go`).
    #[test]
    fn job_done_signal_closes_after_reorg_handles_are_cleaned() {
        if crate::isolate_process_globals() {
            return;
        }
        tidb_vardef::set_enable_mdl(true);
        use crate::real_tikv_ddl::{load_history_persisted_ddl_job, JobDoneCh};
        use tidb_model::{
            ActionType, CreateSchemaArgs, DBInfo, GoField, GoShared, HistoryInfo, Job, JobState,
            JobVersion,
        };
        struct Synced;
        impl DdlSchemaSync for Synced {
            fn owner_id(&self) -> &str {
                "owner"
            }
            fn wait_version_synced(&self, _: i64, _: i64, _: bool) -> Result<(), String> {
                Ok(())
            }
            fn clean_job_versions(&self, _: i64) -> Result<(), String> {
                Ok(())
            }
        }
        let (_pd, opener) = crate::embedded_store::in_process_write_stack().unwrap();
        let opener = Arc::new(opener);
        let timeout = Duration::from_secs(5);
        tidb_session::bootstrap_publish::publish_bootstrap(&opener, timeout).unwrap();
        let mut job = Job::default();
        job.id = 700;
        job.schema_id = 701;
        job.schema_name = "done_signal".into();
        job.type_ = ActionType::ACTION_CREATE_SCHEMA;
        job.state = JobState::QUEUEING;
        job.version = JobVersion::V2;
        job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
        job.fill_args(Some(GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(DBInfo {
                id: 701,
                name: tidb_ast::CiString::new("done_signal"),
                ..Default::default()
            }))),
        })));
        // The job and a reorg handle of its own, as a backfill leaves one.
        insert_job_row(&opener, timeout, &mut job, false, "701", "0", false);
        {
            use tidb_ddl_build::session_pool::DdlSessionPool as _;
            let se = sql_pool(&opener, timeout).open_sql_session().unwrap();
            crate::ddl_reorg_table::init_ddl_reorg_handle(
                &se,
                job.id,
                &crate::cluster_ddl::add_index::ReorgHandle {
                    element_id: 1,
                    element_type: b"_idx_".to_vec(),
                    start_key: Vec::new(),
                    end_key: Vec::new(),
                    physical_id: 701,
                },
            )
            .unwrap();
        }
        let reorg_rows = move |opener: &Arc<
            tidb_store_driver_txn::transaction::TikvStorage<
                tidb_unistore::mock::StorePdClient,
            >,
        >| {
            sql(opener, timeout, "select count(*) from mysql.tidb_ddl_reorg where job_id = 700")[0][0].get_int64()
        };
        assert_eq!(reorg_rows(&opener), 1);

        let done = Arc::new(JobDoneCh::default());
        let waiter = std::thread::spawn({
            let done = Arc::clone(&done);
            let opener = Arc::clone(&opener);
            move || {
                assert!(done.wait_until(std::time::Instant::now() + Duration::from_secs(30)));
                (
                    load_history_persisted_ddl_job(Arc::clone(&opener), 700)
                        .unwrap()
                        .is_some(),
                    reorg_rows(&opener),
                )
            }
        });
        let outcome = run_persisted_ddl_job(
            opener.clone(),
            700,
            Some(&done),
            None,
            &test_backfiller(&opener),
            &Synced,
            &|| Ok(()),
            &|_| panic!("the job must not fail"),
        );
        assert!(matches!(outcome, Ok(PersistedDdlJobOutcome::Finished)));
        assert_eq!(waiter.join().unwrap(), (true, 0));
    }

    #[test]
    fn independent_store_authorities_can_both_own_ddl() {
        use tidb_owner::Manager;
        let first = local_ddl_owner("isolated-ddl-first".to_owned(), u64::MAX - 1);
        let second = local_ddl_owner("isolated-ddl-second".to_owned(), u64::MAX);
        first.campaign_owner(&[]).unwrap();
        second.campaign_owner(&[]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !(first.is_owner() && second.is_owner()) && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(Duration::from_millis(10));
        }
        let both_owned = first.is_owner() && second.is_owner();
        let competing = local_ddl_owner("isolated-ddl-competing".to_owned(), u64::MAX - 1);
        competing.campaign_owner(&[]).unwrap();
        let same_store_exclusive = first.is_owner() && !competing.is_owner();
        competing.close();
        first.close();
        second.close();
        assert!(
            both_owned,
            "independent stores must not compete for the same DDL owner"
        );
        assert!(
            same_store_exclusive,
            "one store must retain a single DDL owner"
        );
    }

    /// Go `flakyStateSyncer`: a watch channel and a state read the test sets.
    #[derive(Default)]
    struct FlakyStateSyncer {
        watch: tidb_goruntime::sync::Mutex<Option<tidb_ddl_serverstate::WatchChan>>,
        rewatches: std::sync::atomic::AtomicUsize,
        fail_read: std::sync::atomic::AtomicBool,
    }

    impl FlakyStateSyncer {
        fn new_watch(&self) -> tidb_goruntime::chan::Sender<tidb_ddl_serverstate::WatchResponse> {
            let (sender, receiver) = tidb_goruntime::chan::bounded(1);
            *self.watch.lock().unwrap() = Some(receiver.into());
            sender
        }
    }

    impl Syncer for FlakyStateSyncer {
        fn init(&self, _: &GoContext) -> Result<(), tidb_ddl_serverstate::Error> {
            Ok(())
        }
        fn update_global_state(
            &self,
            _: &GoContext,
            _: &tidb_ddl_serverstate::StateInfo,
        ) -> Result<(), tidb_ddl_serverstate::Error> {
            Ok(())
        }
        fn get_global_state(
            &self,
            _: &GoContext,
        ) -> Result<tidb_ddl_serverstate::StateInfo, tidb_ddl_serverstate::Error> {
            if self.fail_read.load(Ordering::SeqCst) {
                return Err(tidb_gocontext::CtxError::DeadlineExceeded.into());
            }
            Ok(tidb_ddl_serverstate::StateInfo::new(tidb_ddl_serverstate::STATE_NORMAL_RUNNING))
        }
        fn is_upgrading_state(&self) -> bool {
            false
        }
        fn watch_chan(&self) -> Option<tidb_ddl_serverstate::WatchChan> {
            self.watch.lock().unwrap().clone()
        }
        fn rewatch(&self, _: &GoContext) {
            self.rewatches.fetch_add(1, Ordering::SeqCst);
            // Same as the etcd syncer: none until the new watch is active.
            *self.watch.lock().unwrap() = None;
        }
    }

    /// Go `TestCheckAndUpdateClusterStateRewatchOnError`, and the failed read
    /// of `TestCheckAndUpdateClusterStateRetryAfterFailedRead`.
    #[test]
    fn check_and_update_cluster_state_rewatches_and_reads_again() {
        use tidb_ddl_serverstate::WatchResponse;
        let owner = tidb_owner::MockManager::new(tidb_owner::Context::background(), "1", None, "/owner/key");
        let syncer = FlakyStateSyncer::default();
        let check =
            |need_update| check_and_update_cluster_state(&syncer, &GoContext::background(), &owner, need_update);
        let rewatches = || syncer.rewatches.load(Ordering::SeqCst);

        let events = syncer.new_watch();
        assert_eq!(check(false), Ok(false));
        events.send(WatchResponse::default()).unwrap();
        assert_eq!((check(false), rewatches()), (Ok(false), 0));

        // A failed read is an error, for the caller to read again.
        syncer.fail_read.store(true, Ordering::SeqCst);
        events.send(WatchResponse::default()).unwrap();
        assert!(check(false).is_err());
        syncer.fail_read.store(false, Ordering::SeqCst);

        events.send(WatchResponse { canceled: true, compact_revision: 1, ..Default::default() }).unwrap();
        assert_eq!((check(false), rewatches()), (Ok(true), 1));
        // The new watch is still not active.
        assert_eq!((check(true), rewatches()), (Ok(true), 1));
        let events = syncer.new_watch();
        assert_eq!((check(true), rewatches()), (Ok(false), 1));

        // A closed channel is watched again as well.
        drop(events);
        assert_eq!((check(false), rewatches()), (Ok(true), 2));
    }
}

impl<S> ClusterSchemaSync<S>
where
    S: StoreClient,
{
    fn reload_catalog(&self) -> Result<(), String> {
        // Go `Syncer.Reload`'s `ErrorMockReloadFailed`, before its lock.
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed")
            .is_some_and(|val| val.bool())
        {
            return Err("mock reload failed".to_owned());
        }
        let _reload = self.catalog.lock_reload();
        let current = self.catalog.get_latest();
        let at = reload(&self.opener, self.timeout, &current, &self.catalog)
            .map_err(|error| error.to_string())?;
        tidb_infoschema_issyncer::real_tikv_catalog::note_reload(
            &self.catalog,
            &self.schema_validator,
            current.schema_meta_version(),
            at,
        );
        Ok(())
    }
}

impl<S> SchemaLoader for ClusterSchemaSync<S>
where
    S: StoreClient,
{
    fn reload(&self) -> Result<(), String> {
        self.reload_catalog()
    }
}

impl<S> DdlSchemaSync for ClusterSchemaSync<S>
where
    S: StoreClient,
{
    fn owner_id(&self) -> &str {
        &self.owner_id
    }

    fn info_cache(&self) -> Option<Arc<InfoCache>> {
        Some(Arc::clone(&self.catalog))
    }

    fn wait_version_synced(
        &self,
        ddl_job_id: i64,
        version: i64,
        check_assumed_server: bool,
    ) -> Result<(), String> {
        self.reload_catalog()?;
        let Some(syncer) = self.schema_version_syncer.as_ref() else {
            return Ok(());
        };
        let (context, _cancel) =
            tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout);
        // Go `updateGlobalVersionAndWaitSynced`: `OwnerUpdateGlobalVersion`
        // before the wait. With etcd that write is the notifier's
        // (`notify_schema_version`); the in-memory syncer announces to this
        // node's own reload loop, whose pass wakes the MDL check that
        // acknowledges the version.
        if self.notifier.is_none() {
            if let Err(error) = syncer.owner_update_global_version(&context, version) {
                tidb_ddl_logutil::ddl_logger().info(
                    "update latest schema version failed",
                    &[
                        tidb_log::Field::new("ver", tidb_log::Value::I64(version)),
                        tidb_log::Field::new("error", tidb_log::Value::Str(error.clone())),
                    ],
                );
                if tidb_vardef::is_mdl_enabled(tidb_config_kerneltype::is_next_gen()) {
                    return Err(error);
                }
            }
        }
        syncer
            .wait_version_synced(&context, ddl_job_id, version, check_assumed_server)
            .map(|_summary| ())
    }

    fn clean_job_versions(&self, ddl_job_id: i64) -> Result<(), String> {
        let Some(etcd) = self.notifier.as_ref() else {
            return Ok(());
        };
        tidb_domain_serverinfo::serverinfo_syncer::delete_keys_with_prefix_from_etcd(
            &crate::etcd_ops::EtcdClientOps::new(Arc::clone(etcd)),
            tidb_domain_serverinfo::serverinfo::KEY_OP_DEFAULT_RETRY_CNT,
            tidb_domain_serverinfo::serverinfo::KEY_OP_DEFAULT_TIMEOUT,
            &format!("{}/{ddl_job_id}/", tidb_ddl_util::DDL_ALL_SCHEMA_VERSIONS_BY_JOB),
        )
    }
}

/// A stoppable worker's handle, taken once by whoever stops it first.
fn take_slot<T>(slot: &Mutex<Option<T>>) -> Option<T> {
    slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
}

impl<S> ClusterDdl for RealClusterDdl<S>
where
    S: StoreClient,
{
    /// Go `ddl.close`: the server-state watch, the min-job-id refresher, the
    /// job-version detector and the temp-dir loop stop, the owner campaign
    /// loop breaks (`BreakCampaignLoop`: the process's owner manager keeps
    /// its session until `CloseOwnerManager`; a manager of this DDL's own
    /// closes), the job scheduler stops and the delete-range emulator clears.
    /// A second call finds every worker already taken.
    fn stop(&self) {
        let start_time = std::time::Instant::now();
        self.server_state_cancel.cancel();
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterDDLCloseCancel", &mut ());
        if let Some((stop, worker)) = take_slot(&self.min_job_id_worker) {
            let _ = stop.send(());
            let _ = worker.join();
        }
        if let Some((stop, worker)) = take_slot(&self.job_version_detector) {
            let _ = stop.send(());
            let _ = worker.join();
        }
        if let Some((stop, worker)) = take_slot(&self.clean_up_temp_dir_loop) {
            let _ = stop.send(());
            let _ = worker.join();
        }
        if let Some(worker) = take_slot(&self.clean_dead_table_lock_loop) {
            let _ = worker.join();
        }
        self.owner.break_campaign_loop();
        if !self.owner_is_global {
            self.owner.close();
        }
        self.scheduler.stop();
        // Go `d.delRangeMgr.clear()`, before the session pool closes.
        if let Some(emulator) = self.scheduler.del_range.get() {
            emulator.clear();
        }
        let id = tidb_log::Field::string("ID", self.owner.id());
        tidb_ddl_logutil::ddl_logger()
            .info("DDL closed", &[id.clone(), tidb_log::Field::duration("take time", start_time.elapsed())]);
        tidb_ddl_logutil::ddl_logger().info("stop DDL", &[id]);
    }

    fn update_table_replica_info(
        &self,
        table_id: i64,
        available: bool,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::update_table_replica_info(self, table_id, available, context)
    }

    fn alter_table(
        &self,
        statement: &tidb_ast::AlterTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_table(self, statement, current_db, context)
    }

    fn recover_schema(
        &self,
        name: &str,
        new_name: &str,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::recover_schema(self, name, new_name, current_db, context)
    }

    fn recover_table(
        &self,
        table: &Option<tidb_ast::NamePath>,
        job_id: i64,
        new_name: &str,
        flashback: bool,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::recover_table(
            self, table, job_id, new_name, flashback, current_db, context,
        )
    }

    fn drop_index(
        &self,
        statement: &tidb_ast::DropIndexStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_index(self, statement, current_db, context)
    }

    fn create_index(
        &self,
        statement: &tidb_ast::CreateIndexStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_index(self, statement, current_db, context)
    }

    fn alter_table_set_tiflash_replica(
        &self,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
        reset_available: bool,
        hypo: bool,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_table_set_tiflash_replica(
            self,
            schema,
            table,
            count,
            labels,
            reset_available,
            hypo,
            context,
        )
    }

    fn alter_schema(
        &self,
        name: &str,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_schema(self, name, options, context)
    }

    fn drop_placement_policy(
        &self,
        statement: &tidb_ast::DropPlacementPolicyStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_placement_policy(self, statement, context)
    }

    fn alter_placement_policy(
        &self,
        statement: &tidb_ast::AlterPlacementPolicyStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_placement_policy(self, statement, context)
    }

    fn create_placement_policy(
        &self,
        statement: &tidb_ast::CreatePlacementPolicyStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_placement_policy(self, statement, context)
    }

    fn create_affinity_table_group(
        &self,
        stmt: &tidb_ast::CreateAffinityTableGroupStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_affinity_table_group(self, stmt, context)
    }

    fn drop_affinity_table_group(
        &self,
        stmt: &tidb_ast::DropAffinityTableGroupStmt,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_affinity_table_group(self, stmt, context)
    }

    fn refresh_meta(
        &self,
        schema_id: i64,
        table_id: i64,
        involved_db: &str,
        involved_table: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::refresh_meta(
            self,
            schema_id,
            table_id,
            involved_db,
            involved_table,
            context,
        )
    }

    fn alter_table_mode(
        &self,
        table_mode: tidb_model::TableMode,
        schema_id: i64,
        table_id: i64,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_table_mode(self, table_mode, schema_id, table_id, context)
    }

    fn lock_tables(
        &self,
        locks: &[tidb_ast::TableLock],
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::lock_tables(self, locks, current_db, context)
    }

    fn unlock_tables(
        &self,
        unlock_tables: Vec<tidb_model::TableLockTpInfo>,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::unlock_tables(self, unlock_tables, context)
    }

    fn cleanup_table_lock(
        &self,
        tables: &[tidb_ast::NamePath],
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::cleanup_table_lock(self, tables, current_db, context)
    }

    fn create_masking_policy(
        &self,
        stmt: &tidb_ast::CreateMaskingPolicyStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_masking_policy(self, stmt, current_db, context)
    }

    fn create_materialized_view_log(
        &self,
        stmt: &tidb_ast::CreateMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_materialized_view_log(self, stmt, current_db, context)
    }

    fn create_view(
        &self,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_view(self, schema, name, or_replace, info, context)
    }

    fn do_ddl_job_wrapper(
        &self,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
        job: crate::JobWrapper,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::do_ddl_job_wrapper(self, context, job)
    }

    fn create_schema_with_info(
        &self,
        info: tidb_model::DBInfo,
        on_exist: crate::OnExist,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_schema_with_info(self, info, on_exist, context)
    }

    fn create_table_with_info(
        &self,
        db_name: &str,
        info: tidb_model::TableInfo,
        involving_ref: &[tidb_model::InvolvingSchemaInfo],
        config: crate::CreateTableConfig,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_table_with_info(self, db_name, info, involving_ref, config, context)
    }

    fn batch_create_table_with_info(
        &self,
        db_name: &str,
        infos: Vec<tidb_model::TableInfo>,
        config: crate::CreateTableConfig,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::batch_create_table_with_info(self, db_name, infos, config, context)
    }

    fn create_placement_policy_with_info(
        &self,
        policy: tidb_model::PolicyInfo,
        on_exist: crate::OnExist,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_placement_policy_with_info(self, policy, on_exist, context)
    }

    fn drop_table(
        &self,
        statement: &tidb_ast::DropTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_table(self, statement, current_db, context)
    }

    fn drop_materialized_view_log(
        &self,
        statement: &tidb_ast::DropMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_materialized_view_log(self, statement, current_db, context)
    }

    fn alter_materialized_view_log(
        &self,
        statement: &tidb_ast::AlterMaterializedViewLogStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_materialized_view_log(self, statement, current_db, context)
    }

    fn create_materialized_view(
        &self,
        statement: &tidb_ast::CreateMaterializedViewStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_materialized_view(self, statement, current_db, context)
    }

    fn drop_materialized_view(
        &self,
        statement: &tidb_ast::DropMaterializedViewStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_materialized_view(self, statement, current_db, context)
    }

    fn create_materialized_view_shadow_table(
        &self,
        schema_id: i64,
        schema_name: &str,
        shadow: tidb_model::TableInfo,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_materialized_view_shadow_table(self, schema_id, schema_name, shadow, context)
    }

    fn drop_materialized_view_shadow_table(
        &self,
        schema_name: &str,
        shadow_name: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_materialized_view_shadow_table(self, schema_name, shadow_name, context)
    }

    fn refresh_materialized_view_complete_out_of_place_cutover(
        &self,
        schema_id: i64,
        schema_name: &str,
        view_name: &str,
        args: tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::refresh_materialized_view_complete_out_of_place_cutover(
            self, schema_id, schema_name, view_name, args, context,
        )
    }

    fn alter_materialized_view(
        &self,
        statement: &tidb_ast::AlterMaterializedViewStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_materialized_view(self, statement, current_db, context)
    }

    fn drop_sequence(
        &self,
        statement: &tidb_ast::DropSequenceStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_sequence(self, statement, current_db, context)
    }

    fn rename_table(
        &self,
        statement: &tidb_ast::RenameTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::rename_table(self, statement, current_db, context)
    }

    fn drop_view(
        &self,
        names: &[tidb_ast::NamePath],
        if_exists: bool,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_view(self, names, if_exists, current_db, context)
    }

    fn drop_schema(
        &self,
        name: &str,
        if_exists: bool,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::drop_schema(self, name, if_exists, context)
    }

    fn create_table(
        &self,
        statement: &tidb_ast::CreateTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_table(self, statement, current_db, context)
    }

    fn create_sequence(
        &self,
        statement: &tidb_ast::CreateSequenceStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_sequence(self, statement, current_db, context)
    }

    fn alter_sequence(
        &self,
        statement: &tidb_ast::AlterSequenceStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::alter_sequence(self, statement, current_db, context)
    }

    fn repair_table(
        &self,
        statement: &tidb_ast::RepairTableStmt,
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::repair_table(self, statement, current_db, context)
    }

    fn truncate_table(
        &self,
        statement: &[tidb_ast::Name],
        current_db: &str,
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::truncate_table(self, statement, current_db, context)
    }

    fn create_schema(
        &self,
        name: &str,
        if_not_exists: bool,
        options: &[tidb_ast::DatabaseOption],
        context: &dyn tidb_ddl_build::session_context::DdlSessionContext,
    ) -> Result<ClusterDdlReport, MysqlError> {
        executor::create_schema(self, name, if_not_exists, options, context)
    }

    fn is_owner(&self) -> bool {
        self.owner.is_owner()
    }

    fn owner_manager(&self) -> Option<Arc<dyn tidb_owner::Manager>> {
        Some(Arc::clone(&self.owner))
    }

    fn state_syncer(&self) -> Option<Arc<dyn Syncer>> {
        Some(Arc::clone(&self.server_state))
    }

    fn reload_schema(&self) -> Result<(), String> {
        crate::ddl_job_scheduler::SchemaLoader::reload(self.schema_sync.as_ref())
    }

    fn store_name(&self) -> &'static str {
        self.scheduler.session_pool.store_name()
    }

    fn tiflash_store_count(&self) -> Result<u64, MysqlError> {
        self.opener
            .store()
            .get_tiflash_store_count()
            .map_err(MysqlError::unknown)
    }
}

/// Go `DoDDLJobWrapper` on a synced job: the reorganization's warnings,
/// then a multi-schema change's sub-job warnings as notes
/// (`appendMultiChangeWarningsToOwnerCtx`). A job's own `Warning` never
/// reaches the client.
fn synced_job_warnings(job: &tidb_model::Job) -> Vec<tidb_context::SqlWarn> {
    let mut warnings = Vec::new();
    // Go (bf712cf67f6): a read-only change that published no version left
    // the database as it was.
    if job.type_ == tidb_model::ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY {
        if let Some(binlog) = &job.binlog_info {
            let binlog = binlog.read();
            if let (0, Some(database)) = (binlog.schema_version, &binlog.db_info) {
                let database = database.read();
                warnings.push(tidb_context::SqlWarn::new(
                    tidb_context::WarningLevel::Note,
                    tidb_context::WarnErr::Message(format!(
                        "database {} is already in the {} state",
                        database.name.original(),
                        if database.read_only { "read-only" } else { "read-write" }
                    )),
                ));
            }
        }
    }
    warnings.extend(reorg_meta_warnings(job));
    if job.type_ == tidb_model::ActionType::ACTION_MULTI_SCHEMA_CHANGE {
        if let Some(info) = &job.multi_schema_info {
            for sub in info.read().sub_jobs.iter_deref() {
                if let Some(warning) = &sub.read().warning {
                    warnings.push(tidb_context::SqlWarn::new(
                        tidb_context::WarningLevel::Note,
                        tidb_context::WarnErr::Terror(warning.read().clone()),
                    ));
                }
            }
        }
    }
    warnings
}

/// Go `DoDDLJobWrapper` on a synced job: the reorganization's warnings,
/// each once or summarized by code.
fn reorg_meta_warnings(job: &tidb_model::Job) -> Vec<tidb_context::SqlWarn> {
    let Some(meta) = job.reorg_meta.as_ref() else {
        return Vec::new();
    };
    let meta = meta.read();
    let (Some(warnings), Some(counts)) = (meta.warnings.as_ref(), meta.warnings_count.as_ref())
    else {
        return Vec::new();
    };
    let (warnings, counts) = (warnings.read(), counts.read());
    if warnings.len() != counts.len() {
        if warnings.len() != 0 {
            tidb_ddl_logutil::ddl_logger().info(
                "DDL warnings doesn't match the warnings count",
                &[tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id))],
            );
        }
        return Vec::new();
    }
    warnings
        .iter()
        .filter_map(|(key, warning)| {
            let warning = warning.as_ref()?.read();
            let count = counts.get(key).copied().unwrap_or_default();
            let error = if count == 1 {
                warning.clone()
            } else {
                // Go `dbterror.ClassTypes.Synthesize(warning.Code(), newMsg)`.
                tidb_terror::TerrorError::synthesize(
                    tidb_terror::TerrorClass::Types,
                    warning.code(),
                    format!(
                        "{count} warnings with this error code, first warning: {}",
                        warning.message()
                    ),
                )
            };
            Some(tidb_context::SqlWarn::new(
                tidb_context::WarningLevel::Warning,
                tidb_context::WarnErr::Terror(error),
            ))
        })
        .collect()
}

impl<S> crate::tiflash_replica_manager::TiFlashReplicaControl for RealClusterDdl<S>
where
    S: StoreClient,
{
    fn is_owner(&self) -> bool {
        self.owner.is_owner()
    }

    fn is_tiflash_poll_enabled(&self) -> bool {
        self.enable_tiflash_poll.load(Ordering::SeqCst)
    }

    fn update_replica_status(&self, table_id: i64, available: bool) -> Result<(), (u16, String)> {
        self.update_table_replica_info(
            table_id,
            available,
            &*self.scheduler.session_pool.system_session(),
        )
        .map(|_| ())
        .map_err(|error| (error.code, error.message))
    }

    fn reset_tiflash_replica(
        &self,
        schema: &str,
        table: &str,
        count: u64,
        labels: Vec<String>,
    ) -> Result<(), (u16, String)> {
        self.alter_table_set_tiflash_replica(
            schema,
            table,
            count,
            &labels,
            true,
            false,
            &*self.scheduler.session_pool.system_session(),
        )
        .map(|_| ())
        .map_err(|error| (error.code, error.message))
    }
}

impl<S> Drop for RealClusterDdl<S>
where
    S: StoreClient,
{
    fn drop(&mut self) {
        ClusterDdl::stop(self);
    }
}

/// The index backfill, performed by the very code an `INSERT` uses.
///
/// `TableCommon::create_index_with_context` expresses Go's reorg step: it walks
/// the table's rows, computes each entry from the row, and refuses a UNIQUE
/// index whose existing rows already collide -- leaving the table without the
/// index, which is what TiDB answers too. Nothing about it is
/// cluster-specific; it is the same call the in-process tier makes, over the
/// same `TableStorage` seam, which here is bound to the DDL transaction's
/// snapshot and staging buffer. That reuse is the point: an index whose
/// entries were written by a second implementation would disagree with the one
/// the write path maintains from the next `INSERT` onwards.
/// Auto-id counters read and bumped inside the DDL transaction itself: what a
/// row move that must allocate a fresh `_tidb_rowid` allocates from.
#[derive(Debug)]
struct DdlTransactionAutoIds {
    storage: ClusterTableStorage,
}

use tidb_table::tables::TableAutoId;

impl tidb_table::table_from_meta::TableAutoIds for DdlTransactionAutoIds {
    fn allocator_for(&self, db_id: i64, table: &tidb_model::TableInfo) -> TableAutoId {
        self.over(tidb_autoid::cluster_auto_id::auto_id_key_for(db_id, table))
    }

    fn row_allocator_for(&self, db_id: i64, table: &tidb_model::TableInfo) -> TableAutoId {
        let db_id = if table.auto_id_schema_id == 0 {
            db_id
        } else {
            table.auto_id_schema_id
        };
        self.over(tidb_meta::key::auto_table_id_kv_key(db_id, table.id))
    }

    fn random_allocator_for(&self, db_id: i64, table: &tidb_model::TableInfo) -> TableAutoId {
        self.over(tidb_autoid::cluster_auto_id::auto_random_id_key_for(
            db_id, table,
        ))
    }
}

impl DdlTransactionAutoIds {
    fn over(&self, key: Vec<u8>) -> TableAutoId {
        TableAutoId::over(
            Arc::new(DdlTransactionAutoIdStore {
                storage: Mutex::new(self.storage.clone()),
                key: tidb_kv::Key::from_bytes(key),
            }),
            tidb_autoid::get_step(),
        )
    }
}

/// One counter key, as Go's `alloc4Signed` reads and bumps it, through the DDL
/// transaction's buffer.
#[derive(Debug)]
struct DdlTransactionAutoIdStore {
    storage: Mutex<ClusterTableStorage>,
    key: tidb_kv::Key,
}

impl DdlTransactionAutoIdStore {
    fn last(&self) -> Result<u64, tidb_autoid::AutoIdStoreError> {
        let mut storage = self.storage.lock().expect("auto id storage poisoned");
        match tidb_kv::storage::TableStorage::get(&mut *storage, &self.key) {
            Ok(value) => tidb_meta::value::parse_int_value(&value)
                .map(|value| value as u64)
                .map_err(|error| tidb_terror::MysqlError::of_cause(&error).into()),
            Err(tidb_kv::storage::StorageError::NotFound) => Ok(0),
            Err(error) => Err(error.to_mysql_error().into()),
        }
    }

    fn store(&self, end: u64) -> Result<(), tidb_autoid::AutoIdStoreError> {
        let mut storage = self.storage.lock().expect("auto id storage poisoned");
        tidb_kv::storage::TableStorage::set(
            &mut *storage,
            self.key.clone(),
            tidb_meta::value::encode_int_value(end as i64),
        )
        .map_err(|error| error.to_mysql_error().into())
    }
}

impl tidb_autoid::AutoIdStore for DdlTransactionAutoIdStore {
    fn reserve(
        &self,
        step: u64,
        unsigned: bool,
    ) -> Result<(u64, u64), tidb_autoid::AutoIdStoreError> {
        let base = self.last()?;
        let end = tidb_autoid::advance(base, step, unsigned);
        self.store(end)?;
        Ok((base, end))
    }

    fn next_global(&self) -> Result<u64, tidb_autoid::AutoIdStoreError> {
        Ok(self.last()?.wrapping_add(1))
    }

    fn rebase(
        &self,
        required: u64,
        unsigned: bool,
        _stats: Option<&tidb_autoid::AllocatorRuntimeStats>,
    ) -> Result<(), tidb_autoid::AutoIdStoreError> {
        if tidb_autoid::exceeds(required, self.last()?, unsigned) {
            self.store(required)?;
        }
        Ok(())
    }

    fn force_rebase(
        &self,
        required: u64,
        _unsigned: bool,
    ) -> Result<(), tidb_autoid::AutoIdStoreError> {
        self.store(required)
    }

    fn reset(&self) -> Result<(), tidb_autoid::AutoIdStoreError> {
        self.store(0)
    }
}

#[derive(Clone)]
struct KvTableIndexBackfiller {
    /// The node's row-ID allocators, for the reorg handle's row.
    row_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
    /// The data checks Go runs as restricted SQL through its session pool.
    session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    /// Go `jobCtx.store`'s region cache and PD client.
    region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    /// Go `ddlCtx.autoidCli`.
    auto_ids: Option<Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>,
    /// Go `jobCtx.oldDDLCtx.startMode`.
    start_mode: crate::StartMode,
    /// Go `ddlCtx.ownerManager` and `ddlCtx.ctx`: whether this node still
    /// owns DDL, and whether its worker was stopped; `None` for a worker
    /// that always owns it.
    owner: Option<(Arc<dyn tidb_owner::Manager>, Arc<AtomicBool>)>,
    /// Go `ddlCtx.schemaVersionManager`.
    schema_ver: Arc<crate::SchemaVersionManager>,
    /// Go `jobScheduler.seqAllocator` of the delivering owner term.
    seq_allocator: Arc<AtomicU64>,
    /// Go `jobScheduler.unSyncedTracker` of the delivering owner term.
    unsynced_jobs: Arc<crate::ddl_job_scheduler::UnSyncedJobTracker>,
}

impl KvTableIndexBackfiller {
    fn new(
        row_ids: &Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
        session_pool: &Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
        schema_ver: &Arc<crate::SchemaVersionManager>,
    ) -> Self {
        Self {
            schema_ver: Arc::clone(schema_ver),
            seq_allocator: Arc::default(),
            unsynced_jobs: Arc::default(),
            row_ids: Arc::clone(row_ids),
            session_pool: Arc::clone(session_pool),
            region_store: None,
            auto_ids: None,
            start_mode: crate::StartMode::Normal,
            owner: None,
        }
    }

    fn with_seq_allocator(mut self, seq_allocator: Arc<AtomicU64>) -> Self {
        self.seq_allocator = seq_allocator;
        self
    }

    fn with_unsynced_jobs(mut self, unsynced_jobs: Arc<crate::ddl_job_scheduler::UnSyncedJobTracker>) -> Self {
        self.unsynced_jobs = unsynced_jobs;
        self
    }

    fn with_owner(mut self, owner: Arc<dyn tidb_owner::Manager>, stop: Arc<AtomicBool>) -> Self {
        self.owner = Some((owner, stop));
        self
    }

    fn with_start_mode(mut self, start_mode: crate::StartMode) -> Self {
        self.start_mode = start_mode;
        self
    }

    fn with_region_store(mut self, store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>) -> Self {
        self.region_store = store;
        self
    }

    fn with_auto_ids(mut self, auto_ids: Option<Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>) -> Self {
        self.auto_ids = auto_ids;
        self
    }
}

/// The backfiller a DDL worker reorganizes tables with, over `session_pool`'s
/// sessions and `region_store`'s regions: what Go's backfill operators reach
/// through `sessPool` and the table codecs.
#[must_use]
pub fn new_index_backfiller(
    row_ids: &Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
    session_pool: &Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    schema_ver: &Arc<crate::SchemaVersionManager>,
) -> Arc<dyn IndexBackfiller + Send> {
    Arc::new(KvTableIndexBackfiller::new(row_ids, session_pool, schema_ver).with_region_store(region_store))
}

/// Go `ddlCtx.isOwner`.
fn is_owner(owner: &dyn tidb_owner::Manager) -> bool {
    let is_owner = owner.is_owner();
    tidb_ddl_logutil::ddl_logger().debug(
        "check whether is the DDL owner",
        &[
            tidb_log::Field::new("isOwner", tidb_log::Value::Bool(is_owner)),
            tidb_log::Field::new("selfID", tidb_log::Value::Str(owner.id().to_owned())),
        ],
    );
    if is_owner {
        tidb_metrics::ddl::DDL_COUNTER
            .with_label_values(&[format!("owner_{}", tidb_mysql::consts::TIDB_RELEASE_VERSION).as_str()])
            .inc();
    }
    is_owner
}

/// Go `reorgPartitionWorker.BackfillData`: the table as the job sees it, with
/// the counters a colliding heap row's fresh handle comes from, read and
/// bumped in this batch's transaction.
fn reorg_partition_batch(
    storage: &ClusterTableStorage,
    reorg: &crate::cluster_ddl::add_index::AddIndexReorg,
    physical_id: i64,
    start: &[u8],
    end: &[u8],
    batch_size: usize,
    context: &tidb_tblctx::StaticMutateContext,
) -> Result<tidb_ddl_build::backfilling::ReorgBatch, MysqlError> {
    let ids = DdlTransactionAutoIds { storage: storage.clone() };
    cluster_table(&reorg.table, &AutoIdSource::In { db_id: reorg.schema_id, ids: &ids })?
        .with_new_collation_mode(tidb_datatype::new_collation_enabled())
        .reorg_partition_batch(&mut storage.clone(), physical_id, start, end, batch_size, context)
        .map_err(backfill_failure)
}

/// Go `updateColumnWorker.BackfillData`.
fn update_column_batch(
    table: &mut tidb_table::tables::TableCommon,
    storage: &mut ClusterTableStorage,
    reorg: &crate::cluster_ddl::add_index::AddIndexReorg,
    start: &[u8],
    end: &[u8],
    batch_size: usize,
    context: &tidb_tblctx::StaticMutateContext,
) -> Result<tidb_ddl_build::backfilling::ReorgBatch, MysqlError> {
    let spec = reorg.column.as_ref().ok_or_else(|| {
        exchange_validation_internal("a column rewrite names no column".to_owned())
    })?;
    let old_offset = table
        .columns()
        .iter()
        .position(|column| column.read().id == spec.old_column_id)
        .ok_or_else(|| {
            exchange_validation_internal("the modified column is absent".to_owned())
        })?;
    let changing = table
        .deletable_columns()
        .iter()
        .position(|column| column.read().id == spec.changing_column_id)
        .ok_or_else(|| {
            exchange_validation_internal("the changing column is absent".to_owned())
        })?;
    table
        .update_column_batch(
            storage,
            old_offset,
            changing,
            start,
            end,
            batch_size,
            &RowDecodeContext::for_ddl(context),
            context,
        )
        .map_err(tidb_ddl_build::column_changes::modify_column_error)
}

impl KvTableIndexBackfiller {
    /// The column `check` changes, through Go `checkModifyColumnData` on a
    /// pooled session: a found row is the change's error, any other failure
    /// the step's.
    fn check_column_data(
        &self,
        check: &crate::cluster_ddl::add_index::ColumnDataCheck,
    ) -> Result<Option<MysqlError>, MysqlError> {
        let old_column = check
            .table
            .columns
            .iter_deref()
            .find(|column| column.read().id == check.old_column_id)
            .map(|column| column.read().clone_like_go())
            .ok_or_else(|| exchange_validation_internal("the modified column is absent".to_owned()))?;
        match crate::cluster_ddl::modify_column::check_modify_column_data(
            self.session_pool.as_ref(),
            &check.schema,
            check.table.name.original(),
            &old_column,
            &check.new_column,
            check.check_value_range,
        ) {
            Ok(()) => Ok(None),
            Err((true, error)) => Ok(Some(error)),
            Err((false, error)) => Err(error),
        }
    }
}

impl IndexBackfiller for KvTableIndexBackfiller {
    fn shared(&self) -> Arc<dyn IndexBackfiller + Send> {
        Arc::new(self.clone())
    }

    fn schema_version_manager(&self) -> Arc<crate::SchemaVersionManager> {
        Arc::clone(&self.schema_ver)
    }

    fn seq_allocator(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.seq_allocator)
    }

    fn unsynced_jobs(&self) -> Arc<crate::ddl_job_scheduler::UnSyncedJobTracker> {
        Arc::clone(&self.unsynced_jobs)
    }

    fn check_owner(&self) -> Result<(), String> {
        match &self.owner {
            Some((_, stop)) if stop.load(Ordering::Acquire) => Err("DDL worker stopped".to_owned()),
            Some((owner, _)) if !is_owner(owner.as_ref()) => {
                // If it's not the owner, we will try later, so here just returns an error.
                tidb_ddl_logutil::ddl_logger()
                    .info("DDL is not the DDL owner", &[tidb_log::Field::string("ID", owner.id())]);
                Err("DDL ownership lost".to_owned())
            }
            _ => Ok(()),
        }
    }

    fn session_pool(&self) -> Option<Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>> {
        Some(Arc::clone(&self.session_pool))
    }

    fn region_store(&self) -> Option<Arc<dyn tidb_kv::region_map::RegionStore>> {
        self.region_store.clone()
    }

    fn auto_id_client(&self) -> Option<Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>> {
        self.auto_ids.clone()
    }

    fn start_mode(&self) -> crate::StartMode {
        self.start_mode
    }

    fn system_row_ids(&self) -> Arc<dyn tidb_table::table_from_meta::TableAutoIds> {
        Arc::clone(&self.row_ids)
    }

    /// Go's txn backfill workers over the table as the job holds it, with the
    /// indexes being added written as the table's own: the backfill writes
    /// their real keys (Go `FromBackfill`), and the merge replays the
    /// temporary entries onto them.
    fn has_null_value(
        &self,
        schema: &str,
        table: &tidb_model::TableInfo,
        column_id: i64,
    ) -> Result<bool, MysqlError> {
        let Some(column) = table
            .columns
            .iter_deref()
            .find(|column| column.read().id == column_id)
        else {
            return Ok(false);
        };
        let column = column.read().name.lowercase().to_owned();
        crate::cluster_ddl::modify_column::has_null_value(
            self.session_pool.as_ref(),
            schema,
            table.name.lowercase(),
            &[column.as_str()],
        )}

    fn ingest_chunk_encoder(
        &self,
        reorg: &crate::cluster_ddl::add_index::AddIndexReorg,
        cop_ctx: Arc<tidb_ddl_copr::CopContext>,
    ) -> Result<Box<dyn crate::real_tikv_ddl::IngestChunkEncoder>, MysqlError> {
        let context = reorg_table_mutate_context(&reorg.session_vars);
        let mut table = reorg_table(reorg)?;
        add_partial_index_conditions(&mut table, reorg, &context)?;
        let scanned = cop_ctx
            .base()
            .column_infos
            .iter()
            .enumerate()
            .filter_map(|(output, column)| {
                let column = column.as_ref()?.read();
                (column.id != tidb_model::column::EXTRA_HANDLE_ID).then_some((output, column.offset as usize))
            })
            .collect();
        Ok(Box::new(KvTableIngestChunkEncoder {
            row: vec![Datum::Null; reorg.table.columns.len()],
            table,
            index_ids: reorg.index_ids.clone(),
            context,
            cop_ctx,
            scanned,
        }))
    }

    fn reorg_add_index(
        &self,
        reorg: &crate::cluster_ddl::add_index::AddIndexReorg,
        work: crate::real_tikv_ddl::AddIndexReorgWork<'_>,
        snapshot: Arc<dyn ClusterSnapshot>,
        buffer: &MutationBuffer,
    ) -> Result<crate::real_tikv_ddl::AddIndexReorgAnswer, MysqlError> {
        use crate::real_tikv_ddl::{AddIndexReorgAnswer, AddIndexReorgWork};
        let storage = ClusterTableStorage::new(buffer.clone(), snapshot);
        let context = &reorg_table_mutate_context(&reorg.session_vars);
        let mut table = match work {
            AddIndexReorgWork::PartitionCopy { physical_id, start, end, batch_size } => {
                return reorg_partition_batch(&storage, reorg, physical_id, start, end, batch_size, context)
                    .map(AddIndexReorgAnswer::Batch);
            }
            AddIndexReorgWork::CheckColumn(check) => {
                return self.check_column_data(check).map(AddIndexReorgAnswer::Checked);
            }
            _ => reorg_table(reorg)?,
        };
        match work {
            AddIndexReorgWork::CheckColumn(_) | AddIndexReorgWork::PartitionCopy { .. } => {
                unreachable!("answered above")
            }
            AddIndexReorgWork::UpdateColumn { start, end, batch_size, .. } => {
                update_column_batch(&mut table, &mut storage.clone(), reorg, start, end, batch_size, context)
                    .map(AddIndexReorgAnswer::Batch)
            }
            AddIndexReorgWork::TableRange { physical_id } => table
                .physical_record_range(&mut storage.clone(), physical_id)
                .map(AddIndexReorgAnswer::Range)
                .map_err(backfill_failure),
            AddIndexReorgWork::RangeEndKey { start, end } => {
                tidb_ddl_build::table_backfill::get_range_end_key(&mut storage.clone(), start, end)
                    .map(AddIndexReorgAnswer::EndKey)
                    .map_err(backfill_failure)
            }
            AddIndexReorgWork::Backfill {
                physical_id,
                start,
                end,
                batch_size,
            } => {
                let decode = RowDecodeContext::for_write(context).with_qualifier(&reorg.schema_name.to_string(), reorg.table.name.original());
                add_partial_index_conditions(&mut table, reorg, context)?;
                table
                    .backfill_index_batch(
                        &mut storage.clone(),
                        &reorg.index_ids,
                        physical_id,
                        start,
                        end,
                        batch_size,
                        &decode,
                    )
                    .map(AddIndexReorgAnswer::Batch)
                    .map_err(backfill_failure)
            }
            AddIndexReorgWork::CleanUpGlobalIndex {
                physical_id,
                start,
                end,
                batch_size,
            } => {
                add_partial_index_conditions(&mut table, reorg, context)?;
                table
                .clean_up_global_index_batch(
                    &mut storage.clone(),
                    &reorg.index_ids,
                    physical_id,
                    start,
                    end,
                    batch_size,
                    &RowDecodeContext::for_write(context),
                )
                .map(AddIndexReorgAnswer::Batch)
                .map_err(backfill_failure)
            }
            AddIndexReorgWork::Merge {
                index_id,
                physical_id,
                start,
                end,
                batch_size,
            } => table
                .merge_temp_index_batch(
                    &mut storage.clone(),
                    index_id,
                    physical_id,
                    start,
                    end,
                    batch_size,
                )
                .map(AddIndexReorgAnswer::Batch)
                .map_err(backfill_failure),
        }
    }

    fn stage_exchange_partition_check(
        &self,
        plan: &ExchangePartitionValidation,
        snapshot: Arc<dyn ClusterSnapshot>,
        buffer: &MutationBuffer,
    ) -> Result<(), MysqlError> {
        self.validate_exchange_partition(plan, snapshot, buffer)
    }

    /// Go `checkForeignKeyConstrain`: a restricted query on a pooled
    /// session, reading committed rows.
    fn stage_foreign_key_check(
        &self,
        plan: &tidb_ddl_build::session_pool::ForeignKeyCheck,
        _snapshot: Arc<dyn ClusterSnapshot>,
        _buffer: &MutationBuffer,
    ) -> Result<(), MysqlError> {
        crate::cluster_ddl::foreign_key::check_foreign_key_constrain(self.session_pool.as_ref(), plan)}
    fn stage_cache_table_check(
        &self,
        table: &tidb_model::TableInfo,
        snapshot: Arc<dyn ClusterSnapshot>,
        buffer: &MutationBuffer,
    ) -> Result<(), MysqlError> {
        let mut storage = ClusterTableStorage::new(buffer.clone(), snapshot);
        let mut probe = cluster_table(table, &AutoIdSource::Unavailable)?;
        probe.enable_cache(&mut storage).map_err(|error| {
            let error = match error {
                tidb_table::tables::KvTableError::Mysql(error) => error,
                other => tidb_terror::MysqlError::unknown(format!(
                    "cache table size check failed: {other:?}"
                )),
            };
            error
        })
    }
}

impl KvTableIndexBackfiller {
    /// Go `checkExchangePartitionRecordValidation`: restricted queries on
    /// pooled sessions, reading committed rows.
    fn validate_exchange_partition(
        &self,
        plan: &ExchangePartitionValidation,
        _snapshot: Arc<dyn ClusterSnapshot>,
        _buffer: &MutationBuffer,
    ) -> Result<(), MysqlError> {
        crate::cluster_ddl::exchange_partition::check_exchange_partition_record_validation(
            self.session_pool.as_ref(),
            plan,
        )}
}

/// Go `dbterror.ErrCheckConstraintIsViolated.GenWithStackByArgs(constr.Name.L)`.
#[cfg(test)]
fn check_constraint_violated(constraint_name: &str) -> DdlPlanError {
    use tidb_hack::GoToLower;
    tidb_dbterror::ERR_CHECK_CONSTRAINT_IS_VIOLATED
        .gen_with_stack_by_args(&[tidb_mysql::errors::FormatArg::from(
            constraint_name.go_to_lower(),
        )])
        .into()
}

fn exchange_validation_internal(message: String) -> MysqlError {
    tidb_terror::MysqlError::unknown(message)
}

/// Preserve the shared table/expression error identity through DDL rollback.
fn backfill_failure(error: tidb_table::tables::KvTableError) -> MysqlError {
    let error = tidb_ddl_build::table_backfill::index_backfill_error(error);
    error
}


/// The table an ADD INDEX backfill writes through: the indexes being added
/// as public ones.
fn reorg_table(
    reorg: &crate::cluster_ddl::add_index::AddIndexReorg,
) -> Result<tidb_table::tables::TableCommon, MysqlError> {
    let info = reorg.table.clone_like_go();
    for index in info.indices.iter_deref() {
        let mut index = index.write();
        if reorg.index_ids.contains(&index.id) {
            index.state = tidb_model::SchemaState::PUBLIC;
            index.backfill_state = tidb_model::BackfillState::INAPPLICABLE;
        }
    }
    Ok(cluster_table(&info, &AutoIdSource::Unavailable)?
        .with_new_collation_mode(tidb_datatype::new_collation_enabled()))
}

/// A partial index's entries are the rows its condition holds for (Go
/// `buildIndexConditionChecker` in the backfill).
fn add_partial_index_conditions(
    table: &mut tidb_table::tables::TableCommon,
    reorg: &crate::cluster_ddl::add_index::AddIndexReorg,
    context: &tidb_tblctx::StaticMutateContext,
) -> Result<(), MysqlError> {
    for index in reorg.table.indices.iter_deref() {
        let index = index.read();
        if !reorg.index_ids.contains(&index.id) || !index.has_condition() {
            continue;
        }
        let condition = index
            .condition_expr()
            .map_err(|error| exchange_validation_internal(error.message))?;
        table
            .add_partial_index_condition(
                index.id,
                index.name.original(),
                &condition,
                &tidb_tblctx::MutateContext::session_zone(context),
                tidb_exprctx::Columns::like_default_escape(context),
            )
            .map_err(backfill_failure)?;
    }
    Ok(())
}

/// Go `indexIngestWorker`: the table, its index condition checkers
/// (`initIndexConditionCheckers`) and the session settings (`initSessCtx`)
/// `writeChunk` encodes a chunk's rows with, built once per worker.
struct KvTableIngestChunkEncoder {
    table: tidb_table::tables::TableCommon,
    index_ids: Vec<i64>,
    context: tidb_tblctx::StaticMutateContext,
    cop_ctx: Arc<tidb_ddl_copr::CopContext>,
    /// The scan's output offset of each table column it reads, with the
    /// column's offset in the table.
    scanned: Vec<(usize, usize)>,
    /// One row in table order, reused; a column the scan does not read stays
    /// NULL.
    row: Vec<Datum>,
}

impl KvTableIngestChunkEncoder {
    /// Go `BuildHandle` over the handle columns of `chunk_row`, which
    /// `self.row` already holds.
    fn build_handle(&self, chunk_row: &tidb_chunk::row::Row<'_>) -> Result<TableHandle, tidb_table::tables::KvTableError> {
        let base = self.cop_ctx.base();
        if base.primary_key_info.is_some() {
            let zone = tidb_tblctx::MutateContext::session_zone(&self.context);
            return self.table.handle_of_row(&self.row, &zone, 0, None);
        }
        let offset = base.handle_output_offsets[0];
        // Go `pkDts[0].GetInt64()`, which reads an unsigned handle's bits.
        match chunk_row.get_datum(offset, &base.field_types[offset]) {
            Datum::Int(value) => Ok(TableHandle::Int(value)),
            Datum::UInt(value) => Ok(TableHandle::Int(value as i64)),
            other => Err(tidb_table::tables::KvTableError::Decode(format!("a row handle is {other:?}"))),
        }
    }
}

impl crate::real_tikv_ddl::IngestChunkEncoder for KvTableIngestChunkEncoder {
    fn encode(
        &mut self,
        physical_id: i64,
        chunk: &tidb_chunk::chunk::Chunk,
        skip_conditions: bool,
    ) -> Result<Vec<tidb_ddl_build::table_backfill::IndexKV>, MysqlError> {
        let cop_ctx = Arc::clone(&self.cop_ctx);
        let field_types = &cop_ctx.base().field_types;
        let mut entries = Vec::new();
        for row in 0..chunk.num_rows() {
            let chunk_row = chunk.get_row(row);
            for (output, column) in &self.scanned {
                chunk_row.datum_with_buffer(*output, &field_types[*output], &mut self.row[*column]);
            }
            let handle = self.build_handle(&chunk_row).map_err(backfill_failure)?;
            tidb_ddl_build::table_backfill::encode_index_kvs(
                &self.table,
                &self.index_ids,
                physical_id,
                (&handle, &self.row),
                skip_conditions,
                &tidb_tblctx::MutateContext::session_zone(&self.context),
                &mut entries,
            )
            .map_err(backfill_failure)?;
        }
        Ok(entries)
    }
}

/// Go `newReorgTableMutateContext(newReorgExprCtxWithReorgMeta(job.ReorgMeta))`:
/// the table context a reorganization batch writes under, the job's SQL
/// mode and location with no session.
#[must_use]
fn reorg_table_mutate_context(
    vars: &tidb_ddl_build::session_pool::ReorgSessionVars,
) -> tidb_tblctx::StaticMutateContext {
    tidb_tblctx::StaticMutateContext::for_reorg_meta(vars.sql_mode, vars.time_zone.clone())
}

#[cfg(test)]
mod reorg_context_tests {
    use super::*;
    use tidb_datatype::SessionTimeZone;
    use tidb_tblctx::MutateContext;

    /// The statement context the worker built for a reorganization before it
    /// held Go's `reorgTableMutateContext` (Go `newReorgSessCtx`) over the
    /// job's SQL mode and time zone. Go's reorganization reads the current time
    /// in the job's zone, as a NULL bound for a `TIMESTAMP NOT NULL` column does.
    fn reorg_statement_context(vars: &tidb_ddl_build::session_pool::ReorgSessionVars) -> tidb_sessionctx::StmtContext {
        tidb_ddl_build::table_info_build::default_ddl_statement_context()
            .with_ddl_sql_mode(vars.sql_mode)
            .with_lazy_clock(None, vars.time_zone.clone())
            .for_reorg()
    }

    /// Every value the table layer and expression evaluation read from a
    /// reorganization's context, and from its `for_reorg` derivative.
    fn fingerprint(ctx: &dyn MutateContext) -> Vec<String> {
        let mut values = vec![
            format!("{:?}", ctx.write_conversion_flags()),
            format!("{:?}", ctx.strict()),
            format!("{:?}", ctx.ignore_err()),
            format!("{:?}", ctx.new_collation_enabled()),
            format!("{:?}", ctx.pessimistic_transaction()),
            format!("{:?}", ctx.pessimistic_check_in_prewrite()),
            format!("{:?}", ctx.optimistic_transaction()),
            format!("{:?}", ctx.writes_untouched_indices()),
            format!("{:?}", ctx.tmp_table_max_size()),
            format!("{:?}", ctx.reorg_type_flags_with_sql_mode()),
            format!("{:?}", ctx.query_default_conversion_flags()),
            format!("{:?}", ctx.show_default_conversion_flags()),
            format!("{:?}", ctx.session_zone()),
            format!("{:?}", ctx.type_flags()),
            format!("{:?}", ctx.truncate_level()),
            format!("{:?}", ctx.division_by_zero_level()),
            format!("{:?}", ctx.strict_sql_mode()),
            format!("{:?}", ctx.date_modes()),
            format!("{:?}", ctx.time_zone()),
            format!("{:?}", ctx.connection_charset_info()),
            format!("{:?}", ctx.like_default_escape()),
            format!("{:?}", ctx.no_unsigned_subtraction()),
            format!("{:?}", ctx.sysdate_is_now()),
            format!("{:?}", ctx.max_allowed_packet()),
            format!("{:?}", ctx.div_precision_increment()),
            format!("{:?}", ctx.default_week_format()),
            format!("{:?}", ctx.windowing_use_high_precision()),
            format!("{:?}", ctx.current_database()),
            format!("{:?}", ctx.connection_id()),
            // The clock's offset in the job's zone; its instant is "now".
            format!("{:?}", ctx.now().map(|(_, _, offset)| offset)),
        ];
        ctx.append_warning(1292, "w");
        values.push(format!("{:?}", ctx.take_warnings()));
        values
    }

    /// Go's `reorgTableMutateContext` over `newReorgExprCtxWithReorgMeta`
    /// reads as the statement context the worker used to build for a
    /// reorganization, for every SQL-mode shape and zone kind a job carries.
    #[test]
    fn the_reorg_table_context_reads_as_the_reorg_statement_did() {
        let modes = [
            tidb_mysql::DefaultSQLMode,
            "",
            "STRICT_ALL_TABLES",
            "ALLOW_INVALID_DATES",
            "NO_ZERO_DATE,NO_ZERO_IN_DATE",
            "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO",
        ];
        let zones = [
            SessionTimeZone::utc(),
            SessionTimeZone::Fixed {
                name: ("+08:00".to_owned()).into(),
                offset_secs: 8 * 3600,
            },
            SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/New_York").unwrap()),
        ];
        for mode in modes {
            let sql_mode = tidb_mysql::get_sql_mode(mode).expect("a valid SQL mode").0;
            for zone in &zones {
                let vars = tidb_ddl_build::session_pool::ReorgSessionVars {
                    sql_mode,
                    time_zone: zone.clone(),
                };
                let statement = reorg_statement_context(&vars);
                let table = reorg_table_mutate_context(&vars);
                assert_eq!(fingerprint(&table), fingerprint(&statement), "{mode} {zone:?}");
                assert_eq!(
                    fingerprint(&*MutateContext::for_reorg(&table)),
                    fingerprint(&*MutateContext::for_reorg(&statement)),
                    "{mode} {zone:?} for_reorg"
                );
            }
        }
    }
}

#[cfg(test)]
mod classic_compatibility_tests {
    use super::*;
    use tidb_goruntime::sync::Mutex;
    use tidb_meta::transaction::MemoryTransaction;

    /// Go `mockstore.NewMockStore` as the detector uses it: one meta
    /// keyspace, and Go `mockCommitErrorInNewTxn` as `commit_error`.
    #[derive(Default)]
    struct MockStore {
        data: Mutex<MemoryTransaction>,
        commit_error: std::sync::atomic::AtomicBool,
    }

    impl tidb_meta::MetaStore for MockStore {
        fn run_in_new_txn(
            &self,
            _ctx: &tidb_gocontext::Context,
            _source_type: &str,
            _retryable: bool,
            f: &mut dyn FnMut(&mut dyn tidb_meta::transaction::MetaTransaction) -> tidb_meta::Result<()>,
        ) -> Result<(), String> {
            let mut data = self.data.lock().unwrap();
            let mut txn = data.clone();
            f(&mut txn).map_err(|error| error.to_string())?;
            if self.commit_error.load(std::sync::atomic::Ordering::SeqCst) {
                return Err("mock commit error".to_owned());
            }
            *data = txn;
            Ok(())
        }
    }

    impl MockStore {
        fn legacy_disabled(&self) -> bool {
            let mut txn = self.data.lock().unwrap().clone();
            tidb_meta::transaction::Mutator::new(&mut txn).get_legacy_ecdsa_session_token_disabled().unwrap()
        }
    }

    fn reset() {
        tidb_model::set_job_ver_in_use(tidb_model::JobVersion::V1);
        tidb_model::index::set_global_index_v_1_supported(false);
        tidb_vardef::set_legacy_ecdsa_session_token_disabled(tidb_config_kerneltype::is_next_gen());
    }

    const MOCK_GET_ALL_SERVER_INFO: &str = "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo";

    fn mock_get_all_server_info(versions: &[&str]) {
        let infos: serde_json::Map<String, serde_json::Value> = versions
            .iter()
            .enumerate()
            .map(|(i, version)| {
                let mut info = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
                info.static_info.version_info.version = (*version).to_owned();
                (format!("node{i}"), serde_json::from_slice(&info.marshal().unwrap()).unwrap())
            })
            .collect();
        let json = serde_json::Value::Object(infos).to_string();
        tidb_failpoint::enable(MOCK_GET_ALL_SERVER_INFO, &format!("return(`{json}`)")).unwrap();
    }

    fn syncer() -> Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer> {
        Arc::new(tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(Default::default(), None))
    }

    /// Go `TestDetectAndUpdateClassicCompatibility`.
    #[test]
    fn detect_and_update_classic_compatibility_test() {
        let original_disabled = tidb_vardef::is_legacy_ecdsa_session_token_disabled();
        let server_info = syncer();
        let store = Arc::new(MockStore::default());
        // other ut in the same address space might change it
        reset();
        assert_eq!(tidb_model::get_job_ver_in_use(), tidb_model::JobVersion::V1);
        assert!(!tidb_model::index::get_global_index_v_1_supported());

        // in ut
        reset();
        assert!(detect_and_update_classic_compatibility(false, &server_info, store.clone()).is_none());
        assert_eq!(tidb_model::get_job_ver_in_use(), tidb_model::JobVersion::V2);
        assert!(tidb_model::index::get_global_index_v_1_supported());

        // all support v2 and global index v1
        reset();
        mock_get_all_server_info(&[
            "8.0.11-TiDB-v8.5.6-alpha-228-g650888fea7-dirty",
            "8.0.11-TiDB-v9.0.0",
            "8.0.11-TiDB-8.5.6-beta",
        ]);
        let _ = detect_and_update_classic_compatibility_once(&server_info, store.as_ref());
        assert_eq!(tidb_model::get_job_ver_in_use(), tidb_model::JobVersion::V2);
        assert!(tidb_model::index::get_global_index_v_1_supported());

        // all support v2 but not global index v1
        reset();
        mock_get_all_server_info(&["8.0.11-TiDB-v8.4.0", "8.0.11-TiDB-v8.5.5"]);
        let _ = detect_and_update_classic_compatibility_once(&server_info, store.as_ref());
        assert_eq!(tidb_model::get_job_ver_in_use(), tidb_model::JobVersion::V2);
        assert!(!tidb_model::index::get_global_index_v_1_supported());

        // v1 first, later all support v2 and global index v1
        reset();
        let interval = DETECT_CLASSIC_COMPATIBILITY_INTERVAL.swap(1_000_000, std::sync::atomic::Ordering::SeqCst);
        // unknown version
        mock_get_all_server_info(&["unknown"]);
        let iterate_cnt = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let _after_once = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterDetectAndUpdateClassicCompatibilityOnce",
            {
                let iterate_cnt = Arc::clone(&iterate_cnt);
                move |_: &mut dyn std::any::Any| {
                    let n = iterate_cnt.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    let v2 = tidb_model::get_job_ver_in_use() == tidb_model::JobVersion::V2;
                    let global = tidb_model::index::get_global_index_v_1_supported();
                    let legacy_disabled = tidb_vardef::is_legacy_ecdsa_session_token_disabled();
                    match n {
                        1 => {
                            assert!(!v2 && !global);
                            // user set version explicitly in config
                            mock_get_all_server_info(&["9.0.0-xxx"]);
                        }
                        2 => {
                            assert!(!v2 && !global);
                            // invalid version
                            mock_get_all_server_info(&["xxx"]);
                        }
                        3 => {
                            assert!(!v2 && !global);
                            // less than 8.4.0
                            mock_get_all_server_info(&["8.0.11-TiDB-8.3.0"]);
                        }
                        4 => {
                            assert!(!v2 && !global);
                            // upgrade case
                            mock_get_all_server_info(&["8.0.11-TiDB-v8.3.0", "8.0.11-TiDB-v8.3.0", "8.0.11-TiDB-v8.4.0"]);
                        }
                        5 => {
                            assert!(!v2 && !global);
                            // all support job v2 but not global index v1
                            mock_get_all_server_info(&["8.0.11-TiDB-v8.4.0", "8.0.11-TiDB-v8.4.0", "8.0.11-TiDB-v8.4.0"]);
                        }
                        6 => {
                            assert!(v2 && !global);
                            // upgrade to version supporting global index v1
                            mock_get_all_server_info(&["8.0.11-TiDB-v8.5.6", "8.0.11-TiDB-v8.5.6", "8.0.11-TiDB-v8.5.6"]);
                        }
                        7 if tidb_config_kerneltype::is_classic() => {
                            assert!(v2 && global && !legacy_disabled);
                            mock_get_all_server_info(&["8.0.11-TiDB-v8.5.9", "8.0.11-TiDB-v8.5.9"]);
                        }
                        _ => assert!(v2 && global && legacy_disabled),
                    }
                }
            },
        );
        let (_stop, worker) = detect_and_update_classic_compatibility(true, &server_info, store.clone())
            .expect("the detector keeps polling");
        worker.join().unwrap();
        DETECT_CLASSIC_COMPATIBILITY_INTERVAL.store(interval, std::sync::atomic::Ordering::SeqCst);
        let expected = if tidb_config_kerneltype::is_classic() { 8 } else { 7 };
        assert_eq!(iterate_cnt.load(std::sync::atomic::Ordering::SeqCst), expected);

        if tidb_config_kerneltype::is_classic() {
            // legacy ECDSA upgrade gate
            for (name, versions, disabled) in [
                ("empty registry", &[][..], false),
                ("unknown version", &["unknown"][..], false),
                ("invalid version", &["8.0.11-TiDB-invalid"][..], false),
                ("mixed versions", &["8.0.11-TiDB-v8.5.8", "8.0.11-TiDB-v8.5.9"][..], false),
                ("prerelease", &["8.0.11-TiDB-v8.5.9-alpha"][..], true),
                ("minimum version", &["8.0.11-TiDB-v8.5.9", "8.0.11-TiDB-v8.5.9"][..], true),
                ("newer versions", &["8.0.11-TiDB-v8.5.9", "8.0.11-TiDB-v9.0.0-alpha"][..], true),
            ] {
                reset();
                let store = MockStore::default();
                mock_get_all_server_info(versions);
                detect_and_update_classic_compatibility_once(&server_info, &store).unwrap();
                assert_eq!(tidb_vardef::is_legacy_ecdsa_session_token_disabled(), disabled, "{name}");
                assert_eq!(store.legacy_disabled(), disabled, "{name}");
            }

            // persist before disabling and never re-enable
            reset();
            let store = MockStore::default();
            mock_get_all_server_info(&["8.0.11-TiDB-v8.5.9"]);
            store.commit_error.store(true, std::sync::atomic::Ordering::SeqCst);
            let error = detect_and_update_classic_compatibility_once(&server_info, &store).unwrap_err();
            assert!(error.contains("mock commit error"), "{error}");
            assert!(!tidb_vardef::is_legacy_ecdsa_session_token_disabled());
            store.commit_error.store(false, std::sync::atomic::Ordering::SeqCst);
            detect_and_update_classic_compatibility_once(&server_info, &store).unwrap();
            assert!(tidb_vardef::is_legacy_ecdsa_session_token_disabled());
            // A restarted node must observe the persisted switch, even with
            // old or unknown server versions. A completed transition cannot
            // be reversed.
            tidb_vardef::set_legacy_ecdsa_session_token_disabled(false);
            mock_get_all_server_info(&["unknown"]);
            detect_and_update_classic_compatibility_once(&server_info, &store).unwrap();
            assert!(tidb_vardef::is_legacy_ecdsa_session_token_disabled());
            mock_get_all_server_info(&["8.0.11-TiDB-v8.5.8"]);
            detect_and_update_classic_compatibility_once(&server_info, &store).unwrap();
            assert!(tidb_vardef::is_legacy_ecdsa_session_token_disabled());
            tidb_vardef::set_legacy_ecdsa_session_token_disabled(false);
            tidb_failpoint::enable(MOCK_GET_ALL_SERVER_INFO, "return(\"invalid JSON\")").unwrap();
            assert!(detect_and_update_classic_compatibility_once(&server_info, &store).is_err());
            assert!(tidb_vardef::is_legacy_ecdsa_session_token_disabled());
        }
        tidb_failpoint::disable(MOCK_GET_ALL_SERVER_INFO);
        reset();
        tidb_vardef::set_legacy_ecdsa_session_token_disabled(original_disabled);
    }
}

/// The event of Go `deliveryJob`, for a job whose statement had a trace ID.
fn trace_delivery_job(ctx: &tikv_client::trace::TraceContext, job: &tidb_model::Job) {
    if !tidb_traceevent::is_enabled(TraceCategory::DDL_JOB) {
        return;
    }
    let trace_id = crate::real_tikv_ddl::job_trace_id(job);
    if trace_id.is_empty() {
        return;
    }
    tidb_traceevent::trace_client_event(
        ctx,
        TraceCategory::DDL_JOB,
        "deliveryJob",
        vec![
            tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
            tidb_log::Field::new("traceID", tidb_log::Value::Str(hex::encode(trace_id))),
        ],
    );
}
