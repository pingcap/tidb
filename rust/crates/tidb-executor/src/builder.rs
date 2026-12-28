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

//! Go `pkg/executor/builder.go`'s `executorBuilder.build` over the common
//! plans and each executor's `Next`: `SimpleExec`, `DDLExec`, the ADMIN
//! executors, IMPORT INTO, the materialized-view executors and the small
//! single-purpose ones, and [`ExecutorBuilder`], which builds the executors of
//! queries and DML from their physical plans.

use tidb_hack::collect::CollectResults;
use tidb_planner::stmt_ctx::PlannerStmtCtx as _;
use crate::mem_table_retrieval::StmtMemTableRetrieval as _;
use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::time::Instant;
use crate::access_path::HandleOutputColumn;
use crate::access_path::LookupProbePart;
use tidb_executor_join::index_lookup::LookupProbeBound;
use crate::apply::NestedLoopApplyExec;
use tidb_executor_internal_exec::index_usage_reporter::CopIndexUsageExec;
use tidb_executor_internal_exec::Executor;
use tidb_executor_internal_exec::ExecutorMeta;
use tidb_executor_join::executor::HashJoinV2Executor;
use tidb_executor_join::executor::HashJoinV2Plan;
use crate::index_merge_reader::IndexMergeReaderExecutor;
use crate::index_merge_reader::MergeByItem;
use crate::index_merge_reader::PartialHandleSource;
use tidb_executor_join::join::IndexLookupPlan;
use tidb_executor_join::join::IndexLookupSource;
use tidb_executor_join::join::IndexProbeKeyDomain;
use tidb_executor_join::join::JoinExec;
use tidb_executor_join::join::JoinKind;
use tidb_executor_join::joiner::new_joiner;
use tidb_executor_join::joiner::JoinType as JoinerType;
use tidb_executor_join::joiner::JoinerChunkSizes;
use tidb_executor_join::merge_join::{MergeJoinBuild, MergeJoinExec, MergeJoinTable};
use tidb_table::tables::RowDecodeContext;
use crate::limit::LimitExec;
use crate::mem_table::MemTableSourceExec;
use crate::physical_cte::CteExec;
use crate::physical_cte::CteProducer;
use crate::physical_cte::CteTableReaderExec;
use crate::physical_cte::SharedCteProducer;
use crate::physical_cte::SharedCteStorage;
use crate::projection::ProjectionExec;
use crate::select_lock::SelectLockExec;
use crate::select_lock::SelectedRecordKey;
use crate::selection::SelectionExec;
use tidb_executor_sortexec::SortExec;
use tidb_expression_aggregation::ByItems;
use crate::table_dual::TableDualExec;
use crate::table_sample::EmptySampler;
use crate::table_sample::SampleOutputColumn;
use crate::table_sample::TableRegionSampler;
use crate::table_sample::TableSampleExecutor;
use tidb_executor_sortexec::topn::TopNExec;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_datatype::FieldTypeCode;
use tidb_expression_aggregation::AggFuncDesc;
use tidb_expression_aggregation::AggFunctionMode;
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_hack::GoCaseCompare;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_physicalop::BatchPointGetPlan;
use tidb_planner_core_operator_physicalop::PhysicalIndexScan;
use tidb_planner_core_operator_physicalop::PhysicalMemTable;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_planner_core_operator_physicalop::PointGetPlan;
use tidb_planner_core_operator_physicalop::PhysicalTableSample;
use tidb_planner_core_operator_physicalop::PhysicalTableScan;
use tidb_infoschema::SessionExtendedInfoSchema;
use crate::batch_point_get::batch_point_get_executor;
use crate::index_merge_reader::{build_partial_index_worker, build_partial_table_worker, index_merge_partition_indexes};
use crate::internal_exec::{GoExecutorTrace, SqlKillerCheckExec, go_executor_next_region};
use crate::mem_reader::{build_mem_index_lookup_reader, build_mem_index_merge_reader, build_mem_index_reader, build_mem_table_reader, temporary_table_snapshot, union_cache_under_buffer};
use crate::mem_table_retrieval::{MEMTABLE_RETRIEVER_TABLES, MEMTABLE_RETRIEVER_UNCHARGED_TABLES, MemoryTableRowsOrRetriever, cluster_table_reader_read, memory_table_rows, retrieval_error};
use crate::point_get::{point_get_executor, register_snapshot_stats_on_close, with_select_lock};
use tidb_ast::Stmt;
use tidb_driver_error::DriverError;
use tidb_planner::common_plans::Plan;

use crate::StmtOutput;

/// What the executors `executorBuilder.build` builds reach through `sctx`
/// beyond their own session traits.
pub trait BuildSession:
    crate::simple::exec::SimpleExec
    + crate::ddl_exec::TemporaryTableDdlExec
    + crate::import_into::ImportIntoExec
    + crate::mview::MvSession
    + crate::show::exec::ShowExec
{
    /// Go's account executors (`SimpleExec`'s user, role and password arms,
    /// `GrantExec`, `RevokeExec`) over the domain's privilege tables: a
    /// system session's transaction around `run`, then
    /// `NotifyUpdatePrivilege`.
    ///
    /// # Errors
    ///
    /// `run`'s, or the system session's.
    fn with_account_service(
        &mut self,
        stmt: &Stmt,
        run: &mut dyn FnMut(&mut Self) -> Result<Option<StmtOutput>, DriverError>,
    ) -> Result<Option<StmtOutput>, DriverError>;
    /// Whether `stmt` is an account statement (its executor writes the
    /// privilege tables).
    fn is_account_statement(&self, stmt: &Stmt) -> bool;
    /// The statement's text in the client's character set, which a refresh
    /// records.
    fn client_statement_sql(&self, stmt: &Stmt) -> String;
    /// Go `SetConfigExec`'s servers: the `TestSetConfigServerInfoKey`
    /// value, else `infoschema.GetClusterServerInfo`.
    ///
    /// # Errors
    ///
    /// The topology read's failure.
    fn set_config_server_info(
        &self,
        warnings: &mut Vec<String>,
    ) -> Result<Vec<tidb_domain::cluster_topology::ClusterServer>, String>;
    /// Go `infoschema.GetStoreServerInfo(sctx.GetStore())`: the stores PD
    /// lists.
    ///
    /// # Errors
    ///
    /// The PD request's failure.
    fn get_store_server_info(&self) -> Result<Vec<tidb_domain::cluster_topology::ClusterServer>, String>;
    /// Go `sctx.GetStore().(tikv.Storage)`'s client of the TiFlash stores,
    /// `None` for a session on no such store.
    fn tiflash_client(&self) -> Option<std::sync::Arc<dyn tidb_kv::tiflash_client::TiFlashClient>>;
    /// The domain's cluster config client (Go `InternalHTTPClient`'s
    /// scheme and transport).
    ///
    /// # Errors
    ///
    /// A client that cannot be built.
    fn cluster_config_client(&self) -> Result<std::sync::Arc<crate::cluster_config::ClusterConfigClient>, String>;
    /// Go `TestSetConfigHTTPHandlerKey`'s value, which `SetConfigExec`
    /// posts each node's request to instead of `InternalHTTPClient().Do`.
    fn set_config_http_handler(
        &self,
    ) -> Option<std::sync::Arc<dyn Fn(&str, String) -> Result<(u16, String, String), String> + Send + Sync>>;
    /// Go `AlterDDLJobExec` over the domain's DDL.
    ///
    /// # Errors
    ///
    /// Go `processAlterDDLJobConfig`'s error, or no running job.
    fn alter_ddl_job(
        &mut self,
        alter: &tidb_planner::common_plans::AlterDdlJob,
    ) -> Result<(), DriverError>;
}

/// Go `executorBuilder.build` and the built executor's `Next`.
pub trait ExecutorBuild: BuildSession {
    /// Go `executorBuilder.buildSimple`: the statements with an executor of
    /// their own, else `SimpleExec`.
    fn build_simple(&mut self, stmt: &Stmt) -> Result<Option<StmtOutput>, DriverError> {
        let Stmt::Admin(admin) = stmt else {
            return crate::simple::exec::SimpleExec::simple_next(self, stmt);
        };
        match &**admin {
            tidb_ast::AdminStmt::Grant(grant) => {
                self.grant_stmt(grant)?;
                Ok(Some(StmtOutput::Affected(0)))
            }
            tidb_ast::AdminStmt::Revoke(revoke) => {
                self.revoke_stmt(revoke)?;
                Ok(Some(StmtOutput::Affected(0)))
            }
            tidb_ast::AdminStmt::Brie(brie) => self.brie_stmt(brie),
            tidb_ast::AdminStmt::CalibrateResource(calibrate) => self.calibrate_resource_stmt(calibrate).map(Some),
            tidb_ast::AdminStmt::AddQueryWatch(add) => crate::admin::AdminExec::add_query_watch(self, add).map(Some),
            tidb_ast::AdminStmt::CancelImportJob(job_id) => {
                crate::import_into::ImportIntoExec::cancel_import_job(self, *job_id).map(Some)
            }
            tidb_ast::AdminStmt::CancelDistributionJob(job_id) => {
                crate::distribute::cancel_distribution_job(*job_id as u64)?;
                Ok(Some(StmtOutput::Affected(0)))
            }
            tidb_ast::AdminStmt::CancelMaterializedViewJob(cancel) => {
                crate::mview::mview_task::MviewTaskExec::cancel_materialized_view_job(self, cancel).map(Some)
            }
            _ => crate::simple::exec::SimpleExec::simple_next(self, stmt),
        }
    }

    /// The executor of a common plan, run: `None` for a plan another door
    /// runs (a query, a DML, SET).
    ///
    /// # Errors
    ///
    /// The executor's error.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn execute_plan(
        &mut self,
        plan: &Plan,
        stmt: &Stmt,
    ) -> Result<Option<StmtOutput>, DriverError> {
        match plan {
            // The account statements' executors write the domain's
            // privilege tables.
            Plan::Simple(_) if self.is_account_statement(stmt) => self
                .with_account_service(stmt, &mut |session| session.build_simple(stmt)),
            Plan::Simple(_) => self.build_simple(stmt),
            Plan::ImportInto(plan) => {
                let Stmt::Dml(dml) = stmt else { unreachable!("ImportInto plan has an IMPORT statement") };
                let tidb_ast::DmlStmt::ImportInto(import) = dml.as_ref() else {
                    unreachable!("ImportInto plan has an IMPORT statement")
                };
                crate::import_into::ImportIntoExec::import_into_exec(self, plan, import).map(Some)
            }
            Plan::Ddl(_) => crate::ddl_exec::TemporaryTableDdlExec::ddl_exec(self, stmt),
            // Go master `RefreshMaterializedViewExec`.
            Plan::RefreshMaterializedView(refresh) => {
                let sql = self.client_statement_sql(stmt);
                crate::mview::mview_refresh::MviewRefreshExec::refresh_materialized_view(self, refresh, &sql).map(Some)
            }
            // Go master `RefreshMaterializedViewDryRunExec` /
            // `RefreshMaterializedViewProfileExec`.
            Plan::DryRunRefreshMaterializedView(plan) => {
                crate::mview::mv_refresh_observability::MvRefreshObservabilityExec::refresh_materialized_view_dry_run(
                    self,
                    &plan.statement,
                )
                .map(Some)
            }
            Plan::ProfileRefreshMaterializedView(plan) => {
                let sql = self.client_statement_sql(stmt);
                crate::mview::mv_refresh_observability::MvRefreshObservabilityExec::refresh_materialized_view_profile(
                    self,
                    &plan.statement,
                    &sql,
                )
                .map(Some)
            }
            // Go master `PurgeMaterializedViewLogExec`.
            Plan::PurgeMaterializedViewLog(purge) => {
                crate::mview::mlog_purge::MlogPurgeExec::purge_materialized_view_log(self, purge).map(Some)
            }
            // Go master `CompareMaterializedViewExec`.
            Plan::CompareMaterializedView(compare) => {
                crate::mview::mview_compare::MviewCompareExec::compare_materialized_view(self, compare).map(Some)
            }
            // Go master `MViewDeltaMergeAggExec`.
            Plan::MViewDeltaMerge(merge) => {
                crate::mview::mview_refresh::MviewRefreshExec::mview_delta_merge(self, merge).map(Some)
            }
            // Go master `MViewCompleteDeltaApplyExec`.
            Plan::MViewCompleteDeltaApply(apply) => {
                crate::mview::mview_refresh::MviewRefreshExec::mview_complete_delta_apply(self, apply).map(Some)
            }
            Plan::CompactTable(compact) => compact_table_tiflash_exec(self, compact).map(Some),
            Plan::SetConfig(plan) => set_config_exec(self, plan).map(Some),
            // Go `DistributeTableExec`: the job's ID, or no row.
            Plan::DistributeTable(plan) => {
                let logger = crate::sessionctx::SessionContext::session_vars(self).logger();
                let store = self.region_store();
                let job_id = crate::distribute::DistributeTableExec::open((**plan).clone(), store, logger)?
                    .next(&crate::show::exec::ShowExec::execution_context(self))?;
                let rows = job_id.map(|id| vec![tidb_datatype::Datum::UInt(id)]).into_iter().collect();
                Ok(Some(self.plan_rows(tidb_planner::show_schema::build_distribute_table_schema(), rows)))
            }
            // Go `AlterDDLJobExec`: the job's row rewritten, no result set.
            Plan::AlterDdlJob(alter) => {
                self.alter_ddl_job(alter)?;
                Ok(Some(StmtOutput::Done(true)))
            }
            Plan::ShowNextRowID(plan) => show_next_row_id_exec(self, plan).map(Some),
            Plan::Logical(_) | Plan::Physical(_) | Plan::Set(_) => Ok(None),
            _ => match stmt {
                Stmt::Admin(admin) => crate::admin::AdminExec::admin_next(self, admin),
                _ => Ok(None),
            },
        }
    }
}

impl<T: BuildSession> ExecutorBuild for T {}

/// Go `SetConfigExec`: `Open` checks the target and converts the value,
/// `Next` posts it to the selected nodes (`GetClusterServerInfo`), each
/// node's failure a warning.
fn set_config_exec<S: BuildSession>(
    session: &mut S,
    plan: &tidb_planner::common_plans::SetConfig,
) -> Result<StmtOutput, DriverError> {
    let ctx = crate::stmt_ctx_build::ResetContextOfStmt::statement_context(session, false);
    let mut exec = crate::set_config::SetConfigExec::new(plan.clone());
    exec.open(&ctx)?;
    let mut warnings = Vec::new();
    let unknown = |error: String| DriverError::Mysql(tidb_terror::MysqlError::unknown(error));
    let servers = session.set_config_server_info(&mut warnings).map_err(unknown)?;
    let client = session.cluster_config_client().map_err(unknown)?;
    let test_handler = session.set_config_http_handler();
    let post = |url: &str, body: String| client.post(url, body);
    let handler: crate::set_config::HttpHandler<'_> = match &test_handler {
        Some(handler) => handler.as_ref(),
        None => &post,
    };
    let result = exec.next(servers, client.scheme(), handler, &mut warnings);
    for warning in warnings {
        crate::sessionctx::SessionContext::append_sql_warning(
            session,
            tidb_context::SqlWarn::with_code(tidb_context::WarningLevel::Warning, 1105, warning),
        );
    }
    result.map(|()| StmtOutput::Affected(0))
}

/// Go `buildCompactTable` over the table the planner resolved through the
/// session's infoschema (`resolveCtx.GetTableName`), then
/// `CompactTableTiFlashExec.Next`: a read, not a DDL.
fn compact_table_tiflash_exec<S: BuildSession>(
    session: &mut S,
    compact: &tidb_ast::CompactTableStmt,
) -> Result<StmtOutput, DriverError> {
    let ctx = crate::stmt_ctx_build::ResetContextOfStmt::statement_context(session, false);
    let current_db = crate::sessionctx::SessionContext::session_vars(session).current_db.clone();
    let client = session.tiflash_client();
    let result = crate::import_into::ImportIntoSession::with_planning_catalog(session, |catalog| {
        crate::compact_table::build_compact_table(compact, catalog, &current_db, &ctx, client)
    })
    .and_then(|exec| {
        exec.next(&crate::show::exec::ShowExec::execution_context(session), &ctx, || session.get_store_server_info())
    });
    crate::import_into::ImportIntoSession::drain_eval_warnings(session, &ctx);
    result.map(|()| StmtOutput::Affected(0))
}

/// Go `executorBuilder.buildShowNextRowID`'s executor, for both spellings
/// (`SHOW TABLE t NEXT_ROW_ID` and `ADMIN SHOW t NEXT_ROW_ID`).
pub fn show_next_row_id_exec<S: BuildSession>(
    session: &mut S,
    plan: &tidb_planner::common_plans::ShowNextRowID,
) -> Result<StmtOutput, DriverError> {
    let rows = crate::show::exec::ShowExec::show_next_row_id_rows(session, &plan.table_name)?;
    Ok(session.plan_rows((plan.schema.clone(), plan.names.clone()), rows))
}

/// Go `CTEStorages`: what one CTE's readers share.
#[derive(Default)]
struct CteStorages {
    /// Go `IterInTbl`, which the recursive part reads while the producer is
    /// still being built.
    iter_in: Mutex<Option<SharedCteStorage>>,
    /// Go `initOnce` and `Producer`: held while the producer is built, so
    /// that the other builders of this CTE wait for it.
    producer: Mutex<Option<SharedCteProducer>>,
}

/// Go `StmtCtx.CTEStorageMap`: a statement's CTE storages by
/// `IDForStorage`, shared by every builder of its executors -- those of a
/// parallel Apply's workers and of an index join's tasks too. A statement
/// without either allocates none.
#[derive(Default)]
struct CteStorageMap(std::sync::OnceLock<Arc<Mutex<HashMap<i32, Arc<CteStorages>>>>>);

impl CteStorageMap {
    /// The same map for another builder of the statement.
    fn share(&self) -> Self {
        Self(std::sync::OnceLock::from(Arc::clone(self.0.get_or_init(Arc::default))))
    }

    /// Go `loadCTEStorages`.
    fn load(&self, id: i32) -> Option<Arc<CteStorages>> {
        self.0.get()?.lock().unwrap().get(&id).cloned()
    }

    /// Go `loadOrStoreCTEStorages`.
    fn load_or_store(&self, id: i32) -> Arc<CteStorages> {
        Arc::clone(self.0.get_or_init(Arc::default).lock().unwrap().entry(id).or_default())
    }

    /// Every producer built so far.
    fn producers(&self) -> Vec<SharedCteProducer> {
        let Some(map) = self.0.get() else {
            return Vec::new();
        };
        let storages: Vec<_> = map.lock().unwrap().values().cloned().collect();
        storages.iter().filter_map(|storages| storages.producer.lock().unwrap().clone()).collect()
    }
}

/// Go `executorBuilder`: builds the executors of a physical plan over the
/// statement's infoschema and context.
pub(crate) struct ExecutorBuilder<'a> {
    is: &'a SessionExtendedInfoSchema,
    /// The statement at the timestamp its readers read: Go's `getSnapshotTS`
    /// chooses it by `inSelectLockStmt`.
    ctx: &'a crate::StmtContext,
    /// Go `StmtCtx.CTEStorageMap`.
    cte_storages: CteStorageMap,
    /// Go `inUpdateStmt`, `inDeleteStmt` and `inInsertStmt`: the statement
    /// writes the membuffer a projection's workers would race with.
    pub(crate) in_write_stmt: bool,
    /// Go `hasLock`: a `SELECT ... FOR UPDATE` below keeps the projections
    /// above it serial for the same reason.
    has_lock: bool,
}

/// Go `RuntimeStatsWithConcurrencyInfo` with one `name:num` (`name:OFF` for
/// `num == 0`).
fn concurrency_info(name: &str, num: usize) -> tidb_execdetails::RuntimeStatsWithConcurrencyInfo {
    let stats = tidb_execdetails::RuntimeStatsWithConcurrencyInfo::default();
    stats.set_concurrency_info(vec![tidb_execdetails::ConcurrencyInfo::new(
        name,
        i64::try_from(num).unwrap_or(i64::MAX),
    )]);
    stats
}

/// Go `ProjectionExec.Close` / `ExpandExec.Close`'s registration of the
/// executor's workers.
fn register_concurrency_on_close(
    executor: Box<dyn Executor>,
    ctx: &crate::StmtContext,
    plan: &PhysicalPlan,
    workers: usize,
) -> Box<dyn Executor> {
    crate::runtime_stats_groups::RegisterStatsOnClose::wrap(executor, ctx, i64::from(plan.id()), move || {
        Box::new(concurrency_info("Concurrency", workers))
    })
}

impl<'a> ExecutorBuilder<'a> {
    /// Go `newExecutorBuilder`.
    pub(crate) fn new(is: &'a SessionExtendedInfoSchema, ctx: &'a crate::StmtContext) -> Self {
        Self {
            is,
            ctx,
            cte_storages: CteStorageMap::default(),
            in_write_stmt: false,
            has_lock: false,
        }
    }

    /// Runs `build` with the builder's `ctx` replaced.
    fn with_ctx<T>(&mut self, ctx: &crate::StmtContext, build: impl FnOnce(&mut ExecutorBuilder<'_>) -> T) -> T {
        let mut builder = ExecutorBuilder {
            is: self.is,
            ctx,
            cte_storages: std::mem::take(&mut self.cte_storages),
            in_write_stmt: self.in_write_stmt,
            has_lock: self.has_lock,
        };
        let built = build(&mut builder);
        self.cte_storages = builder.cte_storages;
        self.has_lock = builder.has_lock;
        built
    }

    /// Runs `build` with Go's `inSelectLockStmt` set: the readers it builds
    /// read at the for-update timestamp (`getSnapshotTS`).
    fn in_select_lock_stmt<T>(&mut self, build: impl FnOnce(&mut ExecutorBuilder<'_>) -> T) -> T {
        match self.ctx.for_update_view() {
            Some(ctx) => self.with_ctx(&ctx, build),
            None => build(self),
        }
    }

    /// Go `PointGetExecutor.Init` / `buildBatchPointGet`: with
    /// `RuntimeStats() != nil` (EXPLAIN ANALYZE, or execution-info collection),
    /// a point reader owns a `SnapshotRuntimeStats` its snapshot collects
    /// into, registered on the plan's runtime stats.
    fn point_snapshot_runtime_stats(&self) -> Option<Arc<tikv_client::SnapshotRuntimeStats>> {
        self.ctx
            .executor_runtime_stats_source()
            .is_some()
            .then(|| Arc::new(tikv_client::SnapshotRuntimeStats::default()))
    }

    /// Go `e.RuntimeStats() != nil`: an apply publishes its cache use when the
    /// statement collects stats.
    fn apply_runtime_sink(&self) -> Option<crate::apply::native::ApplyRuntimeSink> {
        self.ctx
            .executor_runtime_stats_source()
            .is_some()
            .then(|| Arc::new(Mutex::new(None)))
    }

    /// `executor` under what Go's `exec.Open`, `exec.Next` and `exec.Close` do
    /// around `plan`'s executor.
    fn meter(&self, plan: &PhysicalPlan, executor: Box<dyn Executor>) -> Box<dyn Executor> {
        let next_region = go_executor_next_region(plan, self.ctx);
        let plan_id = i64::from(plan.base().base.id());
        let runtime_stats = self
            .ctx
            .executor_runtime_stats_source()
            .filter(|_| plan_id > 0)
            .and_then(|source| source.for_executor(plan_id));
        Box::new(SqlKillerCheckExec {
            child: executor,
            memory: Some(self.ctx.statement_memory()),
            runtime_stats,
            next_region,
            trace: next_region.and_then(|_| GoExecutorTrace::for_plan(plan)),
            top_profiling: self.ctx.statement_hooks(),
        })
    }

    /// Go `executorBuilder.build`.
    pub(crate) fn build(&mut self, plan: &PhysicalPlan) -> Result<Box<dyn Executor>, DriverError> {
        let executor = match plan {
            PhysicalPlan::CalcFoundRows(_) => self.build_calc_found_rows(plan),
            PhysicalPlan::PointGet(point) => self.build_point_get(plan, point),
            PhysicalPlan::BatchPointGet(batch) => self.build_batch_point_get(plan, batch),
            PhysicalPlan::Limit(limit) => self.build_limit(plan, limit),
            // These may be their child's executor, and count no rows then.
            PhysicalPlan::Lock(lock) => return self.build_select_lock(plan, lock),
            PhysicalPlan::UnionScan(union_scan) => return self.build_union_scan_exec(plan, union_scan),
            PhysicalPlan::NominalSort(_) => return self.build(only_child(plan)?),
            PhysicalPlan::Show(_) | PhysicalPlan::ShowDDLJobs(_) => self.build_show(plan),
            PhysicalPlan::Sort(sort) => self.build_sort(plan, sort),
            PhysicalPlan::TopN(topn) => self.build_top_n(plan, topn),
            PhysicalPlan::UnionAll(_) => self.build_union_all(plan),
            PhysicalPlan::HashJoin(join) => self.build_hash_join(plan, join),
            PhysicalPlan::MergeJoin(join) => self.build_merge_join(plan, join),
            PhysicalPlan::IndexJoin(join) => self.build_index_join(plan, join, None),
            PhysicalPlan::IndexHashJoin(join) => {
                self.build_index_join(plan, &join.physical_index_join, Some(join.keep_outer_order))
            }
            PhysicalPlan::Selection(selection) => self.build_selection(plan, selection),
            PhysicalPlan::HashAgg(agg) => self.build_hash_agg(plan, agg),
            PhysicalPlan::StreamAgg(agg) => self.build_stream_agg(plan, agg),
            PhysicalPlan::Projection(projection) => self.build_projection(plan, projection),
            PhysicalPlan::MemTable(scan) => self.build_mem_table(plan, scan),
            PhysicalPlan::TableDual(dual) => self.build_table_dual(plan, dual),
            PhysicalPlan::Apply(apply) => self.build_apply(plan, apply),
            PhysicalPlan::MaxOneRow(_) => self.build_max_one_row(plan),
            PhysicalPlan::TableReader(reader) => self.build_table_reader(plan, reader),
            // The TiDB store's side of a cluster table's reader.
            PhysicalPlan::TableScan(scan) if scan.store_type == tidb_kv::store_type::StoreType::TiDb => {
                self.build_cluster_table_scan(plan, scan)
            }
            PhysicalPlan::TableSample(sample) => self.build_table_sample(plan, sample),
            PhysicalPlan::IndexReader(reader) => self.build_index_reader(plan, reader),
            PhysicalPlan::IndexLookUpReader(reader) => self.build_index_look_up_reader(plan, reader),
            PhysicalPlan::Window(window) => self.build_window(plan, window),
            PhysicalPlan::Shuffle(shuffle) => self.build_shuffle(plan, shuffle),
            PhysicalPlan::ShuffleReceiver(stub) => build_shuffle_receiver_stub(stub),
            PhysicalPlan::IndexMergeReader(reader) => self.build_index_merge_reader(plan, reader),
            PhysicalPlan::CTE(cte) => self.build_cte(plan, cte),
            PhysicalPlan::CTETable(table) => self.build_cte_table_reader(plan, table),
            PhysicalPlan::Expand(expand) => self.build_expand(plan, expand),
            _ => Err(DriverError::unsupported(format!(
                "physical executor construction for {} is not implemented",
                plan.base().base.tp()
            ))),
        }?;
        Ok(self.meter(plan, executor))
    }

    /// Go `buildCalcFoundRows`: the data child, then the count child, both of
    /// the statement's one build.
    fn build_calc_found_rows(&mut self, plan: &PhysicalPlan) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let [data_plan, count_plan] = plan.children() else {
            return Err(DriverError::unsupported("CalcFoundRows needs a data and a count child"));
        };
        let data = self.build(data_plan)?;
        let count = self.build(count_plan)?;
        // Go `StmtCtx.CTEStorageMap`: the producers both builds set up.
        let cte_producers = self.cte_storages.producers();
        let schema = data.schema().clone();
        Ok(Box::new(crate::calc_found_rows::CalcFoundRowsExec::new(
            meta(ctx, plan, schema),
            data,
            count,
            cte_producers,
        )) as Box<dyn Executor>)
    }

    /// Go `buildSelectLock`.
    fn build_select_lock(
        &mut self,
        plan: &PhysicalPlan,
        lock: &tidb_planner_core_operator_physicalop::PhysicalLock,
    ) -> Result<Box<dyn Executor>, DriverError> {
        self.in_select_lock_stmt(|b| {
            crate::isolation_advise::update_for_update_ts(b.ctx, b.is)?;
            let child = b.build(only_child(plan)?)?;
            // Outside a transaction nothing is locked, and the child is the
            // whole of it.
            if !b.ctx.pessimistic_lock_eligible() {
                return Ok(child);
            }
            b.has_lock = true;
            let executor = match b.ctx.selected_lock_keys() {
                Some(selected) => select_lock_executor(lock, child, selected, b.is, b.ctx)?,
                None => child,
            };
            Ok(b.meter(plan, executor))
        })
    }

    /// Go `buildLimit`.
    fn build_limit(
        &mut self,
        plan: &PhysicalPlan,
        limit: &tidb_planner_core_operator_physicalop::PhysicalLimit,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let child_plan = only_child(plan)?;
        let mut child = self.build(child_plan)?;
        let adaptive_limit_controller =
            attach_adaptive_limit_controller(limit.offset.saturating_add(limit.count), child.as_mut(), ctx);
        let schema = unary_schema(plan, child.as_ref());
        let max_chunk_size = ctx.executor_chunk_sizes().1;
        let init_cap = limit.count.min(max_chunk_size as u64) as usize;
        let executor = LimitExec::new(
            ExecutorMeta::new_shared(
                schema,
                i64::from(plan.base().base.id()),
                init_cap,
                max_chunk_size,
            )
            .with_alloc_pool(ctx.chunk_allocator()),
            limit.offset,
            limit.count,
            child,
        );
        let mut executor = executor;
        if let Some(controller) = adaptive_limit_controller {
            executor.set_adaptive_limit_controller(controller);
        }
        Ok(Box::new(executor) as Box<dyn Executor>)
    }

    /// Go `buildShow` / `buildShowDDLJobs`: a `ShowExec` / `ShowDDLJobsExec` whose
    /// rows the session supplied for this node.
    fn build_show(&mut self, plan: &PhysicalPlan) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let rows = ctx
            .show_retrieval()
            .rows(plan.base().base.id())
            .ok_or_else(|| DriverError::unsupported("SHOW rows were not fetched"))?;
        Ok(Box::new(crate::mem_table::MemTableSourceExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            rows.as_ref().clone(),
        )) as Box<dyn Executor>)
    }

    fn build_union_scan_exec(
        &mut self,
        plan: &PhysicalPlan,
        union_scan: &tidb_planner_core_operator_physicalop::PhysicalUnionScan,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        let ctx = self.ctx;
        let child_plan = only_child(plan)?;
        // Go: "If the push-downed condition contains virtual column, we may
        // build a selection upon reader."
        let reader_plan = match child_plan {
            PhysicalPlan::Selection(_) => only_child(child_plan)?,
            other => other,
        };
        if matches!(
            reader_plan,
            PhysicalPlan::PointGet(_)
                | PhysicalPlan::BatchPointGet(_)
                | PhysicalPlan::TableDual(_)
                | PhysicalPlan::TableSample(_)
        ) {
            return self.build(child_plan);
        }
        let Some(source) = union_scan_source(plan, union_scan, reader_plan, catalog, ctx)? else {
            return Err(DriverError::unsupported(format!("unexpected operator {} under UnionScan", reader_plan.tp())));
        };
        let mut child = self.build(child_plan)?;
        // Go `buildUnionScanFromReader`: a reader that pruned all partitions into a
        // `TableDualExec` produces no rows, so skip UnionScan and return it directly.
        if child
            .union_scan_reader()
            .is_some_and(|reader| reader.is::<crate::table_dual::TableDualExec>())
        {
            return Ok(child);
        }
        let executor = build_union_scan_from_reader(plan, union_scan, reader_plan, source, child, catalog, ctx)?;
        Ok(self.meter(plan, Box::new(executor)))
    }

    /// Go `buildMergeJoin`.
    fn build_merge_join(
        &mut self,
        plan: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalMergeJoin,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let [left_plan, right_plan] = plan.children() else {
            return Err(DriverError::unsupported(
                "a physical merge join has the wrong child count",
            ));
        };
        let left_exec = self.build(left_plan)?;
        let right_exec = self.build(right_plan)?;
        let (left_types, right_types) = (left_exec.ret_field_types(), right_exec.ret_field_types());
        let inner_is_left = join.join_type == LogicalJoinType::RightOuter;
        let default_values = if join.default_values.is_empty() {
            let inner_types = if inner_is_left { left_types } else { right_types };
            vec![tidb_datatype::Datum::Null; inner_types.len()]
        } else {
            join.default_values.clone()
        };
        let output_offsets =
            physical_join_output_offsets(plan, join.join_type, left_exec.schema(), right_exec.schema())?;
        let children_used = mark_children_used_cols(join.join_type, &output_offsets, left_types.len())
            .ok_or_else(|| DriverError::unsupported("a merge join's output interleaves its children's columns"))?;
        let condition_schema =
            tidb_expr::schema::merge_schema(Some(left_exec.schema()), Some(right_exec.schema()))
                .ok_or_else(|| DriverError::unsupported("a physical join has no condition schema"))?;
        let (init_chunk_size, max_chunk_size) = ctx.executor_chunk_sizes();
        let joiner = new_joiner(
            ctx.clone(),
            joiner_type(join.join_type),
            inner_is_left,
            &default_values,
            resolve_expressions(&join.other_conditions, &condition_schema)?,
            left_types,
            right_types,
            Some(children_used),
            false,
            JoinerChunkSizes {
                vectorized: ctx.enable_vectorized_expression(),
                init_chunk_size,
                max_chunk_size,
            },
        );
        let table = |child_index, child: &dyn Executor, keys: &[Column], filters: &[Expression]| {
            let join_keys = keys.iter().cloned().map(Expression::Column).collect::<Vec<_>>();
            Ok::<_, DriverError>(MergeJoinTable::new(
                child_index,
                resolve_expressions(&join_keys, child.schema())?,
                resolve_expressions(filters, child.schema())?,
            ))
        };
        let left_table = table(0, &*left_exec, &join.left_join_keys, &join.left_conditions)?;
        let right_table = table(1, &*right_exec, &join.right_join_keys, &join.right_conditions)?;
        let (inner_table, outer_table, inner_filters) = if inner_is_left {
            (left_table, right_table, &join.left_conditions)
        } else {
            (right_table, left_table, &join.right_conditions)
        };
        // The optimizer pushes the inner table's filters down to TiKV or into
        // a Selection.
        if !inner_filters.is_empty() {
            return Err(DriverError::Mysql(
                tidb_terror::MysqlError::from_terror(&tidb_exeerrors::ERR_BUILD_EXECUTOR)
                    .annotate("merge join's inner filter should be empty."),
            ));
        }
        tidb_metrics::executor::EXECUTOR_COUNTER_MERGE_JOIN_EXEC.inc();
        Ok(Box::new(MergeJoinExec::new(MergeJoinBuild {
            meta: meta(ctx, plan, plan_schema(plan)?),
            children: [left_exec, right_exec],
            compare_funcs: join.compare_funcs.clone(),
            joiner,
            is_outer_join: join.join_type.is_outer_join(),
            desc: join.desc,
            inner_table,
            outer_table,
            ctx: ctx.clone(),
            memory: ctx.statement_memory(),
            vectorized: ctx.enable_vectorized_expression(),
            runtime_stats: ctx
                .executor_runtime_stats_source()
                .cloned()
                .map(|source| (source, i64::from(plan.id()))),
        })))
    }

    /// Go `buildHashJoinV2`: the children, then
    /// [`build_hash_join_v2_from_child_execs`].
    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_hash_join_v2(
        &mut self,
        plan: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let [left_plan, right_plan] = plan.children() else {
            return Err(DriverError::unsupported(
                "a physical hash join has the wrong child count",
            ));
        };
        let left = self.build(left_plan)?;
        let right = self.build(right_plan)?;
        Ok(build_hash_join_v2_from_child_execs(plan, join, left, right, ctx)?.into_executor(ctx))
    }

    /// Go `buildHashJoin`.
    fn build_hash_join(
        &mut self,
        plan: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
    ) -> Result<Box<dyn Executor>, DriverError> {
        if uses_hash_join_v2(self.ctx, join) {
            return self.build_hash_join_v2(plan, join);
        }
        let [left_plan, right_plan] = plan.children() else {
            return Err(DriverError::unsupported("a physical join has the wrong child count"));
        };
        let left = self.build(left_plan)?;
        let right = self.build(right_plan)?;
        Ok(Box::new(build_hash_join_from_child_execs(plan, join, left, right, self.ctx)?))
    }

    /// Go `buildHashAgg`.
    fn build_hash_agg(
        &mut self,
        plan: &PhysicalPlan,
        agg: &tidb_planner_core_operator_physicalop::PhysicalHashAgg,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let child = self.build(only_child(plan)?)?;
        let build = build_hash_agg_from_child_exec(
            plan,
            &agg.agg_funcs,
            &agg.group_by_items,
            &child,
            self.ctx,
        )?;
        Ok(Box::new(build.ok_or_else(no_go_agg_func)?(child)))
    }

    /// Go `buildStreamAgg`.
    fn build_stream_agg(
        &mut self,
        plan: &PhysicalPlan,
        agg: &tidb_planner_core_operator_physicalop::PhysicalStreamAgg,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let child = self.build(only_child(plan)?)?;
        let build = build_stream_agg_from_child_exec(plan, &agg.agg_funcs, &agg.group_by_items, &child, self.ctx)?;
        Ok(Box::new(build.ok_or_else(no_go_agg_func)?(child)))
    }

    /// Go `buildSelection`.
    fn build_selection(
        &mut self,
        plan: &PhysicalPlan,
        selection: &tidb_planner_core_operator_physicalop::PhysicalSelection,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let child = self.build(only_child(plan)?)?;
        let filters = resolve_expressions(&selection.conditions, child.schema())?;
        let schema = unary_schema(plan, child.as_ref());
        Ok(Box::new(SelectionExec::new(meta(ctx, plan, schema), filters, child, ctx.clone(), ctx.statement_memory())))
    }

    /// Go `buildExpand`.
    fn build_expand(
        &mut self,
        plan: &PhysicalPlan,
        expand: &tidb_planner_core_operator_physicalop::expand::PhysicalExpand,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let child = self.build(only_child(plan)?)?;
        // Go buildExpand consumes positions resolved before postOptimize.
        let mut levels = expand.level_exprs.clone();
        for expression in levels.iter_mut().flatten() {
            crate::driver::planner_bridge::materialize_physical_expression(expression);
        }
        let executor = crate::expand::ExpandExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            levels,
            child,
            ctx.clone(),
            ctx.statement_memory(),
        );
        // Go `ExpandExec.Open`: "todo: implement the parallel execution logic".
        Ok(register_concurrency_on_close(Box::new(executor), ctx, plan, 0))
    }

    /// Go `buildProjection`.
    fn build_projection(
        &mut self,
        plan: &PhysicalPlan,
        projection: &tidb_planner_core_operator_physicalop::PhysicalProjection,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let child = self.build(only_child(plan)?)?;
        let (executor, workers) = self.new_projection_exec(child, plan, projection)?;
        Ok(register_concurrency_on_close(Box::new(executor), self.ctx, plan, workers))
    }

    /// Go `newProjectionExec`, and how many workers the projection has: none
    /// when the estimated row count is under one chunk ("to reduce the
    /// goroutine overhead"), inside a writing statement or above a lock.
    fn new_projection_exec(
        &self,
        child: Box<dyn Executor>,
        plan: &PhysicalPlan,
        projection: &tidb_planner_core_operator_physicalop::PhysicalProjection,
    ) -> Result<(ProjectionExec<crate::StmtContext>, usize), DriverError> {
        let ctx = self.ctx;
        let expressions = resolve_expressions(&projection.exprs, child.schema())?;
        let meta = meta(ctx, plan, plan_schema(plan)?);
        let fills_a_chunk = plan.stats_count().is_some_and(|rows| rows >= meta.max_chunk_size() as f64);
        let workers =
            if fills_a_chunk && !self.in_write_stmt && !self.has_lock { ctx.projection_concurrency() } else { 0 };
        let executor = ProjectionExec::with_column_evaluator(
            meta,
            expressions,
            child,
            ctx.clone(),
            projection.avoid_column_evaluator,
        )
        .with_workers(workers)
        .with_mem_tracker(ctx.statement_memory().operator_tracker(i64::from(plan.id())));
        Ok((executor, workers))
    }

    /// Go `buildTableDual`.
    fn build_table_dual(
        &mut self,
        plan: &PhysicalPlan,
        dual: &tidb_planner_core_operator_physicalop::PhysicalTableDual,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        Ok(Box::new(TableDualExec::new(
            ExecutorMeta::new(
                plan.base()
                    .base
                    .schema()
                    .cloned()
                    .unwrap_or_else(|| Schema::new(Vec::new())),
                i64::from(plan.base().base.id()),
                dual.row_count,
                ctx.executor_chunk_sizes().1,
            )
            .with_alloc_pool(ctx.chunk_allocator()),
            dual.row_count,
        )) as Box<dyn Executor>)
    }

    /// Go `getSnapshotTS` / `getSnapshot`: building a reader takes the
    /// statement's read timestamp, which activates its transaction
    /// (`GetStmtReadTS` -> `ActivateTxn`) -- under a plain EXPLAIN too, whose
    /// executors are built and never read.
    fn get_snapshot_ts(&self) -> Result<(), DriverError> {
        get_snapshot_ts(self.ctx)
    }

    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_mem_table(
        &mut self,
        plan: &PhysicalPlan,
        scan: &PhysicalMemTable,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        let ctx = self.ctx;
        if scan.db_name.go_lower_eq("metrics_schema") {
            // Go's `buildMemTable` gives every `metrics_schema` table a
            // `MetricRetriever`, which queries when it is read, not when built.
            let Some(tidb_planner::memtable_predicate_extractor::MemTableExtractor::MetricTable(extractor)) =
                tidb_planner::memtable_predicate_extractor::extractor_of(scan).cloned()
            else {
                return Err(DriverError::unsupported(
                    "a metrics_schema scan without its MetricTableExtractor",
                ));
            };
            let sysvar_int = |name: &str, default: i64| {
                tidb_exprctx::Columns::sysvar(ctx, None, name)
                    .and_then(|value| value.sql_string().ok())
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(default)
            };
            let metric_schema_step = sysvar_int(
                tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_STEP,
                tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_STEP,
            );
            let metric_schema_range_duration = sysvar_int(
                tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_RANGE_DURATION,
                tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_RANGE_DURATION,
            );
            let table = scan.table.read().name.original().to_lowercase();
            let columns: Vec<String> = scan.columns.iter().map(|column| column.name.to_lowercase()).collect();
            let meta = meta(ctx, plan, plan_schema(plan)?);
            return Ok(Box::new(MemTableSourceExec::lazy(
                meta,
                Box::new(move || {
                    let unknown = |error: String| {
                        retrieval_error(DriverError::Mysql(crate::driver::MysqlError::unknown(error)))
                    };
                    let rows = crate::metrics_reader::MetricRetriever {
                        table: &table,
                        extractor: &extractor,
                        metric_schema_step,
                        metric_schema_range_duration,
                    }
                    .retrieve()
                    .map_err(unknown)?;
                    // A row is in the table's column order (`genColumnInfos`).
                    let names = crate::metrics_reader::column_names(&table);
                    columns
                        .iter()
                        .map(|column| names.iter().position(|name| name == column))
                        .collect::<Option<Vec<_>>>()
                        .and_then(|offsets| {
                            rows.iter()
                                .map(|row| offsets.iter().map(|offset| row.get(*offset).cloned()).collect())
                                .collect::<Option<Vec<Vec<tidb_datatype::Datum>>>>()
                        })
                        .ok_or_else(|| {
                            retrieval_error(DriverError::unsupported(
                                "a metrics_schema row is not its table's columns",
                            ))
                        })
                }),
            )));
        }
        let table = memory_table_rows(plan, &scan.db_name, scan.table.read().name.original(), catalog, ctx)?;

        let offsets = scan
            .columns
            .iter()
            .map(|column| {
                table
                    .column_names
                    .iter()
                    .position(|name| name.eq_ignore_ascii_case(&column.name))
                    .ok_or_else(|| {
                        DriverError::unsupported(
                            "a physical memory-table output column is absent from its table",
                        )
                    })
            })
            .collect_results()?;
        // The extractor's claimed predicates left the Selection above this scan;
        // Go's reader requests only what they keep, so the whole materialized
        // table is filtered by them here.
        let column_names = table.column_names.clone();
        let extractor = tidb_planner::memtable_predicate_extractor::extractor_of(scan).cloned();
        let shape = move |rows: &[Vec<tidb_datatype::Datum>]| {
            let names: Vec<&str> = column_names.iter().map(String::as_str).collect();
            rows.iter()
                .filter(|row| {
                    extractor
                        .as_ref()
                        .is_none_or(|extractor| extractor.keeps_row(&names, row))
                })
                .map(|row| {
                    offsets
                        .iter()
                        .map(|offset| {
                            row.get(*offset).cloned().ok_or_else(|| {
                                DriverError::unsupported(
                                    "a memory-table row is shorter than its declared schema",
                                )
                            })
                        })
                        .collect_results()
                })
                .collect_results()
        };
        let meta = meta(ctx, plan, plan_schema(plan)?);
        // Go's builder gives a `memtableRetriever` table's reader a tracker
        // (`memory.NewTracker(v.ID(), -1)` on the statement's), and the
        // retriever accounts every row it builds (`recordMemoryConsume`).
        let memory = (scan.db_name.go_lower_eq("information_schema")
            && MEMTABLE_RETRIEVER_TABLES
                .iter()
                .any(|name| scan.table.read().name.original().go_lower_eq(name)))
        .then(|| ctx.statement_memory().operator_tracker(i64::from(plan.base().base.id())))
        .filter(|_| {
            !MEMTABLE_RETRIEVER_UNCHARGED_TABLES
                .iter()
                .any(|name| scan.table.read().name.original().go_lower_eq(name))
        });
        let record_memory_consume = move |rows: &[Vec<tidb_datatype::Datum>]| {
            if let Some(tracker) = &memory {
                let _ = tracker.consume(rows.iter().map(|row| tidb_datatype::estimated_mem_usage(row, 1)).sum());
            }
        };
        Ok(match table.rows() {
            MemoryTableRowsOrRetriever::Rows(rows) => {
                let shaped = shape(rows)?;
                let rows = rows.to_vec();
                Box::new(MemTableSourceExec::lazy(
                    meta,
                    Box::new(move || {
                        record_memory_consume(&rows);
                        Ok(shaped)
                    }),
                ))
            }
            MemoryTableRowsOrRetriever::Owned(read, retriever) => {
                let (snapshot, ctx) = (catalog.clone(), ctx.clone());
                Box::new(MemTableSourceExec::lazy(
                    meta,
                    Box::new(move || {
                        let rows = retriever
                            .retrieve(&read, &snapshot, &ctx)
                            .map_err(retrieval_error)?;
                        record_memory_consume(&rows);
                        shape(&rows).map_err(retrieval_error)
                    }),
                ))
            }
        })
    }

    /// Go `buildSort`.
    fn build_sort(
        &mut self,
        plan: &PhysicalPlan,
        sort: &tidb_planner_core_operator_physicalop::PhysicalSort,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        // Go buildSort consumes the positions bound before postOptimize.
        // An eliminated identity projection can leave different column IDs.
        let child = self.build(only_child(plan)?)?;
        let by_items = executor_by_items(&sort.by_items);
        let schema = unary_schema(plan, child.as_ref());
        tidb_metrics::executor::EXECUTOR_COUNTER_SORT_EXEC.inc();
        Ok(Box::new(
            SortExec::new(
                meta(ctx, plan, schema),
                by_items,
                child,
                ctx.clone(),
                ctx.statement_memory(),
            )
            .with_concurrency(ctx.executor_concurrency()),
        ) as Box<dyn Executor>)
    }

    /// Go `buildTopN`.
    fn build_top_n(
        &mut self,
        plan: &PhysicalPlan,
        topn: &tidb_planner_core_operator_physicalop::PhysicalTopN,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let child = self.build(only_child(plan)?)?;
        let by_items = executor_by_items(&topn.by_items);
        let schema = unary_schema(plan, child.as_ref());
        let output_offsets = inline_projection_offsets(&schema, child.schema());
        let child_schema = child.schema().clone();
        let child_field_types = child.ret_field_types().to_vec();
        let mut executor = TopNExec::new(
            meta(ctx, plan, schema),
            by_items,
            child,
            ctx.clone(),
            topn.offset,
            topn.count,
            ctx.statement_memory(),
        )
        .with_output_offsets(output_offsets)
        .with_parallelism(ctx.executor_concurrency());
        if let Some(prefix_col) = topn.prefix_col {
            let index = child_schema
                .columns
                .iter()
                .position(|column| column.unique_id == prefix_col)
                .ok_or_else(|| {
                    DriverError::unsupported(
                        "a physical TopN prefix column is absent from its child schema",
                    )
                })?;
            let field_type = child_field_types.get(index).cloned().ok_or_else(|| {
                DriverError::unsupported(
                    "a physical TopN prefix column has no child field type",
                )
            })?;
            executor = executor.with_rank_prefix(index, topn.prefix_len as i64, field_type);
        }
        tidb_metrics::executor::EXECUTOR_COUNTER_TOPN_EXEC.inc();
        Ok(Box::new(executor) as Box<dyn Executor>)
    }

    /// Go `executorBuilder.buildApply`.
    fn build_apply(
        &mut self,
        plan: &PhysicalPlan,
        apply: &tidb_planner_core_operator_physicalop::PhysicalApply,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let [left_plan, right_plan] = plan.children() else {
            return Err(DriverError::unsupported(
                "a physical Apply has the wrong child count",
            ));
        };
        if apply.hash_join.inner_child_idx > 1 {
            return Err(DriverError::unsupported(
                "a physical Apply has an invalid inner child",
            ));
        }
        // Go Next gives both outerWorker and the inner workers workerCtx.
        // Capture that scope in both trees, including any nested outer Apply.
        let worker_ctx = (apply.concurrency > 1)
            .then(|| ctx.clone().with_coprocessor_worker_scope());
        let child_ctx = worker_ctx.as_ref().unwrap_or(ctx);
        let (left, right) = match &worker_ctx {
            Some(worker_ctx) => self.with_ctx(worker_ctx, |b| Ok::<_, DriverError>((b.build(left_plan)?, b.build(right_plan)?)))?,
            None => (self.build(left_plan)?, self.build(right_plan)?),
        };
        let left_types = left.ret_field_types().to_vec();
        let right_types = right.ret_field_types().to_vec();
        let condition_schema =
            tidb_expr::schema::merge_schema(Some(left.schema()), Some(right.schema()))
                .ok_or_else(|| DriverError::unsupported("a physical Apply has no condition schema"))?;
        let mut conditions = apply
            .hash_join
            .equal_conditions
            .iter()
            .chain(&apply.hash_join.na_equal_conditions)
            .cloned()
            .map(Expression::from)
            .map(|condition| resolve_expression(condition, &condition_schema))
            .collect_results()?;
        conditions.extend(resolve_expressions(
            &apply.hash_join.other_conditions,
            &condition_schema,
        )?);
        let left_filter = resolve_expressions(&apply.hash_join.left_conditions, left.schema())?;
        let right_filter = resolve_expressions(&apply.hash_join.right_conditions, right.schema())?;
        let inner_width = if apply.hash_join.inner_child_idx == 0 {
            left_types.len()
        } else {
            right_types.len()
        };
        let default_values = if apply.hash_join.default_values.is_empty() {
            vec![tidb_datatype::Datum::Null; inner_width]
        } else {
            apply.hash_join.default_values.clone()
        };
        if default_values.len() < inner_width {
            return Err(DriverError::unsupported(
                "a physical Apply has too few default inner values",
            ));
        }
        let worker_conditions = conditions.clone();
        let joiner = new_joiner(
            ctx.clone(),
            joiner_type(apply.hash_join.join_type),
            apply.hash_join.inner_child_idx == 0,
            &default_values,
            conditions,
            &left_types,
            &right_types,
            None,
            false,
            JoinerChunkSizes {
                vectorized: ctx.enable_vectorized_expression(),
                init_chunk_size: ctx.executor_chunk_sizes().0,
                max_chunk_size: ctx.executor_chunk_sizes().1,
            },
        );
        let (outer, inner, outer_filter, inner_filter) = if apply.hash_join.inner_child_idx == 0 {
            (right, left, right_filter, left_filter)
        } else {
            (left, right, left_filter, right_filter)
        };
        if apply.concurrency > 1 {
            use crate::apply::parallel::{
                ApplyWorker, ParallelNestedLoopApplyExec,
            };
            let inner_plan = if apply.hash_join.inner_child_idx == 0 {
                left_plan
            } else {
                right_plan
            };
            // Go `buildApply`: an inner tree `SafeClone` refuses runs serially.
            // Every other runs on the workers, a CTE correlated to the outer row
            // included: the workers share the one producer built from the
            // original inner plan (`CTEStorageMap`), whose correlated cells no
            // worker binds, so Go answers such a CTE from NULL bindings.
            if tidb_planner_core_operator_physicalop::safe_clone(inner_plan).is_ok() {
                let worker_ctx = child_ctx.clone();
                let mut workers = Vec::with_capacity(apply.concurrency);
                for _ in 0..apply.concurrency {
                    let mut cloned = tidb_planner_core_operator_physicalop::clone_for_apply_worker(inner_plan);
                    let columns =
                        tidb_planner_core_operator_physicalop::extract_cor_columns_by_schema_4_physical_plan(
                            &mut cloned,
                            outer.schema(),
                        );
                    // Every worker's CTE reads the producer the first build set up.
                    let mut worker_builder = ExecutorBuilder {
                    cte_storages: self.cte_storages.share(),
                    in_write_stmt: self.in_write_stmt,
                    has_lock: self.has_lock,
                    ..ExecutorBuilder::new(self.is, &worker_ctx)
                };
                let Ok(worker_inner) = worker_builder.build(&cloned) else {
                        workers.clear();
                        break;
                    };
                    let mut worker_conditions = worker_conditions.clone();
                    let mut worker_inner_filter = inner_filter.clone();
                    tidb_planner_core_operator_physicalop::rebind_apply_worker_expressions(
                        &mut worker_conditions,
                        &columns,
                    );
                    tidb_planner_core_operator_physicalop::rebind_apply_worker_expressions(
                        &mut worker_inner_filter,
                        &columns,
                    );
                    let worker_joiner = new_joiner(
                        worker_ctx.clone(),
                        joiner_type(apply.hash_join.join_type),
                        apply.hash_join.inner_child_idx == 0,
                        &default_values,
                        worker_conditions,
                        &left_types,
                        &right_types,
                        None,
                        false,
                        JoinerChunkSizes {
                            vectorized: ctx.enable_vectorized_expression(),
                            init_chunk_size: ctx.executor_chunk_sizes().0,
                            max_chunk_size: ctx.executor_chunk_sizes().1,
                        },
                    );
                    workers.push(ApplyWorker::new(
                        worker_inner,
                        worker_inner_filter,
                        columns,
                        worker_joiner,
                    ));
                }
                if workers.len() == apply.concurrency {
                    let sink = self.apply_runtime_sink();
                    let executor = Box::new(ParallelNestedLoopApplyExec::new(
                        meta(ctx, plan, plan_schema(plan)?),
                        outer,
                        outer_filter,
                        workers,
                        apply.hash_join.join_type != LogicalJoinType::Inner,
                        apply.keep_order,
                        apply.can_use_cache,
                        worker_ctx.clone(),
                        sink.clone(),
                    ));
                    return Ok(register_apply_stats_on_close(executor, ctx, plan, sink));
                }
            }
        }
        let executor = NestedLoopApplyExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            outer,
            inner,
            outer_filter,
            inner_filter,
            apply.outer_schema.clone(),
            joiner,
            apply.hash_join.join_type != LogicalJoinType::Inner,
            apply.can_use_cache,
            ctx.clone(),
        );
        tidb_metrics::executor::EXECUTOR_COUNTER_NESTED_LOOP_APPLY_EXEC.inc();
        let sink = self.apply_runtime_sink();
        let executor = Box::new(executor.with_runtime_sink(sink.clone()));
        Ok(register_apply_stats_on_close(executor, ctx, plan, sink))
    }

    /// Go `buildMaxOneRow`.
    fn build_max_one_row(&mut self, plan: &PhysicalPlan) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let child = self.build(only_child(plan)?)?;
        // Go `buildMaxOneRow`: `SetInitCap(2)`, `SetMaxChunkSize(2)` over
        // `newBaseExecutor`, whose `AllocPool` is the session's.
        let executor_meta = ExecutorMeta::new(plan_schema_owned(plan)?, i64::from(plan.base().base.id()), 2, 2)
            .with_alloc_pool(ctx.chunk_allocator());
        Ok(Box::new(crate::max_one_row::MaxOneRowExec::new(executor_meta, child)) as Box<dyn Executor>)
    }

    /// Go `buildUnionAll`.
    fn build_union_all(&mut self, plan: &PhysicalPlan) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let children = plan
            .children()
            .iter()
            .map(|child| self.build(child))
            .collect_results()?;
        Ok(Box::new(crate::union_all::UnionExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            children,
            // Go `UnionConcurrency()` is the executor concurrency.
            ctx.executor_concurrency(),
        )) as Box<dyn Executor>)
    }

    /// Go `buildIndexLookUpJoin`, or, for a `PhysicalIndexHashJoin`
    /// (`keep_outer_order` set), `buildIndexNestedLoopHashJoin`, which wraps the
    /// same lookup join with one joiner per inner worker.
    fn build_index_join(
        &mut self,
        plan: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
        keep_outer_order: Option<bool>,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        let ctx = self.ctx;
        let [left_plan, right_plan] = plan.children() else {
            return Err(DriverError::unsupported(
                "a physical index join has the wrong child count",
            ));
        };
        if join.inner_child_idx > 1 {
            return Err(DriverError::unsupported(
                "a physical index join has an invalid inner child",
            ));
        }
        let (inner_plan, outer_plan, inner_conditions, outer_conditions) = if join.inner_child_idx == 0
        {
            (
                left_plan,
                right_plan,
                &join.left_conditions,
                &join.right_conditions,
            )
        } else {
            (
                right_plan,
                left_plan,
                &join.right_conditions,
                &join.left_conditions,
            )
        };
        if !inner_conditions.is_empty() {
            return Err(DriverError::unsupported(
                "a physical index join retained a condition on its inner side",
            ));
        }
        // Go `OuterCtx.Filter`: the outer filter only marks `outerMatch`, so an
        // outer row that fails it looks nothing up and reaches the joiner's miss
        // path.
        let outer = self.build(outer_plan)?;
        let outer_filter = resolve_expressions(outer_conditions, outer.schema())?;
        let left_schema = plan_schema(left_plan)?;
        let right_schema = plan_schema(right_plan)?;
        let condition_schema = tidb_expr::schema::merge_schema(Some(&left_schema), Some(&right_schema))
            .ok_or_else(|| DriverError::unsupported("a physical index join has no condition schema"))?;
        let (left_keys, right_keys) = if join.outer_hash_keys.is_empty() {
            (&join.left_join_keys, &join.right_join_keys)
        } else if join.inner_child_idx == 0 {
            (&join.inner_hash_keys, &join.outer_hash_keys)
        } else {
            (&join.outer_hash_keys, &join.inner_hash_keys)
        };
        // Go `buildIndexLookUpJoin`: "Use the probe table's collation" -- the
        // lookup keys and the outer hash types both take the INNER key's
        // collation, so `ascii_bin` 'A' finds and matches `general_ci` 'a'.
        let inner_keys = if join.inner_child_idx == 0 {
            left_keys
        } else {
            right_keys
        };
        let equalities = left_keys
            .iter()
            .zip(right_keys)
            .enumerate()
            .map(|(index, (left, right))| {
                let collation = inner_keys
                    .get(index)
                    .and_then(|inner| inner.ret_type.as_deref())
                    .filter(|field_type| field_type.eval_type() == tidb_datatype::EvalType::String)
                    .map(FieldType::collation);
                join_key_equality(
                    left,
                    right,
                    &left_schema,
                    &right_schema,
                    join.is_null_eq.get(index).copied().unwrap_or(false),
                    collation,
                )
            })
            .collect_results()?;
        let key_flags = |key: &tidb_expr::column::Column| key.ret_type.as_deref().map_or(0, FieldType::raw_flags);
        let hash_key_flags: Vec<(u64, u64)> = left_keys
            .iter()
            .zip(right_keys)
            .map(|(left, right)| (key_flags(left), key_flags(right)))
            .collect();
        let other_conditions = resolve_expressions(&join.other_conditions, &condition_schema)?;
        let (probe_keys, probe_parts) = index_join_probe_shape(join)?;
        let probe_key_domains = index_join_probe_key_domains(join, &probe_parts, catalog, ctx)?;
        let probe_bounds = join
            .compare_filters
            .as_ref()
            .map(|filters| {
                filters
                    .ops
                    .iter()
                    .copied()
                    .zip(&filters.args)
                    .map(|(_, argument)| {
                        resolve_expression(argument.clone(), outer.schema())
                            .map(|arg| LookupProbeBound { arg })
                    })
                    .collect_results()
            })
            .transpose()?
            .unwrap_or_default();
        let source = IndexLookupSource::Builder(Arc::new(self.new_data_reader_builder(inner_plan, join)?));
        let lookup_is_left = join.inner_child_idx == 0;
        let lookup = IndexLookupPlan {
            lookup_is_left,
            probe_keys,
            probe_key_domains,
            source,
            outer_filter,
            outer_not_null: Vec::new(),
            inner_not_null: Vec::new(),
            probe_bounds,
        };
        let schema_types = |schema: &Schema| -> Vec<FieldType> {
            schema
                .columns
                .iter()
                .map(|column| {
                    column
                        .ret_type
                        .as_deref()
                        .map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone)
                })
                .collect()
        };
        let (left_types, right_types) = (schema_types(&left_schema), schema_types(&right_schema));
        let output_offsets =
            physical_join_output_offsets(plan, join.join_type, &left_schema, &right_schema)?;
        // Go's joiner appends the left child's columns before the right's; a
        // physical index join's schema is never interleaved.
        let Some(children_used) =
            mark_children_used_cols(join.join_type, &output_offsets, left_types.len())
        else {
            return Err(DriverError::unsupported(
                "an index join's output interleaves its children's columns",
            ));
        };
        tidb_metrics::executor::EXECUTOR_COUNTER_INDEX_LOOKUP_JOIN.inc();
        self.build_index_look_up_join(
            plan,
            join,
            outer,
            lookup,
            equalities,
            hash_key_flags,
            other_conditions,
            left_types,
            right_types,
            children_used,
            keep_outer_order,
        )
    }

    /// Go `executorBuilder.buildIndexLookUpJoin` (and, for an `IndexHashJoin`,
    /// `buildIndexNestedLoopHashJoin`): the executor over Go's `Joiner`
    /// (`NewJoiner(..., v.OtherConditions, ..., childrenUsedSchema)`).
    #[allow(clippy::too_many_arguments)]
    fn build_index_look_up_join(
        &mut self,
        plan: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
        outer: Box<dyn Executor>,
        lookup: IndexLookupPlan,
        equalities: Vec<Expression>,
        hash_key_flags: Vec<(u64, u64)>,
        other_conditions: Vec<Expression>,
        left_types: Vec<FieldType>,
        right_types: Vec<FieldType>,
        children_used: (Vec<usize>, Vec<usize>),
        keep_outer_order: Option<bool>,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let inner_width = if join.inner_child_idx == 0 {
            left_types.len()
        } else {
            right_types.len()
        };
        let default_values = if join.default_values.is_empty() {
            vec![tidb_datatype::Datum::Null; inner_width]
        } else {
            join.default_values.clone()
        };
        let joiner = new_joiner(
            ctx.clone(),
            joiner_type(join.join_type),
            join.inner_child_idx == 0,
            &default_values,
            other_conditions,
            &left_types,
            &right_types,
            Some(children_used),
            false,
            JoinerChunkSizes {
                vectorized: ctx.enable_vectorized_expression(),
                init_chunk_size: ctx.executor_chunk_sizes().0,
                max_chunk_size: ctx.executor_chunk_sizes().1,
            },
        );
        let build = tidb_executor_join::join::IndexLookUpJoinBuild {
            meta: meta(ctx, plan, plan_schema(plan)?),
            outer,
            plan: lookup,
            equalities,
            hash_key_flags,
            left_width: left_types.len(),
            joiner,
            is_outer_join: join.join_type.is_outer_join(),
            ctx: ctx.clone(),
            memory: ctx.statement_memory(),
            vectorized: ctx.enable_vectorized_expression(),
            concurrency: ctx.index_lookup_join_concurrency(),
            max_batch_size: ctx.index_join_batch_size(),
            index_ranges: join.ranges.clone(),
            // Go `AdaptiveLimitEligible`: the outer physical property keeps order.
            adaptive_limit_eligible: plan
                .child_req_prop(1 - join.inner_child_idx)
                .is_some_and(tidb_planner_property::PhysicalProperty::need_keep_order),
            runtime_stats: ctx
                .executor_runtime_stats_source()
                .cloned()
                .map(|source| (source, i64::from(plan.id()))),
        };
        // Go `buildIndexNestedLoopHashJoin` wraps the same executor with one
        // joiner per inner worker.
        if let Some(keep_outer_order) = keep_outer_order {
            return Ok(Box::new(
                tidb_executor_join::join::IndexNestedLoopHashJoin::new(build, keep_outer_order)
                    .map_err(DriverError::Exec)?,
            ));
        }
        Ok(Box::new(
            tidb_executor_join::join::IndexLookUpJoin::new(build).map_err(DriverError::Exec)?,
        ))
    }

    /// Go `buildTableReader`.
    fn build_table_reader(
        &mut self,
        plan: &PhysicalPlan,
        reader: &tidb_planner_core_operator_physicalop::PhysicalTableReader,
    ) -> Result<Box<dyn Executor>, DriverError> {
        // A cluster table's reader (Go `IsClusterTable`: the CLUSTER_* tables
        // and `TIFLASH_REPLICA`) sends its pushed plan to the TiDBs.
        if reader.store_type == tidb_kv::store_type::StoreType::TiDb {
            let read = cluster_table_reader_read(plan, reader)?
                .ok_or_else(|| DriverError::unsupported("a cluster table reader has no read"))?;
            return self.build_cluster_table_reader(plan, read);
        }
        self.get_snapshot_ts()?;
        let (catalog, ctx) = (self.is, self.ctx);
        if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/checkUseMPP").map(|val| val.bool()) {
            if !ctx.request_source().internal && val != crate::mpp_gather::use_mpp_execution(ctx, reader) {
                return Err(DriverError::unsupported(if val {
                    "expect mpp but not used"
                } else {
                    "don't expect mpp but we used it"
                }));
            }
        }
        // Go `buildTableReader`: a TiFlash read under a replica-read
        // policy other than all replicas warns when this TiDB has no zone
        // label to choose replicas by.
        let use_mpp = crate::mpp_gather::use_mpp_execution(ctx, reader);
        let use_tiflash_batch_cop = reader.read_req_type
            == tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType::BatchCop;
        if use_mpp || use_tiflash_batch_cop {
            let config = tidb_config::config_tree::config::get_global_config();
            let replica_read = ctx.tiflash_replica_read();
            if !replica_read.is_all_replicas()
                && !config.labels.contains_key(tidb_placement::DC_LABEL_KEY)
            {
                ctx.append_warning_parts(
                    1105,
                    &format!(
                        "the variable tiflash_replica_read is ignored, because the entry TiDB[{}] does not set the zone attribute and tiflash_replica_read is '{}'",
                        config.advertise_address,
                        tidb_tiflash::get_tiflash_replica_read(replica_read),
                    ),
                );
            }
        }
        // Go `buildTableReader`: `if useMPPExecution(b.ctx, v) { return
        // b.buildMPPGather(v) }`.
        if use_mpp {
            let gather = crate::mpp_gather::MppGather::build(meta(ctx, plan, plan_schema(plan)?), ctx, catalog, reader)
                .map_err(DriverError::from)?;
            ctx.mark_physical_table_reader();
            return Ok(Box::new(gather));
        }
        // Go `buildNoRangeTableReader` over the `kv.TiFlash` store: a
        // tree-based request, sent as `batchCop` or `cop`. A union scan
        // reads the buffer through its own mem table reader.
        let executor =
            crate::table_reader::TableReaderExecutor::build_no_range_table_reader(meta(ctx, plan, plan_schema(plan)?), ctx, catalog, reader)
                .and_then(|ret| ret.with_pruned_partitions(ctx, catalog, reader.plan_part_info.as_deref()))
                .map_err(DriverError::from)?;
        ctx.mark_physical_table_reader();
        if reader.store_type == tidb_kv::store_type::StoreType::TiFlash {
            return Ok(executor);
        }
        let scan = reader
            .table_plan
            .as_ref()
            .and_then(embedded_table_scan)
            .ok_or_else(|| DriverError::unsupported("a TiKV table reader has no table scan"))?;
        self.build_index_usage_reporter(executor, scan.physical_table_id, None)
    }

    /// Go `TableReaderExecutor` for a CLUSTER_* table on the `kv.TiDB` store:
    /// its rows are what the TiDBs answer its coprocessor request with, already
    /// shaped by the plans pushed into it.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_cluster_table_reader(
        &mut self,
        plan: &PhysicalPlan,
        read: crate::mem_table_retrieval::MemTableRead,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        let ctx = self.ctx;
        let meta = meta(ctx, plan, plan_schema(plan)?);
        if let Some(retriever) = ctx.mem_table_retrieval().retriever_for(&read) {
            if let (Some(reader), Some(destination)) =
                (retriever.tidb_store_reader(&read, catalog, ctx), read.cop_destination)
            {
                // Go `buildTableReader` over `kv.TiDB`: the one
                // `TableReaderExecutor`, sending through that store's client.
                let PhysicalPlan::TableReader(table_reader) = plan else {
                    return Err(DriverError::unsupported("a TiDB-store read is not a table reader"));
                };
                let table_plan = table_reader
                    .table_plan
                    .as_ref()
                    .ok_or_else(|| DriverError::unsupported("a TiDB-store reader has no pushed plan"))?;
                let executor = crate::table_reader::TableReaderExecutor::over_plan_with_client(
                    meta,
                    ctx,
                    catalog,
                    table_plan,
                    tidb_kv::store_type::StoreType::TiDb,
                    false,
                    Some(std::sync::Arc::clone(&reader.client)),
                )
                .map_err(DriverError::from)?
                .with_tidb_store(reader, destination);
                return Ok(Box::new(executor));
            }
            let (snapshot, ctx) = (catalog.clone(), ctx.clone());
            return Ok(Box::new(MemTableSourceExec::lazy(
                meta,
                Box::new(move || retriever.retrieve(&read, &snapshot, &ctx).map_err(retrieval_error)),
            )));
        }
        let rows = match ctx.mem_table_retrieval().rows(&read) {
            Some(rows) => rows.as_ref().clone(),
            // A plain EXPLAIN builds the reader and never reads it.
            None if ctx.in_explain_stmt() && !ctx.in_explain_analyze_stmt() => Vec::new(),
            None => return Err(DriverError::MemTableRetrievalNeeded),
        };
        Ok(Box::new(MemTableSourceExec::new(meta, rows)))
    }

    /// A cluster table's scan (`PhysicalTableScan` on the TiDB store): Go sends a
    /// coprocessor request to every TiDB, each of which answers from its own
    /// memory table. This node materializes the same rows the session generated
    /// for the statement and the operators the planner pushed into the reader
    /// run above it as ordinary executors, which is what the cop handler does.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_cluster_table_scan(
        &mut self,
        plan: &PhysicalPlan,
        scan: &PhysicalTableScan,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        let ctx = self.ctx;
        let table = memory_table_rows(plan, &scan.db_name, &scan.table_name, catalog, ctx)?;
        let schema = plan_schema(plan)?;
        // Memory-table column ids are offset + 1 (`planner_schema_view`).
        let offsets = schema
            .columns
            .iter()
            .map(|column| {
                usize::try_from(column.id - 1)
                    .ok()
                    .filter(|offset| *offset < table.column_names.len())
                    .ok_or_else(|| {
                        DriverError::unsupported(
                            "a cluster table scan column is absent from its table",
                        )
                    })
            })
            .collect_results()?;
        // `pushLimitDownToTiDBCop` keeps the scan in handle order for its pushed
        // Limit: Go's slow-query retriever then reads its files forwards, or
        // backwards for a descending scan (`SlowQueryExtractor.Desc`).
        let handle_position = scan
            .keep_order
            .then(|| {
                scan.handle_cols.as_ref().map(|handle_cols| handle_cols.get_col(0).unique_id).and_then(|unique_id| {
                    schema
                        .columns
                        .iter()
                        .position(|column| column.unique_id == unique_id)
                })
            })
            .flatten();
        let desc = scan.desc;
        let shape = move |rows: &[Vec<tidb_datatype::Datum>]| {
            let mut rows = rows
                .iter()
                .map(|row| {
                    offsets
                        .iter()
                        .map(|offset| {
                            row.get(*offset).cloned().ok_or_else(|| {
                                DriverError::unsupported(
                                    "a memory-table row is shorter than its declared schema",
                                )
                            })
                        })
                        .collect_results()
                })
                .collect_results()?;
            if let Some(position) = handle_position {
                rows.sort_by(|left, right| {
                    let order = left[position]
                        .compare(&right[position], tidb_charset::Collation::Binary)
                        .unwrap_or(std::cmp::Ordering::Equal);
                    if desc {
                        order.reverse()
                    } else {
                        order
                    }
                });
            }
            Ok::<_, DriverError>(rows)
        };
        let meta = meta(ctx, plan, schema);
        Ok(match table.rows() {
            MemoryTableRowsOrRetriever::Rows(rows) => {
                Box::new(MemTableSourceExec::new(meta, shape(rows)?))
            }
            MemoryTableRowsOrRetriever::Owned(read, retriever) => {
                let (snapshot, ctx) = (catalog.clone(), ctx.clone());
                Box::new(MemTableSourceExec::lazy(
                    meta,
                    Box::new(move || {
                        let rows = retriever
                            .retrieve(&read, &snapshot, &ctx)
                            .map_err(retrieval_error)?;
                        shape(&rows).map_err(retrieval_error)
                    }),
                ))
            }
        })
    }

    /// Go `buildIndexReader`.
    fn build_index_reader(
        &mut self,
        plan: &PhysicalPlan,
        reader: &tidb_planner_core_operator_physicalop::PhysicalIndexReader,
    ) -> Result<Box<dyn Executor>, DriverError> {
        self.get_snapshot_ts()?;
        let (catalog, ctx) = (self.is, self.ctx);
        let scan = reader.index_plan.as_ref().and_then(embedded_index_scan);
        let scan = scan.ok_or_else(|| DriverError::unsupported("an index reader has no index scan"))?;
        let executor =
            crate::index_reader::IndexReaderExecutor::build_no_range_index_reader(meta(ctx, plan, plan_schema(plan)?), ctx, catalog, reader)
                .and_then(|ret| ret.with_pruned_partitions(ctx, catalog, reader.plan_part_info.as_deref()))
                .map_err(DriverError::from)?;
        self.build_index_usage_reporter(executor, scan.physical_table_id, Some(scan.index_id))
    }

    /// Go `buildIndexLookUpReader`.
    fn build_index_look_up_reader(
        &mut self,
        plan: &PhysicalPlan,
        reader: &tidb_planner_core_operator_physicalop::PhysicalIndexLookUpReader,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let (catalog, ctx) = (self.is, self.ctx);
        ctx.telemetry_info().use_table_lookup = true;
        self.get_snapshot_ts()?;
        let scan = reader.index_plans().0.into_iter().next().and_then(|plan| match plan {
            PhysicalPlan::IndexScan(scan) => Some(scan),
            _ => None,
        });
        let scan = scan.ok_or_else(|| DriverError::unsupported("an index lookup has no index scan"))?;
        let executor =
            crate::index_lookup::IndexLookUpExecutor::build_no_range_index_look_up_reader(meta(ctx, plan, plan_schema(plan)?), ctx, catalog, reader)
                .and_then(|ret| ret.with_pruned_partitions(ctx, catalog, reader.plan_part_info.as_deref()))
                .map_err(DriverError::from)?;
        ctx.mark_physical_table_reader();
        tidb_metrics::executor::EXECUTOR_COUNTER_INDEX_LOOKUP_EXECUTOR.inc();
        self.build_index_usage_reporter(executor, scan.physical_table_id, Some(scan.index_id))
    }

    /// Go `buildIndexUsageReporter`: `executor` with the report its `Close`
    /// makes, of `index_id` or of a clustered table's own index.
    fn build_index_usage_reporter(
        &self,
        executor: Box<dyn Executor>,
        physical_table_id: i64,
        index_id: Option<i64>,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let table = self
            .is
            .physical_kv_table_by_id(physical_table_id)
            .ok_or_else(|| DriverError::unsupported("physical table ID is absent from the catalog"))?;
        Ok(Box::new(CopIndexUsageExec::new(
            executor,
            table.table_id(),
            crate::access_cost::load_table_stats(self.ctx, self.is, table.stats_physical_id()),
            self.ctx.index_usage_collector().cloned(),
            self.ctx.executor_runtime_stats_source().cloned(),
            index_id.or_else(|| tidb_executor_internal_exec::index_usage_reporter::get_cluster_index_id(&table)),
        )))
    }

    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_index_merge_reader(
        &mut self,
        plan: &PhysicalPlan,
        reader: &tidb_planner_core_operator_physicalop::PhysicalIndexMergeReader,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        let ctx = self.ctx;
        {
            let mut ti = ctx.telemetry_info();
            ti.use_index_merge = true;
            ti.use_table_lookup = true;
        }
        let Some(table_plan) = reader.table_plan.as_ref() else {
            // Go 44174cf4745: an index-only merge has no table plan. A
            // plain EXPLAIN never runs its target, so Go builds nothing
            // (a nil executor) and displays the plan; anything else fails.
            if ctx.in_explain_stmt() && !ctx.in_explain_analyze_stmt() {
                return Ok(Box::new(TableDualExec::new(meta(ctx, plan, plan_schema(plan)?), 0)));
            }
            return Err(DriverError::unsupported(
                "IndexMerge executor requires a table scan under IndexMerge",
            ));
        };
        self.get_snapshot_ts()?;
        let first = reader.partial_plans_raw.first().ok_or_else(|| {
            DriverError::unsupported("a physical index-merge reader has no partial plan")
        })?;
        let table_id = retained_table_id(first)?;
        for partial in &reader.partial_plans_raw[1..] {
            if retained_table_id(partial)? != table_id {
                return Err(DriverError::unsupported(
                    "physical index-merge partial plans read different tables",
                ));
            }
        }
        if retained_table_id(table_plan)? != table_id {
            return Err(DriverError::unsupported(
                "a physical index-merge final table plan reads a different table",
            ));
        }
        let table = catalog.physical_kv_table_by_id(table_id).ok_or_else(|| {
            DriverError::unsupported("physical index-merge table ID is absent from the catalog")
        })?;
        let physical_ids = table.record_physical_ids();
        // Go starts one worker goroutine per partial in plan order, all racing to
        // push handle tasks into one fetch channel. The lighter index requests
        // consistently complete first, so go's ARRIVAL order -- the union's
        // emission order -- is the index partials first, then the table partials,
        // whatever the DNF order the plans carry (go itself flips under load;
        // that residual race is nondeterministic there). This port is
        // deterministic, so it drains in go's modal order: build every source,
        // then let the index-partial sources overtake the table ones while
        // keeping their relative order inside each wave.
        let mut built: Vec<(bool, i64, Box<dyn PartialHandleSource>)> = Vec::new();
        let client = crate::statement_store(ctx)
            .client()
            .ok_or_else(|| DriverError::unsupported("the store has no coprocessor client"))?;
        let table_info = table.read_meta();
        // Go `v.HandleCols`.
        let handle_cols = reader
            .handle_cols
            .clone()
            .ok_or_else(|| DriverError::unsupported("an index merge's table scan has no handle columns"))?;
        for partial in &reader.partial_plans_raw {
            let selected = index_merge_partition_indexes(partial, &table)?;
            if let Some(scan) = embedded_index_scan(partial) {
                let worker = build_partial_index_worker(
                    plan,
                    partial,
                    scan,
                    &table,
                    &table_info,
                    &selected,
                    &physical_ids,
                    handle_cols.clone(),
                    Arc::clone(&client),
                    catalog,
                    ctx,
                )?;
                let index_first = matches!(partial, PhysicalPlan::IndexScan(_)) && reader.by_items.is_empty();
                built.push((index_first, i64::from(partial.id()), Box::new(worker)));
                continue;
            }
            let scan = embedded_table_scan(partial)
                .ok_or_else(|| DriverError::unsupported("an index-merge partial has no scan"))?;
            let worker = build_partial_table_worker(
                plan,
                partial,
                scan,
                reader,
                &table,
                &table_info,
                &selected,
                &physical_ids,
                handle_cols.clone(),
                catalog,
                ctx,
            )?;
            built.push((false, i64::from(partial.id()), Box::new(worker)));
        }
        built.sort_by_key(|(index_first, ..)| !index_first);
        let (partial_plan_ids, partials): (Vec<i64>, Vec<Box<dyn PartialHandleSource>>) =
            built.into_iter().map(|(_, id, source)| (id, source)).unzip();

        let schema = plan_schema(plan)?;
        let mut table_scan = table_plan;
        while !matches!(table_scan, PhysicalPlan::TableScan(_)) {
            table_scan = only_child(table_scan)?;
        }
        let by_items = reader
            .by_items
            .iter()
            .map(|item| MergeByItem {
                collation: tidb_expr::collation_derive::collation_of_node(&item.expr),
                desc: item.desc,
            })
            .collect();
        let mut executor = IndexMergeReaderExecutor::new(
            meta(ctx, plan, schema.clone()),
            (*table).clone(),
            RowDecodeContext::for_query(ctx),
            partials,
            reader.is_intersection_type,
        )
        .with_batch_size(ctx.index_lookup_size())
        .with_by_items(by_items)
        .with_table_workers(ctx.index_lookup_concurrency());
        // Go `IndexMergeReaderExecutor`'s `stats` (`Concurrency:
        // IndexLookupConcurrency`) and its partial and table readers' basic stats.
        if let Some(runtime_source) = ctx.executor_runtime_stats_source() {
            executor = executor.with_runtime_stats(Some(
                crate::index_lookup_stats::IndexMergeStatsHandle {
                    stats: Arc::new(crate::index_lookup_stats::IndexMergeRuntimeStat::new(
                        ctx.index_lookup_concurrency(),
                    )),
                    partial_basic: partial_plan_ids
                        .iter()
                        .map(|id| runtime_source.basic_runtime_stats(*id))
                        .collect(),
                    source: Arc::clone(runtime_source),
                    table_root_plan_id: i64::from(table_plan.id()),
                    plan_id: i64::from(plan.id()),
                },
            ));
        }
        if let Some(limit) = reader.pushed_limit {
            executor = executor.with_pushed_limit(limit);
        }
        if let PhysicalPlan::TableScan(ts) = table_scan {
            executor = executor.with_final_table_reader(self.final_table_reader(plan, reader, table_plan, ts, &table, client)?);
        }
        ctx.mark_physical_table_reader();
        tidb_metrics::executor::EXECUTOR_COUNTER_INDEX_MERGE_READER_EXECUTOR.inc();
        Ok(Box::new(executor))
    }

    /// What an index merge's table tasks read, from its table plan.
    fn final_table_reader(
        &self,
        plan: &PhysicalPlan,
        reader: &tidb_planner_core_operator_physicalop::PhysicalIndexMergeReader,
        table_plan: &PhysicalPlan,
        ts: &PhysicalTableScan,
        table: &crate::TableCommon,
        client: Arc<dyn tidb_kv::Client>,
    ) -> Result<crate::index_merge_reader::FinalTableReader, DriverError> {
        let ctx = self.ctx;
        let schema = plan_schema(plan)?;
        let table_info = table.read_meta();
        // Go `v.HandleCols`, resolved over the reader's schema.
        let keep_order = reader
            .keep_order
            .then(|| {
                let handle_cols = reader
                    .handle_cols
                    .clone()
                    .ok_or_else(|| DriverError::unsupported("an index merge's table scan has no handle columns"))?;
                let phys_tbl_id_idx =
                    schema.columns.iter().position(|column| column.id == tidb_model::column::EXTRA_PHYS_TBL_ID);
                Ok::<_, DriverError>((handle_cols, phys_tbl_id_idx))
            })
            .transpose()?;
        let reader_meta = meta(ctx, plan, schema.clone());
        Ok(crate::index_merge_reader::FinalTableReader {
            meta: ExecutorMeta::new_shared(
                schema,
                i64::from(table_plan.id()),
                reader_meta.init_cap(),
                reader_meta.max_chunk_size(),
            ),
            ctx: ctx.clone(),
            client,
            table_plans: tidb_planner_core_operator_physicalop::flatten_list_push_down_plan(table_plan).into_iter().cloned().collect(),
            columns: ts.columns.as_slice().into(),
            start_ts: crate::statement_store_ref(ctx).start_ts(),
            avg_row_size: table_plan.cop_avg_row_size(
                false,
                crate::builder_utils::enable_chunk_rpc(ctx),
            ),
            physical_table_id: ts.physical_table_id,
            is_common_handle: table_info.is_common_handle,
            partition_ids: table.partition().is_some().then(|| table.record_physical_ids()),
            keep_order,
            table_request: None,
        })
    }

    /// Go `executorBuilder.buildWindow`: `windows.Build(sctx, v, childExec,
    /// false)` over the window plan, its expressions resolved against the
    /// child's schema (Go `PhysicalWindow.ResolveIndices`).
    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_window(
        &mut self,
        plan: &PhysicalPlan,
        window: &tidb_planner_core_operator_physicalop::PhysicalWindow,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let child = self.build(only_child(plan)?)?;
        let child_schema = child.schema();
        let output_schema = plan_schema(plan)?;
        let resolve_column = |column: &tidb_expr::column::Column| {
            match resolve_expression(Expression::Column(column.clone()), child_schema)? {
                Expression::Column(column) => Ok(column),
                _ => Err(DriverError::unsupported("a window ORDER BY item is not a column")),
            }
        };
        let partition_by = window
            .partition_by
            .iter()
            .map(|item| resolve_expression(Expression::Column(item.col.clone()), child_schema))
            .collect_results()?;
        let order_by = window
            .order_by
            .iter()
            .map(|item| Ok((resolve_column(&item.col)?, item.desc)))
            .collect::<Result<Vec<_>, DriverError>>()?;
        let window_func_descs = window
            .window_func_descs
            .iter()
            .map(|descriptor| {
                let mut descriptor = descriptor.clone();
                descriptor.base.args = resolve_expressions(&descriptor.base.args, child_schema)?.into();
                Ok(descriptor)
            })
            .collect::<Result<Vec<_>, DriverError>>()?;
        let frame = window
            .frame
            .clone()
            .map(|mut frame| {
                for bound in frame.start.iter_mut().chain(frame.end.iter_mut()) {
                    bound.calc_funcs = resolve_expressions(&bound.calc_funcs, child_schema)?;
                }
                Ok::<_, DriverError>(frame)
            })
            .transpose()?;
        // Go f5cf8f63376: the window executor's tracker, labelled with its plan
        // ID, attaches to the statement's on Open.
        let memory = ctx.statement_memory();
        let trackers = tidb_executor_windows::WindowTrackers {
            tracker: Some(memory.operator_tracker(i64::from(plan.id()))),
            stmt_tracker: Some(std::sync::Arc::clone(memory.stmt_tracker())),
        };
        tidb_executor_windows::build(
            meta(ctx, plan, output_schema),
            ctx.clone(),
            tidb_executor_windows::WindowPlan { partition_by, order_by, window_func_descs, frame },
            child,
            false,
            ctx.enable_pipelined_window_exec(),
            trackers,
        )
        .map_err(DriverError::from)
    }

    /// Go `executorBuilder.buildShuffle`.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_shuffle(
        &mut self,
        plan: &PhysicalPlan,
        shuffle: &tidb_planner_core_operator_physicalop::PhysicalShuffle,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        // Go `ShuffleExec.Open` registers its concurrency.
        if let Some(source) = self.ctx.executor_runtime_stats_source() {
            source.register_stats(
                i64::from(plan.id()),
                Box::new(concurrency_info("ShuffleConcurrency", shuffle.concurrency)),
            );
        }
        use crate::shuffle::{
            FinishFlag, InboxHandle, PartitionHashSplitter, PartitionRangeSplitter, PartitionSplitter,
            ShuffleExec, ShuffleReceiver, ShuffleWorker,
        };
        use tidb_planner_core_operator_physicalop::shuffle::PartitionSplitterType;
        let mut sources = Vec::with_capacity(shuffle.data_sources.len());
        let mut splitters: Vec<Box<dyn PartitionSplitter<crate::StmtContext>>> = Vec::new();
        let mut source_plans = Vec::new();
        let mut receiver_plans = Vec::new();
        for (i, id) in shuffle.data_sources.iter().enumerate() {
            let source = shuffle
                .referenced_plan(*id)
                .map_err(|error| DriverError::unsupported(format!("{error:?}")))?;
            let schema = plan_schema(source)?;
            let items = shuffle
                .by_item_arrays
                .get(i)
                .ok_or_else(|| DriverError::unsupported("shuffle partition expressions are absent"))?
                .iter()
                .cloned()
                .map(|item| resolve_expression(item, &schema))
                .collect_results()?;
            splitters.push(match shuffle.splitter_type {
                PartitionSplitterType::Hash => {
                    Box::new(PartitionHashSplitter::new(shuffle.concurrency, items))
                }
                PartitionSplitterType::Range => {
                    Box::new(PartitionRangeSplitter::new(shuffle.concurrency, items))
                }
            });
            sources.push(self.build(source)?);
            source_plans.push(source);
            let tail = shuffle
                .referenced_plan(shuffle.tails[i])
                .map_err(|error| DriverError::unsupported(format!("{error:?}")))?;
            let receiver = only_child(tail)?;
            if !matches!(receiver, PhysicalPlan::ShuffleReceiver(_)) {
                return Err(DriverError::unsupported(
                    "shuffle receiver boundary was not prepared",
                ));
            }
            receiver_plans.push(receiver);
        }
        let finish = FinishFlag::new();
        let mut workers = Vec::with_capacity(shuffle.concurrency);
        for _ in 0..shuffle.concurrency {
            let inboxes: Vec<_> = source_plans.iter().map(|_| InboxHandle::new()).collect();
            let result = (|| {
                for (receiver_plan, inbox) in receiver_plans.iter().zip(&inboxes) {
                    let receiver = ShuffleReceiver::new(
                        meta(ctx, receiver_plan, plan_schema(receiver_plan)?),
                        inbox.clone(),
                        finish.clone(),
                    );
                    let PhysicalPlan::ShuffleReceiver(stub) = receiver_plan else {
                        unreachable!("validated receiver boundary")
                    };
                    *stub.receiver.lock().unwrap() = Some(Arc::new(Mutex::new(receiver)));
                }
                self.build(only_child(plan)?)
            })();
            workers.push(ShuffleWorker::new(result?, inboxes, finish.clone()));
        }
        Ok(Box::new(ShuffleExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            ctx.clone(),
            workers,
            splitters,
            sources,
            finish,
        )))
    }

    /// Go `buildPointGet`.
    fn build_point_get(&mut self, plan: &PhysicalPlan, point: &PointGetPlan) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        self.build_point_reader(plan, point.select_lock, point.table_id, |plan, ctx, snapshot_stats| {
            point_get_executor(plan, point, catalog, ctx, snapshot_stats)
        })
    }

    /// Go `buildBatchPointGet`.
    fn build_batch_point_get(&mut self, plan: &PhysicalPlan, batch: &BatchPointGetPlan) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        self.build_point_reader(plan, batch.select_lock, batch.table_id, |plan, ctx, snapshot_stats| {
            batch_point_get_executor(plan, batch, catalog, ctx, snapshot_stats)
        })
    }

    /// The part `buildPointGet` and `buildBatchPointGet` have in common: a
    /// locking read reads in `inSelectLockStmt`, at the for-update timestamp,
    /// under `SelectLockExec`.
    fn build_point_reader(
        &mut self,
        plan: &PhysicalPlan,
        select_lock: Option<(tidb_planner_core_operator_logicalop::SelectLockType, u64)>,
        table_id: i64,
        build: impl Fn(
            &PhysicalPlan,
            &crate::StmtContext,
            Option<Arc<tikv_client::SnapshotRuntimeStats>>,
        ) -> Result<Box<dyn Executor>, DriverError>,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let reader = |b: &mut ExecutorBuilder<'_>| {
            b.get_snapshot_ts()?;
            let ctx = b.ctx;
            let snapshot_stats = b.point_snapshot_runtime_stats();
            with_select_lock(plan, select_lock, table_id, b.is, ctx, |plan| {
                let executor = build(plan, ctx, snapshot_stats.clone())?;
                Ok(register_snapshot_stats_on_close(executor, ctx, plan, snapshot_stats.as_ref()))
            })
        };
        if select_lock.is_none() {
            return reader(self);
        }
        self.in_select_lock_stmt(reader)
    }

    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_table_sample(
        &mut self,
        plan: &PhysicalPlan,
        sample: &PhysicalTableSample,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let catalog = self.is;
        let ctx = self.ctx;
        self.get_snapshot_ts()?;
        // Go `buildTableSample`: `v.TableInfo.Meta().TempTableType` refuses a
        // local temporary table and samples nothing of a global one
        // (`emptySampler`).
        let temp_table_type = sample
            .table_info
            .as_ref()
            .map_or(tidb_model::TempTableType::NONE, |table| table.read().temp_table_type);
        if temp_table_type != tidb_model::TempTableType::NONE {
            if temp_table_type != tidb_model::TempTableType::GLOBAL {
                return Err(DriverError::unsupported(
                    "TABLESAMPLE clause can not be applied to local temporary tables",
                ));
            }
            return Ok(Box::new(TableSampleExecutor::new(
                meta(ctx, plan, plan_schema(plan)?),
                Box::new(EmptySampler),
            )));
        }
        let physical_ids = if sample.table_sample_info.partition_ids.is_empty() {
            vec![sample.physical_table_id]
        } else {
            sample.table_sample_info.partition_ids.clone()
        };
        // Go samples `GetSnapshot(TxnCtx.StartTS)`, never the membuffer: the
        // table's storage reads its snapshot (`TableStorage::snapshot_first`).
        let tables = physical_ids
            .iter()
            .map(|physical_id| {
                catalog
                    .physical_kv_table_by_id(*physical_id)
                    .ok_or_else(|| {
                        DriverError::unsupported("physical table-sample ID is absent from the catalog")
                    })
            })
            .collect_results()?;
        let table = tables
            .first()
            .ok_or_else(|| DriverError::unsupported("a physical table sample has no table"))?;
        let schema = plan_schema(plan)?;
        let output_columns = schema
            .columns
            .iter()
            .map(|column| {
                if column.id == tidb_model::column::EXTRA_HANDLE_ID {
                    return Ok(SampleOutputColumn::ExtraHandle);
                }
                if column.id == tidb_model::column::EXTRA_COMMIT_TS_ID {
                    return Ok(SampleOutputColumn::ExtraCommitTs);
                }
                table
                    .columns()
                    .iter()
                    .position(|stored| stored.read().id == column.id)
                    .map(SampleOutputColumn::Stored)
                    .ok_or_else(|| {
                        DriverError::unsupported(format!(
                            "table-sample output column {} is absent from physical table {}",
                            column.id, table.table_id()
                        ))
                    })
            })
            .collect_results()?;
        let stores = tables
            .iter()
            .map(|_| crate::statement_store(ctx))
            .collect();
        let tables = tables
            .into_iter()
            .map(std::sync::Arc::unwrap_or_clone)
            .collect();
        Ok(Box::new(TableSampleExecutor::new(
            meta(ctx, plan, schema),
            Box::new(TableRegionSampler::new(
                ctx.region_store().clone(),
                physical_ids,
                tables,
                stores,
                output_columns,
                RowDecodeContext::for_query(ctx),
                sample.desc,
            )),
        )))
    }

    fn build_cte(
        &mut self,
        plan: &PhysicalPlan,
        cte: &tidb_planner_core_operator_physicalop::PhysicalCTE,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let ctx = self.ctx;
        let (id_for_storage, is_distinct, has_limit, limit_end) = {
            let class = cte.cte.read().unwrap();
            (
                class.id_for_storage,
                class.is_distinct,
                class.has_limit,
                class.limit_end,
            )
        };
        // Go `buildCTE`'s telemetry, under `withStmtCtxLock`.
        {
            let mut ti = ctx.telemetry_info();
            ti.use_non_recursive = true;
            if cte.recur_plan.is_some() {
                ti.use_recursive = true;
            }
        }
        let storages = self.cte_storages.load_or_store(id_for_storage);
        let mut producer_slot = storages.producer.lock().unwrap();
        if let Some(producer) = producer_slot.as_ref() {
            return cte_reader(plan, cte, Arc::clone(producer), ctx);
        }

        let mut cor_cols = tidb_planner_core_operator_physicalop::extract_outer_apply_correlated_cols(&cte.seed_plan);
        let seed = self.build(&cte.seed_plan)?;
        let output_types = seed.ret_field_types().to_vec();
        // Go `cteProducer.openProducer`: `memory.NewTracker(cteExec.ID(), -1)`
        // and its disk twin, which every storage of the CTE attaches to.
        let storage_parents = (
            ctx.statement_memory().operator_tracker(i64::from(plan.id())),
            ctx.statement_memory().operator_disk_tracker(i64::from(plan.id())),
        );
        let mut result_storage = tidb_cteutil::CteStorage::new(
            output_types.clone(),
            ctx.executor_chunk_sizes().1,
            ctx.statement_memory(),
        )
        .with_parents(storage_parents.clone());
        result_storage.open_and_ref()?;
        let result = Arc::new(Mutex::new(result_storage));
        let mut iter_in_storage = tidb_cteutil::CteStorage::new(
            output_types.clone(),
            ctx.executor_chunk_sizes().1,
            ctx.statement_memory(),
        )
        .with_parents(storage_parents.clone());
        if let Err(error) = iter_in_storage.open_and_ref() {
            result.lock().unwrap().deref_and_close()?;
            return Err(error.into());
        }
        let iter_in = Arc::new(Mutex::new(iter_in_storage));
        *storages.iter_in.lock().unwrap() = Some(Arc::clone(&iter_in));

        let recursive = cte
            .recur_plan
            .as_ref()
            .map(|recursive| self.build(recursive))
            .transpose()?;
        if let Some(recursive) = cte.recur_plan.as_ref() {
            cor_cols.extend(tidb_planner_core_operator_physicalop::extract_outer_apply_correlated_cols(recursive));
        }
        let producer = Arc::new(Mutex::new(CteProducer::new(
            seed,
            recursive,
            result,
            iter_in,
            is_distinct,
            has_limit,
            limit_end,
            ctx.clone(),
            output_types,
            ctx.executor_chunk_sizes().1,
            cor_cols,
        )
        .with_storage_parents(storage_parents)));
        *producer_slot = Some(Arc::clone(&producer));
        cte_reader(plan, cte, producer, ctx)
    }

    /// Go `buildCTETableReader`.
    fn build_cte_table_reader(
        &mut self,
        plan: &PhysicalPlan,
        table: &tidb_planner_core_operator_physicalop::PhysicalCTETable,
    ) -> Result<Box<dyn Executor>, DriverError> {
        let iter_in = self
            .cte_storages
            .load(table.id_for_storage)
            .and_then(|storages| storages.iter_in.lock().unwrap().clone())
            .ok_or_else(|| {
                DriverError::unsupported(format!(
                    "iterInTbl should already be set up by CTEExec(id: {})",
                    table.id_for_storage
                ))
            })?;
        Ok(Box::new(CteTableReaderExec::new(
            meta(self.ctx, plan, plan_schema(plan)?),
            iter_in,
        )))
    }

    /// Go `newDataReaderBuilder`.
    fn new_data_reader_builder(
        &self,
        inner: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    ) -> Result<DataReaderBuilder, DriverError> {
        self.get_snapshot_ts()?;
        DataReaderBuilder::new(inner, join, self)?.ok_or_else(|| {
            DriverError::unsupported(format!("physical {} cannot be built as an index-join inner plan", inner.tp()))
        })
    }
}

/// Go `buildCheckTable`'s lookups: each reader built by
/// `buildNoRangeIndexLookUpReader` and armed by `buildIndexLookUpChecker`.
///
/// # Errors
/// A reader that does not build.
pub(crate) fn build_check_table_lookups(
    readers: &[PhysicalPlan],
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Vec<crate::index_lookup::IndexLookUpExecutor>, DriverError> {
    let mut reader_execs = Vec::with_capacity(readers.len());
    for plan in readers {
        let PhysicalPlan::IndexLookUpReader(reader) = plan else {
            return Err(DriverError::unsupported("an admin check reader is not an index lookup"));
        };
        let mut reader_exec = crate::index_lookup::IndexLookUpExecutor::build_no_range_index_look_up_reader(
            meta(ctx, plan, plan_schema(plan)?),
            ctx,
            catalog,
            reader,
        )
        .map_err(DriverError::from)?;
        reader_exec.build_index_look_up_checker(reader).map_err(DriverError::from)?;
        reader_execs.push(reader_exec);
    }
    Ok(reader_execs)
}

fn plan_schema_owned(plan: &PhysicalPlan) -> Result<Schema, DriverError> {
    plan_schema(plan).map(Arc::unwrap_or_clone)
}

pub(crate) fn plan_schema(plan: &PhysicalPlan) -> Result<Arc<Schema>, DriverError> {
    plan.schema_shared()
        .cloned()
        .ok_or_else(|| DriverError::unsupported("a physical operator has no schema"))
}

/// Go `v.ByItems`: a sort's or TopN's items over its child's rows.
fn executor_by_items(items: &[tidb_expression_aggregation::ByItems]) -> Vec<ByItems> {
    items
        .iter()
        .map(|item| {
            let mut expr = item.expr.clone();
            crate::driver::planner_bridge::materialize_physical_expression(&mut expr);
            ByItems { expr, desc: item.desc, nulls_high: item.nulls_high }
        })
        .collect()
}

fn unary_schema(plan: &PhysicalPlan, child: &dyn Executor) -> Arc<Schema> {
    plan.base()
        .base
        .schema_shared()
        .cloned()
        .unwrap_or_else(|| Arc::new(child.schema().clone()))
}

/// Go `retrieveColumnIdxsUsedByChild`: returns the child-column projection
/// needed when a physical schema producer has pruned or reordered its output.
/// A missing column cancels inline projection, matching Go's executor builder.
fn inline_projection_offsets(output: &Schema, child: &Schema) -> Option<Vec<usize>> {
    let mut offsets = Vec::with_capacity(output.len());
    for column in &output.columns {
        offsets.push(position_in_child(column, child)?);
    }
    (offsets.len() != child.len()
        || offsets
            .iter()
            .enumerate()
            .any(|(output, child)| output != *child))
    .then_some(offsets)
}

pub(crate) fn meta(ctx: &crate::StmtContext, plan: &PhysicalPlan, schema: impl Into<Arc<Schema>>) -> ExecutorMeta {
    let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
    let schema = schema.into();
    let id = i64::from(plan.base().base.id());
    // The plan's own schema: its result types are kept beside it.
    let base = &plan.base().base;
    let kept = base
        .schema_shared()
        .filter(|own| Arc::ptr_eq(own, &schema))
        .and_then(|_| base.ret_types());
    match kept {
        Some(types) => ExecutorMeta::new_with_types(schema, Arc::clone(types), id, init_cap, max_chunk_size),
        None => ExecutorMeta::new_shared(schema, id, init_cap, max_chunk_size),
    }
    .with_alloc_pool(ctx.chunk_allocator())
}

fn only_child(plan: &PhysicalPlan) -> Result<&PhysicalPlan, DriverError> {
    let [child] = plan.children() else {
        return Err(DriverError::unsupported(
            "a unary physical operator has the wrong child count",
        ));
    };
    Ok(child)
}

fn resolve_expression(
    mut expression: Expression,
    schema: &Schema,
) -> Result<Expression, DriverError> {
    crate::driver::planner_bridge::materialize_physical_expression(&mut expression);
    resolve_by_identity_or_bound_position(&mut expression, schema)?;
    Ok(expression)
}

/// The position of `column` in its child's rows.
///
/// Go reads a column at the `Index` that `ResolveIndices` bound before
/// postOptimize (`physical.resolve_indices()` here). A built child may be
/// shaped differently from its plan, so a column whose identity is elsewhere
/// in the child is read there. One whose identity is no longer in the child
/// keeps Go's position: `eliminatePhysicalProjection` drops a strict identity
/// projection whose own columns are new identities over the same positions (a
/// `MAX(b)` grouped by the primary key, `buildProjection4Union`'s), and its
/// parent goes on reading those positions.
pub(crate) fn position_in_child(column: &Column, schema: &Schema) -> Option<usize> {
    let bound = usize::try_from(column.index).ok().filter(|at| *at < schema.len());
    if bound.is_some_and(|at| schema.columns[at].unique_id == column.unique_id) {
        return bound;
    }
    schema
        .columns
        .iter()
        .position(|candidate| candidate.unique_id == column.unique_id)
        .or(bound)
}

fn resolve_by_identity_or_bound_position(
    expression: &mut Expression,
    schema: &Schema,
) -> Result<(), DriverError> {
    match expression {
        Expression::Column(column) => {
            let at = position_in_child(column, schema).ok_or_else(|| {
                DriverError::unsupported("a physical expression does not resolve in its child")
            })?;
            column.index = at as i64;
            Ok(())
        }
        Expression::ScalarFunction(function) => {
            for arg in &mut function.args {
                resolve_by_identity_or_bound_position(arg, schema)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn resolve_expressions(
    expressions: &[Expression],
    schema: &Schema,
) -> Result<Vec<Expression>, DriverError> {
    expressions
        .iter()
        .cloned()
        .map(|expression| resolve_expression(expression, schema))
        .collect()
}

/// Go `SubstituteCorCol2Constant` over each access condition, with the
/// values the Apply bound for the current outer row.
fn substitute_correlated_access(
    conditions: &[Expression],
    ctx: &crate::StmtContext,
) -> Result<Vec<Expression>, tidb_driver_error::ExecError> {
    let builder = tidb_expr::expr_util::builder::RealFunctionBuilder::new(ctx);
    let options = tidb_expr::expr_util::substitute::SubstituteOptions::new(&builder);
    conditions
        .iter()
        .map(|condition| {
            let mut condition = condition.clone();
            crate::driver::planner_bridge::materialize_physical_expression(&mut condition);
            tidb_expr::expr_util::substitute::substitute_cor_col_2_constant(
                &condition, ctx, &options,
            )
            .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))
        })
        .collect()
}

/// Go `rebuildIndexRanges` (`executor/distsql.go:160`): an index scan whose
/// access conditions read correlated columns rebuilds its ranges from them,
/// with every correlated column replaced by its current value, each time the
/// enclosing Apply reopens it.
pub(crate) fn correlated_index_range_rebuilder(
    scan: &PhysicalIndexScan,
    ctx: &crate::StmtContext,
) -> Option<crate::access_path::RangeRebuilder> {
    if !tidb_planner_core_operator_physicalop::have_cor_col(&scan.access_condition) {
        return None;
    }
    let (access_condition, idx_cols, idx_col_lens) =
        (scan.access_condition.clone(), scan.idx_cols.clone(), scan.idx_col_lens.clone());
    let ctx = ctx.clone();
    Some(std::sync::Arc::new(move || {
        let access = substitute_correlated_access(&access_condition, &ctx)?;
        // Disable memory fallback. Semantic fallback can still return
        // residuals, whose predicates the planner retains in filters
        // (including the suffix after a correlated TIMESTAMP equality); see
        // SplitCorColAccessCondFromFilters.
        let (ranges, _, _) =
            tidb_ranger::detacher::detach_simple_cond_and_build_range_for_index(
                &access,
                &idx_cols,
                &idx_col_lens,
                0,
                &tidb_ranger::points::StatementRangerEvaluator(&ctx),
                ctx.ranger_options(),
            )
            .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))?;
        Ok(ranges)
    }))
}

/// The handle a table scan's ranges are built over.
enum TableRangeHandle {
    /// The primary index's prefix columns and lengths.
    Common(Vec<tidb_expr::column::Column>, Vec<i64>),
    /// The integer handle's type: the primary key's, or the hidden row id's.
    /// `None` when the primary key is the handle and its column is missing.
    Int(Option<tidb_datatype::FieldType>),
}

/// Go `PhysicalTableScan.ResolveCorrelatedColumns`: a common handle's range
/// from `DetachCondAndBuildRangeForIndex` over the primary index's prefix
/// columns (`IndexInfo2PrefixCols(p.Columns, p.Schema().Columns, pkIdx)`),
/// an integer handle's from `BuildTableRange` over the primary key's type,
/// each over the access conditions with the correlated columns' current
/// values.
pub(crate) fn correlated_table_range_rebuilder(
    scan: &PhysicalTableScan,
    ctx: &crate::StmtContext,
) -> Option<crate::access_path::RangeRebuilder> {
    if !scan.have_cor_col() {
        return None;
    }
    let table = scan.table.as_ref()?.read();
    let access_condition = scan.access_condition.clone();
    let handle = if table.is_common_handle {
        let pk_idx = tidb_table::tables::scan_from_infos::find_primary_index(&table)?;
        let schema_columns = scan.base.base.schema().map_or(&[][..], |schema| &schema.columns[..]);
        let (idx_cols, idx_col_lens) =
            tidb_planner_util::column::index_info_2_prefix_cols(&scan.columns, schema_columns, &pk_idx.read()).into_iter().unzip();
        TableRangeHandle::Common(idx_cols, idx_col_lens)
    } else {
        // Go starts from `NewExtraHandleColInfo`: a table without an integer
        // primary key ranges over its hidden row id.
        TableRangeHandle::Int(if table.pk_is_handle {
            table.get_pk_col_info().map(|column| column.read().field_type.clone())
        } else {
            Some(tidb_model::ColumnInfo::new_extra_handle_col_info().field_type)
        })
    };
    let ctx = ctx.clone();
    Some(std::sync::Arc::new(move || {
        let access = substitute_correlated_access(&access_condition, &ctx)?;
        let evaluate = tidb_ranger::points::StatementRangerEvaluator(&ctx);
        let ranges = match &handle {
            TableRangeHandle::Int(None) => {
                return Err(tidb_driver_error::ExecError::internal("primary-key handle column is missing"));
            }
            TableRangeHandle::Int(Some(pk_tp)) => tidb_ranger::ranger::build_table_range_in(&access, pk_tp, 0, &evaluate)
                .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))?
                .ranges,
            TableRangeHandle::Common(idx_cols, idx_col_lens) => tidb_ranger::detacher::detach_cond_and_build_range_for_index_in(
                &access,
                idx_cols,
                idx_col_lens,
                0,
                &evaluate,
                ctx.ranger_options(),
            )
            .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))?
            .ranges,
        };
        Ok(ranges)
    }))
}

/// Go's executors take the plan's `*IndexInfo`; a plan here names its index
/// by id, so a session's hypothetical index (which only a plain EXPLAIN
/// builds) joins the table it indexes for the build.
pub(crate) fn table_with_plan_index<'a>(
    mut table: std::borrow::Cow<'a, Arc<crate::TableCommon>>,
    index_id: Option<i64>,
    ctx: &crate::StmtContext,
) -> Result<std::borrow::Cow<'a, Arc<crate::TableCommon>>, DriverError> {
    let Some(index_id) = index_id else {
        return Ok(table);
    };
    if table.indexes().iter().any(|index| index.read().id == index_id) {
        return Ok(table);
    }
    let Some(hypo) = ctx.hypo_indexes().and_then(|hypo| hypo.index_by_id(index_id)) else {
        return Ok(table);
    };
    let index = tidb_table::table_from_meta::kv_index(&tidb_model::GoShared::new(hypo.clone()), table.deletable_columns())?;
    Arc::make_mut(table.to_mut()).add_index(index, false);
    Ok(table)
}

/// A TiDB-tier aggregate with a function Go has no `aggfuncs` for.
fn no_go_agg_func() -> DriverError {
    DriverError::unsupported("an aggregate function has no Go aggfuncs implementation")
}

/// Go `aggfuncs.Build` of each descriptor over `child_schema`, or `None`
/// where a function has no Go implementation (Go's nil).
fn go_agg_funcs(
    descriptors: &[AggFuncDesc],
    child_schema: &Schema,
    ctx: &crate::StmtContext,
) -> Result<Option<Vec<Box<dyn tidb_executor_aggfuncs::agg_func::AggFunc>>>, DriverError> {
    let Some(resolved) = resolved_descriptors(descriptors, child_schema)? else {
        return Ok(None);
    };
    let mut agg_funcs = Vec::with_capacity(resolved.len());
    for (ordinal, descriptor) in resolved.iter().enumerate() {
        let Some(agg_func) = tidb_executor_aggfuncs::agg_builder::build(ctx, descriptor, ordinal) else {
            return Ok(None);
        };
        agg_funcs.push(agg_func);
    }
    Ok(Some(agg_funcs))
}

/// The descriptors with their arguments and ORDER BY items bound to
/// `child_schema`.
fn resolved_descriptors(descriptors: &[AggFuncDesc], child_schema: &Schema) -> Result<Option<Vec<AggFuncDesc>>, DriverError> {
    let mut resolved_all = Vec::with_capacity(descriptors.len());
    for descriptor in descriptors {
        let mut resolved = descriptor.clone();
        // The planner's COUNT(*) under an index reader is an id-less
        // synthetic column, not a child column: Go's COUNT(1).
        let count_star_synthetic = descriptor.base.name.eq_ignore_ascii_case("count")
            && descriptor.base.args.len() == 1
            && child_schema.is_empty()
            && matches!(
                &descriptor.base.args[0],
                Expression::Column(column) if column.id == 0 && column.orig_name.is_empty()
            );
        resolved.base.args = if count_star_synthetic {
            vec![Expression::Constant(tidb_expr::constant::Constant::new_one())].into()
        } else {
            resolve_expressions(&descriptor.base.args, child_schema)?.into()
        };
        for item in &mut resolved.order_by_items {
            item.expr = resolve_expression(item.expr.clone(), child_schema)?;
        }
        resolved_all.push(resolved);
    }
    Ok(Some(resolved_all))
}

/// Go `buildHashAggFromChildExec`: the HashAgg Go's TiDB tier runs, under
/// the same conditions as [`build_stream_agg_from_child_exec`]. A parallel
/// one splits each function into its partial and final halves (an AVG's
/// partial outputs two columns), sharing a GROUP_CONCAT's truncation flag.
fn build_hash_agg_from_child_exec(
    plan: &PhysicalPlan,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
    child: &Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<
    Option<Box<dyn FnOnce(Box<dyn Executor>) -> tidb_executor_aggregate::agg_hash_executor::HashAggExec<crate::StmtContext>>>,
    DriverError,
> {
    let output_schema = plan_schema(plan)?;
    if output_schema.len() != descriptors.len() {
        return Ok(None);
    }
    let child_schema = child.schema();
    let group_by = resolve_expressions(group_by, child_schema)?;
    let mut is_unparallel_exec = descriptors.iter().any(|descriptor| !descriptor.order_by_items.is_empty());
    let has_distinct = descriptors.iter().any(|descriptor| descriptor.has_distinct);
    let (partial_concurrency, final_concurrency) = ctx.hashagg_concurrency();
    // Both concurrencies at 1 (or non-positive): no parallel execution.
    if final_concurrency == 0 || partial_concurrency == 0 || (final_concurrency == 1 && partial_concurrency == 1) {
        is_unparallel_exec = true;
    }
    let Some(resolved) = resolved_descriptors(descriptors, child_schema)? else {
        return Ok(None);
    };
    let mut partial_agg_funcs = Vec::with_capacity(resolved.len());
    let mut final_agg_funcs = Vec::new();
    let mut partial_ordinal = 0;
    for (i, descriptor) in resolved.iter().enumerate() {
        if is_unparallel_exec {
            let Some(agg_func) = tidb_executor_aggfuncs::agg_builder::build(ctx, descriptor, i) else {
                return Ok(None);
            };
            partial_agg_funcs.push(agg_func);
            continue;
        }
        let mut ordinal = vec![partial_ordinal];
        partial_ordinal += 1;
        if descriptor.base.name == "avg" {
            ordinal.push(partial_ordinal + 1);
            partial_ordinal += 1;
        }
        let (partial_desc, final_desc) = descriptor.split(&ordinal);
        let (Some(partial_agg_func), Some(mut final_agg_func)) = (
            tidb_executor_aggfuncs::agg_builder::build(ctx, &partial_desc, i),
            tidb_executor_aggfuncs::agg_builder::build(ctx, &final_desc, i),
        ) else {
            return Ok(None);
        };
        if partial_desc.base.name == "group_concat" {
            // The two halves share one truncation sentinel.
            if let Some(truncated) = partial_agg_func.get_truncated() {
                final_agg_func.set_truncated(truncated);
            }
        }
        partial_agg_funcs.push(partial_agg_func);
        final_agg_funcs.push(final_agg_func);
    }
    let executor_meta = meta(ctx, plan, output_schema);
    let default_val = (group_by.is_empty()
        && !tidb_expression_aggregation::is_all_first_row(descriptors)
        && is_final_agg(descriptors))
    .then(|| {
        // Go `e.DefaultVal = e.AllocPool.Alloc(exec.RetTypes(e), 1, 1)`.
        let mut default_val = executor_meta.new_chunk_with_capacity(executor_meta.ret_field_types(), 1, 1);
        for (i, descriptor) in descriptors.iter().enumerate() {
            default_val.append_datum(i, &descriptor.base.get_default_value());
        }
        default_val
    });
    let track_aggregate_memory_usage = track_aggregate_memory_usage(ctx);
    let enable_parallel_hashagg_spill = tidb_exprctx::Columns::sysvar(ctx, None, "tidb_enable_parallel_hashagg_spill")
        .map_or(tidb_vardef::defaults::DEF_TIDB_ENABLE_PARALLEL_HASHAGG_SPILL, |value| {
            !matches!(value, tidb_datatype::Datum::Int(0) | tidb_datatype::Datum::UInt(0))
        });
    let plan_id = i64::from(plan.id());
    let memory = ctx.statement_memory();
    let runtime_stats = ctx.executor_runtime_stats_source().cloned();
    let ctx = ctx.clone();
    tidb_metrics::executor::EXECUTOR_COUNTER_HASH_AGG_EXEC.inc();
    Ok(Some(Box::new(move |child| {
        let mut executor = tidb_executor_aggregate::agg_hash_executor::HashAggExec::new(
            executor_meta,
            child,
            ctx,
            memory,
            tidb_executor_aggregate::agg_hash_executor::HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs,
                group_by_items: group_by,
                default_val,
                is_unparallel_exec,
                has_distinct,
                partial_concurrency,
                final_concurrency,
                track_aggregate_memory_usage,
                enable_parallel_hashagg_spill,
            },
        );
        executor.set_runtime_stats(runtime_stats, plan_id);
        executor
    })))
}

/// Go `basePhysicalAgg.IsFinalAgg`: the first function's mode is Final or
/// Complete.
fn is_final_agg(descriptors: &[AggFuncDesc]) -> bool {
    descriptors
        .first()
        .is_some_and(|descriptor| matches!(descriptor.mode, AggFunctionMode::Final | AggFunctionMode::Complete))
}

/// Go `TrackAggregateMemoryUsage`.
fn track_aggregate_memory_usage(ctx: &crate::StmtContext) -> bool {
    tidb_exprctx::Columns::sysvar(ctx, None, "tidb_track_aggregate_memory_usage")
        .map_or(tidb_vardef::defaults::DEF_TIDB_TRACK_AGGREGATE_MEMORY_USAGE, |value| {
            !matches!(value, tidb_datatype::Datum::Int(0) | tidb_datatype::Datum::UInt(0))
        })
}

/// Go `buildStreamAggFromChildExec`: the StreamAgg Go's TiDB tier runs --
/// every function in `Complete` or `Final` mode, its output exactly the
/// functions' results. The executor takes `child` once the caller has it.
fn build_stream_agg_from_child_exec(
    plan: &PhysicalPlan,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
    child: &Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<
    Option<Box<dyn FnOnce(Box<dyn Executor>) -> tidb_executor_aggregate::agg_stream_executor::StreamAggExec<crate::StmtContext>>>,
    DriverError,
> {
    let output_schema = plan_schema(plan)?;
    if output_schema.len() != descriptors.len() {
        return Ok(None);
    }
    let child_schema = child.schema();
    let group_by = resolve_expressions(group_by, child_schema)?;
    let Some(agg_funcs) = go_agg_funcs(descriptors, child_schema, ctx)? else {
        return Ok(None);
    };
    let executor_meta = meta(ctx, plan, output_schema);
    // Go: only a final global aggregate that is not all FIRSTROW answers
    // a default row over no input (issues #35295, #30923).
    let default_val = (group_by.is_empty()
        && !tidb_expression_aggregation::is_all_first_row(descriptors)
        && is_final_agg(descriptors))
    .then(|| {
        // Go `e.DefaultVal = e.AllocPool.Alloc(exec.RetTypes(e), 1, 1)`.
        let mut default_val = executor_meta.new_chunk_with_capacity(executor_meta.ret_field_types(), 1, 1);
        for (i, descriptor) in descriptors.iter().enumerate() {
            default_val.append_datum(i, &descriptor.base.get_default_value());
        }
        default_val
    });
    let plan_id = i64::from(plan.id());
    // Go attaches the executor's tracker to the statement's when
    // `tidb_track_aggregate_memory_usage` is on.
    let track = track_aggregate_memory_usage(ctx);
    let memory = ctx.statement_memory();
    let mem_tracker = memory.operator_tracker(plan_id);
    let stmt_mem_tracker = track.then(|| std::sync::Arc::clone(memory.stmt_tracker()));
    let group_checker = tidb_executor_internal_vecgroupchecker::VecGroupChecker::new(group_by);
    let ctx = ctx.clone();
    tidb_metrics::executor::EXECUTOR_STREAM_AGG_EXEC.inc();
    Ok(Some(Box::new(move |child| {
        tidb_executor_aggregate::agg_stream_executor::StreamAggExec::new(
            executor_meta,
            child,
            ctx,
            group_checker,
            agg_funcs,
            default_val,
            mem_tracker,
            stmt_mem_tracker,
        )
    })))
}

pub(crate) fn embedded_index_scan(plan: &PhysicalPlan) -> Option<&PhysicalIndexScan> {
    match plan {
        PhysicalPlan::IndexScan(scan) => Some(scan),
        _ => plan.children().iter().find_map(embedded_index_scan),
    }
}

/// Go `executorBuilder.attachAdaptiveLimitController`: the controller the
/// Limit over `child` shares with an eligible ordered IndexLookUpJoin or
/// IndexLookUp, attached to them; `None` when the shape is not supported.
fn attach_adaptive_limit_controller(
    demand_rows: u64,
    child: &mut dyn Executor,
    ctx: &crate::StmtContext,
) -> Option<Arc<tidb_executor_internal_exec::adaptive_limit_controller::AdaptiveLimitController>> {
    use tidb_executor_internal_exec::adaptive_limit_controller::{AdaptiveLimitConfig, AdaptiveLimitController};
    if !ctx.enable_adaptive_limit_scan() {
        return None;
    }
    let (init_chunk_size, max_chunk_size) = ctx.executor_chunk_sizes();
    let index_lookup_size = ctx.index_lookup_size();
    // Go `buildAdaptiveLimitConfig`.
    let lookup_config = |index_paging: bool| {
        let initial_lookup_window = adaptive_limit_initial_window(demand_rows, index_lookup_size);
        AdaptiveLimitConfig {
            demand_rows,
            initial_lookup_window,
            max_lookup_window: index_lookup_size as u64 * ctx.index_lookup_concurrency() as u64,
            initial_lookup_batch_size: adaptive_limit_initial_lookup_batch_size(
                initial_lookup_window,
                index_paging,
                max_chunk_size,
                index_lookup_size,
            ),
            max_lookup_batch_size: index_lookup_size as u64,
            ..AdaptiveLimitConfig::default()
        }
    };
    // Only projections may intervene between Limit and an eligible join or
    // reader.
    let root = child.adaptive_limit_node()?;
    if let Some(index_join) = root.downcast_mut::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>() {
        if !index_join.adaptive_limit_eligible() {
            return None;
        }
        let index_join_batch_size = ctx.index_join_batch_size();
        let initial_outer_window = adaptive_limit_initial_window(demand_rows, index_join_batch_size);
        let max_outer_window = index_join_batch_size as u64 * ctx.index_lookup_join_concurrency() as u64;
        let outer = index_join.outer_child_mut()?.adaptive_limit_node()?;
        let controller = if outer.is::<crate::index_lookup::IndexLookUpExecutor>() {
            let index_lookup = outer.downcast_mut::<crate::index_lookup::IndexLookUpExecutor>()?;
            if !index_lookup.adaptive_limit_eligible() {
                return None;
            }
            let mut config = lookup_config(index_lookup.index_paging());
            config.initial_outer_window = initial_outer_window;
            config.max_outer_window = max_outer_window;
            let controller = Arc::new(AdaptiveLimitController::new(config));
            index_lookup.set_adaptive_limit_controller(Arc::clone(&controller), false);
            controller
        } else {
            let nested_joins = adaptive_limit_nested_index_joins(outer);
            if nested_joins == 0 && !adaptive_limit_single_read_eligible(outer) {
                return None;
            }
            let outer_window = initial_outer_window.min(max_chunk_size as u64);
            let controller = Arc::new(AdaptiveLimitController::new_outer_join(AdaptiveLimitConfig {
                demand_rows,
                initial_outer_window: outer_window,
                max_outer_window,
                ..AdaptiveLimitConfig::default()
            }));
            // Each nested join keeps its parent's window supplied, so
            // admission at the top join also bounds the lookups queued by the
            // joins below it.
            let mut parent = Arc::clone(&controller);
            let mut next: &mut dyn std::any::Any = outer;
            for _ in 0..nested_joins {
                let nested_join = next
                    .downcast_mut::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>()
                    .expect("checked by adaptive_limit_nested_index_joins");
                let nested = AdaptiveLimitController::new_nested_join(
                    AdaptiveLimitConfig {
                        demand_rows,
                        initial_outer_window: outer_window,
                        max_outer_window,
                        ..AdaptiveLimitConfig::default()
                    },
                    &parent,
                );
                nested_join.set_adaptive_limit_controller(Arc::clone(&nested));
                parent = nested;
                next = nested_join.outer_child_mut()?.adaptive_limit_node()?;
            }
            controller
        };
        index_join.set_adaptive_limit_controller(Arc::clone(&controller));
        return Some(controller);
    }
    let index_lookup = root.downcast_mut::<crate::index_lookup::IndexLookUpExecutor>()?;
    if !index_lookup.adaptive_limit_eligible() {
        return None;
    }
    let mut config = lookup_config(index_lookup.index_paging());
    if index_lookup.index_paging() {
        let batch_floor = (init_chunk_size as u64).min(config.max_lookup_batch_size);
        if config.initial_lookup_batch_size < batch_floor {
            config.no_output_lookup_batch_size = batch_floor;
            config.no_output_lookup_window = batch_floor * ctx.index_lookup_concurrency() as u64;
        }
    }
    let controller = Arc::new(AdaptiveLimitController::new_lookup(config));
    index_lookup.set_adaptive_limit_controller(Arc::clone(&controller), true);
    Some(controller)
}

/// Go `adaptiveLimitInitialWindow`.
fn adaptive_limit_initial_window(demand_rows: u64, ceiling: usize) -> u64 {
    if demand_rows == 0 || ceiling <= 1 {
        return 1;
    }
    demand_rows.min(ceiling as u64)
}

/// Go `adaptiveLimitInitialLookupBatchSize`: paging tasks stay aligned with
/// the initial logical window; without paging, at least one chunk of
/// execution granularity within the configured lookup batch limit.
fn adaptive_limit_initial_lookup_batch_size(
    initial_window: u64,
    index_paging: bool,
    max_chunk_size: usize,
    max_batch_size: usize,
) -> u64 {
    if index_paging {
        return initial_window;
    }
    initial_window.max(max_chunk_size as u64).min(max_batch_size as u64)
}

/// Go `TestAdaptiveLimitEligibility`'s window and batch helpers.
#[cfg(test)]
#[test]
fn test_adaptive_limit_eligibility_windows() {
    assert_eq!(adaptive_limit_initial_window(7, 1024), 7);
    assert_eq!(adaptive_limit_initial_window(100_001, 1024), 1024);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1, true, 32, 20000), 1);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1, false, 32, 20000), 32);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1000, false, 32, 20000), 1000);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1000, false, 32, 128), 128);
}

/// Go `adaptiveLimitNestedIndexJoins`: the length of the chain of ordered
/// IndexJoins feeding the outer side of an adaptive IndexJoin, from the one
/// nearest the Limit down to the one that reads a single-read outer input; 0
/// unless every join in the chain keeps its outer order and the chain ends in
/// such a reader.
fn adaptive_limit_nested_index_joins(outer: &mut dyn std::any::Any) -> usize {
    let mut count = 0;
    let mut outer = outer;
    while outer.is::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>() {
        let nested_join = outer
            .downcast_mut::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>()
            .expect("checked by is");
        if !nested_join.adaptive_limit_eligible() || nested_join.has_adaptive_limit_controller() {
            return 0;
        }
        count += 1;
        let Some(next) = nested_join.outer_child_mut().and_then(|child| child.adaptive_limit_node()) else {
            return 0;
        };
        outer = next;
    }
    if count == 0 || !adaptive_limit_single_read_eligible(outer) {
        return 0;
    }
    count
}

/// Go `adaptiveLimitSingleReadEligible`.
fn adaptive_limit_single_read_eligible(executor: &dyn std::any::Any) -> bool {
    if let Some(reader) = executor.downcast_ref::<crate::index_reader::IndexReaderExecutor>() {
        return reader.adaptive_limit_single_read_eligible();
    }
    if let Some(reader) = executor.downcast_ref::<crate::table_reader::TableReaderExecutor>() {
        return reader.adaptive_limit_single_read_eligible();
    }
    false
}

pub(crate) fn embedded_table_scan(plan: &PhysicalPlan) -> Option<&PhysicalTableScan> {
    match plan {
        PhysicalPlan::TableScan(scan) => Some(scan),
        _ => plan.children().iter().find_map(embedded_table_scan),
    }
}

fn join_kind(join_type: LogicalJoinType) -> Result<JoinKind, DriverError> {
    match join_type {
        LogicalJoinType::Inner => Ok(JoinKind::Inner),
        LogicalJoinType::LeftOuter => Ok(JoinKind::Left),
        LogicalJoinType::RightOuter => Ok(JoinKind::Right),
        LogicalJoinType::Semi => Ok(JoinKind::Semi),
        LogicalJoinType::AntiSemi => Ok(JoinKind::AntiSemi),
        LogicalJoinType::LeftOuterSemi => Ok(JoinKind::LeftOuterSemi),
        LogicalJoinType::AntiLeftOuterSemi => Ok(JoinKind::AntiLeftOuterSemi),
        LogicalJoinType::FullOuter => Ok(JoinKind::Full),
    }
}

fn joiner_type(join_type: LogicalJoinType) -> JoinerType {
    match join_type {
        LogicalJoinType::Inner => JoinerType::Inner,
        LogicalJoinType::LeftOuter => JoinerType::LeftOuter,
        LogicalJoinType::RightOuter => JoinerType::RightOuter,
        LogicalJoinType::Semi => JoinerType::SemiJoin,
        LogicalJoinType::AntiSemi => JoinerType::AntiSemiJoin,
        LogicalJoinType::LeftOuterSemi => JoinerType::LeftOuterSemiJoin,
        LogicalJoinType::AntiLeftOuterSemi => JoinerType::AntiLeftOuterSemiJoin,
        // Go master `NewJoiner`: a full outer join's hash join builds its two
        // joiners as a left and a right outer join.
        LogicalJoinType::FullOuter => panic!("unsupported join type in func NewJoiner()"),
    }
}

fn filtered_join_child(
    plan: &PhysicalPlan,
    child: Box<dyn Executor>,
    conditions: &[Expression],
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    if conditions.is_empty() {
        return Ok(child);
    }
    let schema = child.schema().clone();
    let filters = resolve_expressions(conditions, &schema)?;
    Ok(Box::new(SelectionExec::new(
        meta(ctx, plan, schema),
        filters,
        child,
        ctx.clone(),
        ctx.statement_memory(),
    )))
}

/// The equality of one join key pair over the joined row, comparing strings
/// under `collation` when one is given. Go binds each key to a position of
/// its own child ([`position_in_child`]), so each is looked up there.
fn join_key_equality(
    left: &Column,
    right: &Column,
    left_schema: &Schema,
    right_schema: &Schema,
    null_safe: bool,
    collation: Option<tidb_charset::Collation>,
) -> Result<Expression, DriverError> {
    let joined = |key: &Column, child: &Schema, start: usize| {
        let at = position_in_child(key, child)
            .ok_or_else(|| DriverError::unsupported("a physical join key does not resolve in its child"))?;
        let mut key = key.clone();
        key.index = (start + at) as i64;
        Ok::<_, DriverError>(Expression::Column(key))
    };
    let mut expression = tidb_expr::new_function(
        &tidb_exprctx::NoColumns,
        if null_safe { "nulleq" } else { "eq" },
        FieldType::new(FieldTypeCode::Tiny),
        vec![
            joined(left, left_schema, 0)?,
            joined(right, right_schema, left_schema.len())?,
        ],
    )
    .map_err(|error| DriverError::from(crate::ExecError::Eval(error)))?;
    if let (Some(collation), Expression::ScalarFunction(function)) = (collation, &mut expression) {
        function
            .collation
            .set_charset_and_collation(collation.charset().name(), collation.name());
    }
    crate::driver::planner_bridge::materialize_physical_expression(&mut expression);
    Ok(expression)
}

fn join_output_offsets(
    output_schema: &Schema,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Result<Vec<usize>, DriverError> {
    // `ResolveIndicesItself` bound each output to one position of the merged
    // children; Go `markChildrenUsedCols` reads that position alone.
    let merged_len = left_schema.len() + right_schema.len();
    output_schema
        .columns
        .iter()
        .map(|output| {
            usize::try_from(output.index)
                .ok()
                .filter(|index| *index < merged_len)
                .ok_or_else(|| {
                    DriverError::unsupported(
                        "a physical join output is absent from both child schemas",
                    )
                })
        })
        .collect()
}

/// The output offsets of a physical join. A `LeftOuterSemi` join appends its
/// 0/1 marker column AFTER the outer child's columns (`JoinExec`'s semi paths
/// call `append_datum(outer_row.len(), ...)`), so the marker is in neither
/// child schema and `join_output_offsets` cannot place it.
fn physical_join_output_offsets(
    plan: &PhysicalPlan,
    join_type: LogicalJoinType,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Result<Vec<usize>, DriverError> {
    let schema = plan_schema(plan)?;
    match join_type {
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            let mut offsets = schema.columns[..schema.len().saturating_sub(1)]
                .iter()
                .map(|output| {
                    position_in_child(output, left_schema).ok_or_else(|| {
                        DriverError::unsupported("semi join output is absent from its outer schema")
                    })
                })
                .collect_results()?;
            offsets.push(left_schema.len());
            Ok(offsets)
        }
        _ => join_output_offsets(&schema, left_schema, right_schema),
    }
}

fn index_join_probe_shape(
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
) -> Result<(Vec<usize>, Vec<LookupProbePart>), DriverError> {
    let mut dynamic = join
        .key_off2_idx_off
        .iter()
        .copied()
        .enumerate()
        .filter_map(|(key, index)| usize::try_from(index).ok().map(|index| (index, key)))
        .collect::<Vec<_>>();
    // Go `buildIndexJoinInner2TableScan` maps every join key on the handle
    // to it but looks up by the first one only ("Add to newOuterJoinKeys
    // only once"); the join still compares every key pair.
    dynamic.sort_unstable();
    dynamic.dedup_by_key(|(index, _)| *index);
    // Go builds an index join with no join key on the index when its lookup
    // is the constant prefix plus a compare filter on the next column
    // (`t1.c_int in (?, ?)` and `t1.c_str <= t2.c_str`): each outer row then
    // contributes only its filter bounds.
    if dynamic.is_empty() && join.compare_filters.is_none() {
        return Err(DriverError::unsupported(
            "a physical index join retained no usable lookup key",
        ));
    }
    // Go's template width covers the join keys and the EQ/IN columns; a
    // comparison manager or a static next-column range owns the last slot.
    let prefix_len = match &join.compare_filters {
        Some(filters) => filters.target_index_offset,
        None => {
            let width = join.ranges.first().map_or(0, |range| range.low_val.len());
            let width = if index_join_template_has_tail(join) { width - 1 } else { width };
            width.max(dynamic.last().expect("non-empty above").0 + 1)
        }
    };
    if dynamic
        .last()
        .is_some_and(|(index, _)| *index >= prefix_len)
    {
        return Err(DriverError::unsupported(
            "a physical index-join CompareFilters target overlaps a lookup key",
        ));
    }
    let probe_keys = dynamic.iter().map(|(_, key)| *key).collect::<Vec<_>>();
    // A range's exclusion flags describe its last slot only.
    let has_tail = index_join_template_has_tail(join);
    let mut parts = Vec::with_capacity(prefix_len);
    for index in 0..prefix_len {
        if let Some((position, _)) = dynamic
            .iter()
            .enumerate()
            .find(|(_, (object_index, _))| *object_index == index)
        {
            parts.push(LookupProbePart::Dynamic(position));
            continue;
        }
        let values = join
            .ranges
            .iter()
            .map(|range| {
                let low = range.low_val.get(index)?;
                let high = range.high_val.get(index)?;
                (low == high && (has_tail || (!range.low_exclude && !range.high_exclude)))
                    .then(|| low.clone())
            })
            .collect::<Option<Vec<_>>>()
            .filter(|values| !values.is_empty())
            .ok_or_else(|| {
                DriverError::unsupported("an index-join lookup prefix has no fixed range template")
            })?;
        if values.iter().all(|value| value == &values[0]) {
            parts.push(LookupProbePart::Constant(values[0].clone()));
        } else {
            parts.push(LookupProbePart::Alternatives(values));
        }
    }
    Ok((probe_keys, parts))
}

/// Whether Go's template ranges end in a static next-column range
/// (`nextColRange`) rather than a point.
fn index_join_template_has_tail(join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin) -> bool {
    join.compare_filters.is_none()
        && join.ranges.iter().any(|range| {
            range.low_exclude
                || range.high_exclude
                || range.low_val.last() != range.high_val.last()
        })
}

fn index_join_probe_key_domains(
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    probe_parts: &[LookupProbePart],
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Vec<IndexProbeKeyDomain>, DriverError> {
    let table_id = join.inner_access_table_id.ok_or_else(|| {
        DriverError::unsupported("a physical index join has no retained inner table ID")
    })?;
    let table = catalog.physical_kv_table_ref_by_id(table_id).ok_or_else(|| {
        DriverError::unsupported("a physical index-join table ID is absent from the catalog")
    })?;
    let table = table_with_plan_index(table, join.inner_access_index_id, ctx)?.into_owned();
    let object_types = if let Some(index_id) = join.inner_access_index_id {
        let index = table
            .plan_indexes()
            .find(|index| index.read().id == index_id)
            .ok_or_else(|| {
                DriverError::unsupported("a physical index-join index ID is absent from its table")
            })?;
        let mut types = index
            .column_offsets
            .iter()
            .map(|offset| {
                table
                    .logical_columns()
                    .get(*offset)
                    .map(|column| column.read().field_type.clone())
                    .ok_or_else(|| {
                        DriverError::unsupported(
                            "an index-join key column is absent from its retained table",
                        )
                    })
            })
            .collect_results()?;
        // Go `fillIndexPath` (`DataSource::handle_cols_to_append`): a
        // non-unique, non-primary secondary index carries the table's handle
        // columns after its declared columns (either the integer handle or the
        // clustered common-handle columns when none of them already appear in
        // the index), which an index join may probe by.
        if !index.read().unique && !index.read().primary {
            if table.common_handle_offsets().is_empty() {
                types.push(
                    table
                        .pk_handle_offset()
                        .and_then(|offset| table.logical_columns().get(offset))
                        .map_or_else(
                            || FieldType::new(FieldTypeCode::LongLong),
                            |column| column.read().field_type.clone(),
                        ),
                );
            } else if !table
                .common_handle_offsets()
                .iter()
                .any(|offset| index.column_offsets.contains(offset))
            {
                for offset in table.common_handle_offsets() {
                    let field_type = table
                        .logical_columns()
                        .get(*offset)
                        .map(|column| column.read().field_type.clone())
                        .ok_or_else(|| {
                            DriverError::unsupported(
                                "a common-handle join key is absent from its retained table",
                            )
                        })?;
                    types.push(field_type);
                }
            }
        }
        types
    } else if !table.common_handle_offsets().is_empty() {
        table
            .common_handle_offsets()
            .iter()
            .map(|offset| {
                table
                    .logical_columns()
                    .get(*offset)
                    .map(|column| column.read().field_type.clone())
                    .ok_or_else(|| {
                        DriverError::unsupported(
                            "a common-handle join key is absent from its retained table",
                        )
                    })
            })
            .collect_results()?
    } else {
        vec![table
            .pk_handle_offset()
            .and_then(|offset| table.logical_columns().get(offset))
            .map_or_else(
                || FieldType::new(FieldTypeCode::LongLong),
                |column| column.read().field_type.clone(),
            )]
    };

    let dynamic_count = probe_parts
        .iter()
        .filter(|part| matches!(part, LookupProbePart::Dynamic(_)))
        .count();
    let mut domains = vec![None; dynamic_count];
    for (object_offset, part) in probe_parts.iter().enumerate() {
        let LookupProbePart::Dynamic(dynamic_offset) = part else {
            continue;
        };
        let field_type = object_types.get(object_offset).cloned().ok_or_else(|| {
            DriverError::unsupported("an index-join lookup key exceeds its retained object")
        })?;
        let prefix_length = join
            .idx_col_lens
            .get(object_offset)
            .copied()
            .unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH);
        domains[*dynamic_offset] = Some(IndexProbeKeyDomain {
            field_type,
            prefix_length,
        });
    }
    domains
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| DriverError::unsupported("an index-join lookup key domain is incomplete"))
}

/// Go `indexJoinLookupChildIdx`: physical table IDs cannot distinguish aliases.
/// Every retained probe key must belong to exactly one child's logical schema.
fn index_join_lookup_child_idx(plan: &PhysicalPlan, keys: &[Column]) -> Option<usize> {
    let [left, right] = plan.children() else {
        return None;
    };
    if keys.is_empty() {
        return None;
    }
    let contains_keys = |child: &PhysicalPlan| {
        child
            .schema()
            .is_some_and(|schema| keys.iter().all(|key| schema.contains(key)))
    };
    match (contains_keys(left), contains_keys(right)) {
        (true, false) => Some(0),
        (false, true) => Some(1),
        _ => None,
    }
}

/// Go master `MViewDeltaMerge`'s full-update lookup as Go's executor
/// builder wraps it in a `dataReaderBuilder`: the template IndexJoin's inner
/// child, rebuilt for each changed group's key.
pub(crate) fn full_update_reader_builder(
    inner: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Arc<dyn tidb_executor_join::index_lookup::IndexJoinReaderBuilder>, DriverError> {
    Ok(Arc::new(ExecutorBuilder::new(catalog, ctx).new_data_reader_builder(inner, join)?))
}

/// Go `dataReaderBuilder` for an index join's inner side
/// (`BuildExecutorForIndexJoin`): the inner reader built anew for each task
/// over `buildKvRangesForIndexJoin`.
struct DataReaderBuilder {
    plan: PhysicalPlan,
    /// Go `innerCtx.rowTypes`.
    ret_types: Vec<FieldType>,
    ctx: crate::StmtContext,
    is: SessionExtendedInfoSchema,
    /// Go `PhysicalIndexJoin.Ranges`, `KeyOff2IdxOff` and `CompareFilters`.
    ranges: tidb_ranger::types::Ranges,
    /// Go `indexJoinKeyUniqueIDs`: the inner join keys, which locate a hash
    /// join's lookup child.
    index_join_keys: Vec<Column>,
    /// Go `IndexJoinLookUpContent.KeyColIDs`.
    key_col_ids: Vec<i64>,
    /// A dynamically pruned partitioned inner table, whose readers prune its
    /// partitions per task.
    partitioned: Option<Arc<tidb_table::tables::TableCommon>>,
    /// Whether the inner index is a global one.
    global_index: bool,
    key_off2_idx_off: Vec<i64>,
    compare_filters: Option<tidb_planner_core_operator_physicalop::ColWithCmpFuncManager>,
    /// Go `indexJoinPlanID`.
    index_join_plan_id: i64,
    /// The inner table's id, the index and the statistics `Close` reports
    /// the index usage under.
    logical_table_id: i64,
    usage_index_id: Option<i64>,
    stats: Option<tidb_stmtctx::used_stats::SharedUsedStatsInfo>,
    /// The statement's CTE storages, for a CTE a task's hash join reads.
    cte_storages: CteStorageMap,
    /// The copied `executorBuilder`'s flags.
    in_write_stmt: bool,
    has_lock: bool,
}

impl DataReaderBuilder {
    /// The builder of `inner`, or `None` for a shape it does not build: Go
    /// `buildExecutorForIndexJoinInternal`'s Selection, Projection,
    /// UnionScan, HashAgg, StreamAgg and HashJoin arms over a reader (a
    /// hash join's lookup child being the one holding the join keys).
    fn new(
        inner: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
        builder: &ExecutorBuilder<'_>,
    ) -> Result<Option<Self>, DriverError> {
        let (catalog, ctx) = (builder.is, builder.ctx);
        let mut leaf = inner;
        loop {
            leaf = match leaf {
                PhysicalPlan::Selection(_)
                | PhysicalPlan::Projection(_)
                | PhysicalPlan::UnionScan(_)
                | PhysicalPlan::HashAgg(_)
                | PhysicalPlan::StreamAgg(_) => only_child(leaf)?,
                PhysicalPlan::HashJoin(_) => match index_join_lookup_child_idx(leaf, &join.inner_join_keys) {
                    Some(child_idx) => &leaf.children()[child_idx],
                    None => return Ok(None),
                },
                _ => break,
            };
        }
        let index_plan = match leaf {
            PhysicalPlan::IndexReader(reader) => reader.index_plan.as_ref(),
            PhysicalPlan::IndexLookUpReader(reader) => reader.index_plan.as_ref(),
            _ => None,
        };
        // The scanned table and the index whose usage `Close` reports.
        let (table_id, usage_index_id) = match (leaf, index_plan.and_then(embedded_index_scan)) {
            (_, Some(scan)) => (scan.physical_table_id, Some(scan.index_id)),
            (PhysicalPlan::TableReader(reader), None) if reader.store_type == tidb_kv::store_type::StoreType::TiKv => {
                let Some(ts) = reader.table_plan.as_ref().and_then(embedded_table_scan) else {
                    return Ok(None);
                };
                (ts.physical_table_id, None)
            }
            _ => return Ok(None),
        };
        let table = catalog
            .physical_kv_table_by_id(table_id)
            .ok_or_else(|| DriverError::unsupported("physical table ID is absent from the catalog"))?;
        let usage_index_id = usage_index_id
            .or_else(|| tidb_executor_internal_exec::index_usage_reporter::get_cluster_index_id(&table));
        // Go `KeyColIDs`, aligned with the probe keys, which arrive in the
        // index's column order.
        let mut key_col_ids: Vec<(i64, i64)> = join
            .key_off2_idx_off
            .iter()
            .zip(&join.inner_join_keys)
            .filter(|(off, _)| **off >= 0)
            .map(|(off, key)| (*off, key.id))
            .collect();
        key_col_ids.sort_unstable();
        let table_info = table.read_meta();
        let global_index = usage_index_id.is_some_and(|index_id| {
            table_info.indices.iter_deref().any(|index| index.read().id == index_id && index.read().global)
        });
        // Go `tbInfo.GetPartitionInfo() != nil && UseDynamicPartitionPrune()`.
        let partitioned =
            (table_info.get_partition_info().is_some() && !ctx.static_partition_prune()).then(|| Arc::clone(&table));
        Ok(Some(Self {
            key_col_ids: key_col_ids.into_iter().map(|(_, id)| id).collect(),
            partitioned,
            global_index,
            plan: inner.clone(),
            ret_types: meta(ctx, inner, plan_schema(inner)?).ret_field_types().to_vec(),
            ctx: ctx.clone(),
            is: catalog.clone(),
            ranges: join.ranges.clone(),
            index_join_keys: join.inner_join_keys.clone(),
            key_off2_idx_off: join.key_off2_idx_off.clone(),
            compare_filters: join.compare_filters.clone(),
            index_join_plan_id: i64::from(join.base.base.id()),
            logical_table_id: table.table_id(),
            usage_index_id,
            stats: crate::access_cost::load_table_stats(ctx, catalog, table.stats_physical_id()),
            cte_storages: builder.cte_storages.share(),
            in_write_stmt: builder.in_write_stmt,
            has_lock: builder.has_lock,
        }))
    }

    /// The `executorBuilder` Go's `dataReaderBuilder` embeds a copy of.
    fn executor_builder(&self) -> ExecutorBuilder<'_> {
        ExecutorBuilder {
            cte_storages: self.cte_storages.share(),
            in_write_stmt: self.in_write_stmt,
            has_lock: self.has_lock,
            ..ExecutorBuilder::new(&self.is, &self.ctx)
        }
    }

    /// `executor` with Go's `exec.Next` / `exec.Close` stats of `plan`: a task's executor is a new one, its own basic stats under the
    /// plan (`initNewExecutorStats`, so tasks after the first make them
    /// `total_`); Go opens it directly, so no open time.
    fn metered(&self, plan: &PhysicalPlan, executor: Box<dyn Executor>) -> Box<dyn Executor> {
        Box::new(MeteredIndexJoinInner {
            inner: executor,
            runtime_stats: self
                .ctx
                .executor_runtime_stats_source()
                .map(|source| IndexJoinInnerStats::new(Arc::clone(source), i64::from(plan.id()))),
        })
    }

    /// Go `RecordIndexJoinRangeRows` in `buildKvRangesForIndexJoin` and
    /// `buildRangesForIndexJoin`: a batch of outer keys whose next-column
    /// ranges are built.
    fn record_range_rows(&self, probes: &tidb_executor_join::index_lookup::IndexJoinProbes) {
        if self.compare_filters.is_none() || self.ranges.is_empty() {
            return;
        }
        if let Some(coll) = self.ctx.executor_runtime_stats_source().and_then(|source| source.runtime_stats_coll()) {
            coll.record_index_join_range_rows(self.index_join_plan_id, probes.keys.len());
        }
    }

    /// Go `buildExecutorForIndexJoinInternal`.
    fn build_executor_for_index_join_internal(
        &self,
        plan: &PhysicalPlan,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let driver = |error: DriverError| crate::ExecError::internal(error.to_string());
        match plan {
            PhysicalPlan::Selection(selection) => {
                let child = self.build_executor_for_index_join_internal(only_child(plan).map_err(driver)?, probes)?;
                let filters = resolve_expressions(&selection.conditions, child.schema()).map_err(driver)?;
                let schema = unary_schema(plan, child.as_ref());
                let mut e = SelectionExec::new(
                    meta(&self.ctx, plan, schema),
                    filters,
                    child,
                    self.ctx.clone(),
                    self.ctx.statement_memory(),
                );
                e.open_self()?;
                Ok(self.metered(plan, Box::new(e)))
            }
            // Go `buildHashAggFromChildExec` over the task's inner
            // executor, then `OpenSelf`.
            PhysicalPlan::HashAgg(agg) => {
                let child = self.build_executor_for_index_join_internal(only_child(plan).map_err(driver)?, probes)?;
                let build = build_hash_agg_from_child_exec(
                    plan,
                    &agg.agg_funcs,
                    &agg.group_by_items,
                    &child,
                    &self.ctx,
                )
                .map_err(driver)?
                .ok_or_else(|| crate::ExecError::internal("an index join's inner aggregate has no Go aggfuncs"))?;
                let mut e = build(child);
                e.open_self()?;
                Ok(self.metered(plan, Box::new(e)))
            }
            // Go `buildStreamAggFromChildExec`, then `OpenSelf`.
            PhysicalPlan::StreamAgg(agg) => {
                let child = self.build_executor_for_index_join_internal(only_child(plan).map_err(driver)?, probes)?;
                let build = build_stream_agg_from_child_exec(plan, &agg.agg_funcs, &agg.group_by_items, &child, &self.ctx)
                    .map_err(driver)?
                    .ok_or_else(|| crate::ExecError::internal("an index join's inner aggregate has no Go aggfuncs"))?;
                let mut e = build(child);
                e.open_self()?;
                Ok(self.metered(plan, Box::new(e)))
            }
            PhysicalPlan::UnionScan(v) => self.build_union_scan_for_index_join(plan, v, probes),
            PhysicalPlan::HashJoin(v) => self.build_hash_join_for_index_join(plan, v, probes),
            PhysicalPlan::Projection(v) => self.build_projection_for_index_join(plan, v, probes),
            PhysicalPlan::TableReader(v) => Ok(self.metered(plan, self.build_table_reader_for_index_join(plan, v, probes)?)),
            PhysicalPlan::IndexReader(v) => Ok(self.metered(plan, self.build_index_reader_for_index_join(plan, v, probes)?)),
            PhysicalPlan::IndexLookUpReader(v) => {
                Ok(self.metered(plan, self.build_index_look_up_reader_for_index_join(plan, v, probes)?))
            }
            _ => Err(crate::ExecError::internal("Wrong plan type for dataReaderBuilder")),
        }
    }

    /// Go `buildUnionScanForIndexJoin`: the union scan over the task's reader
    /// (`buildUnionScanFromReader`, whose `handleCachedTable` makes a cached
    /// table's reader a dummy), opened over it.
    fn build_union_scan_for_index_join(
        &self,
        plan: &PhysicalPlan,
        union_scan: &tidb_planner_core_operator_physicalop::PhysicalUnionScan,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let driver = |error: DriverError| crate::ExecError::internal(error.to_string());
        let child_plan = only_child(plan).map_err(driver)?;
        let reader_plan = match child_plan {
            PhysicalPlan::Selection(_) => only_child(child_plan).map_err(driver)?,
            other => other,
        };
        if matches!(
            reader_plan,
            PhysicalPlan::PointGet(_)
                | PhysicalPlan::BatchPointGet(_)
                | PhysicalPlan::TableDual(_)
                | PhysicalPlan::TableSample(_)
        ) {
            return self.build_executor_for_index_join_internal(child_plan, probes);
        }
        let source = union_scan_source(plan, union_scan, reader_plan, &self.is, &self.ctx)
            .map_err(driver)?
            .ok_or_else(|| crate::ExecError::internal(format!("unexpected operator {} under UnionScan", reader_plan.tp())))?;
        let mut child = self.build_executor_for_index_join_internal(child_plan, probes)?;
        // Go `buildUnionScanFromReader`: when partition pruning turns the
        // underlying reader into a `TableDualExec`, skip UnionScan and
        // return the child directly.
        if child
            .union_scan_reader()
            .is_some_and(|reader| reader.is::<crate::table_dual::TableDualExec>())
        {
            return Ok(child);
        }
        let mut e = build_union_scan_from_reader(plan, union_scan, reader_plan, source, child, &self.is, &self.ctx)
            .map_err(driver)?;
        e.open_self()?;
        Ok(self.metered(plan, Box::new(e)))
    }

    /// Go `buildHashJoinForIndexJoin`: the lookup child built for the task,
    /// the other child built and opened, then the hash join over them opened
    /// with `OpenSelf`.
    fn build_hash_join_for_index_join(
        &self,
        plan: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let driver = |error: DriverError| crate::ExecError::internal(error.to_string());
        let child_idx = index_join_lookup_child_idx(plan, &self.index_join_keys)
            .ok_or_else(|| crate::ExecError::internal("index join inner hash join cannot locate lookup child"))?;
        let mut children: [Option<Box<dyn Executor>>; 2] = [None, None];
        children[child_idx] = Some(self.build_executor_for_index_join_internal(&plan.children()[child_idx], probes)?);
        let mut other = self.executor_builder().build(&plan.children()[1 - child_idx]).map_err(driver)?;
        other.open()?;
        children[1 - child_idx] = Some(other);
        let [Some(left), Some(right)] = children else {
            unreachable!("both children are built");
        };
        let executor: Box<dyn Executor> = if uses_hash_join_v2(&self.ctx, join) {
            build_hash_join_v2_from_child_execs(plan, join, left, right, &self.ctx)
                .map_err(driver)?
                .into_opened_executor(&self.ctx)?
        } else {
            let mut e = build_hash_join_from_child_execs(plan, join, left, right, &self.ctx).map_err(driver)?;
            e.open_self();
            Box::new(e)
        };
        Ok(self.metered(plan, executor))
    }

    /// Go `buildProjectionForIndexJoin`.
    fn build_projection_for_index_join(
        &self,
        plan: &PhysicalPlan,
        projection: &tidb_planner_core_operator_physicalop::PhysicalProjection,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let driver = |error: DriverError| crate::ExecError::internal(error.to_string());
        let child = self.build_executor_for_index_join_internal(only_child(plan).map_err(driver)?, probes)?;
        let (mut e, workers) =
            self.executor_builder().new_projection_exec(child, plan, projection).map_err(driver)?;
        // Go's deferred `recover` turns the panic into the error.
        tidb_driver_error::panic_recovery::recover_worker_panic(|| {
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/buildProjectionForIndexJoinPanic", |val| {
                if val.as_bool() == Some(true) {
                    panic!("buildProjectionForIndexJoinPanic");
                }
            });
            e.open_self()
        })?;
        Ok(self.metered(plan, register_concurrency_on_close(Box::new(e), &self.ctx, plan, workers)))
    }

    /// Go `buildTableReaderForIndexJoin`: a common handle reads the ranges of
    /// its keys (`buildTableReaderFromKvRanges`), an integer one its handles
    /// (`dedupHandles`, `buildTableReaderFromHandles` with
    /// `canReorderHandles`).
    fn build_table_reader_for_index_join(
        &self,
        plan: &PhysicalPlan,
        v: &tidb_planner_core_operator_physicalop::PhysicalTableReader,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let meta = self.reader_meta(plan)?;
        let mut e = crate::table_reader::TableReaderExecutor::build_no_range_table_reader(meta, &self.ctx, &self.is, v)?;
        let (table_id, common_handle) = e.physical_table_id_and_common_handle();
        if let Some(table) = &self.partitioned {
            // Go `buildPartitionedTableReaderKVRangesForIndexJoin`
            // over the condition-pruned partitions.
            let table_info = table.read_meta();
            let used = crate::index_reader::get_partition_ids_after_pruning(
                &self.is,
                &table_info,
                v.plan_part_info.as_deref(),
                &self.ctx,
            )?;
            let kv_ranges = self.build_partitioned_table_reader_kv_ranges_for_index_join(table, &used, probes, common_handle)?;
            e.build_table_reader_base(kv_ranges, Vec::new())?;
        } else if common_handle {
            e.build_table_reader_base(self.task_kv_ranges((table_id, -1), probes)?, Vec::new())?;
        } else {
            let mut handles = probes
                .keys
                .iter()
                .filter_map(|keys| {
                    let handle = keys.first()?.get_int64();
                    keys.iter()
                        .all(|key| key.get_int64() == handle)
                        .then(|| tidb_kv::Handle::Int(tidb_kv::IntHandle::new(handle)))
                })
                .collect::<Vec<_>>();
            handles.sort_by(|a, b| a.compare(b).unwrap_or(std::cmp::Ordering::Equal));
            let (kv_ranges, hints) = tidb_distsql::table_handles_to_kv_ranges(table_id, &handles);
            e.build_table_reader_base(kv_ranges, hints)?;
        }
        Ok(self.report_index_usage(Box::new(e)))
    }

    /// Go `buildIndexReaderForIndexJoin`.
    fn build_index_reader_for_index_join(
        &self,
        plan: &PhysicalPlan,
        v: &tidb_planner_core_operator_physicalop::PhysicalIndexReader,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let meta = self.reader_meta(plan)?;
        let mut e = crate::index_reader::IndexReaderExecutor::build_no_range_index_reader(meta.clone(), &self.ctx, &self.is, v)?;
        match self.index_join_partition_ranges(v.plan_part_info.as_deref(), probes)? {
            None => {
                let ids = e.physical_table_id_and_index_id();
                e.open_with_kv_ranges(self.task_kv_ranges(ids, probes)?)?;
            }
            Some(None) => return Ok(Box::new(crate::table_dual::TableDualExec::new(meta, 0))),
            Some(Some(r)) => e.open_for_index_join(r)?,
        }
        Ok(self.report_index_usage(Box::new(e)))
    }

    /// Go `buildIndexLookUpReaderForIndexJoin`.
    fn build_index_look_up_reader_for_index_join(
        &self,
        plan: &PhysicalPlan,
        v: &tidb_planner_core_operator_physicalop::PhysicalIndexLookUpReader,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let meta = self.reader_meta(plan)?;
        let mut e = crate::index_lookup::IndexLookUpExecutor::build_no_range_index_look_up_reader(meta.clone(), &self.ctx, &self.is, v)?;
        match self.index_join_partition_ranges(v.plan_part_info.as_deref(), probes)? {
            None => {
                let ids = e.physical_table_id_and_index_id();
                e.open_with_kv_ranges(self.task_kv_ranges(ids, probes)?)?;
            }
            Some(None) => return Ok(Box::new(crate::table_dual::TableDualExec::new(meta, 0))),
            Some(Some(r)) => e.open_for_index_join(r)?,
        }
        Ok(self.report_index_usage(Box::new(e)))
    }

    fn reader_meta(&self, plan: &PhysicalPlan) -> Result<ExecutorMeta, crate::ExecError> {
        let schema = plan_schema(plan).map_err(|error| crate::ExecError::internal(error.to_string()))?;
        Ok(meta(&self.ctx, plan, schema))
    }

    /// The key ranges of the task's keys.
    fn task_kv_ranges(
        &self,
        (table_id, index_id): (i64, i64),
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Vec<tidb_kv::KeyRange>, crate::ExecError> {
        self.record_range_rows(probes);
        crate::index_join_reader::build_kv_ranges_for_index_join(
            &tidb_exprctx::Columns::time_zone(&self.ctx),
            table_id,
            index_id,
            probes,
            &self.ranges,
            &self.key_off2_idx_off,
            self.compare_filters.as_ref(),
            probes.mem_tracker.as_ref(),
        )
    }

    /// The task's reader reporting its index usage at `Close`.
    fn report_index_usage(&self, reader: Box<dyn Executor>) -> Box<dyn Executor> {
        Box::new(CopIndexUsageExec::new(
            reader,
            self.logical_table_id,
            self.stats.clone(),
            self.ctx.index_usage_collector().cloned(),
            self.ctx.executor_runtime_stats_source().cloned(),
            self.usage_index_id,
        ))
    }

    /// Go `buildIndexReaderForIndexJoin` / `buildIndexLookUpReaderForIndexJoin`
    /// over a dynamically pruned partitioned table: `None` for any other
    /// table; else a global index's ranges over its own table, or
    /// `buildIndexJoinPartitionRanges` -- `Some(None)` when no partition is
    /// left.
    fn index_join_partition_ranges(
        &self,
        plan_part_info: Option<&tidb_planner_core_operator_physicalop::PhysPlanPartInfo>,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Option<Option<IndexJoinPartitionRanges>>, crate::ExecError> {
        let Some(table) = &self.partitioned else {
            return Ok(None);
        };
        let cwc = self.compare_filters.as_ref();
        if self.global_index {
            self.record_range_rows(probes);
            let ranges =
                crate::index_join_reader::build_ranges_for_index_join(probes, &self.ranges, &self.key_off2_idx_off, cwc)?;
            let partition_id_map =
                crate::index_reader::get_partition_ids_after_pruning(&self.is, &table.read_meta(), plan_part_info, &self.ctx)?;
            let partitions = IndexJoinPartitions::Global(partition_id_map.into_iter().collect());
            return Ok(Some(Some(IndexJoinPartitionRanges { partitions, ranges, range_map: None })));
        }
        let (used_partition, can_prune, content_pos) =
            self.prune_partition_for_inner_executor(table, plan_part_info, probes)?;
        if used_partition.is_empty() {
            return Ok(Some(None));
        }
        if can_prune {
            let range_map = self.build_index_range_for_each_partition(&used_partition, &content_pos, probes)?;
            return Ok(Some(Some(IndexJoinPartitionRanges {
                partitions: IndexJoinPartitions::Pruned(used_partition),
                ranges: self.ranges.clone(),
                range_map: Some(range_map),
            })));
        }
        self.record_range_rows(probes);
        let ranges = crate::index_join_reader::build_ranges_for_index_join(probes, &self.ranges, &self.key_off2_idx_off, cwc)?;
        Ok(Some(Some(IndexJoinPartitionRanges { partitions: IndexJoinPartitions::Pruned(used_partition), ranges, range_map: None })))
    }

    /// Go `prunePartitionForInnerExecutor`: the condition-pruned partitions
    /// the task's contents route to (ascending), whether the contents could
    /// be routed, and each content's partition.
    fn prune_partition_for_inner_executor(
        &self,
        table: &tidb_table::tables::TableCommon,
        plan_part_info: Option<&tidb_planner_core_operator_physicalop::PhysPlanPartInfo>,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<(Vec<i64>, bool, Vec<Option<i64>>), crate::ExecError> {
        let table_info = table.read_meta();
        let cond_prune_result =
            crate::index_reader::get_partition_ids_after_pruning(&self.is, &table_info, plan_part_info, &self.ctx)?;
        if probes.keys.is_empty() {
            return Ok((Vec::new(), false, Vec::new()));
        }
        let Some(key_col_offsets) = get_partition_key_col_offsets(&self.key_col_ids, table) else {
            return Ok((cond_prune_result, false, Vec::new()));
        };
        let mut partitions = std::collections::BTreeSet::new();
        let mut content_pos = Vec::with_capacity(probes.keys.len());
        for keys in &probes.keys {
            let pid = self.get_partition_by_row(table, &key_col_offsets, keys)?;
            if let Some(pid) = pid {
                partitions.insert(pid);
            }
            content_pos.push(pid);
        }
        let mut used_partition: Vec<i64> =
            cond_prune_result.into_iter().filter(|pid| partitions.contains(pid)).collect();
        // To make the final key ranges involving multiple partitions ordered.
        used_partition.sort_unstable();
        Ok((used_partition, true, content_pos))
    }

    /// Go `partitionTbl.GetPartitionByRow` over a row holding `keys` at
    /// `key_col_offsets`: `None` for `ErrNoPartitionForGivenValue`.
    fn get_partition_by_row(
        &self,
        table: &tidb_table::tables::TableCommon,
        key_col_offsets: &[usize],
        keys: &[tidb_datatype::Datum],
    ) -> Result<Option<i64>, crate::ExecError> {
        let mut locate_key = vec![tidb_datatype::Datum::Null; table.columns().len()];
        for (offset, data) in key_col_offsets.iter().zip(keys) {
            locate_key[*offset] = data.clone();
        }
        match table.locate_partition(&locate_key, &self.ctx) {
            Ok(pid) => Ok(Some(pid)),
            Err(tidb_table::tables::KvTableError::Mysql(error)) if error.code == 1526 => Ok(None),
            Err(error) => Err(crate::ExecError::internal(format!("{error:?}"))),
        }
    }

    /// Go `buildIndexRangeForEachPartition`: each used partition's ranges
    /// over its own contents.
    fn build_index_range_for_each_partition(
        &self,
        used_partitions: &[i64],
        content_pos: &[Option<i64>],
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<std::collections::HashMap<i64, Vec<tidb_ranger::types::Range>>, crate::ExecError> {
        let mut next_range = std::collections::HashMap::with_capacity(used_partitions.len());
        for &pid in used_partitions {
            let contents: Vec<usize> = (0..content_pos.len()).filter(|&i| content_pos[i] == Some(pid)).collect();
            let contents = sub_probes(probes, &contents);
            self.record_range_rows(&contents);
            let ranges = crate::index_join_reader::build_ranges_for_index_join(
                &contents,
                &self.ranges,
                &self.key_off2_idx_off,
                self.compare_filters.as_ref(),
            )?;
            next_range.insert(pid, ranges);
        }
        Ok(next_range)
    }

    /// Go `buildPartitionedTableReaderKVRangesForIndexJoin`: the task's
    /// handles (or a common handle's key ranges) in the partitions they
    /// route to (`groupIndexJoinLookUpContentsByPartition`), or in every
    /// used partition when they cannot be routed, sorted by start key.
    fn build_partitioned_table_reader_kv_ranges_for_index_join(
        &self,
        table: &tidb_table::tables::TableCommon,
        used_partition_list: &[i64],
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
        is_common_handle: bool,
    ) -> Result<Vec<tidb_kv::KeyRange>, crate::ExecError> {
        // Go `dedupHandles`: the contents whose keys are one integer handle.
        let contents: Vec<usize> = if is_common_handle {
            (0..probes.keys.len()).collect()
        } else {
            (0..probes.keys.len())
                .filter(|&i| {
                    let keys = &probes.keys[i];
                    keys.first().is_some_and(|first| keys.iter().all(|key| key.get_int64() == first.get_int64()))
                })
                .collect()
        };
        // Go `groupIndexJoinLookUpContentsByPartition`.
        let mut contents_by_pid: Vec<(i64, Vec<usize>)> = Vec::new();
        let can_locate_by_key = match (contents.is_empty(), get_partition_key_col_offsets(&self.key_col_ids, table)) {
            (false, Some(offsets)) => {
                for &i in &contents {
                    let Some(pid) = self.get_partition_by_row(table, &offsets, &probes.keys[i])? else {
                        continue;
                    };
                    if !used_partition_list.contains(&pid) {
                        continue;
                    }
                    match contents_by_pid.iter_mut().find(|(p, _)| *p == pid) {
                        Some((_, group)) => group.push(i),
                        None => contents_by_pid.push((pid, vec![i])),
                    }
                }
                true
            }
            _ => false,
        };
        let zone = tidb_exprctx::Columns::time_zone(&self.ctx);
        let mut kv_ranges = Vec::new();
        if is_common_handle {
            // Keep the same memory tracking behavior as the previous branchy
            // implementation.
            let groups: Vec<(i64, tidb_executor_join::index_lookup::IndexJoinProbes)> = if can_locate_by_key {
                contents_by_pid.iter().map(|(pid, group)| (*pid, sub_probes(probes, group))).collect()
            } else {
                used_partition_list.iter().map(|pid| (*pid, sub_probes(probes, &contents))).collect()
            };
            for (pid, group) in &groups {
                let tracker = if can_locate_by_key { None } else { probes.mem_tracker.as_ref() };
                self.record_range_rows(group);
                kv_ranges.extend(crate::index_join_reader::build_kv_ranges_for_index_join(
                    &zone,
                    *pid,
                    -1,
                    group,
                    &self.ranges,
                    &self.key_off2_idx_off,
                    self.compare_filters.as_ref(),
                    tracker,
                )?);
            }
        } else if can_locate_by_key {
            for (pid, group) in &contents_by_pid {
                let part_handles: Vec<tidb_kv::Handle> = group
                    .iter()
                    .map(|&i| tidb_kv::Handle::Int(tidb_kv::IntHandle::new(probes.keys[i][0].get_int64())))
                    .collect();
                kv_ranges.extend(tidb_distsql::table_handles_to_kv_ranges(*pid, &part_handles).0);
            }
        } else {
            let handles: Vec<tidb_kv::Handle> = contents
                .iter()
                .map(|&i| tidb_kv::Handle::Int(tidb_kv::IntHandle::new(probes.keys[i][0].get_int64())))
                .collect();
            for &pid in used_partition_list {
                kv_ranges.extend(tidb_distsql::table_handles_to_kv_ranges(pid, &handles).0);
            }
        }
        // Go `sortKVRangesByStartKey`.
        kv_ranges.sort_by(|a, b| a.start_key.cmp(&b.start_key));
        Ok(kv_ranges)
    }
}

impl tidb_executor_join::index_lookup::IndexJoinReaderBuilder for DataReaderBuilder {
    fn ret_field_types(&self) -> &[FieldType] {
        &self.ret_types
    }

    fn build_executor_for_index_join(
        &self,
        probes: tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        self.build_executor_for_index_join_internal(&self.plan, &probes)
    }
}

/// The partitions an index join task's reader reads.
pub(crate) enum IndexJoinPartitions {
    /// Go `partitionIDMap`: a global index's table, its entries of these
    /// partitions kept.
    Global(std::collections::BTreeSet<i64>),
    /// Go `prunedPartitions`.
    Pruned(Vec<i64>),
}

/// Go `indexJoinPartitionRanges`: the partitions an index join task's
/// reader reads, its ranges, and each partition's own ranges when the
/// contents could be routed.
pub(crate) struct IndexJoinPartitionRanges {
    pub(crate) partitions: IndexJoinPartitions,
    pub(crate) ranges: Vec<tidb_ranger::types::Range>,
    pub(crate) range_map: Option<std::collections::HashMap<i64, Vec<tidb_ranger::types::Range>>>,
}

/// Go `getPartitionKeyColOffsets`: each key column's offset in the table's
/// columns, when every column the partition expression reads is a key.
fn get_partition_key_col_offsets(key_col_ids: &[i64], table: &tidb_table::tables::TableCommon) -> Option<Vec<usize>> {
    let columns = table.columns();
    let key_col_offsets = key_col_ids
        .iter()
        .map(|id| columns.iter().position(|column| column.read().id == *id))
        .collect::<Option<Vec<_>>>()?;
    let pe = table.partition()?;
    for name in &pe.dependencies {
        let offset = columns.iter().position(|column| column.read().name.original().eq_ignore_ascii_case(name))?;
        if !key_col_offsets.contains(&offset) {
            return None;
        }
    }
    Some(key_col_offsets)
}

/// The lookup contents at `indices` of `probes`.
fn sub_probes(
    probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    indices: &[usize],
) -> tidb_executor_join::index_lookup::IndexJoinProbes {
    tidb_executor_join::index_lookup::IndexJoinProbes {
        keys: indices.iter().map(|&i| probes.keys[i].clone()).collect(),
        bound_values: indices.iter().filter_map(|&i| probes.bound_values.get(i).cloned()).collect(),
        mem_tracker: probes.mem_tracker.clone(),
    }
}

/// Go `setDummy` on the reader below `executor`'s wrappers.
fn set_reader_dummy(executor: &mut dyn Executor) {
    let Some(reader) = executor.union_scan_reader() else {
        return;
    };
    if let Some(reader) = reader.downcast_mut::<crate::table_reader::TableReaderExecutor>() {
        reader.set_dummy();
    } else if let Some(reader) = reader.downcast_mut::<crate::mpp_gather::MppGather>() {
        reader.set_dummy();
    } else if let Some(reader) = reader.downcast_mut::<crate::index_reader::IndexReaderExecutor>() {
        reader.set_dummy();
    } else if let Some(reader) = reader.downcast_mut::<crate::index_lookup::IndexLookUpExecutor>() {
        reader.set_dummy();
    }
}

/// A task's inner executor built by [`DataReaderBuilder`], with Go's
/// `exec.Next` / `exec.Close` stats of the inner plan (Go opens it directly,
/// so no open time).
struct MeteredIndexJoinInner {
    inner: Box<dyn Executor>,
    runtime_stats: Option<IndexJoinInnerStats>,
}

impl Executor for MeteredIndexJoinInner {
    fn open(&mut self) -> Result<(), crate::ExecError> {
        self.inner.open()
    }

    fn union_scan_reader(&mut self) -> Option<&mut dyn std::any::Any> {
        self.inner.union_scan_reader()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), crate::ExecError> {
        let start = Instant::now();
        let result = self.inner.next(req);
        if let Some(stats) = self.runtime_stats.as_ref().and_then(IndexJoinInnerStats::get) {
            stats.record_next(start.elapsed(), i64::try_from(req.num_rows()).unwrap_or(i64::MAX));
        }
        result
    }

    fn close(&mut self) -> Result<(), crate::ExecError> {
        let start = Instant::now();
        let result = self.inner.close();
        if let Some(stats) = self.runtime_stats.as_ref().and_then(IndexJoinInnerStats::get) {
            stats.record_close(start.elapsed());
        }
        result
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.inner.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.inner.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.inner.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.inner.new_chunk()
    }
}

/// Go's per-task inner reader stats for an index join's leaf
/// ([`build_index_lookup_source`]): every task -- the session's own reader
/// and the ones a lane opens from its fork -- records its `Next`s and
/// `Close` into the reader plan's stats.
/// The inner reader's `BasicRuntimeStats` in the statement's
/// `RuntimeStatsColl`, registered when a task first uses the reader: Go
/// registers them as `buildExecutorForIndexJoin` builds the reader for a
/// task, so an inner side no task reached has none.
#[derive(Clone)]
struct IndexJoinInnerStats {
    source: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>,
    plan_id: i64,
    stats: Arc<std::sync::OnceLock<Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>>>,
}

impl IndexJoinInnerStats {
    fn new(
        source: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>,
        plan_id: i64,
    ) -> Self {
        Self {
            source,
            plan_id,
            stats: Arc::default(),
        }
    }

    fn get(&self) -> Option<&Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>> {
        self.stats
            .get_or_init(|| self.source.for_executor(self.plan_id))
            .as_ref()
    }
}

/// Go `markChildrenUsedCols` over a physical join's output offsets into its
/// left-then-right row (a semi join's marker dropped): each child's used
/// columns in output order. `None` when an output interleaves the children,
/// which Go's joiner, appending the left columns before the right, cannot
/// produce.
fn mark_children_used_cols(
    join_type: LogicalJoinType,
    output_offsets: &[usize],
    left_width: usize,
) -> Option<(Vec<usize>, Vec<usize>)> {
    let offsets = match join_type {
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            &output_offsets[..output_offsets.len().saturating_sub(1)]
        }
        _ => output_offsets,
    };
    let split = offsets.iter().position(|offset| *offset >= left_width).unwrap_or(offsets.len());
    let (left, right) = offsets.split_at(split);
    right.iter().all(|offset| *offset >= left_width).then(|| {
        (left.to_vec(), right.iter().map(|offset| offset - left_width).collect())
    })
}

#[allow(clippy::too_many_arguments)]
fn build_join_from_child_execs(
    plan: &PhysicalPlan,
    join_type: LogicalJoinType,
    left_join_keys: &[Column],
    right_join_keys: &[Column],
    is_null_eq: &[bool],
    left_conditions: &[Expression],
    right_conditions: &[Expression],
    other_conditions: &[Expression],
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<JoinExec<crate::StmtContext>, DriverError> {
    // ON predicates on a preserved side control matching, not whether that
    // row exists. Go installs these as OuterFilter and emits failed rows
    // through the joiner's unmatched path.
    // A full outer join preserves both sides (Go master keeps both side
    // filters inside the hash join: `FullOuterJoinBuildFilter` /
    // `FullOuterJoinProbeFilter`).
    let preserve_left = matches!(
        join_type,
        LogicalJoinType::LeftOuter
            | LogicalJoinType::LeftOuterSemi
            | LogicalJoinType::AntiSemi
            | LogicalJoinType::AntiLeftOuterSemi
            | LogicalJoinType::FullOuter
    );
    let preserve_right = matches!(join_type, LogicalJoinType::RightOuter | LogicalJoinType::FullOuter);
    let left = filtered_join_child(
        plan,
        left,
        if preserve_left { &[] } else { left_conditions },
        ctx,
    )?;
    let right = filtered_join_child(
        plan,
        right,
        if preserve_right {
            &[]
        } else {
            right_conditions
        },
        ctx,
    )?;
    let left_schema = left.schema().clone();
    let right_schema = right.schema().clone();
    let condition_schema =
        tidb_expr::schema::merge_schema(Some(left.schema()), Some(right.schema()))
            .ok_or_else(|| DriverError::unsupported("a physical join has no condition schema"))?;
    let mut conditions = left_join_keys
        .iter()
        .zip(right_join_keys)
        .enumerate()
        .map(|(index, (left, right))| {
            // Go's hash-join builder takes the comparison collation from
            // EqualConditions, not from a freshly constructed boolean type.
            if let PhysicalPlan::HashJoin(join) = plan {
                if let Some(condition) = join.equal_conditions.get(index) {
                    return resolve_expression(
                        Expression::ScalarFunction(condition.clone()),
                        &condition_schema,
                    );
                }
            }
            join_key_equality(
                left,
                right,
                &left_schema,
                &right_schema,
                is_null_eq.get(index).copied().unwrap_or(false),
                None,
            )
        })
        .collect_results()?;
    // Go's null-aware anti-join keeps its `NAEQConditions` on its own field,
    // separate from `EqualConditions`/`OtherConditions`
    // (`buildHashJoinFromChildExecs`, `builder.go`); kept separate here too
    // (`JoinExec::set_na_conditions`, below) rather than folded into the
    // shared `conditions` list, so the executor never has to re-derive
    // which entries came from that field.
    let na_conditions = if let PhysicalPlan::HashJoin(join) = plan {
        join.na_equal_conditions
            .iter()
            .map(|condition| {
                resolve_expression(
                    Expression::ScalarFunction(condition.clone()),
                    &condition_schema,
                )
            })
            .collect_results()?
    } else {
        Vec::new()
    };
    conditions.extend(resolve_expressions(other_conditions, &condition_schema)?);
    if preserve_left {
        conditions.extend(resolve_expressions(left_conditions, &condition_schema)?);
    }
    if preserve_right {
        conditions.extend(resolve_expressions(right_conditions, &condition_schema)?);
    }
    let mut executor = JoinExec::new(
        meta(ctx, plan, plan_schema(plan)?),
        join_kind(join_type)?,
        conditions,
        left,
        right,
        ctx.clone(),
        ctx.statement_memory(),
    );
    if !na_conditions.is_empty() {
        executor.set_na_conditions(na_conditions);
    }
    let output_offsets =
        physical_join_output_offsets(plan, join_type, &left_schema, &right_schema)?;
    executor
        .set_output_offsets(output_offsets)
        .map_err(DriverError::Exec)?;
    Ok(executor)
}

/// Go `buildHashJoinFromChildExecs`: the V1 hash join over children already
/// built.
#[inline(never)] // seldom run: kept out of its hot caller
fn build_hash_join_from_child_execs(
    plan: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<JoinExec<crate::StmtContext>, DriverError> {
    let mut executor = build_join_from_child_execs(
        plan,
        join.join_type,
        &join.left_join_keys,
        &join.right_join_keys,
        &join.is_null_eq,
        &join.left_conditions,
        &join.right_conditions,
        &join.other_conditions,
        left,
        right,
        ctx,
    )?;
    // Go master `buildHashJoinFromChildExecs`.
    if join.join_type == LogicalJoinType::FullOuter && join.use_outer_to_build {
        return Err(DriverError::Mysql(
            tidb_terror::MysqlError::from_terror(&tidb_exeerrors::ERR_BUILD_EXECUTOR)
                .annotate("full outer join only supports UseOuterToBuild=false"),
        ));
    }
    let build_child_idx = if join.use_outer_to_build {
        1usize
            .checked_sub(join.inner_child_idx)
            .ok_or_else(|| DriverError::unsupported("a physical hash join has an invalid inner child"))?
    } else {
        join.inner_child_idx
    };
    executor.set_hash_build_is_left(build_child_idx == 0);
    executor.set_parallelism(join.concurrency);
    executor.set_default_values(join.default_values.clone()).map_err(DriverError::Exec)?;
    tidb_metrics::executor::EXECUTOR_COUNT_HASH_JOIN_EXEC.inc();
    Ok(executor)
}

/// Go `buildHashJoinV2FromChildExecs`' join, and the projection that puts
/// its output in the plan's column order (the V2 executor emits its
/// children's used columns in its own order).
struct HashJoinV2FromChildExecs {
    executor: HashJoinV2Executor<crate::StmtContext>,
    plan: PhysicalPlan,
    output_schema: Schema,
    output_order: Vec<usize>,
}

impl HashJoinV2FromChildExecs {
    /// Go `openIndexJoinHashJoinExec`'s `OpenSelf`, then the reordering
    /// projection over the open join, opened itself.
    fn into_opened_executor(mut self, ctx: &crate::StmtContext) -> Result<Box<dyn Executor>, crate::ExecError> {
        self.executor.open_self()?;
        let Self { executor, plan, output_schema, output_order } = self;
        if output_order.iter().enumerate().all(|(index, &source)| index == source) {
            return Ok(Box::new(executor));
        }
        let mut projection = reorder_projection(&plan, output_schema, &output_order, Box::new(executor), ctx);
        projection.open_self()?;
        Ok(Box::new(projection))
    }

    /// The join, under the reordering projection when its order differs.
    fn into_executor(self, ctx: &crate::StmtContext) -> Box<dyn Executor> {
        let Self { executor, plan, output_schema, output_order } = self;
        if output_order.iter().enumerate().all(|(index, &source)| index == source) {
            return Box::new(executor);
        }
        Box::new(reorder_projection(&plan, output_schema, &output_order, Box::new(executor), ctx))
    }
}

/// The projection that puts a V2 hash join's output (`output_order[i]` is
/// the plan column its `i`-th column is) in the plan's column order.
fn reorder_projection(
    plan: &PhysicalPlan,
    output_schema: Schema,
    output_order: &[usize],
    executor: Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> ProjectionExec<crate::StmtContext> {
    let mut expressions = vec![None; output_order.len()];
    for (source, &target) in output_order.iter().enumerate() {
        let mut column = output_schema.columns[target].clone();
        column.index = source as i64;
        expressions[target] = Some(Expression::Column(column));
    }
    ProjectionExec::new(
        meta(ctx, plan, output_schema),
        expressions.into_iter().map(Option::unwrap).collect(),
        executor,
        ctx.clone(),
    )
}

/// Go `buildHashJoinV2FromChildExecs`: preserve build/probe filters and compare
/// keys using the equality expression's collation and the logical key flags,
/// over children already built.
fn build_hash_join_v2_from_child_execs(
    plan: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<HashJoinV2FromChildExecs, DriverError> {
    if join.inner_child_idx > 1 || join.left_join_keys.len() != join.right_join_keys.len() {
        return Err(DriverError::unsupported(
            "a physical hash join has invalid children or keys",
        ));
    }
    let (outer_conditions, outer_schema, inner_conditions) = if join.inner_child_idx == 1 {
        (&join.left_conditions, left.schema(), &join.right_conditions)
    } else {
        (
            &join.right_conditions,
            right.schema(),
            &join.left_conditions,
        )
    };
    if !inner_conditions.is_empty() {
        return Err(DriverError::unsupported(
            "hash join's inner condition should be empty",
        ));
    }
    let outer_filter = resolve_expressions(outer_conditions, outer_schema)?;
    let (build_filter, probe_filter) = if join.use_outer_to_build {
        (outer_filter, vec![])
    } else {
        (vec![], outer_filter)
    };
    let keys = join_key_offsets(
        &join.left_join_keys,
        &join.right_join_keys,
        left.schema(),
        right.schema(),
    )?;
    let mut left_types = Vec::with_capacity(keys.len());
    let mut right_types = Vec::with_capacity(keys.len());
    for (index, &(left_key, right_key)) in keys.iter().enumerate() {
        let mut left_type = left.ret_field_types()[left_key].clone().with_flags(
            join.left_join_keys[index]
                .ret_type
                .as_deref()
                .ok_or_else(|| DriverError::unsupported("a left hash join key has no type"))?
                .flags(),
        );
        let mut right_type = right.ret_field_types()[right_key].clone().with_flags(
            join.right_join_keys[index]
                .ret_type
                .as_deref()
                .ok_or_else(|| DriverError::unsupported("a right hash join key has no type"))?
                .flags(),
        );
        if let Some(equality) = join.equal_conditions.get(index) {
            let collation = equality.derived_collation();
            left_type = left_type.with_collation(collation);
            right_type = right_type.with_collation(collation);
        }
        left_types.push(left_type);
        right_types.push(right_type);
    }
    let right_as_build_side = (join.inner_child_idx == 1) != join.use_outer_to_build;
    let (build_key_indices, probe_key_indices, build_key_types, probe_key_types) =
        if right_as_build_side {
            (
                keys.iter().map(|&(_, right)| right).collect(),
                keys.iter().map(|&(left, _)| left).collect(),
                right_types,
                left_types,
            )
        } else {
            (
                keys.iter().map(|&(left, _)| left).collect(),
                keys.iter().map(|&(_, right)| right).collect(),
                left_types,
                right_types,
            )
        };
    let condition_schema =
        tidb_expr::schema::merge_schema(Some(left.schema()), Some(right.schema())).ok_or_else(
            || DriverError::unsupported("a physical hash join has no condition schema"),
        )?;
    let other_condition = resolve_expressions(&join.other_conditions, &condition_schema)?;
    let mut l_used_in_other_condition = vec![];
    let mut r_used_in_other_condition = vec![];
    for column in tidb_expr::simple_expr::extract_columns_from_expressions(&other_condition, None) {
        let index = usize::try_from(column.index).map_err(|_| {
            DriverError::unsupported("a hash join condition has a negative column index")
        })?;
        if index < left.schema().len() {
            l_used_in_other_condition.push(index);
        } else {
            r_used_in_other_condition.push(index - left.schema().len());
        }
    }

    let output_schema = plan_schema_owned(plan)?;
    let offsets =
        physical_join_output_offsets(plan, join.join_type, left.schema(), right.schema())?;
    let outer_semi = matches!(
        join.join_type,
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
    );
    let child_output_count = offsets.len() - usize::from(outer_semi);
    // Keep each side's requested order, as Go markChildrenUsedCols does.
    let (left_outputs, right_outputs): (Vec<_>, Vec<_>) = offsets[..child_output_count]
        .iter()
        .copied()
        .enumerate()
        .partition(|&(_, index)| index < left.schema().len());
    let l_used = left_outputs.iter().map(|&(_, index)| index).collect();
    let r_used = right_outputs
        .iter()
        .map(|&(_, index)| index - left.schema().len())
        .collect();
    let mut output_order: Vec<_> = left_outputs
        .iter()
        .chain(&right_outputs)
        .map(|&(index, _)| index)
        .collect();
    if outer_semi {
        output_order.push(child_output_count);
    }
    let native_schema = Schema::new(
        output_order
            .iter()
            .map(|&index| output_schema.columns[index].clone())
            .collect(),
    );
    let executor = HashJoinV2Executor::new(
        meta(ctx, plan, native_schema),
        HashJoinV2Plan {
            concurrency: join.concurrency,
            join_type: joiner_type(join.join_type),
            right_as_build_side,
            build_key_indices,
            probe_key_indices,
            build_key_types,
            probe_key_types,
            l_used,
            r_used,
            l_used_in_other_condition,
            r_used_in_other_condition,
            build_filter,
            probe_filter,
            other_condition,
            vectorized: ctx.enable_vectorized_expression(),
        },
        left,
        right,
        ctx.clone(),
        ctx.statement_memory(),
    )
    .with_runtime_stats(
        ctx.executor_runtime_stats_source().cloned(),
        join.is_ga_for_hash_join_v2(),
    );
    tidb_metrics::executor::EXECUTOR_COUNT_HASH_JOIN_EXEC.inc();
    Ok(HashJoinV2FromChildExecs { executor, plan: plan.clone(), output_schema, output_order })
}

/// Go `NestedLoopApplyExec.Close` / `ParallelNestedLoopApplyExec.Close`'s
/// deferred `RegisterStats(e.ID(), runtimeStats)` of a `joinRuntimeStats`
/// with the apply's concurrency and cache use.
fn register_apply_stats_on_close(
    executor: Box<dyn Executor>,
    ctx: &crate::StmtContext,
    plan: &PhysicalPlan,
    sink: Option<crate::apply::native::ApplyRuntimeSink>,
) -> Box<dyn Executor> {
    let Some(sink) = sink else {
        return executor;
    };
    crate::runtime_stats_groups::RegisterStatsOnClose::wrap(executor, ctx, i64::from(plan.id()), move || {
        let snapshot = (*sink.lock().unwrap_or_else(std::sync::PoisonError::into_inner)).unwrap_or_default();
        Box::new(crate::runtime_stats_groups::ApplyJoinRuntimeStats { snapshot })
    })
}

fn join_key_offsets(
    left_keys: &[Column],
    right_keys: &[Column],
    left_schema: &Schema,
    right_schema: &Schema,
) -> Result<Vec<(usize, usize)>, DriverError> {
    left_keys
        .iter()
        .zip(right_keys)
        .map(|(left_key, right_key)| {
            let left = position_in_child(left_key, left_schema).ok_or_else(|| {
                DriverError::unsupported("a physical join key is absent on the left")
            })?;
            let right = position_in_child(right_key, right_schema).ok_or_else(|| {
                DriverError::unsupported("a physical join key is absent on the right")
            })?;
            Ok((left, right))
        })
        .collect()
}

fn retained_table_id(plan: &PhysicalPlan) -> Result<i64, DriverError> {
    fn collect(plan: &PhysicalPlan, table_id: &mut Option<i64>) -> Result<(), DriverError> {
        let current = match plan {
            PhysicalPlan::TableScan(scan) => Some(scan.physical_table_id),
            PhysicalPlan::IndexScan(scan) => Some(scan.physical_table_id),
            _ => None,
        };
        if let Some(current) = current {
            match *table_id {
                Some(expected) if expected != current => {
                    return Err(DriverError::unsupported(
                        "an index-merge partial tree reads more than one table",
                    ));
                }
                None => *table_id = Some(current),
                _ => {}
            }
        }
        for child in plan.children() {
            collect(child, table_id)?;
        }
        Ok(())
    }

    let mut table_id = None;
    collect(plan, &mut table_id)?;
    table_id
        .ok_or_else(|| DriverError::unsupported("an index-merge physical tree has no table access"))
}

pub(crate) fn table_output_columns(
    schema: &Schema,
    table: &crate::TableCommon,
) -> Result<Vec<HandleOutputColumn>, DriverError> {
    schema
        .columns
        .iter()
        .map(|column| {
            if column.id == tidb_model::column::EXTRA_HANDLE_ID {
                return Ok(HandleOutputColumn::ExtraHandle);
            }
            if column.id == tidb_model::column::EXTRA_PHYS_TBL_ID {
                return Ok(HandleOutputColumn::PhysicalTableId);
            }
            if column.id == tidb_model::column::EXTRA_ROW_CHECKSUM_ID {
                return Ok(HandleOutputColumn::RowChecksum);
            }
            table
                .columns()
                .iter()
                .position(|stored| stored.read().id == column.id)
                .map(HandleOutputColumn::Stored)
                .ok_or_else(|| {
                    DriverError::unsupported(format!(
                        "retained table output column {} is absent from physical table {}",
                        column.id, table.table_id()
                    ))
                })
        })
        .collect_results()
}

/// Go `PhysicalLock`'s executor (`SelectLockExec`) around an already built
/// `child`: a locking read inside a transaction locks every row it returns.
/// A shared lock is a no-op unless the session promotes it.
pub(crate) fn select_lock_executor(
    lock: &tidb_planner_core_operator_physicalop::PhysicalLock,
    child: Box<dyn Executor>,
    selected: tidb_sessionctx::select_lock::SelectedLockKeys,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    // Go `SelectLockExec.Next`: `if !logicalop.IsSupportedSelectLockType(e.Lock.LockType)`
    // it returns the child's rows and locks nothing (SKIP LOCKED).
    if !tidb_planner_core_operator_logicalop::lock::is_supported_select_lock_type(lock.lock.lock_type) {
        return Ok(child);
    }
    let wait = lock_wait_time(lock.lock.lock_type, lock.lock.wait_sec, selected.default_wait());
    let mut expressions: Vec<SelectedRecordKey> = Vec::new();
    // Go `buildSelectLock` removes the temporary tables from `tblID2Handle`;
    // `SelectLockExec.Next` locks through the statement's transaction.
    let mut locked_table_ids = Vec::new();
    // The statement's snapshot, reached through any non-temporary table.
    let mut lock_store = None;
    for (table_id, handle_cols) in &lock.tbl_id2_handle {
        let (table, single_partition) = locked_table(catalog, *table_id).ok_or_else(|| {
            DriverError::unsupported("SelectLock table ID is absent from the catalog")
        })?;
        if table.is_temporary() {
            continue;
        }
        locked_table_ids.push(*table_id);
        lock_store.get_or_insert_with(|| crate::statement_store(ctx));
        let partition_offset = lock
            .tbl_id2_phys_tbl_id_col
            .get(table_id)
            .and_then(|column| usize::try_from(child.schema().column_index(column)).ok());
        let needs_partition_id = table.partition().is_some() && !single_partition;
        let table_id = *table_id;
        // Go `SelectLockExec.Next`: each handle of the table is built from
        // the row (`col.BuildHandle`) and locked under the row's partition,
        // skipping a partition id of 0 (a left join's NULL side). When
        // `buildSelection` folded an always-false predicate into `TableDual`
        // before `buildSelectLock`, no `DataSource` existed to attach
        // `_tidb_tid`, and zero rows reach this closure.
        for col in handle_cols {
            let col = col.clone();
            let context = ctx.clone();
            expressions.push(Box::new(move |row| {
                let handle = col
                    .build_handle(&context.session_zone(), row)
                    .map_err(|error| crate::ExecError::internal(format!("{error:?}")))?;
                let mut phys_tbl_id = table_id;
                if let Some(phys_tbl_col_idx) = partition_offset {
                    phys_tbl_id = row.get_int64(phys_tbl_col_idx);
                    if phys_tbl_id == 0 {
                        // select * from t1 left join t2 on t1.c = t2.c for update
                        // The join right side might be added NULL in left join
                        // In that case, physTblID is 0, so skip adding the lock.
                        return Ok(None);
                    }
                } else if needs_partition_id {
                    return Err(crate::ExecError::internal(
                        "SelectLock requires its physical partition ID",
                    ));
                }
                Ok(Some(tidb_tablecodec::table_key::encode_row_key(phys_tbl_id, &handle.encoded())))
            }));
        }
    }
    let locker = selected
        .lock_in_execution()
        .then(|| {
            lock_store.map(|store| {
                crate::select_lock::StatementLocker::new(
                    store,
                    locked_table_ids,
                    ctx.clone(),
                    selected.lock_state(),
                )
            })
        })
        .flatten();
    let mut executor = SelectLockExec::new(child, expressions, selected).with_wait(wait);
    if let Some(locker) = locker {
        executor = executor.with_locker(locker);
    }
    Ok(Box::new(executor) as Box<dyn Executor>)
}

/// How long a locking read waits on a held key: its clause's `NOWAIT` or
/// `WAIT n`, else `innodb_lock_wait_timeout`.
pub(crate) fn lock_wait_time(
    lock_type: tidb_planner_core_operator_logicalop::SelectLockType,
    wait_sec: u64,
    default_wait: tidb_kv::transaction::LockWaitTime,
) -> tidb_kv::transaction::LockWaitTime {
    use tidb_kv::transaction::LockWaitTime;
    use tidb_planner_core_operator_logicalop::SelectLockType;
    match lock_type {
        SelectLockType::ForUpdateNoWait | SelectLockType::ForShareNoWait => LockWaitTime::NoWait,
        SelectLockType::ForUpdateWaitN => LockWaitTime::Timeout(std::time::Duration::from_secs(wait_sec)),
        _ => default_wait,
    }
}

/// The table a lock's `TblID2Handle` key names (Go `is.TableByID`), and
/// whether the key is one partition's physical ID: a static-pruned read
/// names its partition, whose row keys are that partition's and whose rows
/// carry no partition-ID column.
pub(crate) fn locked_table(catalog: &SessionExtendedInfoSchema, table_id: i64) -> Option<(&tidb_table::tables::TableCommon, bool)> {
    if let Some(table) = catalog.kv_table_by_id(table_id) {
        return Some((table, false));
    }
    let (database, name) = catalog.find_table_by_partition_id(table_id)?;
    match catalog.get_in(&database, &name) {
        Some(tidb_infoschema::TableEntry::Kv(table)) => Some((&**table, true)),
        _ => None,
    }
}

/// Go `executorBuilder.validCanReadTemporaryOrCacheTable`, for every node that
/// reads a table: a stale read refuses a temporary and a cached table.
pub(crate) fn valid_can_read_temporary_or_cache_table(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    if !ctx.is_staleness() {
        return Ok(());
    }
    let table_id = match plan {
        PhysicalPlan::TableScan(scan) => scan.physical_table_id,
        PhysicalPlan::IndexScan(scan) => scan.physical_table_id,
        PhysicalPlan::PointGet(point) => point.table_id,
        PhysicalPlan::BatchPointGet(batch) => batch.table_id,
        _ => return Ok(()),
    };
    let Some(table) = catalog.physical_kv_table_ref_by_id(table_id) else {
        return Ok(());
    };
    // Go `validCanReadTemporaryTable`.
    if table.temp_table_type() != tidb_model::TempTableType::NONE {
        return Err(DriverError::unsupported("can not stale read temporary table"));
    }
    // Go `validCanReadCacheTable`.
    if table.cache_status() != tidb_model::TableCacheStatusType::DISABLE {
        return Err(DriverError::unsupported("can not stale read cache table"));
    }
    Ok(())
}

fn cte_reader(
    plan: &PhysicalPlan,
    cte: &tidb_planner_core_operator_physicalop::PhysicalCTE,
    producer: SharedCteProducer,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let class = cte.cte.read().unwrap();
    Ok(Box::new(CteExec::new(
        meta(ctx, plan, plan_schema(plan)?),
        producer,
        class.has_limit,
        class.limit_beg,
        class.limit_end,
    )))
}

/// Go `executorBuilder.buildShuffleReceiverStub`: recover the exact receiver
/// installed by buildShuffle, independent of the physical plan's ID.
#[inline(never)] // seldom run: kept out of its hot caller
pub(crate) fn build_shuffle_receiver_stub(
    stub: &tidb_planner_core_operator_physicalop::PhysicalShuffleReceiverStub,
) -> Result<Box<dyn Executor>, DriverError> {
    let receiver = stub
        .receiver
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| DriverError::unsupported("shuffle receiver has no owning worker"))?;
    let receiver = receiver
        .downcast::<Mutex<crate::shuffle::ShuffleReceiver>>()
        .map_err(|_| DriverError::unsupported("shuffle receiver has the wrong executor type"))?;
    Ok(Box::new(crate::shuffle::SharedShuffleReceiver::new(
        receiver,
    )))
}

/// Go `util.HandleCols` over resolved `columns` (`ResolveIndices`): a
/// clustered table's `CommonHandleCols` under its primary index, else
/// `IntHandleCols`.
fn exec_handle_cols(
    table_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    columns: Vec<Column>,
) -> Result<tidb_planner_util::handle_cols::HandleCols, DriverError> {
    if table_info.read().is_common_handle {
        let primary = tidb_table::tables::scan_from_infos::find_primary_index(&table_info.read())
            .ok_or_else(|| DriverError::unsupported("a clustered table has no primary index"))?;
        return Ok(tidb_planner_util::handle_cols::HandleCols::Common(
            tidb_planner_util::handle_cols::CommonHandleCols {
                tbl_info: table_info.clone(),
                idx_info: primary,
                columns,
            },
        ));
    }
    Ok(tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols {
        col: columns
            .into_iter()
            .next()
            .ok_or_else(|| DriverError::unsupported("a table has no handle column"))?,
    }))
}

/// Whether Go builds `join` as `HashJoinV2Exec`.
pub(crate) fn uses_hash_join_v2(ctx: &crate::StmtContext, join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin) -> bool {
    ctx.optimizer_cost_env().session.use_hash_join_v2
        && tidb_executor_join_joinversion::is_hash_join_v2_supported()
        && join.can_use_hash_join_v2()
}

/// Go `executorBuilder.getSnapshotTS` / `getSnapshot`: building a reader
/// takes the statement's read timestamp, which activates its transaction
/// (`GetStmtReadTS` -> `ActivateTxn`) -- under a plain EXPLAIN too, whose
/// executors are built and never read. A timestamp that fails to arrive is
/// the build's error, as Go's `getSnapshotTS` returns it.
pub(crate) fn get_snapshot_ts(ctx: &crate::StmtContext) -> Result<(), DriverError> {
    if let Some(store) = ctx.txn_store_ref() {
        store.stmt_read_ts()?;
    }
    Ok(())
}

/// The reader a `UnionScanExec` merges with the transaction's buffered rows:
/// Go `buildUnionScanFromReader`'s `reader.(type)` arms.
struct UnionScanReader {
    /// The table the reader scans (a dynamic partition read names the
    /// partitioned table; its rows carry `_tidb_tid`).
    table_id: i64,
    /// The index an index reader or lookup scans.
    index_id: Option<i64>,
    /// Go `keepOrder`.
    keep_order: bool,
    /// Go `desc`.
    desc: bool,
    /// Go `collectColIdxFromByItems`' input: the plan column ids of the
    /// reader's `byItems`, whose rows the union scan then sorts by
    /// (`needExtraSorting`). Empty when the reader has none.
    by_item_columns: Vec<i64>,
}

/// Go `buildIndexScanOutputOffsets`: the order-by columns, the handle after
/// the index columns, where `InitSchema` appends it, then the partition or
/// physical table id when the scan answers one.
pub(crate) fn build_index_scan_output_offsets(
    p: &tidb_planner_core_operator_physicalop::PhysicalIndexScan,
    index_columns: usize,
    handle_len: usize,
    need_extra_output_col: bool,
) -> Result<Vec<u32>, crate::ExecError> {
    let mut output_offsets = Vec::with_capacity(p.by_items.len() + handle_len + usize::from(need_extra_output_col));
    for item in &p.by_items {
        let tidb_expr::expression::Expression::Column(column) = &item.expr else {
            return Err(crate::ExecError::internal("Not support non-column in orderBy pushed down"));
        };
        let position = p
            .base
            .base
            .schema()
            .and_then(|schema| schema.columns.iter().position(|candidate| candidate.id == column.id))
            .ok_or_else(|| crate::ExecError::internal("Not found order by related columns in indexScan.schema"))?;
        output_offsets.push(position as u32);
    }
    let last = index_columns + handle_len + usize::from(need_extra_output_col);
    output_offsets.extend((index_columns..last).map(|offset| offset as u32));
    Ok(output_offsets)
}

/// The scan's `ByItems` over its request's output, which
/// [`build_index_scan_output_offsets`] starts with their columns (Go
/// `NewSortedSelectResults` with a nil schema).
pub(crate) fn by_items_over_index_output(
    items: &[tidb_expression_aggregation::ByItems],
) -> Vec<tidb_expression_aggregation::ByItems> {
    let mut items = items.to_vec();
    for (position, item) in items.iter_mut().enumerate() {
        if let tidb_expr::expression::Expression::Column(column) = &mut item.expr {
            column.index = position as i64;
        }
    }
    items
}

/// Go `item.Expr.GetType(evalCtx)` of each by-item column.
pub(crate) fn by_item_types(items: &[tidb_expression_aggregation::ByItems]) -> Vec<FieldType> {
    items
        .iter()
        .filter_map(|item| match &item.expr {
            tidb_expr::expression::Expression::Column(column) => Some(column_type(column)),
            _ => None,
        })
        .collect()
}

/// Go `column.RetType`.
pub(crate) fn column_type(column: &tidb_expr::column::Column) -> FieldType {
    column.ret_type.as_deref().map_or_else(|| FieldType::new(tidb_datatype::FieldTypeCode::Null), FieldType::clone)
}

/// Go `collectColIdxFromByItems`'s input: the plan column identity
/// (`unique_id`) of each item. A
/// non-column item is Go's "Not support non-column in orderBy pushed down".
fn by_item_column_ids(
    items: &[tidb_expression_aggregation::ByItems],
) -> Result<Vec<i64>, DriverError> {
    items
        .iter()
        .map(|item| match &item.expr {
            tidb_expr::expression::Expression::Column(column) => Ok(column.unique_id),
            _ => Err(DriverError::unsupported(
                "Not support non-column in orderBy pushed down",
            )),
        })
        .collect()
}

fn union_scan_reader(plan: &PhysicalPlan) -> Result<Option<UnionScanReader>, DriverError> {
    Ok(match plan {
        PhysicalPlan::TableReader(reader)
            if reader.store_type != tidb_kv::store_type::StoreType::TiDb =>
        {
            let Some(scan) = reader.table_plan.as_ref().and_then(embedded_table_scan) else {
                return Ok(None);
            };
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: None,
                keep_order: scan.keep_order,
                desc: scan.desc,
                by_item_columns: by_item_column_ids(&scan.by_items)?,
            })
        }
        PhysicalPlan::IndexReader(reader) => {
            let Some(scan) = reader.index_plan.as_ref().and_then(embedded_index_scan) else {
                return Ok(None);
            };
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: Some(scan.index_id),
                keep_order: scan.keep_order,
                desc: scan.desc,
                by_item_columns: by_item_column_ids(&scan.by_items)?,
            })
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            let Some(scan) = reader.index_plan.as_ref().and_then(embedded_index_scan) else {
                return Ok(None);
            };
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: Some(scan.index_id),
                keep_order: reader.keep_order,
                desc: scan.desc,
                by_item_columns: by_item_column_ids(&scan.by_items)?,
            })
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            let Some(scan) = reader.table_plan.as_ref().and_then(embedded_table_scan) else {
                return Ok(None);
            };
            // Go `buildUnionScanFromReader`: an index merge with `byItems`
            // keeps `keepOrder`, takes `desc` from the first item and sorts
            // by the items' columns.
            let mut keep_order = false;
            let mut desc = false;
            let mut by_item_columns = Vec::new();
            if let Some(first) = reader.by_items.first() {
                keep_order = reader.keep_order;
                desc = first.desc;
                by_item_columns = by_item_column_ids(&reader.by_items)?;
            }
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: None,
                keep_order,
                desc,
                by_item_columns,
            })
        }
        _ => None,
    })
}

/// Go `buildUnionScanExec` / `buildUnionScanFromReader`: the reader below
/// reads the statement's snapshot, and `UnionScanExec` merges it with the
/// transaction's buffered rows of the same key ranges. Go's mem readers
/// (`buildMemTableReader` and its index siblings) decode the membuffer
/// entries as the reader decodes coprocessor rows; this tier builds that mem
/// reader as the same reader over the buffered entries, copied when the
/// statement starts ([`tidb_kv::mem_buffer::MemBufferSnapshot`]).
///
/// A point read, a dual or a sample is returned as is (Go: they handle the
/// buffer themselves or read disk only). A backend without a separate
/// snapshot keeps its merged reader, as does a reader shape Go's builder has
/// no arm for.
/// Go `executorBuilder.getCacheTable` / `UnionScanExec.handleCachedTable`:
/// the rows of a cached table whose lease covers the statement's read ts. A
/// read outside it takes the read lock (and loads the copy) in the
/// background, unless the statement writes the table -- `lock_in_insert`
/// false is `getCacheTable`'s INSERT exception -- or only explains.
pub(crate) fn cached_table_data(
    table: &tidb_table::tables::TableCommon,
    ctx: &crate::StmtContext,
    lock_in_insert: bool,
) -> Option<Arc<tidb_kv::mem_buffer::MemBufferSnapshot>> {
    if table.cache_status() != tidb_model::TableCacheStatusType::ENABLE {
        return None;
    }
    let cached = table.cached_table()?;
    let store = crate::statement_store(ctx);
    let start_ts = store.start_ts();
    let lease_duration = std::time::Duration::from_secs(
        tidb_vardef::TABLE_CACHE_LEASE
            .load(std::sync::atomic::Ordering::SeqCst)
            .max(0) as u64,
    );
    let (data, loading) = cached.try_read_from_cache(start_ts, lease_duration);
    if let Some(data) = data {
        ctx.set_read_from_table_cache();
        return Some(data);
    }
    let writes_table = match ctx.statement_class() {
        crate::StatementClass::Update
        | crate::StatementClass::Delete => true,
        crate::StatementClass::Insert => lock_in_insert,
        _ => false,
    };
    if !loading && !writes_table && !ctx.in_explain_stmt() {
        if let Some(kv_storage) = store.kv_storage() {
            cached.update_lock_for_read(kv_storage, start_ts, lease_duration);
        }
    }
    None
}

/// Go `validateCachedTableSchema`.
pub(crate) fn validate_cached_table_schema(schema: &tidb_expr::schema::Schema) -> Result<(), DriverError> {
    if schema.columns.iter().any(|column| column.id == tidb_model::column::EXTRA_COMMIT_TS_ID) {
        return Err(DriverError::from(tidb_terror::MysqlError::from_terror(
            &tidb_table::table_errors::ERR_OPT_ON_CACHE_TABLE
                .gen_with_stack_by_args(&[tidb_model::column::EXTRA_COMMIT_TS_NAME.into()]),
        )));
    }
    Ok(())
}

/// What Go's `buildUnionScanFromReader` and `UnionScanExec.open` read
/// besides the reader: its descriptor and table, the handle columns'
/// offsets, the statement's buffer, and the buffer over the snapshot Go's
/// `getSnapIter` unions under it (temporary table data or the table's
/// cache).
struct UnionScanSource {
    reader: UnionScanReader,
    table: Arc<tidb_table::tables::TableCommon>,
    handle_offsets: Vec<usize>,
    snapshot: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
    cache_table: Option<Arc<tidb_kv::mem_buffer::MemBufferSnapshot>>,
    mem_snapshot: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
}

/// The [`UnionScanSource`] of a union scan over `reader_plan`, or `None`
/// when the union scan reads the merged storage's reader.
fn union_scan_source(
    plan: &PhysicalPlan,
    union_scan: &tidb_planner_core_operator_physicalop::PhysicalUnionScan,
    reader_plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Option<UnionScanSource>, DriverError> {
    let Some(reader) = union_scan_reader(reader_plan)? else {
        return Ok(None);
    };
    let table = catalog
        .physical_kv_table_by_id(reader.table_id)
        .ok_or_else(|| {
            DriverError::unsupported("a union scan's table ID is absent from the catalog")
        })?;
    let schema = plan_schema(plan)?;
    let handle_offsets = union_scan
        .handle_cols
        .iter()
        .map(|column| usize::try_from(schema.column_index(column)).ok())
        .collect::<Option<Vec<_>>>();
    let Some(handle_offsets) = handle_offsets else {
        return Ok(None);
    };
    if handle_offsets.is_empty() || crate::statement_store_ref(ctx).snapshot_reader().is_none() {
        return Ok(None);
    }
    // The buffered entries of every physical table the reader can reach,
    // and of the logical table a global index is keyed under.
    let mut physical_ids = table.record_physical_ids();
    physical_ids.push(table.table_id());
    physical_ids.push(reader.table_id);
    physical_ids.sort_unstable();
    physical_ids.dedup();
    let ranges = physical_ids
        .iter()
        .map(|id| {
            (
                tidb_kv::Key::from_bytes(tidb_tablecodec::table_key::encode_table_prefix(*id)),
                tidb_kv::Key::from_bytes(tidb_tablecodec::table_key::encode_table_prefix(
                    id.saturating_add(1),
                )),
            )
        })
        .collect::<Vec<_>>();
    let snapshot = crate::statement_store(ctx).mem_buffer_snapshot(&ranges).ok_or_else(|| {
        DriverError::unsupported("a union scan's storage has no membuffer to read")
    })?;
    // Go `handleCachedTable`: a cached table read inside its lease reads the
    // in-memory copy, which `getSnapIter` unions under the buffer, and its
    // reader is a dummy (`setDummy`); its schema may not hold the commit
    // timestamp.
    if table.cache_status() == tidb_model::TableCacheStatusType::ENABLE {
        validate_cached_table_schema(&*plan_schema(plan)?)?;
    }
    let cache_table = cached_table_data(&table, ctx, true);
    // Go `getSnapIter`: the session's temporary table data, when it has any,
    // or else the table's cache, read under the buffer.
    let temporary_table_data = temporary_table_snapshot(ctx, &ranges)?;
    let mem_snapshot = match temporary_table_data.as_ref().or(cache_table.as_ref()) {
        Some(snap_cache) => union_cache_under_buffer(snap_cache, &snapshot),
        None => Arc::clone(&snapshot),
    };
    Ok(Some(UnionScanSource { reader, table, handle_offsets, snapshot, cache_table, mem_snapshot }))
}

/// Go `buildUnionScanFromReader`: the union scan over `child`, the reader
/// built for `reader_plan` (or, off Go's readers, `mem_reader` reading the
/// buffer).
fn build_union_scan_from_reader(
    plan: &PhysicalPlan,
    union_scan: &tidb_planner_core_operator_physicalop::PhysicalUnionScan,
    reader_plan: &PhysicalPlan,
    source: UnionScanSource,
    mut child: Box<dyn Executor>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<crate::union_scan::UnionScanExec<crate::StmtContext>, DriverError> {
    let UnionScanSource { reader, table, handle_offsets, snapshot, cache_table, mem_snapshot } = source;
    // Go `handleCachedTable`: the reader is a dummy that only provides its KV
    // ranges, and the mem reader reads the cache under the buffer.
    if cache_table.is_some() {
        set_reader_dummy(child.as_mut());
    }
    let schema = child.schema().clone();
    if schema.len() != plan_schema(plan)?.len() {
        return Err(DriverError::unsupported(
            "a union scan's reader does not produce the union scan's columns",
        ));
    }
    let types = child.ret_field_types().to_vec();
    let collators = types
        .iter()
        .map(|field_type| field_type.collation())
        .collect::<Vec<_>>();
    // Go `usedIndex`: an index reader's or lookup's rows are ordered by its
    // index columns, located in the reader's columns by name; a table read
    // by its handle alone (Go's `byItems` arms have no counterpart here).
    let by_item_used_index = reader
        .by_item_columns
        .iter()
        .filter_map(|id| {
            schema
                .columns
                .iter()
                .position(|column| column.unique_id == *id)
        })
        .collect::<Vec<_>>();
    let need_extra_sorting = !reader.by_item_columns.is_empty();
    let used_index = reader
        .index_id
        .and_then(|index_id| table.indexes().iter().find(|index| index.read().id == index_id))
        .map(|index| {
            index
                .column_offsets
                .iter()
                .filter_map(|offset| {
                    let id = table.columns().get(*offset)?.read().id;
                    schema.columns.iter().position(|column| column.id == id)
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    // Go `usedIndex = colIdxes` for an index merge with `byItems`.
    let used_index = if need_extra_sorting {
        by_item_used_index
    } else {
        used_index
    };
    // Go `us.handleCols = v.HandleCols`, its columns at their offsets in
    // the reader's row.
    let handle_columns = union_scan
        .handle_cols
        .iter()
        .zip(&handle_offsets)
        .map(|(column, offset)| {
            let mut column = column.clone();
            column.index = *offset as i64;
            column.ret_type = Some(tidb_datatype::SharedFieldType::new(types[*offset].clone()));
            column
        })
        .collect::<Vec<_>>();
    let handle_cols = exec_handle_cols(&table.meta(), handle_columns)?;
    let conditions_with_vir_col = union_scan
        .conditions
        .iter()
        .filter(|condition| {
            tidb_expr::expr_util::predicates::contain_virtual_column(std::slice::from_ref(
                condition,
            ))
        })
        .cloned()
        .collect::<Vec<_>>();
    let conditions_with_vir_col = resolve_expressions(&conditions_with_vir_col, &schema)?;
    let columns = schema
        .columns
        .iter()
        .zip(&types)
        .map(|(column, field_type)| crate::union_scan::UnionScanColumn {
            id: column.id,
            name: column
                .orig_name
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_owned(),
            field_type: field_type.clone(),
        })
        .collect();
    // Go `us.virtualColumnIndex = x.virtualColumnIndex` (or
    // `buildVirtualColumnIndex(us.Schema(), us.columns)`): the mem reader
    // decodes the stored columns, and the union scan evaluates the virtual
    // ones over every row it returns.
    let table_plan = match reader_plan {
        PhysicalPlan::TableReader(table_reader) => table_reader.table_plan.as_ref(),
        PhysicalPlan::IndexLookUpReader(lookup) => lookup.table_plan.as_ref(),
        PhysicalPlan::IndexMergeReader(merge) => merge.table_plan.as_ref(),
        _ => None,
    };
    let virtual_column_index = table_plan
        .and_then(embedded_table_scan)
        .map(|ts| crate::mpp_gather::build_virtual_column_info(&schema, &ts.columns).0)
        .unwrap_or_default();
    let union_scan_conditions: Vec<tidb_expr::expression::Expression> = union_scan
        .conditions
        .iter()
        .filter(|condition| {
            !tidb_expr::expr_util::predicates::contain_virtual_column(std::slice::from_ref(condition))
        })
        .cloned()
        .collect();
    // Go `UnionScanExec.open`'s mem reader of the reader below it.
    let build_added_rows = match reader_plan {
        PhysicalPlan::IndexMergeReader(merge) => build_mem_index_merge_reader(
            Arc::clone(&mem_snapshot),
            &table,
            merge,
            union_scan_conditions,
            &schema,
            catalog,
            ctx,
            reader.keep_order,
        )?,
        PhysicalPlan::IndexLookUpReader(_) => build_mem_index_lookup_reader(
            Arc::clone(&mem_snapshot),
            table.meta(),
            reader.index_id.ok_or_else(|| DriverError::unsupported("an index lookup's union scan has no index"))?,
            union_scan_conditions,
            &schema,
            ctx,
            reader.keep_order,
        )?,
        PhysicalPlan::IndexReader(_) => build_mem_index_reader(
            Arc::clone(&mem_snapshot),
            &table.read_meta(),
            reader.index_id.ok_or_else(|| DriverError::unsupported("an index reader's union scan has no index"))?,
            union_scan_conditions,
            &schema,
            ctx,
            reader.keep_order,
        )?,
        _ => build_mem_table_reader(
            Arc::clone(&mem_snapshot),
            table.meta(),
            union_scan_conditions,
            &schema,
            ctx,
            reader.keep_order,
        )?,
    };
    Ok(crate::union_scan::UnionScanExec::new(
        crate::union_scan::UnionScanSpec {
            meta: meta(ctx, plan, schema),
            child,
            mem_buf_snap: Box::new(snapshot),
            added_rows_iter: Box::new(crate::mem_reader::DefaultRowsIter::new(Vec::new())),
            build_added_rows: Some(build_added_rows),
            conditions_with_vir_col,
            columns,
            table_record_id: reader.table_id,
            virtual_column_index,
            cache_table: cache_table.is_some(),
            partition_id_map: std::collections::BTreeSet::new(),
            keep_order: reader.keep_order,
            compare_exec: crate::union_scan::CompareExec {
                collators,
                used_index,
                desc: reader.desc,
                need_extra_sorting,
                handle_cols,
            },
            ctx: ctx.clone(),
            stmt: ctx.clone(),
        },
    ))
}

#[cfg(test)]
mod tests;
