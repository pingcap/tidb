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

//! The wired execution engine from `pkg/executor`: the [`Executor`] trait, the
//! shared [`ExecutorMeta`] base state, and concrete operators.
//!
//! This crate is the execution *spine* -- the pull-based `Open`/`Next(chunk)`/
//! `Close` driver that ties parsed plans to results, a native-boundary split of
//! `pkg/executor`.
//!
//! SCOPE: the `Executor` trait core (open/next/close/schema/ret_field_types/
//! init_cap/max_chunk_size/new_chunk) plus the operator set: `TableDualExec`,
//! `ProjectionExec`, `SelectionExec`, `HashAggExec`, `SortExec`, `LimitExec`,
//! `HashJoinExec`/`JoinExec`, `ApplyExec`, `ExplainExec`, the KV
//! table scan and index-range/access-path sources, and the `driver` that builds
//! them from an AST. One file per Go operator, comments citing the Go symbol.
//!
//! THIS IS THE LIVE ENGINE. Every TCP connection through the convergence node
//! and every in-process `tidb-session` query executes these operators — the
//! same code on both paths (`tidb-session` -> `run_select_meta_stmt`). The
//! `Executor` trait is an INTERNAL contract: `driver::run_select*` is the only
//! public entry, and no crate outside this one drives `Executor::next`.
//!
//! It stays a separate crate from `tidb-exec` so the engine builds without that
//! crate's cluster/session bulk; the edge runs `tidb-exec` -> `tidb-executor`,
//! so this one is upstream and never sees it. `tidb-exec` once carried a
//! second, non-production query engine; it was deleted, and this is now the
//! only one.
//!
//! DEFERRED (documented): the Go `context.Context`/`sessionctx` propagation,
//! TopSQL registration, RU tracking, `Detach`, and parallel projection.
//! Ordinary executor timing and row counts use the statement's Go-compatible
//! `RuntimeStatsColl` when execution-info collection is enabled.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod executor_errors;
mod expression_codec_fn;
pub mod inspection_profile;
pub mod admin_errors;
pub mod handle_range;
pub mod exec_stmt_observation;
pub mod adapter;
pub mod sessionctx;
pub use tidb_stats_handle::stmt_ctx::{PendingStatisticsLoad, StatsStmtCtx, StatsStmtCtxData};
pub use sessionctx::StmtOutput;
pub mod account_state;
pub mod admin;
pub mod operate_ddl_jobs;
pub mod builder;
pub mod ddl_exec;
pub mod stats_exec;
pub mod record_set;
pub mod staticrecordset;
pub mod stmt_ctx_build;
pub mod statement_cop_stats;
mod statement_ru_mpp;
pub mod statement_ru_plan_walk;
mod statement_ru_reporting;
mod statement_ru_result;
mod runtime_stats_groups;
pub mod table_privilege;
pub mod compiler;
pub mod blacklist;
pub mod index_advisor;
pub mod bind_exec;
pub mod trace;
pub mod cluster_state;
pub mod inspection;
pub mod inspection_result;
pub mod memtable_reader;
pub mod metrics_reader;
pub mod cluster_config;
pub mod set_config;
pub mod distribute;
pub mod cluster_diagnostics;
pub mod builder_utils;
pub mod calibrate_resource;
pub mod cluster_peer;
pub mod coprocessor;
pub mod show;
pub mod ddl_jobs;
pub mod infoschema_reader;
pub mod memtable_retrievers;
pub mod builder_telemetry;
pub mod compact_table;
mod isolation_advise;
pub mod set;
pub mod simple;
pub mod index_lookup_stats;
pub mod show_regions;
pub mod split_region;

pub mod access_cost;
pub mod access_path;
pub mod batch_point_get;
pub mod plan_replayer;
pub mod point_get;
pub mod admin_check;
pub(crate) mod check_table_index;
pub mod fast_check_table;
pub mod checksum;

pub mod analyze;
pub mod cluster_analyze;
pub mod real_tikv_analyze;
mod analyze_global_stats;
mod analyze_idx;
mod analyze_worker;
pub mod apply;
pub(crate) use tidb_table::bad_null;
#[cfg(test)]
mod tests_bad_null;
#[cfg(test)]
mod tests_predicate_pushdown;
#[cfg(test)]
mod tests_cluster_storage;
pub mod ddl;
pub mod ddl_sequence;
pub mod cop_reader;
pub mod mpp_coordinator;
pub mod recovery_handler;
pub mod local_mpp_coordinator;
pub mod mpp_gather;
pub mod mppcoordmanager;
#[cfg(test)]
pub(crate) mod test_region;
pub mod dag_request;
pub mod driver;
pub mod explain;
pub(crate) mod foreign_key;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_distsql::select_response::CopResponseSink;
#[cfg(test)]
mod tests_generated_column_ddl;
use tidb_distsql::split_ranges_across_int64_boundary;
pub mod import_into;
pub mod mview;
pub mod index_merge_reader;
pub mod kv_table;
pub mod limit;
pub mod calc_found_rows;
pub mod load_data;
pub mod max_one_row;
use tidb_variable::mem_quota;
#[cfg(test)]
mod tests_mem_quota;
pub mod mem_reader;
pub mod mem_table;
pub mod mem_table_retrieval;
use tidb_kv::mpp_query;
#[cfg(test)]
mod tests_mpp_query;
use tidb_table::partition_routing;
mod physical_cte;
pub mod select_into;
pub mod select_lock;
#[cfg(test)]
mod tests_aggfuncs_approx_pushdown_source;
#[cfg(test)]
mod tests_analyze_panic_recovery_source;
#[cfg(test)]
mod tests_joiner_required_rows_source;
#[cfg(test)]
mod tests_pkg_nested_loop_apply_source;
#[cfg(test)]
mod tests_required_rows_source;
#[cfg(test)]
mod tests_table_part1_source;
#[cfg(test)]
mod tests_table_part2_source;
pub mod range_group_merge;
pub mod union_all;
pub mod slow_query;
pub mod slow_query_cache;
pub use partition_routing::{PartitionKind, PartitionExpr, RangeBound};
pub mod expand;
pub mod projection;
pub mod remote_scan;
pub mod selection;
pub mod show_stats;
pub mod shuffle;
pub mod stats_lock;
pub mod table_dual;
pub mod table_reader;
pub mod index_reader;
pub mod index_lookup;
pub(crate) mod index_join_reader;
mod table_sample;
mod check_index_range;
mod admin_index_exec;
#[cfg(test)]
mod tests_passwordtest_source;
pub mod union_scan;
pub mod view;

pub use apply::ApplyExec;
#[cfg(any(test, feature = "test-util"))]
pub use ddl::run_create_table_on;
pub use ddl_sequence::show_create_sequence;
#[cfg(test)]
pub(crate) use driver::access::run_prepared_select_for_test;
pub use driver::plan_cache::{PlanCacheInvalidation, SessionPlanCache};
pub use driver::planner_bridge::driver_hooks;
pub use driver::{
    access::{
        build_prepared_select_plan, PreparedPlanCacheEnvironment, PlanCacheExecution,
        PlanCacheStmt,
    },
    bind_parameters, bind_prepared_statement, bind_statement, bound_parameter_values, check_bind,
    build_prepared_dml_plan, parameter_count, parsed_parameter_count,
    plan_query_meta_stmt, plan_query_meta_stmt_with_subqueries, plan_query_result_columns, PlannedResultColumns,
    run_delete_in, run_delete_on, run_delete_stmt, run_delete_stmt_with_physical, run_insert_in,
    run_insert_on, run_insert_reporting, run_insert_stmt, run_insert_stmt_with_physical,
    run_query_meta_stmt_with_physical, run_select, run_select_meta_in, run_select_meta_on,
    run_select_meta_stmt, run_select_meta_stmt_with_physical, run_select_on, run_set_opr_stmt,
    run_update_in, run_update_on, run_update_stmt, run_update_stmt_with_physical, run_update_stmt_with_shared_physical,
    ImportSelectSource, SelectMeta,
};
use tidb_infoschema::{SessionExtendedInfoSchema, TableEntry, ViewDef};
use tidb_driver_error::DriverError;
use tidb_terror::MysqlError;
use tidb_driver_error::ExecError;
pub use explain::{brief_binary_plan, calculate_plan_digest, gen_brief_plan, record_relevant_opt_vars_and_fixes, AnalyzedWrite, explain_analyze_delete_stmt, explain_analyze_insert_stmt, explain_connection_brief_plan, explain_connection_plan, query_plan_cost, explain_analyze_physical_plan, explain_analyze_select_stmt, explain_analyze_set_opr_stmt, explain_analyze_update_stmt, explain_delete_stmt, explain_insert_stmt, explain_mview_complete_delta_apply, explain_mview_delta_merge, explain_physical_plan, explain_select_stmt, explain_set_opr_stmt, explain_update_stmt, process_plan_info};
use tidb_sessionctx::explain_format::ExplainFormat;
pub use kv_table::{KvTableReader, RowDecodeContextExt};

/// An adapter over `txn_store`: Go `sctx.Txn()`: the store the statement's session reads and writes
/// through. Every statement runs over one -- a session's transaction, or a
/// test's fixture store.
///
/// # Panics
///
/// A statement context built without a store, which is a construction bug.
#[track_caller]
pub fn statement_store(ctx: &StmtContext) -> Box<dyn tidb_kv::storage::TableStorage> {
    ctx.txn_store()
        .expect("a statement runs over its session's transaction store")
}

/// [`statement_store`] borrowed, for a caller that only calls its `&self`
/// methods: the store is the session's (Go's `txn` pointer), not a copy of
/// its handle boxed for every call.
#[must_use]
pub fn statement_store_ref(ctx: &StmtContext) -> &dyn tidb_kv::storage::TableStorage {
    ctx.txn_store_ref()
        .expect("a statement runs over its session's transaction store")
}

/// Go `txn.MayFlush()` after a write executor's batch: the statement's
/// pipelined transaction flushes its MemDB when its thresholds say so.
///
/// # Errors
///
/// The flush's failure.
pub(crate) fn txn_may_flush(ctx: &StmtContext) -> Result<(), DriverError> {
    match ctx.txn_store_ref() {
        Some(store) => store.may_flush().map_err(DriverError::from),
        None => Ok(()),
    }
}

/// [`with_statement_store`] as a method of the table being written.
pub trait WithStatementStore {
    /// See [`with_statement_store`].
    fn with_statement_store<R>(
        &mut self,
        ctx: &StmtContext,
        f: impl FnOnce(&mut TableCommon, &mut dyn tidb_kv::storage::TableStorage) -> R,
    ) -> R;
}

impl WithStatementStore for TableCommon {
    #[track_caller]
    fn with_statement_store<R>(
        &mut self,
        ctx: &StmtContext,
        f: impl FnOnce(&mut TableCommon, &mut dyn tidb_kv::storage::TableStorage) -> R,
    ) -> R {
        with_statement_store(ctx, self, f)
    }
}

/// [`with_statement_store`] through the shared table: a row write reads
/// the table and writes the store, as Go's `table.Table` writes do, so the
/// catalog entry is not copied for it.
#[track_caller]
pub fn with_statement_store_ref<R>(
    ctx: &StmtContext,
    table: &TableCommon,
    f: impl FnOnce(&TableCommon, &mut dyn tidb_kv::storage::TableStorage) -> R,
) -> R {
    match ctx.txn_store() {
        Some(mut store) => f(table, &mut *store),
        None => panic!("a statement runs over its session's transaction store"),
    }
}

/// [`statement_store`] for a write: `f` gets the table and the statement's
/// store.
#[track_caller]
pub fn with_statement_store<R>(
    ctx: &StmtContext,
    table: &mut TableCommon,
    f: impl FnOnce(&mut TableCommon, &mut dyn tidb_kv::storage::TableStorage) -> R,
) -> R {
    match ctx.txn_store() {
        Some(mut store) => f(table, &mut *store),
        None => panic!("a statement runs over its session's transaction store"),
    }
}
use tidb_table::tables::{TableCommon, RowDecodeContext, TableCharset};
pub use limit::LimitExec;
pub use mem_quota::{SessionMemory, StatementMemory};
use tidb_vardef::OomAction;
pub use mem_table::MemTableSourceExec;
pub use mpp_query::MppQueryInfo;
pub use projection::ProjectionExec;
pub use selection::SelectionExec;
use tidb_sessionctx::{scanner_sql_mode, SessionPrivilegeCheck, LatestInfoSchema, LockedTables, RetryAutoIds, RowIdShardGenerator, StatementClass, StmtContext, StmtContextSessionState};
use tidb_stmtctx::{PlanSource, ProcessPlanInfo, StoredPlan};
use tidb_variable::session_vars::DdlReorgVars;
use tidb_variable::MdlRelatedTableRecorder;
use tidb_kv::keys_read::KeysReadBudget;
pub use table_dual::TableDualExec;
use tidb_kv::ReplicaReadType;
/// The level a statement warning carries -- Go's three `contextutil` levels,
/// re-exported so the session can read the one a `StmtContext` recorded
/// without depending on `tidb-distsql` directly.
use tidb_expr::builtin_registry::get_builtin_list;
use tidb_expr::infer_pushdown::{blacklist_name, blacklist_store_mask, ExprPushDownBlacklist};
use tidb_exprctx::CurrentTso;
use tidb_exprctx::BlockEncryptionMode;
use tidb_exprctx::EvalError;
use tidb_datatype::SessionTimeZone;
use tidb_mathutil::MysqlRng;
pub use view::{resolve_view_definition, view_column_list};

/// Explicit isolated spill authorities for executor tests.
#[cfg(test)]
mod tests_executor_internal_source;
#[cfg(test)]
mod tests_executor_part22_source;
#[cfg(test)]
mod tests_executor_suite_statements_source;
#[cfg(test)]
mod tests_set_show_stats_slow_query_source;
pub mod cluster_analyze_seam;
#[cfg(test)]
pub(crate) mod test_temp_storage {
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Arc;

    use tidb_spill_storage::{SpillEncryptionMethod, SpillStorage, SpillStorageSpec};

    /// A fresh scratch directory named after the test.
    pub(crate) fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("tidb_rust_exec_spill_test_{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch temp dir");
        dir
    }

    /// Opens one immutable authority over `path` for the test statement.
    pub(crate) fn storage(path: &Path) -> Arc<SpillStorage> {
        Arc::new(
            SpillStorage::open(SpillStorageSpec {
                path: path.to_owned(),
                quota_bytes: -1,
                encryption: SpillEncryptionMethod::Plaintext,
            })
            .expect("test spill storage"),
        )
    }
}

/// Session-owned reference counts over shared advisory-lock services.
use tidb_infoschema::tidb_decode_key::TidbDecodeKeySnapshot;

/// Go `ExecStmt.Exec` immediately after `buildExecutor` and before
/// `openExecutor`, once per statement: `checkMaxExecutionTimeExceeded`
/// rejects a statement whose deadline passed while it was planned, then
/// `breakpoint.Inject(a.Ctx, sessiontxn.BreakPointBeforeExecutorFirstRun)`.
pub(crate) fn notify_before_executor_first_run(ctx: &StmtContext) -> Result<(), DriverError> {
    if ctx.claim_before_executor_first_run() {
        select_lock::check_max_execution_time_exceeded(ctx)?;
        tidb_breakpoint::inject_stored_value(ctx.breakpoint_notify(), "beforeExecutorFirstRun");
    }
    Ok(())
}

pub mod brie;
pub mod brie_utils;

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
#[cfg(test)]
tidb_planner_init::link!();
