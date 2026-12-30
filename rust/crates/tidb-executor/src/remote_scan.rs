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

//! The statement's DistSQL context, built from the executor's statement
//! context (Go `session.GetDistSQLCtx`).

use tidb_distsql::remote_scan::PushdownStatementContext;
use tidb_distsql::{DistSQLContext, PagingConfig, SessionContext};

/// Go `DistSQLContext.EnablePaging`: the session's `tidb_enable_paging`.
pub(crate) fn statement_paging(ctx: &crate::StmtContext) -> bool {
    tidb_planner::stmt_ctx::PlannerStmtCtx::optimizer_cost_env(ctx).session.enable_paging
}

/// Go `SessionVars.GetDistSQLCtx()`: what `RequestBuilder.SetFromSessionVars`
/// reads.
pub(crate) fn dist_sql_context(ctx: &crate::StmtContext) -> DistSQLContext {
    let source = ctx.request_source();
    let policy = ctx.coprocessor_read_policy();
    let session = &tidb_planner::stmt_ctx::PlannerStmtCtx::optimizer_cost_env(ctx).session;
    DistSQLContext {
        warning_handler: ctx.cop_warning_sink(),
        in_restricted_sql: source.internal,
        request_source_type: source.source_type.clone(),
        explicit_request_source_type: source.explicit_source_type.clone(),
        session: SessionContext {
            connection_id: tidb_exprctx::Columns::connection_id(ctx).unwrap_or_default(),
            alias: ctx.ddl_session_alias().to_owned(),
        },
        replica_read: ctx.replica_read(),
        tiflash_replica_read: ctx.tiflash_replica_read(),
        tiflash_conf_vars: *ctx.tiflash_conf_vars(),
        weak_consistency: ctx.weak_consistency(),
        rc_check_ts: ctx.rc_check_ts(),
        not_fill_cache: ctx.not_fill_cache(),
        dist_sql_concurrency: ctx.dist_sql_scan_concurrency(),
        priority: get_kv_priority(ctx.statement_priority()),
        paging: PagingConfig {
            enabled: session.enable_paging,
            min_size: session.min_paging_size,
            max_size: session.max_paging_size,
            size_bytes: crate::table_reader::paging_size_bytes(ctx),
        },
        store_batch_size: ctx.store_batch_size(),
        resource_group_name: ctx.resource_group_name().to_owned(),
        load_based_replica_read_threshold_ns: policy.busy_threshold_ns,
        tikv_client_read_timeout_ms: policy.read_timeout_ms,
        max_execution_time_ms: ctx.max_execution_time_ms(),
        max_keys_read: ctx.keys_read().max(),
        query_cop_store_limiter: ctx.query_cop_store_limiter(),
        runaway_checker: ctx.runaway_checker(),
        original_sql: String::new(),
        enable_chunk_rpc: false,
        task_id: 0,
        allow_batch_task_data_merge: false,
        execute_batch_tasks_serially: false,
    }
}

/// The coprocessor seam of one statement, taken from its context.
#[must_use]
pub fn pushdown_statement_context(ctx: &crate::StmtContext) -> PushdownStatementContext {
    PushdownStatementContext {
        request: dist_sql_context(ctx),
        rpc_interceptor: ctx.rpc_interceptor(),
        kv_context: ctx.statement_kv_context(),
        memory: ctx.statement_memory(),
        cop_lite_worker: ctx.cop_lite_worker(),
        kv_vars: ctx.kv_vars().clone(),
        enabled_rate_limit_action: ctx.enabled_rate_limit_action(),
        time_zone: ctx.session_zone(),
        location: ctx.location(),
        push_down_flags: ctx.push_down_flags(),
        div_precision_increment: ctx.div_precision_increment(),
        keys_read: ctx.keys_read().clone(),
        dist_sql_stats: ctx.dist_sql_stats(),
        read_replica_scope: ctx.read_replica_scope(),
        is_staleness: ctx.is_staleness(),
        closest_read_threshold: ctx.coprocessor_read_policy().closest_read_threshold,
        mpp_query_info: ctx.mpp_query_info(),
        mpp_server_id: ctx.mpp_server_id(),
        tiflash_compute_dispatch_policy: ctx.tiflash_compute_dispatch_policy().into(),
        allow_tiflash_fallback: ctx.allow_tiflash_fallback(),
        tiflash_fine_grained_shuffle_batch_size: tiflash_fine_grained_shuffle_batch_size(ctx),
    }
}

/// Go `SessionVars.TiFlashFineGrainedShuffleBatchSize`.
pub(crate) fn tiflash_fine_grained_shuffle_batch_size(ctx: &crate::StmtContext) -> u64 {
    match tidb_exprctx::Columns::sysvar(ctx, None, tidb_vardef::tidb_vars::TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE) {
        Some(tidb_datatype::Datum::UInt(size)) => size,
        Some(tidb_datatype::Datum::Int(size)) => u64::try_from(size).unwrap_or_default(),
        _ => tidb_vardef::defaults::DEF_TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE as u64,
    }
}

/// Go `RequestBuilder.getKVPriority`: the AST priority enum projected onto
/// the `mysql.PriorityEnum` the DistSQL context carries. `Delayed` maps to
/// `NoPriority` only later, at the KV boundary, so the DistSQL context keeps
/// the spelling the statement used.
pub const fn get_kv_priority(priority: tidb_ast::StatementPriority) -> tidb_mysql::Priority {
    match priority {
        tidb_ast::StatementPriority::None => tidb_mysql::Priority::None,
        tidb_ast::StatementPriority::Low => tidb_mysql::Priority::Low,
        tidb_ast::StatementPriority::High => tidb_mysql::Priority::High,
        tidb_ast::StatementPriority::Delayed => tidb_mysql::Priority::Delayed,
    }
}

