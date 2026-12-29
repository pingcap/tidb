// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/index_cop.go`: the coprocessor scan that feeds an index
//! backfill, with `backfilling_txn_executor.go`'s contexts for it
//! (`NewReorgCopContext`, `newReorgDistSQLCtxWithReorgMeta`).

use std::sync::atomic::{AtomicBool, AtomicU32};
use std::sync::Arc;

use prost::Message as _;
use tidb_chunk::chunk::Chunk;
use tidb_ddl_build::session_pool::{session_error, ReorgSessionVars};
use tidb_ddl_copr::{new_cop_context, CopContext, CopContextBase, ExprContext};
use tidb_ddl_session::DdlSession;
use tidb_distsql::select_response::{select_response_error, SelectResponseIter};
use tidb_distsql::select_result_stats::DistSqlStats;
use tidb_distsql::{DistSQLContext, PagingConfig, QueryResultContext, RequestBuilder, RequestEnvelope, SelectInput};
use tidb_errctx::{ErrGroup, Level, LevelMap};
use tidb_execdetails::runtime_stats::RuntimeStatsColl;
use tidb_expr::expr_to_pb::{expressions_to_pb_list, PbConverter};
use tidb_expr::expression::Expression;
use tidb_exprctx::{Columns, ErrorLevel};
use tidb_kv::{CancelHandle, Client, Key, KeyRange, StatementKvContext};
use tidb_model::{ActionType, GoShared, IndexInfo, TableInfo};
use tidb_proto::tipb;
use tidb_tblctx::StaticMutateContext;
use tidb_terror::MysqlError;

/// Go `tableScanCopID`.
pub(crate) const TABLE_SCAN_COP_ID: i64 = 1;

/// Go `wrapInBeginRollback`: `f` at the start timestamp of a transaction
/// `se` opens for it and rolls back whichever way `f` ends.
pub(crate) fn wrap_in_begin_rollback<T>(
    se: &DdlSession,
    f: impl FnOnce(u64) -> Result<T, MysqlError>,
) -> Result<T, MysqlError> {
    struct Rollback<'a>(&'a DdlSession);
    impl Drop for Rollback<'_> {
        fn drop(&mut self) {
            self.0.rollback();
        }
    }
    se.begin(&tidb_sqlexec::BackgroundContext).map_err(session_error)?;
    let _rollback = Rollback(se);
    let mut start_ts = match se.txn().map_err(session_error)? {
        Some(txn) => txn.start_ts(),
        None => return Err(MysqlError::unknown("the session has no transaction")),
    };
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/wrapInBeginRollbackStartTS", &mut start_ts);
    let result = f(start_ts);
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/wrapInBeginRollbackAfterFn", &mut ());
    result
}

/// Go `NewReorgCopContext`: `vars` are what Go reads of `reorgMeta`, and
/// `blacklist` is `expression.DefaultExprPushDownBlacklist`.
///
/// # Errors
/// An index's columns, or the expressions they depend on, do not build.
pub fn new_reorg_cop_context(
    vars: &ReorgSessionVars,
    blacklist: Arc<std::collections::HashMap<String, u32>>,
    table_info: GoShared<TableInfo>,
    all_index_info: Vec<GoShared<IndexInfo>>,
    request_source: String,
) -> Result<CopContext, MysqlError> {
    let eval = StaticMutateContext::for_reorg_meta(vars.sql_mode, vars.time_zone.clone())
        .with_expr_pushdown_blacklist(blacklist);
    let division_by_zero = match eval.division_by_zero_level() {
        ErrorLevel::Error => Level::Error,
        ErrorLevel::Warn => Level::Warn,
        ErrorLevel::Ignore => Level::Ignore,
    };
    let push_down_flags = tidb_sessionctx::statement_pushdown::push_down_flags_with_type_flags_and_err_levels(
        eval.type_flags(),
        LevelMap::strict().with_level(ErrGroup::DividedByZero, division_by_zero),
    );
    new_cop_context(Arc::new(ExprContext::new(Arc::new(eval))), push_down_flags, table_info, all_index_info, request_source)
        .map_err(|error| cop_context_error(&error))
}

/// A cop context's own errors have no TiDB code; an expression's keeps its own.
pub fn cop_context_error(error: &tidb_ddl_copr::Error) -> MysqlError {
    match error {
        tidb_ddl_copr::Error::Expression(error) => error.to_mysql_error(),
        _ => MysqlError::unknown(error.to_string()),
    }
}

/// Go `copCtx.GetCondition()`.
pub(crate) fn get_condition(cop_ctx: &CopContext) -> Result<Option<Expression>, MysqlError> {
    cop_ctx.condition().map_err(|error| cop_context_error(&error))
}

/// The parts of Go's `distsqlctx.DistSQLContext` a reorganization's scan
/// sets. One is made per scan task, since the scan reads its row counts from
/// `runtime_stats_coll`.
pub(crate) struct ReorgDistSqlContext {
    client: Arc<dyn Client>,
    request: DistSQLContext,
    /// Go `RuntimeStatsColl`.
    pub(crate) runtime_stats_coll: Arc<RuntimeStatsColl>,
}

/// Go `newReorgDistSQLCtxWithReorgMeta`, whose location and error levels the
/// cop context's expression context carries.
pub(crate) fn new_reorg_dist_sql_ctx(client: Arc<dyn Client>, resource_group_name: String) -> ReorgDistSqlContext {
    ReorgDistSqlContext {
        client,
        request: DistSQLContext {
            // Reorg scans are single-pass bulk reads over the whole range:
            // the blocks they touch are never re-read by the reorg, so caching
            // them only evicts what concurrent foreground traffic relies on.
            not_fill_cache: true,
            enable_chunk_rpc: true,
            resource_group_name,
            // Go leaves these at their zero values.
            dist_sql_concurrency: 0,
            paging: PagingConfig { enabled: false, min_size: 0, max_size: 0, size_bytes: 0 },
            ..DistSQLContext::default()
        },
        runtime_stats_coll: Arc::new(RuntimeStatsColl::new(None)),
    }
}

/// Go `buildTableScan`: the rows of `[start, end)` at `start_ts`, and whether
/// TiKV evaluates `select_expr`. The requests end with `cancel`, and the bytes
/// they receive are counted in `exec_details`.
pub(crate) fn build_table_scan(
    base: &CopContextBase,
    dist_sql_ctx: &ReorgDistSqlContext,
    cancel: Arc<CancelHandle>,
    exec_details: Arc<tikv_client::util::ExecDetails>,
    start_ts: u64,
    (start, end): (&[u8], &[u8]),
    select_expr: Option<&Expression>,
) -> Result<(SelectResponseIter, bool), MysqlError> {
    let (mut dag, condition_pushed) = build_dag_pb(
        base,
        base.table_info.read().id,
        dist_sql_ctx.request.enable_chunk_rpc,
        select_expr,
    )?;
    dag.collect_execution_summaries = Some(true);
    let request_context = &dist_sql_ctx.request;
    let mut builder = RequestBuilder::new();
    builder
        .set_dag_request(RequestEnvelope::from(&dag), dag.encode_to_vec())
        .set_start_ts(start_ts)
        .set_non_partitioned_key_ranges(vec![KeyRange::new(Key::from_bytes(start.to_vec()), Key::from_bytes(end.to_vec()))])
        .set_keep_order(true)
        .set_from_session_vars(request_context, None)
        .set_concurrency(1);
    if select_expr.is_some() || !base.projection_pb_exprs.is_empty() {
        // DDL will not push down to TiFlash currently, so we can just specify
        // `kv.TiKV` here to make it clearer.
        builder.set_store_type(tidb_kv::StoreType::TiKv);
    }
    builder.set_request_source(tidb_kv::RequestSource {
        internal: true,
        source_type: crate::job_ctx::get_ddl_request_source(ActionType::ACTION_ADD_INDEX).into(),
        explicit_source_type: tikv_client::util::EXPLICIT_TYPE_DDL.to_owned(),
    });
    let request = builder
        .build_transport_request(cancel)
        .map_err(|error| MysqlError::unknown(format!("{error:?}")))?
        .with_variables(Arc::new(tikv_client::Variables::new(Arc::new(AtomicU32::new(0)))))
        .with_cop_lite_worker(Arc::new(AtomicBool::new(false)))
        .with_session_mem_tracker(
            tidb_memory::Tracker::new(tidb_memory::LABEL_FOR_SESSION, -1),
            tidb_vardef::defaults::DEF_TIDB_ENABLE_RATE_LIMIT_ACTION,
        )
        .with_kv_context(StatementKvContext { exec_details: Some(exec_details), ..StatementKvContext::default() });
    // The plan ID of the table scan is always `TABLE_SCAN_COP_ID`, so its
    // execution summary says how many rows have been scanned. The DAG is
    // TableScan -> Executor1 -> ... -> ExecutorN, numbered in that order.
    let cop_plan_ids: Arc<[isize]> =
        (0..dag.executors.len()).map(|offset| TABLE_SCAN_COP_ID as isize + offset as isize).collect();
    let root_plan_id = *cop_plan_ids.last().expect("a table scan");
    let result = tidb_distsql::select_with_runtime_stats_over_client(
        dist_sql_ctx.client.as_ref(),
        &request,
        SelectInput { in_restricted_sql: request_context.in_restricted_sql, ..SelectInput::default() },
        QueryResultContext::new(base.field_types.clone(), request_context.warning_handler.clone())
            .with_time_zone(base.expr_context.eval_ctx().session_zone().clone()),
        cop_plan_ids,
        root_plan_id,
    )
    .map_err(|error| MysqlError::unknown(error.to_string()))?;
    let stats = DistSqlStats {
        resource_group_name: request_context.resource_group_name.as_str().into(),
        ..DistSqlStats::new(Arc::clone(&dist_sql_ctx.runtime_stats_coll))
    };
    Ok((result.into_select_iter(Vec::new()).with_dist_sql_stats(Some(Arc::new(stats))), condition_pushed))
}

/// Go `fetchTableScanResult`: the scan's next rows into `chk`, with their
/// virtual generated columns; answers whether the scan is done.
///
/// # Errors
/// The scan's, or a generated column's evaluation's.
pub fn fetch_table_scan_result(
    base: &CopContextBase,
    result: &mut SelectResponseIter,
    chk: &mut Chunk,
) -> Result<bool, MysqlError> {
    let required_rows = chk.required_rows();
    result
        .fill_chunk_with_required_rows(required_rows, chk)
        .map_err(|error| select_response_error(error).to_mysql_error())?;
    if chk.num_rows() == 0 {
        return Ok(true);
    }
    tidb_table::generated_column::fill_virtual_column_value(
        &base.virtual_columns_field_types,
        &base.virtual_columns_output_offsets,
        &base.expr_column_infos,
        |offset| base.column_infos[offset].as_ref().expect("a virtual column is a table column"),
        base.expr_context.eval_ctx(),
        chk,
    )
    .map_err(tidb_table::column::CastError::to_mysql_error)?;
    Ok(false)
}

/// Go `buildDAGPB`: the table scan of `physical_id` with the condition and
/// the projection TiKV evaluates, and whether it evaluates the condition.
///
/// # Errors
/// A column's default does not encode.
pub fn build_dag_pb(
    base: &CopContextBase,
    physical_id: i64,
    enable_chunk_rpc: bool,
    select_expr: Option<&Expression>,
) -> Result<(tipb::DagRequest, bool), MysqlError> {
    let (time_zone_name, time_zone_offset) = base.expr_context.eval_ctx().session_zone().dag_zone();
    let mut dag = tipb::DagRequest {
        time_zone_name: Some(time_zone_name),
        time_zone_offset: Some(time_zone_offset),
        flags: Some(base.push_down_flags),
        output_offsets: (0..base.field_types.len() as u32).collect(),
        executors: vec![construct_table_scan_pb(base, physical_id)?],
        ..tipb::DagRequest::default()
    };
    let condition_pushed = try_push_down_selection(base, &mut dag, select_expr);
    if !base.projection_pb_exprs.is_empty() {
        let child = dag.executors.last().cloned().map(Box::new);
        dag.executors.push(tipb::Executor {
            tp: Some(tipb::ExecType::TypeProjection as i32),
            projection: Some(Box::new(tipb::Projection {
                exprs: base.projection_pb_exprs.clone(),
                child,
                ..tipb::Projection::default()
            })),
            ..tipb::Executor::default()
        });
    }
    tidb_distsql::set_encode_type(enable_chunk_rpc, &mut dag);
    Ok((dag, condition_pushed))
}

/// Go `constructTableScanPB`.
///
/// # Errors
/// A column's default does not encode.
pub fn construct_table_scan_pb(base: &CopContextBase, physical_id: i64) -> Result<tipb::Executor, MysqlError> {
    let table = base.table_info.read();
    let columns = &base.scan_column_infos;
    let mut scan = tidb_table::tables::scan_from_infos::build_table_scan_from_infos(&table, columns, false);
    scan.table_id = Some(physical_id);
    tidb_table::tables::scan_from_infos::set_pb_columns_default_value(
        base.expr_context.eval_ctx(),
        &mut scan.columns,
        columns,
        table.name.original(),
    )?;
    Ok(tipb::Executor {
        tp: Some(tipb::ExecType::TypeTableScan as i32),
        tbl_scan: Some(scan),
        ..tipb::Executor::default()
    })
}

/// Go `TryPushDownSelection`: appends a selection to a table scan DAG if TiKV
/// can evaluate the entire index condition.
pub fn try_push_down_selection(
    base: &CopContextBase,
    dag: &mut tipb::DagRequest,
    expr: Option<&Expression>,
) -> bool {
    let Some(expr) = expr else { return false };
    if tidb_expr::expr_util::contain_virtual_column(std::slice::from_ref(expr)) {
        return false;
    }
    let expr_ctx = &base.expr_context;
    let subject = || {
        [
            tidb_log::Field::new("table", tidb_log::Value::Str(base.table_info.read().name.original().to_owned())),
            tidb_log::Field::new(
                "expr",
                tidb_log::Value::Str(
                    tidb_expr::scalar_function::string_with_ctx(expr, expr_ctx.eval_ctx()).unwrap_or_default(),
                ),
            ),
        ]
    };
    // PB conversion uses the global collation mode, which can differ from the
    // reorg task's captured mode.
    let (use_new_collate, global_mode) =
        (expr_ctx.new_collation_enabled(), tidb_datatype::new_collation_enabled());
    if use_new_collate != global_mode {
        let [table, text] = subject();
        tidb_logutil::bg_logger().info(
            "skip pushing down the selection expression for index condition due to collation mode mismatch",
            &[
                table,
                text,
                tidb_log::Field::new("useNewCollate", tidb_log::Value::Bool(use_new_collate)),
                tidb_log::Field::new("globalUseNewCollate", tidb_log::Value::Bool(global_mode)),
            ],
        );
        return false;
    }
    match construct_selection_pb(expr_ctx, expr, &dag.executors[0]) {
        Ok(selection) => {
            dag.executors.push(selection);
            true
        }
        Err(error) => {
            let [table, text] = subject();
            tidb_logutil::bg_logger().info(
                "fail to push down the selection expression for index condition",
                &[table, text, tidb_logutil::zap_error(error)],
            );
            false
        }
    }
}

/// Go `constructSelectionPB`.
fn construct_selection_pb(
    ctx: &ExprContext,
    expr: &Expression,
    child: &tipb::Executor,
) -> Result<tipb::Executor, MysqlError> {
    let eval_ctx = ctx.eval_ctx();
    // DDL will not push down to TiFlash currently, so we can just specify
    // `kv.TiKV` here.
    let (pushed, _) = tidb_expr::infer_pushdown::push_down_exprs(
        vec![expr.clone()],
        tidb_kv::store_type::StoreType::TiKv,
        eval_ctx.expr_pushdown_blacklist(),
    );
    if pushed.is_empty() {
        return Err(MysqlError::unknown("cannot push down the selection expression"));
    }
    let zone = eval_ctx.time_zone();
    let conditions = expressions_to_pb_list(&PbConverter::new(eval_ctx, false, &zone), &pushed)
        .map_err(|error| MysqlError::from_terror(&error))?;
    Ok(tipb::Executor {
        tp: Some(tipb::ExecType::TypeSelection as i32),
        selection: Some(Box::new(tipb::Selection {
            conditions,
            child: Some(Box::new(child.clone())),
            ..tipb::Selection::default()
        })),
        ..tipb::Executor::default()
    })
}
