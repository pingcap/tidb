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

//! Go `pkg/ddl/sanity_check.go`: what a test build checks of every DDL job
//! that reaches the history.

use std::collections::HashSet;

use tidb_ast::{AdminStmt, DdlStmt, Stmt};
use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_ddl_build::session_context::DdlSessionContext;
use tidb_ddl_build::session_pool::DdlSessionPool;
use tidb_ddl_logutil::ddl_logger;
use tidb_logutil::zap_error;
use tidb_model::{ActionType, Job, JobState};

use crate::cluster_ddl::action_spec::action_gc;
use crate::cluster_ddl::job_need_gc;
use crate::ddl_delete_range::{finished_args, finished_drop_index_args, for_each_sub_job};

/// Go `executor.checkDeleteRangeCnt`.
fn check_delete_range_cnt(sess_pool: &dyn DdlSessionPool, job: &mut Job) {
    // For mock session, we don't support executing SQLs: here such a pool
    // opens no SQL session.
    let Ok(sctx) = sess_pool.open_sql_session() else {
        return;
    };
    let actual_cnt = match query_delete_range_cnt(&sctx, job.id) {
        Ok(cnt) => cnt,
        Err(error) => {
            ddl_logger().error("query delete range count failed", &[zap_error(&error)]);
            panic!("{error}");
        }
    };
    let expected_cnt = match expected_delete_range_cnt(&mut DelRangeCntCtx::default(), job) {
        Ok(cnt) => cnt,
        Err(error) => {
            let error = error.to_sql_error();
            ddl_logger().error("decode job's delete range count failed", &[zap_error(&error)]);
            panic!("{error}");
        }
    };
    assert!(
        actual_cnt == expected_cnt,
        "expect delete range count {expected_cnt}, actual count {actual_cnt} for job type '{}'",
        job.type_
    );
}

/// Go `queryDeleteRangeCnt`.
fn query_delete_range_cnt(sctx: &tidb_ddl_session::DdlSession, job_id: i64) -> Result<usize, tidb_terror::MysqlError> {
    let ctx = tikv_client::util::with_internal_source_type(
        &tikv_client::trace::TraceContext::new(),
        tidb_kv::INTERNAL_TXN_DDL,
    );
    let query = "select sum(cnt) from
	(select count(1) cnt from mysql.gc_delete_range where job_id = %? union all
	select count(1) cnt from mysql.gc_delete_range_done where job_id = %?) as gdr;";
    let job_id = tidb_sqlescape::SqlArg::Signed(job_id);
    let rows = tidb_sqlexec::exec_sql(&ctx, sctx.session().get_sql_executor(), query, &[job_id.clone(), job_id])
        .map_err(|error| tidb_terror::MysqlError::of_cause(&*error))?;
    let cnt = rows.first().and_then(|row| row[0].to_i64().ok()).map_or(0, |cnt| cnt.value);
    Ok(usize::try_from(cnt).unwrap_or_default())
}

/// Go `expectedDeleteRangeCnt`.
pub(crate) fn expected_delete_range_cnt(ctx: &mut DelRangeCntCtx, job: &mut Job) -> Result<usize, DdlPlanError> {
    // A cancelled cutover can still retire an unused replacement log.
    if job.is_cancelled() && job.type_ != ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER {
        return Ok(0);
    }
    match action_gc(job.type_) {
        Some(gc) => (gc.expected_del_range_cnt)(ctx, job),
        None => Ok(0),
    }
}

/// Go `expectedDropSchemaDelRangeCnt`.
pub(crate) fn expected_drop_schema_del_range_cnt(_: &mut DelRangeCntCtx, job: &mut Job) -> Result<usize, DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_drop_schema_args)?;
    let cnt = args.read().all_dropped_table_ids.get().len();
    Ok(cnt)
}

/// Go `expectedDropTableDelRangeCnt`.
pub(crate) fn expected_drop_table_del_range_cnt(_: &mut DelRangeCntCtx, job: &mut Job) -> Result<usize, DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_drop_table_args)?;
    let cnt = args.read().old_partition_ids.len();
    Ok(cnt + 1)
}

/// Go `expectedCreateMaterializedViewDelRangeCnt`.
pub(crate) fn expected_create_materialized_view_del_range_cnt(
    _: &mut DelRangeCntCtx,
    job: &mut Job,
) -> Result<usize, DdlPlanError> {
    Ok(usize::from(job.is_rollback_done() && job.table_id != 0))
}

/// Go `expectedMViewCutoverDelRangeCnt`.
pub(crate) fn expected_mview_cutover_del_range_cnt(
    _: &mut DelRangeCntCtx,
    job: &mut Job,
) -> Result<usize, DdlPlanError> {
    let args = finished_args(job, tidb_model::get_refresh_materialized_view_complete_out_of_place_cutover_args)?;
    let args = args.read();
    Ok(if job.is_cancelled() {
        usize::from(args.new_mlog_id != 0)
    } else {
        1 + usize::from(args.old_mlog_id != 0)
    })
}

/// Go `expectedTruncateTableDelRangeCnt`.
pub(crate) fn expected_truncate_table_del_range_cnt(
    ctx: &mut DelRangeCntCtx,
    job: &mut Job,
) -> Result<usize, DdlPlanError> {
    Ok(expected_truncate_table_partition_del_range_cnt(ctx, job)? + 1)
}

/// Go `expectedTruncateTablePartitionDelRangeCnt`.
pub(crate) fn expected_truncate_table_partition_del_range_cnt(
    _: &mut DelRangeCntCtx,
    job: &mut Job,
) -> Result<usize, DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_truncate_table_args)?;
    let cnt = args.read().old_partition_ids.get().len();
    Ok(cnt)
}

/// Go `expectedTablePartitionDelRangeCnt`.
pub(crate) fn expected_table_partition_del_range_cnt(
    _: &mut DelRangeCntCtx,
    job: &mut Job,
) -> Result<usize, DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_table_partition_args)?;
    let args = args.read();
    Ok(args.old_physical_table_ids.get().len() + args.old_global_indexes.get().len())
}

/// Go `expectedAddIndexDelRangeCnt`.
pub(crate) fn expected_add_index_del_range_cnt(_: &mut DelRangeCntCtx, job: &mut Job) -> Result<usize, DdlPlanError> {
    let args = match finished_args(job, tidb_model::get_finished_modify_index_args) {
        Ok(args) => args,
        // There are nothing need to be added to delete-range table.
        Err(_) if tidb_model::get_modify_index_args(job).is_ok() => return Ok(0),
        Err(error) => return Err(error),
    };
    let args = args.read();
    let mut ret = 0;
    for arg in args.index_args.iter_deref() {
        // The temporary index's range; a global index only has one.
        let mut num = if arg.read().is_global { 1 } else { args.partition_ids.len().max(1) };
        if job.state == JobState::ROLLBACK_DONE {
            // The original index's.
            num *= 2;
        }
        ret += num;
    }
    Ok(ret)
}

/// Go `expectedDropIndexDelRangeCnt`.
pub(crate) fn expected_drop_index_del_range_cnt(_: &mut DelRangeCntCtx, job: &mut Job) -> Result<usize, DdlPlanError> {
    let (args, index_arg) = finished_drop_index_args(job)?;
    // A columnar index stores no key ranges in gc_delete_range.
    if index_arg.read().is_columnar {
        return Ok(0);
    }
    let cnt = args.read().partition_ids.len();
    Ok(cnt.max(1))
}

/// Go `expectedDropColumnDelRangeCnt`.
pub(crate) fn expected_drop_column_del_range_cnt(_: &mut DelRangeCntCtx, job: &mut Job) -> Result<usize, DdlPlanError> {
    let args = finished_args(job, tidb_model::get_table_column_args)?;
    let args = args.read();
    Ok(args.partition_ids.len().max(1) * args.index_ids.len())
}

/// Go `expectedModifyColumnDelRangeCnt`.
pub(crate) fn expected_modify_column_del_range_cnt(
    ctx: &mut DelRangeCntCtx,
    job: &mut Job,
) -> Result<usize, DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_modify_column_args)?;
    let args = args.read();
    Ok(args.partition_ids.len().max(1) * ctx.deduplicate_idx_cnt(&args.index_ids))
}

/// Go `expectedMultiSchemaDelRangeCnt`.
pub(crate) fn expected_multi_schema_del_range_cnt(
    ctx: &mut DelRangeCntCtx,
    job: &mut Job,
) -> Result<usize, DdlPlanError> {
    let mut total_expected_cnt = 0;
    for_each_sub_job(job, |mut p| {
        let nothing_dropped = p
            .warning
            .as_ref()
            .is_some_and(|warning| tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.equal(Some(&*warning.read())));
        if p.is_cancelled() || !nothing_dropped {
            total_expected_cnt += expected_delete_range_cnt(ctx, &mut p)?;
        }
        Ok::<_, DdlPlanError>(())
    })?;
    Ok(total_expected_cnt)
}

/// Go `delRangeCntCtx`.
#[derive(Default)]
pub(crate) struct DelRangeCntCtx {
    idx_ids: HashSet<i64>,
}

impl DelRangeCntCtx {
    /// Go `deduplicateIdxCnt`.
    fn deduplicate_idx_cnt(&mut self, index_ids: &[i64]) -> usize {
        index_ids.iter().filter(|id| self.idx_ids.insert(**id)).count()
    }
}

/// Go `executor.checkHistoryJobInTest`: some sanity checks that something is
/// correct after a DDL completes, only in the test environment, so they panic
/// directly.
pub(crate) fn check_history_job_in_test(
    ctx: &dyn DdlSessionContext,
    sess_pool: &dyn DdlSessionPool,
    history_job: &Job,
) {
    if !tidb_intest::in_test() {
        return;
    }

    // Check delete range.
    let mut job = history_job.clone();
    if job_need_gc(&mut job) {
        check_delete_range_cnt(sess_pool, &mut job);
    }

    // Check binlog.
    let finished_ts = job.binlog_info.as_ref().map_or(0, |info| info.read().finished_ts);
    assert!(finished_ts != 0, "job ID {}, BinlogInfo.FinishedTS is 0", job.id);

    // Check DDL query.
    let query = job.query.to_string();
    match job.type_ {
        ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS
        | ActionType::ACTION_UNLOCK_TABLE
        | ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL => {
            assert!(query.is_empty(), "job ID {}, type {}, query {query}", job.id, job.type_);
            return;
        }
        // The test explicitly set the query to skip the check.
        _ if query == "skip" => return,
        _ => {}
    }
    // `ParseSQL` names no charset: the scanner's own encodings stay.
    let config = tidb_parser::ParserConfig {
        charset_client: tidb_parser::ParserConfig::default().charset_client,
        charset_connection: tidb_parser::ParserConfig::default().charset_connection,
        ..ctx.build_parser_config()
    };
    let stmt = tidb_parser::parse_multi_with_sql_mode_and_config(&query, ctx.sql_mode(), config)
        .unwrap_or_else(|error| {
            let error = error.compatibility_message(&query);
            panic!("job ID {}, parse ddl job failed, query {query}, err {error}", job.id)
        });
    assert!(
        (stmt.len() == 1 || job.type_ == ActionType::ACTION_CREATE_TABLES)
            && stmt.iter().all(|st| check_history_job_stmt_type(job.type_, st)),
        "job ID {}, parse ddl job failed, query {query}",
        job.id
    );
}

/// Go `checkHistoryJobStmtType`.
fn check_history_job_stmt_type(job_type: ActionType, st: &Stmt) -> bool {
    if matches!(
        job_type,
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW | ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER
    ) {
        return matches!(st, Stmt::Admin(st) if matches!(&**st, AdminStmt::RefreshMaterializedView(_)));
    }
    let Stmt::Ddl(ddl) = st else { return false };
    let ddl = &**ddl;
    match job_type {
        ActionType::ACTION_CREATE_PLACEMENT_POLICY => matches!(ddl, DdlStmt::CreatePlacementPolicy(_)),
        ActionType::ACTION_CREATE_TABLE => matches!(ddl, DdlStmt::CreateTable(_)),
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW => matches!(ddl, DdlStmt::CreateMaterializedView(_)),
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG => matches!(ddl, DdlStmt::CreateMaterializedViewLog(_)),
        ActionType::ACTION_DROP_MATERIALIZED_VIEW => matches!(ddl, DdlStmt::DropMaterializedView(_)),
        ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG => matches!(ddl, DdlStmt::DropMaterializedViewLog(_)),
        ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => matches!(ddl, DdlStmt::DropTable(_)),
        ActionType::ACTION_CREATE_SCHEMA => matches!(ddl, DdlStmt::CreateDatabase { .. }),
        ActionType::ACTION_CREATE_TABLES => {
            matches!(ddl, DdlStmt::CreateTable(_) | DdlStmt::CreateSequence(_) | DdlStmt::CreateView(_))
        }
        _ => true,
    }
}
