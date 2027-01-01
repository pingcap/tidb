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

//! Go `cross_keyspace.go`: runs the statement of a task of another keyspace.

use std::sync::Arc;

use tidb_domain_core::domain::Domain;
use tidb_domain_core::sys_session::{with_analyze_stats_handle, DomainSysSession, OwnedStatsPool};
use tidb_dxf_storage::SessionContext;
use tidb_gocontext::Context;
use tidb_infoschema::cluster_catalog::TableWithDB;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_sqlexec::SqlExecError;
use tidb_stats::analyze_jobs::{AnalyzeJob, JobType};
use tidb_stats_handle_analyze::new_handle_without_cache;
use tidb_stats_handle_types::analyze_jobs::AnalyzeJobRecorder;
use tidb_stats_handle_util::with_snapshot_info_schema;
use tidb_syssession::{AdvancedSessionPool, SysSessionError};

use crate::proto::TaskMeta;
use crate::task_executor::{run_analyze, Sessions};

/// Go `dispatcherJobRecorder`: stores the dispatcher's process ID in the
/// analyze jobs, not the local one, because KILL can reach the dispatcher but
/// not this next-gen DXF service node.
struct DispatcherJobRecorder {
    inner: Arc<dyn AnalyzeJobRecorder>,
    proc_id: u64,
}

impl AnalyzeJobRecorder for DispatcherJobRecorder {
    fn insert_analyze_job(&self, job: &mut AnalyzeJob, instance: &str, _proc_id: u64) -> Result<(), String> {
        self.inner.insert_analyze_job(job, instance, self.proc_id)
    }

    fn start_analyze_job(&self, job: &AnalyzeJob) {
        self.inner.start_analyze_job(job);
    }

    fn update_analyze_job_progress(&self, job: &AnalyzeJob, row_count: i64) {
        self.inner.update_analyze_job_progress(job, row_count);
    }

    fn finish_analyze_job(&self, job: &AnalyzeJob, fail_reason: Option<&str>, analyze_type: JobType) {
        self.inner.finish_analyze_job(job, fail_reason, analyze_type);
    }
}

/// Go `runCrossKeyspace`.
///
/// # Errors
/// The table cannot be read from the task's keyspace, or its ANALYZE failed.
pub fn run_cross_keyspace(
    ctx: &Context,
    runtime: &dyn tidb_domain_sqlsvrapi::Runtime<dyn SessionContext>,
    sessions: Sessions,
    local_dom: &Arc<Domain>,
    meta: &TaskMeta,
) -> Result<(), SqlExecError> {
    const STMT_SESSION_POOL_SIZE: i64 = 1024;
    // Keep sessions configured for this statement out of the shared runtime
    // pool.
    let pool = Arc::new(AdvancedSessionPool::from_pool(
        STMT_SESSION_POOL_SIZE,
        runtime.sys_session_pool(),
        move |session| {
            (sessions.stats_session)(session)
                .ok_or_else(|| SysSessionError::new("the session of the runtime cannot run ANALYZE"))
        },
    ));
    let _close = ClosePool(&pool);
    let local_handle = local_dom.stats_handle().analyze_handle();
    let mut stats_handle = new_handle_without_cache(
        Arc::new(OwnedStatsPool(Arc::clone(&pool))),
        Arc::clone(&local_handle.lease),
    );
    stats_handle.analyze_job_recorder =
        Arc::new(DispatcherJobRecorder { inner: stats_handle.analyze_job_recorder, proc_id: meta.process_id });
    let stats_handle = Arc::new(stats_handle);

    let ctx = tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY);
    tidb_stats_handle_util::call_with_sctx(
        pool.as_ref(),
        |sctx| {
            let is = table_info_schema(runtime, sctx, meta.db_id, meta.table_id)?;
            // The session loads only system tables, so give it the schema of
            // the table. SnapshotTS stays 0, so the statement reads data as
            // ANALYZE on a TiDB node of the keyspace does.
            let _snapshot_info_schema = with_snapshot_info_schema(sctx, &is);
            let _restore = with_analyze_stats_handle(sctx, stats_handle);
            run_analyze(&ctx, sctx, local_dom, meta)
        },
        &[],
    )
}

/// Go `defer pool.Close()`.
struct ClosePool<'a>(&'a AdvancedSessionPool<dyn DomainSysSession>);

impl Drop for ClosePool<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Go `tableInfoSchema`.
fn table_info_schema(
    runtime: &dyn tidb_domain_sqlsvrapi::Runtime<dyn SessionContext>,
    sctx: &dyn DomainSysSession,
    db_id: i64,
    table_id: i64,
) -> Result<SessionExtendedInfoSchema, SqlExecError> {
    let store = runtime.store();
    let ts = store.current_version()?;
    let m = tidb_meta::transaction::new_reader(store.get_snapshot(ts));
    // `table` also fails if the database does not exist.
    let table = m.table(db_id, table_id)?;
    let db = m.database(db_id)?;
    let schema_version = m.get_schema_version()?;
    let (Some(db), Some(table)) = (db, table) else {
        return Err(format!("table {table_id} of database {db_id} doesn't exist").into());
    };
    Ok(sctx.build_info_schema_for_tables(schema_version, ts, vec![TableWithDB { db, table }])?)
}
