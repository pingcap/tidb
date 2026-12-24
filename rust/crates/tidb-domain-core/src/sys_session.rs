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

//! The internal sessions the domain's workers run SQL on: Go
//! `Domain.sysSessionPool`'s resources, which the session package creates
//! (`createSessionFunc`) and the domain only sees as `sessionctx.Context`.

use std::sync::Arc;

use tidb_datatype::Datum;

/// One pooled internal session, as the domain's workers use it: the stats
/// handle's session contexts plus Go `ExecuteInternal`.
pub trait DomainSysSession:
    tidb_stats_handle_util::StatsSessionContext
    + tidb_stats_handle_autoanalyze_exec::AutoAnalyzeSessionContext
    + tidb_ttl_ttlworker::SysSessionContext
{
    /// Go `GetSessionVars` fields captured by internal DDL job construction.
    fn ddl_statement_context(&self) -> Result<tidb_sessionctx::StmtContext, String>;

    /// Go `sessiontxn.NewTxn` (`pessimistic`: `EnterNewTxn` pessimistic), as
    /// `pkg/ddl/session.Session.Begin` / `BeginPessimistic` call it: the
    /// session's API, not a statement.
    ///
    /// `source` is the internal source type of the caller's context (Go
    /// `kv.WithInternalSourceType(ctx, source)`). Go activates the
    /// transaction on the first statement, whose `setRequestSource` has put
    /// that type on the session by then (`baseTxnContextProvider.ActivateTxn`
    /// reads `SessionVars.RequestSourceType`); this session's transaction
    /// starts here, so it takes the type first.
    fn new_txn(&self, source: &str, pessimistic: bool) -> Result<(), String>;

    /// Go `StmtCommit` + `CommitTxn` (`pkg/ddl/session.Session.Commit`).
    fn commit_txn(&self) -> Result<(), String>;

    /// Go `GetSessionVars().SnapshotTS = ts` and
    /// `GetSessionVars().SnapshotInfoschema = schema`.
    fn bind_snapshot(&self, ts: u64, schema: &tidb_infoschema::SessionExtendedInfoSchema) -> Result<(), String>;

    /// Go `GetSessionVars().EnableNonPreparedPlanCache = enabled`.
    fn set_enable_non_prepared_plan_cache(&self, enabled: bool);

    /// Go `GetSessionVars().CostModelVersion`.
    fn cost_model_version(&self) -> i64;

    /// Go `GetSessionVars().EnablePaging`.
    fn enable_paging(&self) -> bool;

    /// Go `ddlHandlerImpl.HandleDDLEvent`'s statistics writes for one schema
    /// change, in this session's transaction.
    fn handle_stats_ddl_event(
        &self,
        event: &tidb_ddl_notifier::SchemaChangeEvent,
    ) -> Result<(), String>;

    /// Go master `pkg/mvservice`'s view of this session.
    fn mv_service_session(&self) -> &dyn tidb_mvservice::MVServiceSessionContext;

    /// The session package's own view of this session, which only it
    /// downcasts.
    fn as_any(&self) -> &dyn std::any::Any;

    /// The session as `pkg/dxf/framework/storage` reaches it through
    /// `sessionctx.Context`: Go's `dxfSessionPool` holds the same sessions
    /// the factory makes.
    fn into_dxf_session(self: Arc<Self>) -> Arc<dyn tidb_dxf_storage::SessionContext>;
}

/// Go `sqlexec.ExecSQL(kv.WithInternalSourceType(ctx, source),
/// sctx.GetSQLExecutor(), sql, args...)`: an internal query's rows, drained.
pub fn exec_sql<S: tidb_syssession::SessionContext + ?Sized>(
    sctx: &S,
    source: &str,
    sql: &str,
    arguments: &[tidb_sqlescape::SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, String> {
    let context = tikv_client::util::with_internal_source_type(
        &tikv_client::trace::TraceContext::new(),
        source,
    );
    tidb_sqlexec::exec_sql(&context, sctx.sql_executor().as_ref(), sql, arguments)
        .map_err(|error| error.to_string())
}

/// Go `Domain.AdvancedSysSessionPool()`.
pub type DomainSysSessionPool = tidb_syssession::AdvancedSessionPool<dyn DomainSysSession>;

/// Go `Domain.dxfSessionPool`: the distributed execution framework's own
/// internal sessions.
pub type DxfSessionPool = tidb_syssession::AdvancedSessionPool<dyn tidb_dxf_storage::SessionContext>;

/// A statistics session's failure as its MySQL error: a statement's own, or
/// an unknown error naming any other failure.
pub fn stats_session_sql_error(
    error: tidb_sqlexec::SqlExecError,
) -> tidb_store_driver_error::sql_query_error::SqlQueryError {
    match error.downcast::<tidb_store_driver_error::sql_query_error::SqlQueryError>() {
        Ok(error) => *error,
        Err(error) => tidb_store_driver_error::sql_query_error::SqlQueryError::unknown(error.to_string()),
    }
}

/// [`StatsPool`] owning its pool, for work that outlives a borrow of the
/// domain (the init-stats range workers' threads).
pub struct OwnedStatsPool(pub std::sync::Arc<DomainSysSessionPool>);

impl tidb_stats_handle_storage::stats_read_writer::StatsSessionPool for OwnedStatsPool {
    fn call_with_sctx(
        &self,
        f: &mut dyn FnMut(&dyn tidb_stats_handle_util::StatsSessionContext) -> Result<(), tidb_sqlexec::SqlExecError>,
        flags: &[i32],
    ) -> Result<(), tidb_store_driver_error::sql_query_error::SqlQueryError> {
        StatsPool {
            session_pool: Some(&self.0),
        }
        .call_with_sctx(f, flags)
    }
}

/// Go `statsHandle.SPool()` for the statistics handle's saves: the domain's
/// system sessions (`None` once the domain is closed).
pub struct StatsPool<'a> {
    /// The domain's system sessions; `None` once the domain is closed.
    pub session_pool: Option<&'a std::sync::Arc<DomainSysSessionPool>>,
}

impl tidb_stats_handle_storage::stats_read_writer::StatsSessionPool for StatsPool<'_> {
    fn call_with_sctx(
        &self,
        f: &mut dyn FnMut(&dyn tidb_stats_handle_util::StatsSessionContext) -> Result<(), tidb_sqlexec::SqlExecError>,
        flags: &[i32],
    ) -> Result<(), tidb_store_driver_error::sql_query_error::SqlQueryError> {
        let pool = self.session_pool.ok_or_else(|| {
            tidb_store_driver_error::sql_query_error::SqlQueryError::unknown("the node's domain is closed")
        })?;
        tidb_stats_handle_util::call_with_sctx(pool.as_ref(), |sctx| f(sctx), flags)
            .map_err(stats_session_sql_error)
    }
}

/// A statistics session error carrying `message`.
pub fn stats_session_error(message: impl Into<String>) -> tidb_sqlexec::SqlExecError {
    Box::new(std::io::Error::other(message.into()))
}

/// Go `Domain.SysProcTracker`'s track and untrack hooks over `processes`.
pub fn system_process_trackers(
    processes: tidb_sessmgr::ProcessRegistry,
) -> (tidb_sqlexec::TrackSysProc, tidb_sqlexec::UnTrackSysProc) {
    let tracking = processes.clone();
    let track: tidb_sqlexec::TrackSysProc = Arc::new(move |id, process| {
        let process = (&*process as &dyn std::any::Any)
            .downcast_ref::<tidb_sessmgr::SystemProcess>()
            .ok_or_else(|| stats_session_error("invalid system process owner"))?;
        tracking
            .track_system_process(id, process.clone())
            .map_err(stats_session_error)
    });
    let untrack: tidb_sqlexec::UnTrackSysProc =
        Arc::new(move |id| processes.untrack_system_process(id));
    (track, untrack)
}
