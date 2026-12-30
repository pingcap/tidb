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

    /// Go `infoschema.BuildForTables(sctx.GetLatestInfoSchema(),
    /// schemaVersion, ts, tables...)`: the schema of only `tables`, which the
    /// session's keyspace has at `ts`.
    fn build_info_schema_for_tables(
        &self,
        schema_version: i64,
        ts: u64,
        tables: Vec<tidb_infoschema::cluster_catalog::TableWithDB>,
    ) -> Result<tidb_infoschema::SessionExtendedInfoSchema, String>;

    /// Go `GetSessionVars().SnapshotInfoschema = schema` while `SnapshotTS`
    /// is 0: the statements plan with `schema` and read the current data.
    fn set_snapshot_info_schema(&self, schema: Option<&tidb_infoschema::SessionExtendedInfoSchema>);

    /// Go `BindAnalyzeStatsHandle`: supplies a handle for one ANALYZE
    /// statement on a session without a domain; `None` ends the binding.
    fn bind_analyze_stats_handle(&self, handle: Option<AnalyzeHandleWithoutCache>);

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
    fn mv_service_session(&self) -> &(dyn tidb_mvservice::MVServiceSessionContext + 'static);

    /// `pkg/workloadlearning`'s view of this session.
    fn workload_learning_session(&self) -> &(dyn tidb_workloadlearning::Session + 'static);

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

/// What Go's `analyze.NewHandleWithoutCache` is made from, and the process
/// its analyze jobs name: a statistics handle whose session has no domain.
#[derive(Clone)]
pub struct AnalyzeHandleWithoutCache {
    /// Go `Handle.SessionPool`.
    pub pool: Arc<DomainSysSessionPool>,
    /// Go `leaseGetter.Lease()`.
    pub stats_lease: std::time::Duration,
    /// Go `dispatcherJobRecorder.procID`.
    pub process_id: u64,
}

/// Go `vars.SnapshotInfoschema = is` with its deferred `= nil`: the binding
/// ends when the answer drops.
#[must_use]
pub fn with_snapshot_info_schema<'a>(
    sctx: &'a dyn DomainSysSession,
    schema: &tidb_infoschema::SessionExtendedInfoSchema,
) -> impl Drop + 'a {
    struct Clear<'a>(&'a dyn DomainSysSession);
    impl Drop for Clear<'_> {
        fn drop(&mut self) {
            self.0.set_snapshot_info_schema(None);
        }
    }
    sctx.set_snapshot_info_schema(Some(schema));
    Clear(sctx)
}

/// Go `domain.BindAnalyzeStatsHandle(sctx, handle)` with its deferred
/// `restore()`: the binding ends when the answer drops.
#[must_use]
pub fn with_analyze_stats_handle(sctx: &dyn DomainSysSession, handle: AnalyzeHandleWithoutCache) -> impl Drop + '_ {
    struct Restore<'a>(&'a dyn DomainSysSession);
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            self.0.bind_analyze_stats_handle(None);
        }
    }
    sctx.bind_analyze_stats_handle(Some(handle));
    Restore(sctx)
}

/// Go `Domain.AdvancedSysSessionPool()`.
pub type DomainSysSessionPool = tidb_syssession::AdvancedSessionPool<dyn DomainSysSession>;

/// Go `Domain.dxfSessionPool`: the distributed execution framework's own
/// internal sessions.
pub type DxfSessionPool = tidb_syssession::AdvancedSessionPool<dyn tidb_dxf_storage::SessionContext>;

/// [`StatsPool`] owning its pool, for work that outlives a borrow of the
/// domain (the init-stats range workers' threads).
pub struct OwnedStatsPool(pub std::sync::Arc<DomainSysSessionPool>);

impl tidb_stats_handle_storage::stats_read_writer::StatsSessionPool for OwnedStatsPool {
    fn call_with_sctx(
        &self,
        f: &mut dyn FnMut(&dyn tidb_stats_handle_util::StatsSessionContext) -> Result<(), tidb_sqlexec::SqlExecError>,
        flags: &[i32],
    ) -> Result<(), tidb_terror::MysqlError> {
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
    ) -> Result<(), tidb_terror::MysqlError> {
        let pool = self.session_pool.ok_or_else(|| {
            tidb_terror::MysqlError::unknown("the node's domain is closed")
        })?;
        tidb_stats_handle_util::call_with_sctx(pool.as_ref(), |sctx| f(sctx), flags)
            .map_err(|error| tidb_terror::MysqlError::of_cause(&*error))
    }
}

/// A statistics session error carrying `message`.
pub fn stats_session_error(message: impl Into<String>) -> tidb_sqlexec::SqlExecError {
    Box::new(std::io::Error::other(message.into()))
}

/// Go `domain.SysProcesses`: the system processes in the process registry.
pub struct SysProcesses(pub tidb_sessmgr::ProcessRegistry);

impl tidb_sqlexec::Tracker for SysProcesses {
    fn track(&self, id: u64, process: Arc<dyn tidb_sqlexec::TrackProc>) -> Result<(), tidb_sqlexec::SqlExecError> {
        let process = (&*process as &dyn std::any::Any)
            .downcast_ref::<tidb_sessmgr::SystemProcess>()
            .ok_or_else(|| stats_session_error("invalid system process owner"))?;
        self.0.track_system_process(id, process.clone()).map_err(stats_session_error)
    }

    fn un_track(&self, id: u64) {
        self.0.untrack_system_process(id);
    }

    fn kill_sys_process(&self, id: u64) {
        self.0.kill_sys_process(id);
    }
}

/// Runs `callback` on the pooled session's context.
pub(crate) fn with_context<T>(
    session: &tidb_syssession::Session<dyn DomainSysSession>,
    callback: impl FnOnce(&dyn DomainSysSession) -> Result<T, String>,
) -> Result<T, String> {
    session
        .with_session_context(|context| callback(context).map_err(tidb_syssession::SysSessionError::new))
        .map_err(|error| error.to_string())
}
