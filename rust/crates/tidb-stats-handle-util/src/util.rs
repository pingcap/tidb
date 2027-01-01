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

use std::fmt;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, LazyLock};
use tidb_log::Field;
use tidb_logutil::bg_logger;

use tidb_datatype::{Datum, UNSPECIFIED_LENGTH};
use tidb_model::{IndexInfo, TableInfo};
use tidb_resolve::ResultFieldRef;
use tidb_sqlexec::{
    exec_option_use_cur_session, ExecutionContext, OptionFuncAlias, RecordSet,
    RestrictedSqlExecutor, SqlExecError,
};
use tidb_sqlexec_mock::MockRestrictedSqlExecutor;
use tidb_syssession::{GetSessionVars as _, Pool as SessionPool, SessionContext};
use tidb_variable::SessionVars;
use tidb_sqlescape::SqlArg;
use tidb_vardef::tidb_vars;
use tidb_vardef::sysvar::{INNODB_LOCK_WAIT_TIMEOUT, TIME_ZONE};
use tikv_client::trace::TraceContext;
use tikv_client::util::with_internal_source_type;

/// Go `StatsMetaHistorySourceAnalyze`.
pub const STATS_META_HISTORY_SOURCE_ANALYZE: &str = "analyze";
/// Go `StatsMetaHistorySourceLoadStats`.
pub const STATS_META_HISTORY_SOURCE_LOAD_STATS: &str = "load stats";
/// Go `StatsMetaHistorySourceFlushStats`.
pub const STATS_META_HISTORY_SOURCE_FLUSH_STATS: &str = "flush stats";
/// Go `StatsMetaHistorySourceSchemaChange`.
pub const STATS_META_HISTORY_SOURCE_SCHEMA_CHANGE: &str = "schema change";
/// Go `StatsMetaHistorySourceExtendedStats`.
pub const STATS_META_HISTORY_SOURCE_EXTENDED_STATS: &str = "extended stats";

/// Go `FlagWrapTxn`.
pub const FLAG_WRAP_TXN: i32 = 0;

const INTERNAL_STATS_FOREGROUND_PRIORITY: &str = "StatsForegroundPriority";

/// Go `UseCurrentSessionOpt`.
pub static USE_CURRENT_SESSION_OPT: LazyLock<Vec<OptionFuncAlias>> =
    LazyLock::new(|| vec![Arc::new(exec_option_use_cur_session)]);

/// Shared Go `StatsCtx` value.
pub static STATS_CONTEXT: LazyLock<TraceContext> = LazyLock::new(|| {
    with_internal_source_type(&TraceContext::new(), INTERNAL_STATS_FOREGROUND_PRIORITY)
});

/// What this package reads of `sessionctx.Context` beside the session's
/// variables and SQL.
pub trait StatsSessionContext: SessionContext + tidb_infoschema::LatestInfoSchema {
    /// Go `Txn(true).StartTS`.
    fn transaction_start_ts(&self, active: bool) -> Result<u64, SqlExecError>;
    /// Go `GetStore().GetOracle().GetTimestamp`: a fresh timestamp.
    fn current_ts(&self) -> Result<u64, SqlExecError>;
    /// Go `GetSessionVars().SnapshotInfoschema = schema` while `SnapshotTS`
    /// is 0: the statements plan with `schema` and read the current data.
    fn set_snapshot_info_schema(&self, schema: Option<&tidb_infoschema::SessionExtendedInfoSchema>);
    /// The value stored under Go `mock.RestrictedSQLExecutorKey`.
    fn mock_restricted_sql_executor(&self) -> Option<Arc<MockRestrictedSqlExecutor>> {
        None
    }
}

/// Go `vars.SnapshotInfoschema = is` with its deferred `= nil`: the binding
/// ends when the answer drops.
#[must_use]
pub fn with_snapshot_info_schema<'a, C: StatsSessionContext + ?Sized>(
    sctx: &'a C,
    schema: &tidb_infoschema::SessionExtendedInfoSchema,
) -> impl Drop + 'a {
    struct Clear<'a, C: StatsSessionContext + ?Sized>(&'a C);
    impl<C: StatsSessionContext + ?Sized> Drop for Clear<'_, C> {
        fn drop(&mut self) {
            self.0.set_snapshot_info_schema(None);
        }
    }
    sctx.set_snapshot_info_schema(Some(schema));
    Clear(sctx)
}

#[derive(Debug)]
struct StatsUtilError(String);

impl fmt::Display for StatsUtilError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for StatsUtilError {}

fn error(message: impl Into<String>) -> SqlExecError {
    Box::new(StatsUtilError(message.into()))
}


fn parse_i64(name: &str, value: &str) -> Result<i64, SqlExecError> {
    value
        .parse::<i64>()
        .map_err(|parse_error| error(format!("parse {name}: {parse_error}")))
}

/// The variables Go `UpdateSCtxVarsForStats` takes from GLOBAL, in its order.
const STATS_SESSION_VARS: [&str; 9] = [
    // concurrency of save stats to storage
    tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY,
    // analyzer version
    tidb_vars::TIDB_ANALYZE_VERSION,
    // Auto Analyze uses the latest global value instead of the potentially
    // stale value held by its pooled internal session.
    tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE,
    // partition mode
    tidb_vars::TIDB_PARTITION_PRUNE_MODE,
    // enable analyze snapshot
    tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT,
    // enable skip column types
    tidb_vars::TIDB_ANALYZE_SKIP_COLUMN_TYPES,
    // skip missing partition stats
    tidb_vars::TIDB_SKIP_MISSING_PARTITION_STATS,
    INNODB_LOCK_WAIT_TIMEOUT,
    // timezone used to datetime/timestamp conversion when collecting stats.
    TIME_ZONE,
];

/// Go `statsSessionVarsSnapshot`: the session's values of
/// [`STATS_SESSION_VARS`] before [`update_sctx_vars_for_stats`] replaced them.
type StatsSessionVarsSnapshot = Vec<String>;

/// Gives the session its GLOBAL `name`. Go stores most of them straight into
/// their `SessionVars` field, without `SetSystemVar`'s check.
fn load_global(vars: &mut SessionVars, name: &str) -> Result<(), SqlExecError> {
    let value = vars.get_global(name)?;
    match name {
        tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE | TIME_ZONE => return Ok(vars.set_system(name, value)?),
        tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY | tidb_vars::TIDB_ANALYZE_VERSION | INNODB_LOCK_WAIT_TIMEOUT => {
            parse_i64(name, &value)?;
        }
        _ => {}
    }
    Ok(vars.set_system_var_without_validation(name, value)?)
}

/// Go `statsSessionVarsSnapshot.restore`.
fn restore_stats_vars(vars: &mut SessionVars, snapshot: StatsSessionVarsSnapshot) {
    for (name, value) in STATS_SESSION_VARS.into_iter().zip(snapshot) {
        if let Err(err) = vars.set_system_var_without_validation(name, value) {
            let message = match name {
                tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE => "restore analyze store batch size failed",
                TIME_ZONE => "restore statistics session time zone failed",
                _ => "restore statistics session variable failed",
            };
            bg_logger().warn(message, &[Field::string("name", name), Field::string("error", err.to_string())]);
        }
    }
}

/// Go `UpdateSCtxVarsForStats`'s returned restore function: [`Self::restore`]
/// or dropping it (Go `defer restoreStatsVars()`) puts the snapshot back.
#[must_use = "dropping the guard restores the session's statistics settings at once"]
pub struct RestoreStatsVars<'a, C: StatsSessionContext + ?Sized> {
    context: &'a C,
    snapshot: Option<StatsSessionVarsSnapshot>,
}

impl<C: StatsSessionContext + ?Sized> RestoreStatsVars<'_, C> {
    /// Go `restore()`.
    pub fn restore(mut self) {
        self.restore_now();
    }

    fn restore_now(&mut self) {
        if let Some(snapshot) = self.snapshot.take() {
            // A closed session has nothing to put back.
            let _ = self.context.session_vars(|vars| {
                restore_stats_vars(vars, snapshot);
                Ok::<_, SqlExecError>(())
            });
        }
    }
}

impl<C: StatsSessionContext + ?Sized> Drop for RestoreStatsVars<'_, C> {
    fn drop(&mut self) {
        self.restore_now();
    }
}

/// Go `UpdateSCtxVarsForStats`: updates every variable that may affect the
/// behavior of statistics. It restores the original settings on failure and
/// returns the guard that restores them after use on success.
pub fn update_sctx_vars_for_stats<C: StatsSessionContext + ?Sized>(
    context: &C,
) -> Result<RestoreStatsVars<'_, C>, SqlExecError> {
    let snapshot = context.session_vars(|vars| {
        let snapshot = STATS_SESSION_VARS.map(|name| vars.get_system(name)).into_iter().collect::<Result<StatsSessionVarsSnapshot, _>>()?;
        // Go `restoreOnErr`.
        match STATS_SESSION_VARS.into_iter().try_for_each(|name| load_global(vars, name)) {
            Ok(()) => Ok(snapshot),
            Err(err) => {
                restore_stats_vars(vars, snapshot);
                Err(err)
            }
        }
    })?;
    Ok(RestoreStatsVars { context, snapshot: Some(snapshot) })
}

/// Go `CallWithSCtx`.
pub fn call_with_sctx<C, F>(
    pool: &dyn SessionPool<C>,
    callback: F,
    flags: &[i32],
) -> Result<(), SqlExecError>
where
    C: StatsSessionContext + ?Sized + 'static,
    F: FnOnce(&C) -> Result<(), SqlExecError>,
{
    let wrap_transaction = flags.contains(&FLAG_WRAP_TXN);
    let mut callback = Some(callback);
    let result = catch_unwind(AssertUnwindSafe(|| {
        pool.with_session(&mut |session| {
            session.with_session_context(|context| {
                // update stats variables automatically
                let _restore_stats_vars = update_sctx_vars_for_stats(context)?;
                let callback = callback
                    .take()
                    .expect("CallWithSCtx callback called more than once");
                if wrap_transaction {
                    wrap_txn(context, callback)
                } else {
                    callback(context)
                }
            })
        })
    }));
    // A panic is returned as an error: callers use the callback's results when
    // the error is nil (TableStatsFromStorage would return the cached table as
    // newly loaded statistics).
    result.unwrap_or_else(|payload| {
        tidb_util::misc::recover("stats", "CallWithSCtx", payload);
        Err(error("panic in CallWithSCtx"))
    })
}

/// Go `GetCurrentPruneMode`.
pub fn get_current_prune_mode<C: StatsSessionContext + ?Sized + 'static>(
    pool: &dyn SessionPool<C>,
) -> Result<String, SqlExecError> {
    let mut mode = String::new();
    call_with_sctx(
        pool,
        |context| {
            mode = context.get_system_var(tidb_vars::TIDB_PARTITION_PRUNE_MODE)?;
            Ok(())
        },
        &[],
    )?;
    Ok(mode)
}

/// Go `WrapTxn`.
pub fn wrap_txn<C, F>(context: &C, callback: F) -> Result<(), SqlExecError>
where
    C: StatsSessionContext + ?Sized,
    F: FnOnce(&C) -> Result<(), SqlExecError>,
{
    exec_rows(context, "BEGIN PESSIMISTIC", &[])?;
    match catch_unwind(AssertUnwindSafe(|| callback(context))) {
        Ok(Ok(())) => {
            exec_rows(context, "COMMIT", &[])?;
            Ok(())
        }
        Ok(Err(original)) => {
            let _ = exec_rows(context, "rollback", &[]);
            Err(original)
        }
        Err(payload) => {
            // Go `fReturned`: the panic does not commit the callback's
            // partial writes; the transaction rolls back before the outer
            // CallWithSCtx recovery runs.
            let _ = exec_rows(context, "rollback", &[]);
            resume_unwind(payload)
        }
    }
}

/// Go `GetStartTS`.
pub fn get_start_ts<C: StatsSessionContext + ?Sized>(context: &C) -> Result<u64, SqlExecError> {
    context.transaction_start_ts(true)
}

/// Go `Exec`.
pub fn exec<C: StatsSessionContext + ?Sized>(
    context: &C,
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<Option<Box<dyn RecordSet>>, SqlExecError> {
    exec_with_ctx(&*STATS_CONTEXT, context, sql, arguments)
}

/// Go `ExecWithCtx`.
pub fn exec_with_ctx<C: StatsSessionContext + ?Sized>(
    execution_context: &dyn ExecutionContext,
    context: &C,
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<Option<Box<dyn RecordSet>>, SqlExecError> {
    context
        .sql_executor()
        .execute_internal(execution_context, sql, arguments)
}

/// Go `ExecRows`.
pub fn exec_rows<C: StatsSessionContext + ?Sized>(
    context: &C,
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError> {
    exec_rows_with_ctx(&*STATS_CONTEXT, context, sql, arguments)
}

/// Go `ExecRowsWithCtx`.
pub fn exec_rows_with_ctx<C: StatsSessionContext + ?Sized>(
    execution_context: &dyn ExecutionContext,
    context: &C,
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/statistics/handle/util/ExecRowsTimeout").is_some() {
        return Err(error("inject timeout error"));
    }
    if tidb_intest::in_test() {
        if let Some(mock) = context.mock_restricted_sql_executor() {
            return mock.exec_restricted_sql(
                &*STATS_CONTEXT,
                USE_CURRENT_SESSION_OPT.as_slice(),
                sql,
                arguments,
            );
        }
    }
    context.restricted_sql_executor().exec_restricted_sql(
        execution_context,
        USE_CURRENT_SESSION_OPT.as_slice(),
        sql,
        arguments,
    )
}

/// Go `ExecWithOpts`.
pub fn exec_with_opts<C: StatsSessionContext + ?Sized>(
    context: &C,
    options: &[OptionFuncAlias],
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError> {
    exec_with_opts_with_ctx(&*STATS_CONTEXT, context, options, sql, arguments)
}

/// Go `ExecWithOptsWithCtx`.
pub fn exec_with_opts_with_ctx<C: StatsSessionContext + ?Sized>(
    execution_context: &dyn ExecutionContext,
    context: &C,
    options: &[OptionFuncAlias],
    sql: &str,
    arguments: &[SqlArg<'_>],
) -> Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError> {
    context.restricted_sql_executor().exec_restricted_sql(
        execution_context,
        options,
        sql,
        arguments,
    )
}

/// Go `DurationToTS`. `duration_nanoseconds` is the signed representation of
/// Go `time.Duration`.
pub fn duration_to_ts(duration_nanoseconds: i64) -> u64 {
    tikv_client::oracle::compose_ts(duration_nanoseconds / 1_000_000, 0)
}

/// Go `IsSpecialGlobalIndex` over the package-owned model types.
pub fn is_special_global_index(index: &IndexInfo, table: &TableInfo) -> bool {
    if !index.global {
        return false;
    }
    index.columns.iter_deref().any(|index_column| {
        let index_column = index_column.read();
        let offset = usize::try_from(index_column.offset).expect("negative index column offset");
        let table_column = table
            .columns
            .get(offset)
            .expect("index column offset outside table columns");
        table_column.read().is_virtual_generated() || index_column.length != UNSPECIFIED_LENGTH
    })
}

#[cfg(test)]
mod tests {
    use std::any::TypeId;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;

    use tidb_ast::Stmt;
    use tidb_datatype::{Datum, UNSPECIFIED_LENGTH};
    use tidb_model::{ColumnInfo, GoSharedPointerSlice, IndexColumn, IndexInfo, TableInfo};
    use tidb_resolve::ResultFieldRef;
    use tidb_sqlexec::{get_exec_option, BackgroundContext};
    use tidb_sqlexec::{
        ExecutionContext, OptionFuncAlias, RecordSet, RestrictedSqlExecutor, SqlExecutor,
    };
    use tidb_syssession::{AdvancedSessionPool, SessionContext};
    use tidb_variable::MockGlobalAccessor;

    use super::*;

    #[derive(Default)]
    struct RecordingExecutor {
        calls: Mutex<Vec<String>>,
        context_types: Mutex<Vec<TypeId>>,
        errors: Mutex<HashMap<String, String>>,
    }

    impl RecordingExecutor {
        fn answer(
            &self,
            sql: &str,
        ) -> Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError> {
            self.calls.lock().unwrap().push(sql.to_owned());
            if let Some(message) = self.errors.lock().unwrap().get(sql) {
                return Err(error(message.clone()));
            }
            Ok((Vec::new(), Vec::new()))
        }
    }

    impl RestrictedSqlExecutor for RecordingExecutor {
        fn parse_with_params(
            &self,
            _context: &dyn ExecutionContext,
            _sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> Result<Stmt, SqlExecError> {
            Err(error("parse not used"))
        }

        fn exec_restricted_stmt(
            &self,
            _context: &dyn ExecutionContext,
            _statement: &Stmt,
            _options: &[OptionFuncAlias],
        ) -> Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError> {
            Err(error("statement not used"))
        }

        fn exec_restricted_sql(
            &self,
            context: &dyn ExecutionContext,
            _options: &[OptionFuncAlias],
            sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError> {
            self.context_types
                .lock()
                .unwrap()
                .push(context.as_any().type_id());
            self.answer(sql)
        }
    }

    impl SqlExecutor for RecordingExecutor {
        fn execute(
            &self,
            _context: &dyn ExecutionContext,
            _sql: &str,
        ) -> Result<Vec<Box<dyn RecordSet>>, SqlExecError> {
            Ok(Vec::new())
        }

        fn execute_internal(
            &self,
            _context: &dyn ExecutionContext,
            sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> Result<Option<Box<dyn RecordSet>>, SqlExecError> {
            self.calls.lock().unwrap().push(sql.to_owned());
            Ok(None)
        }

        fn execute_stmt(
            &self,
            _context: &dyn ExecutionContext,
            _statement: &Stmt,
        ) -> Result<Option<Box<dyn RecordSet>>, SqlExecError> {
            Ok(None)
        }
    }

    struct MockContext {
        globals: Arc<MockGlobalAccessor>,
        vars: Mutex<SessionVars>,
        executor: Arc<RecordingExecutor>,
        mock: Mutex<Option<Arc<MockRestrictedSqlExecutor>>>,
        closed: AtomicUsize,
        registered: AtomicBool,
        rollbacks: AtomicUsize,
        start_ts: u64,
    }

    impl MockContext {
        fn new() -> Self {
            let globals = Arc::new(MockGlobalAccessor::new());
            let mut vars = SessionVars::new();
            vars.set_global_vars_accessor(globals.clone());
            Self {
                globals,
                vars: Mutex::new(vars),
                executor: Arc::new(RecordingExecutor::default()),
                mock: Mutex::new(None),
                closed: AtomicUsize::new(0),
                registered: AtomicBool::new(false),
                rollbacks: AtomicUsize::new(0),
                start_ts: 123,
            }
        }

        fn var(&self, name: &str) -> String {
            self.vars.lock().unwrap().get_system(name).unwrap()
        }

        fn set_global(&self, name: &str, value: &str) {
            self.globals.set_global_sys_var_only(name, value.to_owned()).unwrap();
        }
    }

    impl tidb_syssession::SessionVarsProvider for MockContext {
        fn affected_rows(&self) -> u64 {
            0
        }

        fn with_session_vars(&self, f: &mut dyn FnMut(&mut tidb_variable::SessionVars)) -> Result<(), SqlExecError> {
            f(&mut self.vars.lock().unwrap());
            Ok(())
        }
    }

    impl SessionContext for MockContext {
        fn close(&self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }

        fn rollback_txn(&self, _context: &dyn ExecutionContext) {
            self.rollbacks.fetch_add(1, Ordering::SeqCst);
        }

        fn has_prepared_txn_future(&self) -> bool {
            false
        }

        fn txn_valid(&self) -> Result<bool, SqlExecError> {
            Ok(false)
        }

        fn sql_executor(&self) -> Arc<dyn SqlExecutor> {
            self.executor.clone()
        }

        fn restricted_sql_executor(&self) -> Arc<dyn RestrictedSqlExecutor> {
            self.executor.clone()
        }

        fn register_internal_session(&self) {
            self.registered.store(true, Ordering::SeqCst);
        }

        fn unregister_internal_session(&self) {
            self.registered.store(false, Ordering::SeqCst);
        }

        fn contains_internal_session(&self) -> bool {
            self.registered.load(Ordering::SeqCst)
        }

        fn store_internal_session(&self) -> bool {
            self.registered.store(true, Ordering::SeqCst);
            true
        }

    }

    impl tidb_infoschema::LatestInfoSchema for MockContext {
        fn get_latest_info_schema(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema> {
            unimplemented!("no test reads the schema")
        }
    }

    impl StatsSessionContext for MockContext {
        fn transaction_start_ts(&self, active: bool) -> Result<u64, SqlExecError> {
            assert!(active);
            Ok(self.start_ts)
        }

        fn current_ts(&self) -> Result<u64, SqlExecError> {
            Ok(self.start_ts)
        }

        fn set_snapshot_info_schema(&self, _schema: Option<&tidb_infoschema::SessionExtendedInfoSchema>) {
            unimplemented!("no test plans with a snapshot schema")
        }

        fn mock_restricted_sql_executor(&self) -> Option<Arc<MockRestrictedSqlExecutor>> {
            self.mock.lock().unwrap().clone()
        }
    }

    #[test]
    fn exec_with_opts_with_ctx_forwards_the_caller_context() {
        let context = MockContext::new();
        let caller_context = tidb_sqlexec::BackgroundContext;
        exec_with_opts_with_ctx(&caller_context, &context, &[], "select 1", &[]).unwrap();
        assert_eq!(
            *context.executor.context_types.lock().unwrap(),
            [TypeId::of::<tidb_sqlexec::BackgroundContext>()]
        );
    }

    #[test]
    fn wrap_transaction_commits_success_and_preserves_original_error() {
        let context = MockContext::new();
        wrap_txn(&context, |_| Ok(())).unwrap();
        assert_eq!(
            *context.executor.calls.lock().unwrap(),
            ["BEGIN PESSIMISTIC", "COMMIT"]
        );

        context.executor.calls.lock().unwrap().clear();
        context
            .executor
            .errors
            .lock()
            .unwrap()
            .insert("rollback".to_owned(), "rollback error".to_owned());
        let original = wrap_txn(&context, |_| Err(error("original"))).unwrap_err();
        assert_eq!(original.to_string(), "original");
        assert_eq!(
            *context.executor.calls.lock().unwrap(),
            ["BEGIN PESSIMISTIC", "rollback"]
        );

        context.executor.calls.lock().unwrap().clear();
        context.executor.errors.lock().unwrap().clear();
        context
            .executor
            .errors
            .lock()
            .unwrap()
            .insert("COMMIT".to_owned(), "commit error".to_owned());
        assert_eq!(
            wrap_txn(&context, |_| Ok(())).unwrap_err().to_string(),
            "commit error"
        );
        assert_eq!(
            *context.executor.calls.lock().unwrap(),
            ["BEGIN PESSIMISTIC", "COMMIT"]
        );

        // Go master (12d84a92765): a panicking callback's partial writes are
        // rolled back, not committed, and the panic goes on to CallWithSCtx.
        context.executor.calls.lock().unwrap().clear();
        assert!(catch_unwind(AssertUnwindSafe(|| {
            let _ = wrap_txn(&context, |_| -> Result<(), SqlExecError> {
                panic!("callback panic")
            });
        }))
        .is_err());
        assert_eq!(
            *context.executor.calls.lock().unwrap(),
            ["BEGIN PESSIMISTIC", "rollback"]
        );
    }

    #[test]
    fn restricted_mock_path_uses_stats_context_and_current_session_option() {
        let context = MockContext::new();
        let mock = Arc::new(MockRestrictedSqlExecutor::new());
        mock.expect()
            .exec_restricted_sql(|execution_context, options, sql, arguments| {
                let stats = execution_context
                    .as_any()
                    .downcast_ref::<TraceContext>()
                    .unwrap();
                assert_eq!(
                    tikv_client::util::request_source_from_context(stats),
                    "internal_StatsForegroundPriority"
                );
                assert!(get_exec_option(options).use_cur_session);
                assert_eq!(sql, "select 1");
                assert!(arguments.is_empty());
                Ok((Vec::new(), Vec::new()))
            });
        *context.mock.lock().unwrap() = Some(Arc::clone(&mock));
        exec_rows_with_ctx(&BackgroundContext, &context, "select 1", &[]).unwrap();
        context.mock.lock().unwrap().take();
        mock.verify();
    }

    /// Go `newStatsSessionContextForRestoreTest`'s session values.
    const SESSION: [(&str, &str); 9] = [
        (tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY, "1"),
        (tidb_vars::TIDB_ANALYZE_VERSION, "1"),
        (tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE, "7"),
        (tidb_vars::TIDB_PARTITION_PRUNE_MODE, "static"),
        (tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT, "OFF"),
        (tidb_vars::TIDB_ANALYZE_SKIP_COLUMN_TYPES, "json"),
        (tidb_vars::TIDB_SKIP_MISSING_PARTITION_STATS, "OFF"),
        (INNODB_LOCK_WAIT_TIMEOUT, "45"),
        (TIME_ZONE, "+08:00"),
    ];

    /// Its GLOBAL values.
    const GLOBAL: [(&str, &str); 9] = [
        (tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY, "3"),
        (tidb_vars::TIDB_ANALYZE_VERSION, "2"),
        (tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE, "6"),
        (tidb_vars::TIDB_PARTITION_PRUNE_MODE, "dynamic"),
        (tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT, "ON"),
        (tidb_vars::TIDB_ANALYZE_SKIP_COLUMN_TYPES, "blob"),
        (tidb_vars::TIDB_SKIP_MISSING_PARTITION_STATS, "ON"),
        (INNODB_LOCK_WAIT_TIMEOUT, "12"),
        (TIME_ZONE, "+03:00"),
    ];

    fn check_stats_session_vars(context: &MockContext, expected: [(&str, &str); 9]) {
        assert_eq!(expected.map(|(name, value)| (name, value.to_owned())), expected.map(|(name, _)| (name, context.var(name))));
        assert_eq!(expected[3].1, context.vars.lock().unwrap().partition_prune_mode());
    }

    /// Go `newStatsSessionContextForRestoreTest`: each setting's GLOBAL and
    /// session values.
    fn new_stats_session_context_for_restore_test() -> MockContext {
        let context = MockContext::new();
        let mut vars = context.vars.lock().unwrap();
        for ((name, session), global) in SESSION.into_iter().zip(GLOBAL.map(|(_, global)| global)) {
            context.set_global(name, global);
            // Go `vars.AnalyzeVersion = 1`, which `SetSystemVar` refuses.
            vars.set_system_var_without_validation(name, session.to_owned()).unwrap();
        }
        drop(vars);
        context
    }

    /// Go `checkRestoredStatsSessionVars`.
    fn check_restored_stats_session_vars(context: &MockContext) {
        check_stats_session_vars(context, SESSION);
    }

    /// Go master `TestUpdateSCtxVarsForStatsRestore`.
    #[test]
    fn test_update_sctx_vars_for_stats_restore() {
        for fail_on in [""].into_iter().chain(STATS_SESSION_VARS) {
            let context = new_stats_session_context_for_restore_test();
            if !fail_on.is_empty() {
                // Go `failingStatsGlobalAccessor`: the read of `fail_on` fails.
                context.globals.fail_after(fail_on, 0);
            }
            match update_sctx_vars_for_stats(&context) {
                Err(err) => {
                    assert!(!fail_on.is_empty(), "{err}");
                    assert!(err.to_string().contains(fail_on), "{fail_on}: {err}");
                }
                Ok(restore) => {
                    assert!(fail_on.is_empty());
                    check_stats_session_vars(&context, GLOBAL);
                    restore.restore();
                }
            }
            check_restored_stats_session_vars(&context);
        }
        for name in [
            tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY,
            tidb_vars::TIDB_ANALYZE_VERSION,
            tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE,
            INNODB_LOCK_WAIT_TIMEOUT,
            TIME_ZONE,
        ] {
            // "invalid_<name>"
            let context = new_stats_session_context_for_restore_test();
            context.set_global(name, "invalid");
            assert!(update_sctx_vars_for_stats(&context).is_err(), "{name}");
            check_restored_stats_session_vars(&context);
        }
        for zone in ["SYSTEM", "UTC", "+08:00"] {
            // "unloaded/<name>": the batch size is not loaded in the session.
            let context = MockContext::new();
            context.set_global(tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE, "6");
            context.set_global(TIME_ZONE, "+03:00");
            context.set_system_var(TIME_ZONE, zone).unwrap();
            let restore = update_sctx_vars_for_stats(&context).unwrap();
            assert_eq!("6", context.var(tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE), "{zone}");
            assert_eq!("+03:00", context.var(TIME_ZONE), "{zone}");
            restore.restore();
            let default = tidb_vardef::defaults::DEF_TIDB_ANALYZE_STORE_BATCH_SIZE;
            assert_eq!(default.to_string(), context.var(tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE), "{zone}");
            assert_eq!(zone, context.var(TIME_ZONE));
        }
    }

    /// Go master `TestCallWithSCtxRestoresStatsSessionVars`.
    #[test]
    fn test_call_with_sctx_restores_stats_session_vars() {
        for fail_callback in [false, true] {
            // "callback_error=<fail_callback>"
            let context = Arc::new(new_stats_session_context_for_restore_test());
            let created = Arc::new(AtomicUsize::new(0));
            let (factory_context, factory_created) = (Arc::clone(&context), Arc::clone(&created));
            let pool = AdvancedSessionPool::new(1, move || {
                factory_created.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::clone(&factory_context))
            });
            let result = call_with_sctx(
                &pool,
                |ctx| {
                    assert!(std::ptr::eq(ctx, Arc::as_ptr(&context)));
                    check_stats_session_vars(ctx, GLOBAL);
                    if fail_callback {
                        return Err(error("statistics callback failed"));
                    }
                    Ok(())
                },
                &[],
            );
            if fail_callback {
                assert!(result.unwrap_err().to_string().contains("statistics callback failed"));
            } else {
                result.unwrap();
            }
            check_restored_stats_session_vars(&context);
            if !fail_callback {
                AdvancedSessionPool::with_session(&pool, |session| {
                    session.with_session_context(|ctx: &MockContext| {
                        assert!(std::ptr::eq(ctx, Arc::as_ptr(&context)));
                        check_restored_stats_session_vars(ctx);
                        Ok(())
                    })
                })
                .unwrap();
                assert_eq!(1, created.load(Ordering::SeqCst));
            }
        }
        // "setup_error"
        let context = Arc::new(new_stats_session_context_for_restore_test());
        context.globals.fail_after(TIME_ZONE, 0);
        let factory_context = Arc::clone(&context);
        let pool = AdvancedSessionPool::new(1, move || Ok(Arc::clone(&factory_context)));
        let mut called = false;
        let err = call_with_sctx(
            &pool,
            |_| {
                called = true;
                Ok(())
            },
            &[],
        )
        .unwrap_err();
        assert!(err.to_string().contains(TIME_ZONE), "{err}");
        assert!(!called);
        check_restored_stats_session_vars(&context);
    }

    #[test]
    fn call_with_sctx_releases_failed_session_and_synchronizes_timezone() {
        let context = Arc::new(MockContext::new());
        context.set_global(TIME_ZONE, "Asia/Shanghai");
        let factory_context = Arc::clone(&context);
        let pool = AdvancedSessionPool::new(1, move || Ok(Arc::clone(&factory_context)));
        let mut synced = String::new();
        let returned = call_with_sctx(
            &pool,
            |context| {
                synced = context.var(TIME_ZONE);
                Err(error("simulated error"))
            },
            &[],
        )
        .unwrap_err();
        assert_eq!(returned.to_string(), "simulated error");
        assert_eq!(pool.size(), 0);
        assert_eq!(context.closed.load(Ordering::SeqCst), 1);
        assert_eq!("Asia/Shanghai", synced);
        // Go `defer restoreStatsVars()`: the session's own zone comes back.
        assert_eq!("SYSTEM", context.var(TIME_ZONE));
    }

    #[test]
    fn call_with_sctx_recovers_ordinary_panics_and_quarantines_the_session() {
        let context = Arc::new(MockContext::new());
        let factory_context = Arc::clone(&context);
        let pool = AdvancedSessionPool::new(1, move || Ok(Arc::clone(&factory_context)));
        // Go `TestCallSCtxFailed`: a panic is returned as an error.
        let err = call_with_sctx(
            &pool,
            |_| -> Result<(), SqlExecError> { panic!("ordinary panic") },
            &[],
        )
        .unwrap_err();
        assert!(err.to_string().contains("panic in CallWithSCtx"), "{err}");
        assert_eq!(pool.size(), 0);
        assert_eq!(context.closed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn timestamp_and_special_global_index_use_model_values() {
        assert_eq!(duration_to_ts(12_345_678), 12 << 18);
        let mut virtual_column = ColumnInfo::default();
        virtual_column.generated_expr_string = "a+1".to_owned();
        let table = TableInfo {
            columns: GoSharedPointerSlice::from_nullable(vec![
                Some(ColumnInfo::default()),
                Some(virtual_column),
            ]),
            ..TableInfo::default()
        };
        let regular = IndexInfo {
            global: true,
            columns: vec![IndexColumn {
                offset: 0,
                length: UNSPECIFIED_LENGTH,
                ..IndexColumn::default()
            }]
            .into(),
            ..IndexInfo::default()
        };
        assert!(!is_special_global_index(&regular, &table));
        let expression = IndexInfo {
            global: true,
            columns: vec![IndexColumn {
                offset: 1,
                length: UNSPECIFIED_LENGTH,
                ..IndexColumn::default()
            }]
            .into(),
            ..IndexInfo::default()
        };
        assert!(is_special_global_index(&expression, &table));
        let prefix = IndexInfo {
            global: true,
            columns: vec![IndexColumn {
                offset: 0,
                length: 3,
                ..IndexColumn::default()
            }]
            .into(),
            ..IndexInfo::default()
        };
        assert!(is_special_global_index(&prefix, &table));
    }

    #[test]
    fn get_start_ts_requests_an_active_transaction() {
        assert_eq!(get_start_ts(&MockContext::new()).unwrap(), 123);
    }

    #[test]
    fn exec_rows_timeout_failpoint_returns_source_error() {
        tidb_failpoint::enable("github.com/pingcap/tidb/pkg/statistics/handle/util/ExecRowsTimeout", "return").unwrap();
        let returned = exec_rows(&MockContext::new(), "select 1", &[]).unwrap_err();
        assert_eq!(returned.to_string(), "inject timeout error");
        let returned =
            exec_rows_with_ctx(&*STATS_CONTEXT, &MockContext::new(), "select 1", &[]).unwrap_err();
        assert_eq!(returned.to_string(), "inject timeout error");
        tidb_failpoint::disable("github.com/pingcap/tidb/pkg/statistics/handle/util/ExecRowsTimeout");
    }
}
