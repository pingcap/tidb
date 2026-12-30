// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/statistics/handle/autoanalyze/exec`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use chrono::{DateTime, FixedOffset};
use prometheus::{CounterVec, Opts};
use tidb_datatype::Datum;
use tidb_log::{Field, Value};
use tidb_resolve::ResultFieldRef;
use tidb_sqlexec::{
    get_analyze_snapshot_option, exec_option_analyze_ver2, exec_option_use_cur_session,
    get_partition_prune_mode_option, exec_option_with_sys_proc_track, OptionFuncAlias, SqlExecError,
    TrackProc, Tracker,
};
use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_stats_handle_util::{AutoAnalyzeProcIdGenerator, AutoAnalyzeTracker, StatsSessionContext, STATS_CONTEXT};
use tidb_sqlescape::SqlArg;
use tidb_syssession::GetSessionVars as _;
use tidb_vardef::option_values::tidb_opt_on;

static AUTO_ANALYZE_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    let counter = CounterVec::new(
        Opts::new(
            "tidb_statistics_auto_analyze_total",
            "Counter of auto analyze.",
        ),
        &["type"],
    )
    .expect("valid auto-analyze counter");
    prometheus::default_registry()
        .register(Box::new(counter.clone()))
        .expect("register auto-analyze counter");
    counter
});

/// The additional session state consumed by Go `RunAnalyzeStmt`.
pub trait AutoAnalyzeSessionContext: tidb_syssession::SessionContext {
    /// This session as a [`Dispatcher`] uses it; `None` for a session that
    /// cannot dispatch (Go hands the dispatcher the whole
    /// `sessionctx.Context` and asserts that it is a `waitingProcess`).
    fn dispatching_session(&self) -> Option<&dyn DispatchingSession> {
        None
    }
}

/// What a [`Dispatcher`] asks of the idle session it waits in.
pub trait DispatchingSession {
    /// The session's statistics side: its latest table metadata and its
    /// internal statements.
    fn stats_session(&self) -> &dyn StatsSessionContext;

    /// Go `GetLatestInfoSchema().SchemaByID(dbID)` and `TableInfoByID(tableID)`:
    /// the names of the two, when both exist.
    fn table_names(&self, db_id: i64, table_id: i64) -> Option<(String, String)>;

    /// The session as the system process tracker takes it.
    ///
    /// # Errors
    /// The session has no process entry.
    fn track_proc(&self) -> Result<Arc<dyn TrackProc>, SqlExecError>;

    /// Go `GetSessionVars().SQLKiller`.
    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller>;

    /// Go `GetStore().GetKeyspace()`.
    fn store_keyspace(&self) -> String;

    /// Go `executor.FlushTableStatsDeltaForAnalyze`.
    ///
    /// # Errors
    /// A node did not flush its statistics delta.
    fn flush_table_stats_delta_for_analyze(&self, db: &str, table: &str) -> Result<(), SqlExecError>;

    /// Go `session.ForgetLastStatement`: drops the state of the last statement.
    fn forget_last_statement(&self);

    /// Go `session.ShowAsRunning`: shows `sql` as the running statement of
    /// the session until the returned function is called.
    fn show_as_running(&self, sql: &str) -> Box<dyn FnOnce() + '_>;
}

/// Go `exec.Dispatcher`: runs an auto-analyze statement on some TiDB node and
/// waits for the result.
pub trait Dispatcher: Send + Sync {
    /// Runs the statement of table `table_id`. `context` is an idle session
    /// of the statement's keyspace.
    ///
    /// # Errors
    /// The statement failed, or it did not run.
    fn dispatch(
        &self,
        context: &dyn AutoAnalyzeSessionContext,
        table_id: i64,
        sql: &str,
        params: &[SqlArg<'_>],
    ) -> Result<(), SqlExecError>;
}

fn warn_analyze_version_rewrite(sql: &str, params: &[SqlArg<'_>]) {
    let escaped = escape_sql(sql, params);
    debug_assert!(escaped.is_some(), "sql escaping should not fail");
    // No need to fail the analyze task if the SQL escaping fails, just log the original SQL.
    tidb_stats_handle_logutil::stats_logger().warn(
        "auto analyze rewrites legacy statistics version 1 to version 2",
        &[Field::new("sql", Value::Str(escaped.unwrap_or_else(|| sql.to_owned())))],
    );
}

fn escape_sql(sql: &str, params: &[SqlArg<'_>]) -> Option<String> {
    tidb_sqlescape::escape_sql(sql, params).ok().and_then(|sql| String::from_utf8(sql).ok())
}

fn exec_option_for_analyze_version(
    stats_version: i32,
    need_version_rewrite_warn: bool,
    sql: &str,
    params: &[SqlArg<'_>],
) -> OptionFuncAlias {
    if need_version_rewrite_warn {
        warn_analyze_version_rewrite(sql, params);
    }
    debug_assert_eq!(stats_version, 2, "auto analyze should use stats version 2");
    Arc::new(exec_option_analyze_ver2)
}

/// Rows and result fields of an ANALYZE statement.
pub type AnalyzeResult = Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>), SqlExecError>;

/// Go `RunAnalyzeStmt`: executes the analyze statement.
///
/// # Errors
/// The statement failed. A panic is logged and gives no rows, as Go's
/// recovery does.
pub fn run_analyze_stmt(
    context: &dyn AutoAnalyzeSessionContext,
    proc_ids: &dyn AutoAnalyzeProcIdGenerator,
    sys_proc_tracker: &Arc<dyn Tracker>,
    stats_version: i32,
    need_version_rewrite_warn: bool,
    sql: &str,
    params: &[SqlArg<'_>],
) -> AnalyzeResult {
    let stats_ctx = Context::with_value::<tidb_kv::TraceContextKey, _>(&Context::background(), STATS_CONTEXT.clone());
    catch_unwind(AssertUnwindSafe(|| {
        run_analyze_stmt_with_ctx(
            &stats_ctx,
            context,
            proc_ids,
            sys_proc_tracker,
            stats_version,
            need_version_rewrite_warn,
            sql,
            params,
        )
    }))
    .unwrap_or_else(|payload| {
        tidb_stats_handle_logutil::stats_logger().warn(
            "panic in execAnalyzeStmt",
            &[tidb_logutil::panic_field("error", &*payload), tidb_logutil::zap_stack()],
        );
        Ok((Vec::new(), Vec::new()))
    })
}

/// Go `RunAnalyzeStmtWithCtx`: [`run_analyze_stmt`] that stops when `ctx` is
/// cancelled. It recovers no panic: an unfinished statement must not look
/// finished. `ctx` must carry an internal source type.
///
/// # Errors
/// The statement failed or `ctx` was cancelled.
#[allow(clippy::too_many_arguments)]
pub fn run_analyze_stmt_with_ctx(
    ctx: &Context,
    context: &dyn AutoAnalyzeSessionContext,
    proc_ids: &dyn AutoAnalyzeProcIdGenerator,
    sys_proc_tracker: &Arc<dyn Tracker>,
    stats_version: i32,
    need_version_rewrite_warn: bool,
    sql: &str,
    params: &[SqlArg<'_>],
) -> AnalyzeResult {
    let process_id = proc_ids.auto_analyze_proc_id();
    let tracker = Arc::new(AutoAnalyzeTracker::new(Arc::clone(sys_proc_tracker)));
    let untracker = Arc::clone(&tracker);
    let (analyze_snapshot, prune_mode) = context.session_vars(|vars| {
        let snapshot = vars.get_system(tidb_vardef::tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT)?;
        Ok::<_, SqlExecError>((tidb_opt_on(&snapshot), vars.partition_prune_mode().to_owned()))
    })?;
    let options = [
        exec_option_for_analyze_version(stats_version, need_version_rewrite_warn, sql, params),
        get_analyze_snapshot_option(analyze_snapshot),
        get_partition_prune_mode_option(prune_mode),
        Arc::new(exec_option_use_cur_session),
        exec_option_with_sys_proc_track(
            process_id,
            Arc::new(move |id, process| tracker.track(id, process)),
            Arc::new(move |id| untracker.un_track(id)),
        ),
    ];
    let _kill_at_cancel = KillAtCancel::new(ctx, proc_ids, sys_proc_tracker, process_id);
    context.restricted_sql_executor().exec_restricted_sql(ctx, &options, sql, params)
}

/// Kills the process when its context is cancelled: some steps, like the
/// global stats merge, check only the SQL killer. If the context is cancelled
/// before the statement starts, the session clears the kill, but then checks
/// the context and does not run the statement.
struct KillAtCancel<'a> {
    stop: Option<tidb_gocontext::AfterFunc>,
    killed: tidb_goruntime::chan::Receiver<()>,
    proc_ids: &'a dyn AutoAnalyzeProcIdGenerator,
    process_id: u64,
}

impl<'a> KillAtCancel<'a> {
    fn new(
        ctx: &Context,
        proc_ids: &'a dyn AutoAnalyzeProcIdGenerator,
        sys_proc_tracker: &Arc<dyn Tracker>,
        process_id: u64,
    ) -> Self {
        let (done, killed) = tidb_goruntime::chan::bounded::<()>(0);
        let sys_proc_tracker = Arc::clone(sys_proc_tracker);
        let stop = ctx.after_func(move || {
            let _done = done;
            sys_proc_tracker.kill_sys_process(process_id);
        });
        Self { stop: Some(stop), killed, proc_ids, process_id }
    }
}

impl Drop for KillAtCancel<'_> {
    fn drop(&mut self) {
        // The kill must be over before the ID is released: a released ID can be
        // given to another process.
        if !self.stop.take().is_some_and(tidb_gocontext::AfterFunc::stop) {
            let _ = self.killed.recv();
        }
        self.proc_ids.release_auto_analyze_proc_id(self.process_id);
    }
}

/// Go `Runner` (b9c05e66744): runs the auto-analyze statements.
pub struct Runner<'a> {
    proc_ids: &'a dyn AutoAnalyzeProcIdGenerator,
    sys_proc_tracker: &'a Arc<dyn Tracker>,
    dispatcher: Option<&'a dyn Dispatcher>,
}

/// Go `NewRunner`: a [`Runner`] that tracks each statement in
/// `sys_proc_tracker` under an ID from `proc_ids`. With a `dispatcher` and
/// `tidb_enable_dist_task_auto_analyze` ON, the runner gives the statements to
/// the dispatcher and does not run them itself.
#[must_use]
pub fn new_runner<'a>(
    proc_ids: &'a dyn AutoAnalyzeProcIdGenerator,
    sys_proc_tracker: &'a Arc<dyn Tracker>,
    dispatcher: Option<&'a dyn Dispatcher>,
) -> Runner<'a> {
    Runner { proc_ids, sys_proc_tracker, dispatcher }
}

impl Runner<'_> {
    /// Go `Runner.AutoAnalyze`: runs one auto-analyze statement of table
    /// `table_id` in `context` and reports whether it succeeded.
    pub fn auto_analyze(
        &self,
        context: &dyn AutoAnalyzeSessionContext,
        stats_version: i32,
        need_version_rewrite_warn: bool,
        table_id: i64,
        sql: &str,
        params: &[SqlArg<'_>],
    ) -> bool {
        let start = Instant::now();
        let dispatcher = self
            .dispatcher
            .filter(|_| tidb_vardef::ENABLE_DIST_TASK_AUTO_ANALYZE.load(std::sync::atomic::Ordering::SeqCst));
        let result = match dispatcher {
            Some(dispatcher) => {
                // The node that runs the task does not know about the version rewrite. Log the
                // warning here, so that the task meta needs no field for it.
                if need_version_rewrite_warn {
                    warn_analyze_version_rewrite(sql, params);
                }
                dispatcher.dispatch(context, table_id, sql, params)
            }
            None => run_analyze_stmt(
                context,
                self.proc_ids,
                self.sys_proc_tracker,
                stats_version,
                need_version_rewrite_warn,
                sql,
                params,
            )
            .map(drop),
        };
        let elapsed = start.elapsed();
        // Go `metrics.AutoAnalyzeHistogram`: the one histogram the stats
        // metrics register.
        tidb_stats_handle_metrics::AUTO_ANALYZE_HISTOGRAM.observe(elapsed.as_secs_f64());
        let Err(error) = result else {
            AUTO_ANALYZE_COUNTER.with_label_values(&["succ"]).inc();
            return true;
        };
        tidb_stats_handle_logutil::stats_err_verbose_sample_logger().error(
            "auto analyze failed",
            &[
                Field::new("sql", Value::Str(escape_sql(sql, params).unwrap_or_default())),
                Field::duration("cost_time", elapsed),
                Field::new("error", Value::Str(error.to_string())),
            ],
        );
        AUTO_ANALYZE_COUNTER.with_label_values(&["failed"]).inc();
        false
    }
}

/// Go `GetAutoAnalyzeParameters`.
pub fn get_auto_analyze_parameters<C: AutoAnalyzeSessionContext + ?Sized>(context: &C) -> HashMap<String, String> {
    let sql = "select variable_name, variable_value from mysql.global_variables where variable_name in (%?, %?, %?)";
    let arguments = [
        SqlArg::from(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_RATIO),
        SqlArg::from(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_START_TIME),
        SqlArg::from(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_END_TIME),
    ];
    let Ok((rows, _)) = context.restricted_sql_executor().exec_restricted_sql(
        &*STATS_CONTEXT,
        &[],
        sql,
        &arguments,
    ) else {
        return HashMap::new();
    };
    rows.into_iter()
        .filter_map(|row| {
            let name = row.first()?.as_string()?.as_utf8().ok()?.to_owned();
            let value = row.get(1)?.as_string()?.as_utf8().ok()?.to_owned();
            Some((name, value))
        })
        .collect()
}

/// Go `ParseAutoAnalyzeRatio`.
pub fn parse_auto_analyze_ratio(ratio: &str) -> f64 {
    ratio
        .parse::<f64>()
        .map_or(tidb_vardef::defaults::DEF_AUTO_ANALYZE_RATIO, |ratio| {
            if ratio.is_nan() {
                ratio
            } else {
                ratio.max(0.0)
            }
        })
}

/// Go `ParseAutoAnalysisWindow`.
pub fn parse_auto_analysis_window(
    start: &str,
    end: &str,
) -> Result<(DateTime<FixedOffset>, DateTime<FixedOffset>), String> {
    let start = if start.is_empty() {
        tidb_vardef::defaults::DEF_AUTO_ANALYZE_START_TIME
    } else {
        start
    };
    let end = if end.is_empty() {
        tidb_vardef::defaults::DEF_AUTO_ANALYZE_END_TIME
    } else {
        end
    };
    let parse = |value: &str| {
        tidb_go_time_layout::parse(tidb_vardef::tidb_vars::FULL_DAY_TIME_FORMAT, value).map(|time| time.to_datetime())
    };
    Ok((parse(start)?, parse(end)?))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;

    use tidb_datatype::StringDatum;
use tidb_charset::Collation;
    use tidb_sqlexec::{
        get_exec_option, ExecutionContext, RecordSet, RestrictedSqlExecutor, SqlExecutor,
    };
    use tidb_sqlexec_mock::MockRestrictedSqlExecutor;
    use tidb_stats_handle_util::Generator;
    use tidb_syssession::SessionContext;

    use super::*;

    struct NoopSqlExecutor;

    impl SqlExecutor for NoopSqlExecutor {
        fn execute(
            &self,
            _context: &dyn ExecutionContext,
            _sql: &str,
        ) -> tidb_sqlexec::Result<Vec<Box<dyn RecordSet>>> {
            unreachable!("ordinary SQL is not used by auto-analyze exec")
        }

        fn execute_internal(
            &self,
            _context: &dyn ExecutionContext,
            _sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<Option<Box<dyn RecordSet>>> {
            unreachable!("ordinary SQL is not used by auto-analyze exec")
        }

        fn execute_stmt(
            &self,
            _context: &dyn ExecutionContext,
            _statement: &tidb_ast::Stmt,
        ) -> tidb_sqlexec::Result<Option<Box<dyn RecordSet>>> {
            unreachable!("ordinary SQL is not used by auto-analyze exec")
        }
    }

    struct SessionForTest {
        restricted: Arc<dyn RestrictedSqlExecutor>,
        registered: AtomicBool,
        vars: tidb_goruntime::sync::Mutex<tidb_syssession::SessionVars>,
    }

    impl SessionForTest {
        fn new(restricted: Arc<dyn RestrictedSqlExecutor>) -> Self {
            let mut vars = tidb_syssession::SessionVars::new();
            vars.set_system(tidb_vardef::tidb_vars::TIDB_PARTITION_PRUNE_MODE, "dynamic".to_owned()).unwrap();
            vars.set_system(tidb_vardef::tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT, "ON".to_owned()).unwrap();
            Self { restricted, registered: AtomicBool::new(false), vars: tidb_goruntime::sync::Mutex::new(vars) }
        }
    }

    impl tidb_syssession::SessionVarsProvider for SessionForTest {
        fn affected_rows(&self) -> u64 {
            0
        }

        fn with_session_vars(&self, f: &mut dyn FnMut(&mut tidb_syssession::SessionVars)) -> Result<(), SqlExecError> {
            f(&mut self.vars.lock().unwrap());
            Ok(())
        }
    }

    impl SessionContext for SessionForTest {
        fn close(&self) {}
        fn rollback_txn(&self, _context: &dyn ExecutionContext) {}
        fn has_prepared_txn_future(&self) -> bool {
            false
        }
        fn txn_valid(&self) -> Result<bool, SqlExecError> {
            Ok(false)
        }
        fn sql_executor(&self) -> Arc<dyn SqlExecutor> {
            Arc::new(NoopSqlExecutor)
        }
        fn restricted_sql_executor(&self) -> Arc<dyn RestrictedSqlExecutor> {
            Arc::clone(&self.restricted)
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
            self.registered.swap(true, Ordering::SeqCst)
        }
    }

    impl AutoAnalyzeSessionContext for SessionForTest {}

    /// The IDs a runner tracked, untracked and killed.
    #[derive(Default)]
    struct Recorded {
        tracked: Mutex<Vec<u64>>,
        untracked: Mutex<Vec<u64>>,
        killed: Mutex<Vec<u64>>,
    }

    impl Tracker for Recorded {
        fn track(&self, id: u64, _: Arc<dyn TrackProc>) -> Result<(), SqlExecError> {
            self.tracked.lock().unwrap().push(id);
            Ok(())
        }

        fn un_track(&self, id: u64) {
            self.untracked.lock().unwrap().push(id);
        }

        fn kill_sys_process(&self, id: u64) {
            self.killed.lock().unwrap().push(id);
        }
    }

    fn recorded() -> (Arc<Recorded>, Arc<dyn Tracker>) {
        let recorded = Arc::new(Recorded::default());
        (Arc::clone(&recorded), recorded)
    }

    #[test]
    fn source_exec_auto_analyzes_with_the_complete_option_set() {
        let restricted = Arc::new(MockRestrictedSqlExecutor::new());
        restricted
            .expect()
            .exec_restricted_sql(|_, options, sql, arguments| {
                assert_eq!(sql, "analyze table %n");
                assert_eq!(arguments.len(), 1);
                let option = get_exec_option(options);
                assert_eq!(option.analyze_ver, 2);
                assert_eq!(option.analyze_snapshot, Some(true));
                assert_eq!(option.partition_prune_mode, "dynamic");
                assert!(option.use_cur_session);
                assert_eq!(option.track_sys_proc_id, 41);
                let track = option.track_sys_proc.expect("tracking callback");
                let untrack = option.untrack_sys_proc.expect("untracking callback");
                track(41, Arc::new(())).unwrap();
                untrack(41);
                Ok((Vec::new(), Vec::new()))
            });
        let restricted_executor: Arc<dyn RestrictedSqlExecutor> = restricted.clone();
        let context = SessionForTest::new(restricted_executor);
        let released = Arc::new(AtomicU64::new(0));
        let released_by_generator = Arc::clone(&released);
        let generator = Generator::new(
            || 41,
            move |id| released_by_generator.store(id, Ordering::SeqCst),
        );
        let (recorded, tracker) = recorded();

        assert!(new_runner(&generator, &tracker, None).auto_analyze(
            &context,
            2,
            false,
            1,
            "analyze table %n",
            &[SqlArg::from("t")],
        ));
        assert_eq!(*recorded.tracked.lock().unwrap(), [41]);
        assert_eq!(*recorded.untracked.lock().unwrap(), [41]);
        assert!(recorded.killed.lock().unwrap().is_empty());
        assert_eq!(released.load(Ordering::SeqCst), 41);
    }

    #[test]
    fn source_legacy_rewrite_still_executes_as_version_two() {
        let restricted = Arc::new(MockRestrictedSqlExecutor::new());
        restricted.expect().exec_restricted_sql(|_, options, _, _| {
            assert_eq!(get_exec_option(options).analyze_ver, 2);
            Ok((Vec::new(), Vec::new()))
        });
        let context = SessionForTest::new(restricted);
        let generator = Generator::new(|| 42, |_| {});
        assert!(new_runner(&generator, &recorded().1, None).auto_analyze(
            &context,
            2,
            true,
            1,
            "analyze table %n partition %n",
            &[SqlArg::from("pt"), SqlArg::from("p0")],
        ));
    }

    #[test]
    fn source_kill_in_windows_propagates_the_interruption_and_releases_the_id() {
        let restricted = Arc::new(MockRestrictedSqlExecutor::new());
        restricted.expect().exec_restricted_sql(|_, _, _, _| {
            Err(Box::new(std::io::Error::other(
                "[executor:1317]Query execution was interrupted",
            )))
        });
        let context = SessionForTest::new(restricted);
        let released = Arc::new(AtomicU64::new(0));
        let released_by_generator = Arc::clone(&released);
        let generator = Generator::new(
            || 43,
            move |id| released_by_generator.store(id, Ordering::SeqCst),
        );
        let error = run_analyze_stmt(
            &context,
            &generator,
            &recorded().1,
            2,
            false,
            "analyze table %n",
            &[SqlArg::from("t1")],
        )
        .expect_err("window killer interrupts the restricted statement");
        assert!(error
            .to_string()
            .contains("Query execution was interrupted"));
        assert_eq!(released.load(Ordering::SeqCst), 43);
    }

    #[test]
    fn panic_recovery_returns_go_zero_values_and_releases_the_id() {
        let restricted = Arc::new(MockRestrictedSqlExecutor::new());
        restricted
            .expect()
            .exec_restricted_sql(|_, _, _, _| panic!("analyze executor panic"));
        let context = SessionForTest::new(restricted);
        let released = Arc::new(AtomicU64::new(0));
        let released_by_generator = Arc::clone(&released);
        let generator = Generator::new(
            || 44,
            move |id| released_by_generator.store(id, Ordering::SeqCst),
        );

        let (rows, fields) = run_analyze_stmt(
            &context,
            &generator,
            &recorded().1,
            2,
            false,
            "analyze table %n",
            &[SqlArg::from("t")],
        )
        .expect("Go's deferred recovery leaves unnamed returns at zero values");
        assert!(rows.is_empty());
        assert!(fields.is_empty());
        assert_eq!(released.load(Ordering::SeqCst), 44);
    }

    /// Go `RunAnalyzeStmtWithCtx`: the end of the context kills the process,
    /// and the ID is released only after that kill.
    #[test]
    fn a_cancelled_context_kills_the_process_before_its_id_is_released() {
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let restricted = Arc::new(MockRestrictedSqlExecutor::new());
        restricted.expect().exec_restricted_sql(move |context, _, _, _| {
            assert!(context.as_any().is::<Context>());
            cancel.cancel();
            Err(Box::new(std::io::Error::other("interrupted")))
        });
        let context = SessionForTest::new(restricted);
        let (recorded, tracker) = recorded();
        let killed_before_release = Arc::new(AtomicBool::new(false));
        let generator = {
            let (recorded, seen) = (Arc::clone(&recorded), Arc::clone(&killed_before_release));
            Generator::new(|| 45, move |_| seen.store(*recorded.killed.lock().unwrap() == [45], Ordering::SeqCst))
        };
        run_analyze_stmt_with_ctx(&ctx, &context, &generator, &tracker, 2, false, "analyze table %n", &[SqlArg::from("t")])
            .expect_err("the statement was interrupted");
        assert!(killed_before_release.load(Ordering::SeqCst));
    }

    /// Go `TestExecAutoAnalyzes`' dispatcher: with
    /// `tidb_enable_dist_task_auto_analyze` OFF the statement runs here; with
    /// it ON only the dispatcher sees it.
    #[test]
    fn the_variable_selects_the_dispatcher() {
        struct Refuse(AtomicU64);
        impl Dispatcher for Refuse {
            fn dispatch(
                &self,
                _: &dyn AutoAnalyzeSessionContext,
                table_id: i64,
                _: &str,
                _: &[SqlArg<'_>],
            ) -> Result<(), SqlExecError> {
                self.0.store(table_id as u64, Ordering::SeqCst);
                Err("unexpected dispatch".into())
            }
        }
        let restricted = Arc::new(MockRestrictedSqlExecutor::new());
        restricted.expect().exec_restricted_sql(|_, _, _, _| Ok((Vec::new(), Vec::new())));
        let context = SessionForTest::new(restricted);
        let generator = Generator::new(|| 46, |_| {});
        let tracker = recorded().1;
        let dispatcher = Refuse(AtomicU64::new(0));
        let runner = new_runner(&generator, &tracker, Some(&dispatcher));
        let analyze = || runner.auto_analyze(&context, 2, false, 7, "analyze table %n", &[SqlArg::from("t")]);
        let old = tidb_vardef::ENABLE_DIST_TASK_AUTO_ANALYZE.swap(false, Ordering::SeqCst);
        assert!(analyze());
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
        tidb_vardef::ENABLE_DIST_TASK_AUTO_ANALYZE.store(true, Ordering::SeqCst);
        assert!(!analyze());
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 7);
        tidb_vardef::ENABLE_DIST_TASK_AUTO_ANALYZE.store(old, Ordering::SeqCst);
    }

    #[test]
    fn parameters_ratio_and_window_match_go() {
        let restricted = Arc::new(MockRestrictedSqlExecutor::new());
        restricted
            .expect()
            .exec_restricted_sql(|_, _, _, arguments| {
                assert_eq!(arguments.len(), 3);
                let string = |value: &str| {
                    Datum::String(StringDatum::new(value.as_bytes(), Collation::Utf8Mb4Bin))
                };
                Ok((
                    vec![
                        vec![
                            string(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_RATIO),
                            string("0.75"),
                        ],
                        vec![
                            string(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_START_TIME),
                            string("01:00 +0800"),
                        ],
                        vec![
                            string(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_END_TIME),
                            string("02:00 +0800"),
                        ],
                    ],
                    Vec::new(),
                ))
            });
        let context = SessionForTest::new(restricted);
        let parameters = get_auto_analyze_parameters(&context);
        assert_eq!(
            parameters[tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_RATIO],
            "0.75"
        );
        assert_eq!(parse_auto_analyze_ratio("bad"), 0.5);
        assert_eq!(parse_auto_analyze_ratio("-1"), 0.0);
        assert!(parse_auto_analyze_ratio("NaN").is_nan());
        let (start, end) = parse_auto_analysis_window("01:00 +0800", "02:00 +0800").unwrap();
        assert_eq!(
            start.format("%H:%M %z").to_string(),
            "01:00 +0800"
        );
        assert_eq!(end.format("%H:%M %z").to_string(), "02:00 +0800");
        let (start, end) = parse_auto_analysis_window("", "").unwrap();
        assert_eq!(
            start.format("%H:%M %z").to_string(),
            "00:00 +0000"
        );
        assert_eq!(end.format("%H:%M %z").to_string(), "23:59 +0000");
    }
}
