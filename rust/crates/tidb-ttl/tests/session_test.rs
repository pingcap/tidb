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

//! Transcreation of Go `pkg/ttl/session`'s tests
//! (`session_test.go`, `sysvar_test.go`).
//!
//! All three `session_test.go` tests reach TTL's behaviour through a live TiDB
//! (`testkit.CreateMockStore` plus a real session), which this workspace has no
//! counterpart for. Each is ported here against a scripted
//! [`SessionContext`](tidb_ttl::session::SessionContext) that records the SQL it
//! is handed, so the assertions land on exactly the behaviour `session.go`
//! owns — the statement sequence, the rollback rule, the phase transitions, the
//! time-zone short-circuit and the kill signal — rather than on the server that
//! executes them.
//!
//! Skipped, with what each would need:
//! - `TestSessionKill`'s outer half. Go starts `select sleep(123)`, polls
//!   `do.InfoSyncer().GetSessionManager().ShowProcessList()` until the
//!   statement appears, kills it and asserts the query returns `1`. That needs
//!   a running server, a session manager and the `sleep` builtin;
//!   `test_session_kill` below keeps the half `session.go` owns — that
//!   `KillStmt` raises `QueryInterrupted` on the session's `SQLKiller`.
//! - `TestSysVarTTLJobEnable`, `TestSysVarTTLScanBatchSize`,
//!   `TestSysVarTTLScanDeleteBatchSize`, `TestSysVarTTLScanDeleteLimit`. These
//!   four assert `pkg/sessionctx/variable`'s registration of
//!   `tidb_ttl_job_enable`, `tidb_ttl_scan_batch_size`,
//!   `tidb_ttl_delete_batch_size` and `tidb_ttl_delete_rate_limit`: that `SET
//!   @@global....` clamps out-of-range values and writes through to the
//!   `vardef` atomics. Not one line of `pkg/ttl/session` participates. They
//!   need the system-variable catalog plus a live session to run `SET`/`SELECT
//!   @@`, both outside this crate.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::sync::Arc;
use tidb_goruntime::sync::Mutex;


use tidb_sqlkiller::{KillSignal, SqlKiller};
use tidb_syssession::{GetSessionVars as _, SessionVars, SessionVarsProvider};
use tidb_vardef::sysvar::TIME_ZONE;
use tidb_timeutil::SessionTimeZone;

use tidb_ttl::session::{
    Session, SessionContext, SessionError, TtlSession, TxnMode,
};
use tidb_ttl_metrics::{new_phase_tracer, PhaseTracer, PhaseTracerExt};

/// The scripted stand-in for `sessionctx.Context`.
struct MockContext {
    executed: Mutex<Vec<String>>,
    /// Go `SessionVars.TTLJobID` at each statement.
    statement_job_ids: Mutex<Vec<String>>,
    /// SQL text that must fail, with the error it fails with.
    fail_on: Option<(String, String)>,
    killer: Arc<SqlKiller>,
    session_vars: Mutex<SessionVars>,
}

impl MockContext {
    fn new() -> Self {
        let mut vars = SessionVars::new();
        vars.set_system(TIME_ZONE, "Asia/Shanghai".to_owned()).unwrap();
        Self {
            executed: Mutex::new(Vec::new()),
            statement_job_ids: Mutex::default(),
            fail_on: None,
            killer: Arc::default(),
            session_vars: Mutex::new(vars),
        }
    }

    fn with_global_time_zone(name: &str) -> Self {
        let globals = tidb_variable::MockGlobalAccessor::new();
        globals.set_global_sys_var_only(TIME_ZONE, name.to_owned()).unwrap();
        let sctx = Self::new();
        sctx.session_vars.lock().unwrap().set_global_vars_accessor(Arc::new(globals));
        sctx
    }

    fn executed(&self) -> Vec<String> {
        self.executed.lock().unwrap().clone()
    }
}

/// `Asia/Shanghai`, resolved the way `GlobalTimeZone` resolves it.
fn shanghai() -> SessionTimeZone {
    tidb_timeutil::parse_time_zone("Asia/Shanghai").unwrap()
}

impl SessionVarsProvider for MockContext {
    fn affected_rows(&self) -> u64 {
        0
    }

    fn with_session_vars(&self, f: &mut dyn FnMut(&mut SessionVars)) -> tidb_sqlexec::Result<()> {
        f(&mut self.session_vars.lock().unwrap());
        Ok(())
    }
}

impl tidb_infoschema::LatestInfoSchema for MockContext {
    fn get_latest_info_schema(&self) -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        unimplemented!()
    }
}

impl SessionContext for MockContext {
    fn get_store(&self) -> tidb_ttl::session::Store {
        None
    }
    fn get_txn_info_schema(&self) -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        unimplemented!()
    }
    fn get_sql_executor(&self) -> &dyn tidb_sqlexec::SqlExecutor {
        self
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
}

/// The context's `GetSQLExecutor()`: records each statement and answers Go's
/// `nil` record set.
impl tidb_sqlexec::SqlExecutor for MockContext {
    fn execute(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        _sql: &str,
    ) -> tidb_sqlexec::Result<Vec<Box<dyn tidb_sqlexec::RecordSet>>> {
        unreachable!("ExecuteSQL runs ExecuteInternal")
    }

    fn execute_internal(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        _arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
        let ctx = context.as_any().downcast_ref::<tidb_gocontext::Context>().expect("ExecuteSQL passes its ctx");
        // Go `ExecuteSQL`'s `kv.WithInternalSourceType(ctx, kv.InternalTxnTTL)`.
        let source = tidb_kv::trace_context(ctx)
            .and_then(tikv_client::util::request_source_value)
            .expect("ExecuteSQL names its source");
        assert_eq!(source.source_type, "TTL");
        let job_id = self.session_vars.lock().unwrap().ttl_job_id.clone();
        self.statement_job_ids.lock().unwrap().push(job_id);
        // Go `executeStmtImpl`'s `if err := ctx.Err(); err != nil { return nil, err }`.
        if let Some(err) = ctx.err() {
            return Err(err.to_string().into());
        }
        self.executed.lock().unwrap().push(sql.to_owned());
        if let Some((failing, message)) = self.fail_on.as_ref() {
            if failing == sql {
                return Err(message.clone().into());
            }
        }
        Ok(None)
    }

    fn execute_stmt(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        _statement: &tidb_ast::Stmt,
    ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
        unreachable!("ExecuteSQL runs ExecuteInternal")
    }
}

/// A tracer that records every phase it leaves, in order.
struct RecordingTracer {
    tracer: PhaseTracer,
    left: Arc<Mutex<Vec<String>>>,
}

impl Default for RecordingTracer {
    fn default() -> Self {
        let left = Arc::new(Mutex::new(Vec::new()));
        let tracer = new_phase_tracer(Box::new(std::time::Instant::now), {
            let left = Arc::clone(&left);
            Box::new(move |phase, _| left.lock().unwrap().push(phase.to_owned()))
        });
        Self { tracer, left }
    }
}

impl RecordingTracer {
    fn get(&self) -> Option<&PhaseTracer> {
        Some(&self.tracer)
    }
}

/// Go `TestSessionRunInTxn`, without the live store.
///
/// Go asserts through the data: the first closure's insert is visible to a
/// second connection, the second closure returns `mockErr` and its insert is
/// not, and the third commits again. Visibility is the store's job; what
/// `RunInTxn` owns is that a successful body is bracketed by `BEGIN
/// OPTIMISTIC`/`COMMIT`, that a failing body is followed by `ROLLBACK` and its
/// error is returned verbatim, and that a later call is unaffected. Those are
/// the assertions here.
#[test]
fn test_session_run_in_txn() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let tracer = RecordingTracer::default();

    assert!(se
        .run_in_txn(&tidb_gocontext::Context::background(), &mut || Ok(()), TxnMode::OPTIMISTIC, tracer.get())
        .is_ok());
    assert_eq!(
        sctx.executed(),
        vec!["BEGIN OPTIMISTIC".to_owned(), "COMMIT".to_owned()]
    );

    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let err = se
        .run_in_txn(&tidb_gocontext::Context::background(), 
            &mut || Err(SessionError("mockErr".to_owned())),
            TxnMode::OPTIMISTIC,
            tracer.get(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), "mockErr");
    assert_eq!(
        sctx.executed(),
        vec!["BEGIN OPTIMISTIC".to_owned(), "ROLLBACK".to_owned()]
    );

    // A third transaction on a fresh session commits as the first one did.
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    assert!(se
        .run_in_txn(&tidb_gocontext::Context::background(), &mut || Ok(()), TxnMode::OPTIMISTIC, tracer.get())
        .is_ok());
    assert_eq!(
        sctx.executed(),
        vec!["BEGIN OPTIMISTIC".to_owned(), "COMMIT".to_owned()]
    );
}

/// `RunInTxn`'s pessimistic arm and its `default` arm, which Go's own tests
/// never reach but `session.go` spells out.
#[test]
fn test_run_in_txn_modes() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let tracer = RecordingTracer::default();
    assert!(se
        .run_in_txn(&tidb_gocontext::Context::background(), &mut || Ok(()), TxnMode::PESSIMISTIC, tracer.get())
        .is_ok());
    assert_eq!(
        sctx.executed(),
        vec!["BEGIN PESSIMISTIC".to_owned(), "COMMIT".to_owned()]
    );

    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let err = se
        .run_in_txn(&tidb_gocontext::Context::background(), &mut || Ok(()), TxnMode(7), tracer.get())
        .unwrap_err();
    assert_eq!(err.to_string(), "unknown transaction mode");
    // Go still rolls back: the `defer` runs even when only the mode check failed.
    assert_eq!(sctx.executed(), vec!["ROLLBACK".to_owned()]);
}

/// A `BEGIN` that fails is still followed by `ROLLBACK` — the case the Go
/// comment on the `defer` exists for.
#[test]
fn test_run_in_txn_rolls_back_a_failed_begin() {
    let mut sctx = MockContext::new();
    sctx.fail_on = Some(("BEGIN OPTIMISTIC".to_owned(), "killed".to_owned()));
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let tracer = RecordingTracer::default();

    let mut body_ran = false;
    let err = se
        .run_in_txn(&tidb_gocontext::Context::background(), 
            &mut || {
                body_ran = true;
                Ok(())
            },
            TxnMode::OPTIMISTIC,
            tracer.get(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), "killed");
    assert!(!body_ran);
    assert_eq!(
        sctx.executed(),
        vec!["BEGIN OPTIMISTIC".to_owned(), "ROLLBACK".to_owned()]
    );
}

/// The phase sequence `RunInTxn` drives the tracer through: Go's `defer
/// tracer.EnterPhase(tracer.Phase())` restores whatever phase the caller was
/// in, here `query`.
#[test]
fn test_run_in_txn_phases() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let tracer = RecordingTracer::default();
    tracer.get().enter_phase(tidb_ttl_metrics::PHASE_QUERY);

    se.run_in_txn(&tidb_gocontext::Context::background(), &mut || Ok(()), TxnMode::OPTIMISTIC, tracer.get())
        .unwrap();

    assert_eq!(
        *tracer.left.lock().unwrap(),
        vec!["query", "begin_txn", "other", "commit_txn", "other"]
    );
    assert_eq!(tracer.get().phase(), "query");
}

/// `GlobalTimeZone` parses the global variable through `timeutil`.
#[test]
fn test_session_global_time_zone() {
    let sctx = MockContext::with_global_time_zone("Asia/Shanghai");
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    assert_eq!(se.global_time_zone(&tidb_gocontext::Context::background()).unwrap(), shanghai());

    let sctx = MockContext::with_global_time_zone("+02:00");
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    assert_eq!(
        se.global_time_zone(&tidb_gocontext::Context::background()).unwrap(),
        SessionTimeZone::Fixed {
            name: "".into(),
            offset_secs: 2 * 3600,
        }
    );

    let sctx = MockContext::with_global_time_zone("Not/AZone");
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    assert!(se.global_time_zone(&tidb_gocontext::Context::background()).is_err());
}

/// Go `TestSessionKill`, reduced to the half `session.go` owns.
///
/// Go's outer loop needs a running server (see the module header); what
/// `KillStmt` itself does is raise `QueryInterrupted` on the session's killer.
#[test]
fn test_session_kill() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    assert_eq!(
        sctx.sql_killer().get_kill_signal(),
        KillSignal::UnspecifiedKillSignal
    );
    se.kill_stmt();
    assert_eq!(
        sctx.sql_killer().get_kill_signal(),
        KillSignal::QueryInterrupted
    );
}

/// `AvoidReuse` calls the hook `NewSession` was given.
#[test]
fn test_session_avoid_reuse() {
    let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = std::sync::Arc::clone(&called);
    let sctx = MockContext::new();
    let se = TtlSession::new(
        &sctx,
        Box::new(move || flag.store(true, std::sync::atomic::Ordering::SeqCst)),
    );
    se.avoid_reuse();
    assert!(called.load(std::sync::atomic::Ordering::SeqCst));
}

/// `GetSessionVars` and `GetSQLExecutor` answer the context's.
#[test]
fn test_session_forwards_session_handles() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    se.set_system_var("tidb_retry_limit", "3").unwrap();
    assert_eq!(sctx.get_system_var("tidb_retry_limit").unwrap(), "3");
    assert!(std::ptr::addr_eq(
        se.get_sql_executor(),
        sctx.get_sql_executor()
    ));
}

/// `ExecuteSQL` turns Go's `nil` record set into no rows.
#[test]
fn test_session_execute_sql_without_result_set() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let rows = se.execute_sql(&tidb_gocontext::Context::background(), "SET @@x=1", &[]).unwrap();
    assert!(rows.is_empty());
    assert_eq!(sctx.executed(), vec!["SET @@x=1".to_owned()]);
}

/// Go `ExecuteSQL` derives its context from the caller's: a statement of a
/// cancelled caller does not run.
#[test]
fn test_session_execute_sql_honors_the_callers_context() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let (ctx, cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
    cancel.cancel();
    let err = se.execute_sql(&ctx, "SET @@x=1", &[]).unwrap_err();
    assert_eq!(err.to_string(), "context canceled");
    assert!(sctx.executed().is_empty());
}

/// Go `TestTTLJobRUAttribution`: a statement runs under its context's job,
/// also when it fails; a transaction's BEGIN, body, COMMIT and ROLLBACK do;
/// and the session keeps no job afterwards.
#[test]
fn test_session_statements_run_under_their_contexts_job() {
    let mut sctx = MockContext::new();
    sctx.fail_on = Some(("bad".to_owned(), "injected".to_owned()));
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let background = tidb_gocontext::Context::background();
    let job = tidb_ttl::session::with_job_context(&background, "job-1");
    se.execute_sql(&background, "meta", &[]).unwrap();
    se.execute_sql(&job, "scan", &[]).unwrap();
    se.execute_sql(&tidb_ttl::session::with_job_context(&job, ""), "meta", &[]).unwrap();
    se.run_in_txn(&job, &mut || se.execute_sql(&job, "delete", &[]).map(|_| ()), TxnMode::OPTIMISTIC, None)
        .unwrap();
    se.run_in_txn(&job, &mut || se.execute_sql(&job, "bad", &[]).map(|_| ()), TxnMode::OPTIMISTIC, None)
        .unwrap_err();
    assert_eq!(sctx.session_vars.lock().unwrap().ttl_job_id, "");
    let executed = sctx.executed();
    assert_eq!(executed.last().map(String::as_str), Some("ROLLBACK"));
    let job_ids = sctx.statement_job_ids.lock().unwrap().clone();
    assert_eq!(job_ids[..3], ["", "job-1", ""]);
    // BEGIN, delete, COMMIT; BEGIN, bad, ROLLBACK.
    assert_eq!(job_ids[3..], ["job-1"; 6]);
}

/// `Now` reports the session location.
#[test]
fn test_session_now_uses_session_location() {
    let sctx = MockContext::new();
    let se = TtlSession::new(&sctx, Box::new(|| {}));
    let now = se.now();
    assert_eq!(now.location, shanghai());
    assert!(now.unix_nanos > 0);
}
