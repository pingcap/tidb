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

//! Go `pkg/ttl/ttlworker/session.go`.
//!
//! `// boundary:` Go's `withSession` wraps the session's executor with
//! `statshandle.AttachStatsCollector` so TTL deletes feed the stats delta;
//! the Rust internal session records its own deltas, so there is no
//! collector to attach.

use tidb_sqlescape::SqlArg;
use tidb_datatype::DatumRow as _;
use std::sync::Arc;

use tidb_datatype::Datum;
use tidb_log::{Field, Value};
use tidb_logutil::bg_logger;
use tidb_timer::go_time::GoTime;
use tidb_ttl::cache::table::{new_physical_table, PhysicalTable};
use tidb_ttl::session::{SessionError, TtlSession, TxnMode};
use tidb_ttl_metrics::{PhaseTracer, PhaseTracerExt, PHASE_CHECK_TTL, PHASE_OTHER, PHASE_QUERY};

use crate::{session_now, Result, SctxRef, Session, SysSessionContext};

/// Go `syssession.Pool` as this package uses it, its session type erased.
pub trait SessionPool: Send + Sync {
    /// Go `withSession(pool, fn)`: a pooled session, prepared for TTL work
    /// and restored afterwards.
    fn with_session(&self, f: &mut dyn FnMut(&Session) -> Result<()>) -> Result<()>;

    /// The pool's keyspace's values of the vardef global statics (Go
    /// `vardef.TTL*`), which a multi-keyspace node keeps per keyspace
    /// (design §6.3).
    fn vardef(&self) -> Arc<tidb_vardef::VardefSnapshot> {
        tidb_vardef::snapshot::process()
    }

    /// Go `globalDelRateLimiter`: the delete rate limiter the keyspace's
    /// delete workers share.
    fn del_rate_limiter(&self) -> Arc<dyn crate::del::DelRateLimiter> {
        Arc::clone(&crate::del::GLOBAL_DEL_RATE_LIMITER) as Arc<dyn crate::del::DelRateLimiter>
    }
}

/// A `syssession.Pool` of [`SysSessionContext`]s, with its keyspace's vardef
/// values and the delete rate limiter they set.
pub struct SysSessionPool<C: SysSessionContext + ?Sized + 'static>(
    pub Arc<dyn tidb_syssession::Pool<C>>,
    pub Arc<tidb_vardef::VardefSnapshot>,
    pub Arc<crate::del::DefaultDelRateLimiter>,
);

impl<C: SysSessionContext + ?Sized + 'static> SysSessionPool<C> {
    /// The pool over `pool` for the keyspace whose vardef values are
    /// `vardef`.
    pub fn new(pool: Arc<dyn tidb_syssession::Pool<C>>, vardef: Arc<tidb_vardef::VardefSnapshot>) -> Self {
        let limiter = Arc::new(crate::del::new_del_rate_limiter_for(Arc::clone(&vardef)));
        Self(pool, vardef, limiter)
    }
}

impl<C: SysSessionContext + ?Sized + 'static> SessionPool for SysSessionPool<C> {
    fn vardef(&self) -> Arc<tidb_vardef::VardefSnapshot> {
        Arc::clone(&self.1)
    }

    fn del_rate_limiter(&self) -> Arc<dyn crate::del::DelRateLimiter> {
        Arc::clone(&self.2) as Arc<dyn crate::del::DelRateLimiter>
    }

    fn with_session(&self, f: &mut dyn FnMut(&Session) -> Result<()>) -> Result<()> {
        let mut outcome: Result<()> = Ok(());
        let pooled = self.0.with_session(&mut |s: &tidb_syssession::Session<C>| {
            let proxy = s.clone();
            let result = s.with_session_context(|sctx: &C| -> std::result::Result<Result<()>, tidb_syssession::SysSessionError> {
                let se = TtlSession::new(SctxRef(sctx.ttl_session_context()), Box::new(move || proxy.avoid_reuse()));
                let se: &Session = &se;
                let restore = match prepare_session(se) {
                    Ok(restore) => restore,
                    Err(err) => return Ok(Err(err)),
                };
                let result = f(se);
                // Go `defer terror.Call(restore)`.
                if let Err(err) = restore(se) {
                    tidb_logutil::terror_log(&err);
                }
                Ok(result)
            });
            match result {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => {
                    outcome = Err(err.clone());
                    Err(Box::new(SessionError(err)) as tidb_sqlexec::SqlExecError)
                }
                Err(err) => Err(Box::new(err) as tidb_sqlexec::SqlExecError),
            }
        });
        match (outcome, pooled) {
            (Err(err), _) => Err(err),
            (Ok(()), Err(err)) => Err(err.to_string()),
            (Ok(()), Ok(())) => Ok(()),
        }
    }
}

/// Go `withSession`.
pub fn with_session(pool: &dyn SessionPool, f: &mut dyn FnMut(&Session) -> Result<()>) -> Result<()> {
    pool.with_session(f)
}

fn exec(ctx: &tidb_gocontext::Context, se: &Session, sql: &str, args: &[SqlArg<'_>]) -> Result<Vec<Vec<Datum>>> {
    se.execute_sql(ctx, sql, args).map_err(|err| err.to_string())
}

type Restore = Box<dyn FnOnce(&Session) -> Result<()>>;

/// What Go's `prepareSession` restore closure captures. Each flag is set
/// right before its SET runs: a SET may take effect even when it returns an
/// error, so a failed setup still restores it.
#[derive(Default)]
struct PreparedSession {
    original_retry_limit: i64,
    original_enable_1pc: bool,
    original_enable_async_commit: bool,
    original_time_zone: String,
    original_isolation_read_engines: String,
    restore_retry_limit: bool,
    restore_enable_1pc: bool,
    restore_enable_async_commit: bool,
    restore_time_zone: bool,
    restore_isolation_read_engines: bool,
}

impl PreparedSession {
    /// Go `prepareSession`'s `restore`.
    fn restore(&self, se: &Session) -> Result<()> {
        let mut restore_err: Option<String> = None;
        let mut restore_var = |name: &str, sql: &str, args: &[SqlArg<'_>]| {
            let Err(err) = exec(&tidb_gocontext::Context::background(), se, sql, args) else {
                return;
            };
            bg_logger().warn(
                "fail to restore TTL session variable",
                &[Field::new("variable", Value::Str(name.to_owned())), Field::new("error", Value::Str(err.clone()))],
            );
            restore_err = Some(multierr_append(restore_err.take(), format!("restore {name}: {err}")));
        };
        if self.restore_retry_limit {
            restore_var("tidb_retry_limit", &format!("set tidb_retry_limit={}", self.original_retry_limit), &[]);
        }
        if self.restore_enable_1pc && !self.original_enable_1pc {
            restore_var("tidb_enable_1pc", "set tidb_enable_1pc=OFF", &[]);
        }
        if self.restore_enable_async_commit && !self.original_enable_async_commit {
            restore_var("tidb_enable_async_commit", "set tidb_enable_async_commit=OFF", &[]);
        }
        if self.restore_time_zone {
            restore_var("time_zone", "set @@time_zone=%?", &[SqlArg::from(&self.original_time_zone)]);
        }
        if self.restore_isolation_read_engines {
            restore_var(
                "tidb_isolation_read_engines",
                "set tidb_isolation_read_engines=%?",
                &[SqlArg::from(&self.original_isolation_read_engines)],
            );
        }
        match restore_err {
            Some(err) => {
                se.avoid_reuse();
                Err(err)
            }
            None => Ok(()),
        }
    }

    /// Go `prepareSession`'s `cleanupOnError`.
    fn cleanup_on_error(&self, se: &Session, setup_err: String) -> Result<Restore> {
        let restore_err = self.restore(se).err();
        // A SET statement may have taken effect even when its execution returned
        // an error. Never put a partially prepared session back into the pool.
        se.avoid_reuse();
        Err(match restore_err {
            Some(restore_err) => multierr_append(Some(setup_err), restore_err),
            None => setup_err,
        })
    }
}

/// Go `multierr.Append(err, next)` as its `Error()` text.
fn multierr_append(err: Option<String>, next: String) -> String {
    match err {
        Some(err) => format!("{err}; {next}"),
        None => next,
    }
}

/// Go `prepareSession`: retry limit 0, 1PC and async commit on, no explicit
/// transaction, UTC, every read engine; the returned restore undoes it.
pub fn prepare_session(se: &Session) -> Result<Restore> {
    let vars = se.get_session_vars();
    let mut prepared = PreparedSession {
        original_retry_limit: vars.retry_limit(),
        original_enable_1pc: vars.enable_1pc(),
        original_enable_async_commit: vars.enable_async_commit(),
        ..PreparedSession::default()
    };
    let background = tidb_gocontext::Context::background();

    // store and set the retry limit to 0
    prepared.restore_retry_limit = true;
    if let Err(err) = exec(&background, se, "set tidb_retry_limit=0", &[]) {
        return prepared.cleanup_on_error(se, err);
    }

    // set enable 1pc to ON
    prepared.restore_enable_1pc = true;
    if let Err(err) = exec(&background, se, "set tidb_enable_1pc=ON", &[]) {
        return prepared.cleanup_on_error(se, err);
    }

    // set enable async commit to ON
    prepared.restore_enable_async_commit = true;
    if let Err(err) = exec(&background, se, "set tidb_enable_async_commit=ON", &[]) {
        return prepared.cleanup_on_error(se, err);
    }

    // Force rollback the session to guarantee the session is not in any explicit transaction
    if let Err(err) = exec(&background, se, "ROLLBACK", &[]) {
        return prepared.cleanup_on_error(se, err);
    }

    // set the time zone to UTC
    let rows = match exec(&background, se, "select @@time_zone", &[]) {
        Ok(rows) => rows,
        Err(err) => return prepared.cleanup_on_error(se, err),
    };
    if rows.is_empty() || rows[0].is_empty() {
        return prepared.cleanup_on_error(se, "failed to get time_zone variable".to_owned());
    }
    prepared.original_time_zone = rows[0].get_string(0);

    prepared.restore_time_zone = true;
    if let Err(err) = exec(&background, se, "set @@time_zone='UTC'", &[]) {
        return prepared.cleanup_on_error(se, err);
    }

    // allow the session in TTL to use all read engines.
    if !se.get_session_vars().isolation_read_engines_are_all() {
        let rows = match exec(&background, se, "select @@tidb_isolation_read_engines", &[]) {
            Ok(rows) => rows,
            Err(err) => return prepared.cleanup_on_error(se, err),
        };
        if rows.is_empty() || rows[0].is_empty() {
            return prepared.cleanup_on_error(se, "failed to get tidb_isolation_read_engines variable".to_owned());
        }
        prepared.original_isolation_read_engines = rows[0].get_string(0);

        prepared.restore_isolation_read_engines = true;
        if let Err(err) = exec(&background, se, "set tidb_isolation_read_engines='tikv,tiflash,tidb'", &[]) {
            return prepared.cleanup_on_error(se, err);
        }
    }

    Ok(Box::new(move |se: &Session| prepared.restore(se)))
}

/// Go `ttlTableSession`: a session bound to one table and expire time.
pub struct TableSession<'a> {
    /// Go's embedded `session.Session`.
    pub session: &'a Session,
    tbl: &'a PhysicalTable,
    expire: GoTime,
}

/// Go `newTableSession`.
pub fn new_table_session<'a>(se: &'a Session, tbl: &'a PhysicalTable, expire: &GoTime) -> TableSession<'a> {
    TableSession {
        session: se,
        tbl,
        expire: expire.clone(),
    }
}

/// The restore Go's `NewScanSession` returns.
pub type ScanRestore = Box<dyn FnOnce(&Session) -> Result<()>>;

/// Go `NewScanSession`: one scan concurrency, no paging.
pub fn new_scan_session<'a>(
    ctx: &tidb_gocontext::Context,
    se: &'a Session,
    tbl: &'a PhysicalTable,
    expire: &GoTime,
) -> Result<(TableSession<'a>, ScanRestore)> {
    let orig_concurrency = se.get_session_vars().distsql_scan_concurrency();
    let orig_paging = se.get_session_vars().enable_paging();
    let orig_internal_sql_scan_user_table = se.get_session_vars().internal_sql_scan_user_table();
    se.get_session_vars().set_internal_sql_scan_user_table(true);
    let restore = move |se: &Session| -> Result<()> {
        se.get_session_vars().set_internal_sql_scan_user_table(orig_internal_sql_scan_user_table);
        let mut err = exec(
            &tidb_gocontext::Context::background(),
            se,
            "set @@tidb_distsql_scan_concurrency=%?",
            &[SqlArg::Signed(orig_concurrency)],
        )
        .err();
        if let Some(err) = &err {
            tidb_logutil::terror_log(err);
            se.avoid_reuse();
        }
        if let Err(tmp_err) = exec(&tidb_gocontext::Context::background(), se, "set @@tidb_enable_paging=%?", &[SqlArg::Signed(i64::from(orig_paging))]) {
            err = Some(match err {
                Some(err) => format!("{err}; {tmp_err}"),
                None => tmp_err,
            });
            se.avoid_reuse();
        }
        err.map_or(Ok(()), Err)
    };

    // Set the distsql scan concurrency to 1 to reduce the number of cop tasks in TTL scan.
    if let Err(err) = exec(ctx, se, "set @@tidb_distsql_scan_concurrency=1", &[]) {
        if let Err(restore_err) = restore(se) {
            tidb_logutil::terror_log(&restore_err);
        }
        // The SET may have taken effect before returning an error. Even if the
        // best-effort restore succeeds, do not return this session to the pool.
        se.avoid_reuse();
        return Err(err);
    }

    // Disable tidb_enable_paging because we have already had a `LIMIT` in the SQL to limit the result set.
    // If `tidb_enable_paging` is enabled, it may have multiple cop tasks even in one region that makes some extra
    // processed keys in TiKV side, see issue: https://github.com/pingcap/tidb/issues/58342.
    // Disable it to make the scan more efficient.
    if let Err(err) = exec(ctx, se, "set @@tidb_enable_paging=OFF", &[]) {
        if let Err(restore_err) = restore(se) {
            tidb_logutil::terror_log(&restore_err);
        }
        se.avoid_reuse();
        return Err(err);
    }

    Ok((new_table_session(se, tbl, expire), Box::new(restore)))
}

impl TableSession<'_> {
    /// Go `ExecuteSQLWithCheck`: the rows, whether a failure may be retried,
    /// and the failure.
    pub fn execute_sql_with_check(
        &self,
        ctx: &tidb_gocontext::Context,
        tracer: Option<&PhaseTracer>,
        sql: &str,
    ) -> (Vec<Vec<Datum>>, bool, Option<String>) {
        let restore_phase = tracer.phase();
        let result = self.execute_sql_with_check_inner(ctx, tracer, sql);
        tracer.enter_phase(&restore_phase);
        result
    }

    fn execute_sql_with_check_inner(
        &self,
        ctx: &tidb_gocontext::Context,
        tracer: Option<&PhaseTracer>,
        sql: &str,
    ) -> (Vec<Vec<Datum>>, bool, Option<String>) {
        tracer.enter_phase(PHASE_OTHER);
        if !self.session.get_session_vars().vardef().enable_ttl_job().load(std::sync::atomic::Ordering::SeqCst) {
            return (Vec::new(), false, Some("global TTL job is disabled".to_owned()));
        }

        let mut result = Vec::new();
        let mut should_retry = true;
        let err = self.session.run_in_txn(
            ctx,
            &mut || {
                tracer.enter_phase(PHASE_QUERY);
                let restore_phase = tracer.phase();
                let rows = self.session.execute_sql(ctx, sql, &[]);
                tracer.enter_phase(PHASE_CHECK_TTL);
                // We must check the configuration after ExecuteSQL because of MDL and the meta the current transaction used
                // can only be determined after executed one query.
                if let Err(validate_err) = validate_ttl_work(ctx, self.session, self.tbl, &self.expire) {
                    should_retry = false;
                    tracer.enter_phase(&restore_phase);
                    return Err(SessionError(format!(
                        "table '{}.{}' meta changed, should abort current job: {validate_err}",
                        self.tbl.schema.original(),
                        self.tbl.name_original()
                    )));
                }
                tracer.enter_phase(&restore_phase);
                result = rows?;
                Ok(())
            },
            TxnMode::OPTIMISTIC,
            tracer,
        );
        if let Err(err) = err {
            return (Vec::new(), should_retry, Some(err.to_string()));
        }
        (result, false, None)
    }
}

/// Go `tbl.EvalExpireTime(ctx, se, now)` over a Go `time.Time`.
pub fn eval_expire_time(ctx: &tidb_gocontext::Context, tbl: &PhysicalTable, se: &Session, now: &GoTime) -> Result<GoTime> {
    let expire = tbl
        .eval_expire_time(ctx, se, &now.instant())
        .map_err(|err| err.to_string())?;
    Ok(GoTime::from_instant(expire, now.location()))
}

/// Go `validateTTLWork`: whether the table's TTL meta still allows the work
/// that `tbl` and `expire` describe.
pub fn validate_ttl_work(ctx: &tidb_gocontext::Context, s: &Session, tbl: &PhysicalTable, expire: &GoTime) -> Result<()> {
    let new_tbl_info = s
        .session_info_schema()
        .0
        .table_info_by_name(&tbl.schema, &tbl.name())?;

    if tbl.table_info_ptr_eq(&new_tbl_info) {
        return Ok(());
    }

    if tbl.table_info.read().id != new_tbl_info.read().id {
        return Err("table id changed".to_owned());
    }

    let new_ttl_tbl = new_physical_table(tbl.schema.clone(), &new_tbl_info, tbl.partition.clone())
        .map_err(|err| err.to_string())?;

    if new_ttl_tbl.id != tbl.id {
        return Err("physical id changed".to_owned());
    }

    if !tbl.partition.lowercase().is_empty() {
        let new_name = new_ttl_tbl.partition_def.as_ref().map(|def| def.name.lowercase().to_owned());
        let old_name = tbl.partition_def.as_ref().map(|def| def.name.lowercase().to_owned());
        if new_name != old_name {
            return Err("partition name changed".to_owned());
        }
    }

    let ttl_info = |tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>| {
        tbl_info.read().ttl_info.as_ref().map(|ttl| {
            let ttl = ttl.read();
            (ttl.enable, ttl.interval_expr_str.clone(), ttl.interval_time_unit)
        })
    };
    let (new_enable, new_expr, new_unit) = ttl_info(&new_ttl_tbl.table_info).unwrap_or_default();
    if !new_enable {
        return Err("table TTL disabled".to_owned());
    }

    // Scanned keys must still bind to the same columns in the DELETE predicate.
    // Checking inside the transaction also rolls back a DELETE built with stale names.
    if new_ttl_tbl.key_columns.len() != tbl.key_columns.len() {
        return Err("key column count changed".to_owned());
    }
    for (col, new_col) in tbl.key_columns.iter().zip(&new_ttl_tbl.key_columns) {
        if col.id != new_col.id || col.name.lowercase() != new_col.name.lowercase() || !col.field_type.equal(&new_col.field_type) {
            return Err("key column changed".to_owned());
        }
    }

    let column_name = |tbl: &PhysicalTable| {
        tbl.time_column
            .as_ref()
            .map(|column| column.name.lowercase().to_owned())
            .unwrap_or_default()
    };
    if column_name(&new_ttl_tbl) != column_name(tbl) {
        return Err("time column name changed".to_owned());
    }

    let (_, old_expr, old_unit) = ttl_info(&tbl.table_info).unwrap_or_default();
    if new_expr != old_expr || new_unit != old_unit {
        let new_expire_time = eval_expire_time(ctx, &new_ttl_tbl, s, &session_now(s))?;
        if new_expire_time.before(expire) {
            return Err("expire interval changed".to_owned());
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SessionVars;
    use tidb_goruntime::sync::Mutex;
    use tidb_timeutil::SessionTimeZone;

    /// Go `prepareSessionMock` with `failAfterExecuteSession` folded in: the
    /// session variables the TTL session setup reads and writes, and an
    /// injected failure after the `fail_at`-th execution of `fail_sql`
    /// (applied first, as Go's wrapper runs the inner session before failing).
    #[derive(Default)]
    struct MockState {
        time_zone: String,
        isolation_read_engines: String,
        retry_limit: i64,
        enable_1pc: bool,
        enable_async_commit: bool,
        internal_sql_scan_user_table: bool,
        fail_sql: String,
        fail_at: usize,
        seen: usize,
        avoided: bool,
        executed: Vec<String>,
    }

    #[derive(Default)]
    struct MockSession(Mutex<MockState>);

    impl MockSession {
        /// Go `newPrepareSessionMock(t, timeZone)`.
        fn new_prepare(time_zone: &str) -> Self {
            Self(Mutex::new(MockState {
                time_zone: time_zone.to_owned(),
                isolation_read_engines: "tikv".to_owned(),
                retry_limit: 7,
                ..MockState::default()
            }))
        }

        fn state(&self) -> tidb_goruntime::sync::MutexGuard<'_, MockState> {
            self.0.lock().unwrap()
        }

        fn fail_after(&self, sql: &str, at: usize) {
            let mut state = self.state();
            state.fail_sql = sql.to_owned();
            state.fail_at = at;
            state.seen = 0;
        }

        fn apply(state: &mut MockState, sql: &str, args: &[SqlArg<'_>]) -> Result<Vec<Vec<Datum>>> {
            let arg = || tidb_sqlescape::must_escape_sql_text("%?", args).trim_matches('\'').to_owned();
            let lower = sql.to_lowercase();
            match lower.as_str() {
                "select @@time_zone" => return Ok(vec![vec![Datum::new_string_datum(state.time_zone.clone().into_bytes())]]),
                "select @@tidb_isolation_read_engines" => {
                    return Ok(vec![vec![Datum::new_string_datum(state.isolation_read_engines.clone().into_bytes())]]);
                }
                "set tidb_enable_1pc=on" => state.enable_1pc = true,
                "set tidb_enable_1pc=off" => state.enable_1pc = false,
                "set tidb_enable_async_commit=on" => state.enable_async_commit = true,
                "set tidb_enable_async_commit=off" => state.enable_async_commit = false,
                "set @@time_zone='utc'" => state.time_zone = "UTC".to_owned(),
                "set @@time_zone=%?" => state.time_zone = arg(),
                "set tidb_isolation_read_engines='tikv,tiflash,tidb'" => {
                    state.isolation_read_engines = "tikv,tiflash,tidb".to_owned();
                }
                "set tidb_isolation_read_engines=%?" => state.isolation_read_engines = arg(),
                "rollback"
                | "set @@tidb_distsql_scan_concurrency=1"
                | "set @@tidb_enable_paging=off"
                | "set @@tidb_distsql_scan_concurrency=%?"
                | "set @@tidb_enable_paging=%?" => {}
                _ => {
                    let value = lower
                        .strip_prefix("set tidb_retry_limit=")
                        .ok_or_else(|| format!("unexpected SQL: {sql}"))?;
                    state.retry_limit = value.parse().map_err(|err: std::num::ParseIntError| err.to_string())?;
                }
            }
            Ok(Vec::new())
        }

        fn engines(&self) -> String {
            self.state().isolation_read_engines.clone()
        }
    }

    impl SessionVars for MockSession {
        fn affected_rows(&self) -> u64 {
            0
        }
        fn location(&self) -> SessionTimeZone {
            SessionTimeZone::Local
        }
        fn retry_limit(&self) -> i64 {
            self.state().retry_limit
        }
        fn enable_1pc(&self) -> bool {
            self.state().enable_1pc
        }
        fn enable_async_commit(&self) -> bool {
            self.state().enable_async_commit
        }
        fn isolation_read_engines_are_all(&self) -> bool {
            let engines = self.engines();
            ["tidb", "tikv", "tiflash"].iter().all(|engine| engines.split(',').any(|e| e.trim() == *engine))
        }
        fn distsql_scan_concurrency(&self) -> i64 {
            15
        }
        fn enable_paging(&self) -> bool {
            true
        }
        fn internal_sql_scan_user_table(&self) -> bool {
            self.state().internal_sql_scan_user_table
        }
        fn set_internal_sql_scan_user_table(&self, value: bool) {
            self.state().internal_sql_scan_user_table = value;
        }
    }

    impl tidb_ttl::session::Session for MockSession {
        type Store = crate::Store;
        type InfoSchema = crate::InfoSchemaRef;
        type SessionVars = dyn SessionVars;

        fn get_store(&self) -> crate::Store {
            None
        }
        fn get_session_vars(&self) -> &(dyn SessionVars + 'static) {
            self
        }
        fn get_latest_info_schema(&self) -> crate::InfoSchemaRef {
            unimplemented!()
        }
        fn session_info_schema(&self) -> crate::InfoSchemaRef {
            unimplemented!()
        }
        fn get_sql_executor(&self) -> &dyn tidb_sqlexec::SqlExecutor {
            unimplemented!()
        }
        fn execute_sql(&self, _ctx: &tidb_gocontext::Context, sql: &str, args: &[SqlArg<'_>]) -> tidb_ttl::session::Result<Vec<Vec<Datum>>> {
            let mut state = self.state();
            let rows = Self::apply(&mut state, sql, args).map_err(tidb_ttl::session::SessionError);
            state.executed.push(sql.to_owned());
            if rows.is_err() || !sql.eq_ignore_ascii_case(&state.fail_sql) {
                return rows;
            }
            state.seen += 1;
            if state.seen == state.fail_at {
                return Err(tidb_ttl::session::SessionError("injected session error".to_owned()));
            }
            rows
        }
        fn run_in_txn(
            &self,
            _ctx: &tidb_gocontext::Context,
            _body: &mut dyn FnMut() -> tidb_ttl::session::Result<()>,
            _txn_mode: tidb_ttl::session::TxnMode,
            _tracer: Option<&PhaseTracer>,
        ) -> tidb_ttl::session::Result<()> {
            unimplemented!()
        }
        fn global_time_zone(&self, _ctx: &tidb_gocontext::Context) -> tidb_ttl::session::Result<SessionTimeZone> {
            unimplemented!()
        }
        fn kill_stmt(&self) {}
        fn now(&self) -> tidb_ttl::session::SessionNow {
            unimplemented!()
        }
        fn avoid_reuse(&self) {
            self.state().avoided = true;
        }
        fn location(&self) -> SessionTimeZone {
            SessionTimeZone::Local
        }
    }

    fn assert_restored(se: &MockSession, case: &str) {
        let state = se.state();
        assert_eq!(state.time_zone, "Asia/Shanghai", "{case}");
        assert_eq!(state.retry_limit, 7, "{case}");
        assert!(!state.enable_1pc, "{case}");
        assert!(!state.enable_async_commit, "{case}");
        assert_eq!(state.isolation_read_engines, "tikv", "{case}");
    }

    /// Go `TestPrepareSessionUsesUTCAndRestoresState` (43b113e85ce).
    #[test]
    fn prepare_session_uses_utc_and_restores_state() {
        for time_zone in ["SYSTEM", "+08:00", "Asia/Shanghai"] {
            let se = MockSession::new_prepare(time_zone);
            let restore = prepare_session(&se).unwrap();
            {
                let state = se.state();
                assert_eq!(state.time_zone, "UTC");
                assert_eq!(state.retry_limit, 0);
                assert!(state.enable_1pc);
                assert!(state.enable_async_commit);
            }
            assert!(se.isolation_read_engines_are_all());

            restore(&se).unwrap();
            let state = se.state();
            assert_eq!(state.time_zone, time_zone);
            assert_eq!(state.retry_limit, 7);
            assert!(!state.enable_1pc);
            assert!(!state.enable_async_commit);
            assert_eq!(state.isolation_read_engines, "tikv");
            assert!(!state.avoided);
        }
    }

    /// Go `TestPrepareSessionFailureCannotPollutePool`.
    #[test]
    fn prepare_session_failure_cannot_pollute_pool() {
        for fail_sql in [
            "set tidb_retry_limit=0",
            "set tidb_enable_1pc=ON",
            "set tidb_enable_async_commit=ON",
            "ROLLBACK",
            "select @@time_zone",
            "set @@time_zone='UTC'",
            "select @@tidb_isolation_read_engines",
            "set tidb_isolation_read_engines='tikv,tiflash,tidb'",
        ] {
            let se = MockSession::new_prepare("Asia/Shanghai");
            se.fail_after(fail_sql, 1);
            let err = prepare_session(&se).err().unwrap_or_else(|| panic!("{fail_sql}: setup succeeded"));
            assert!(err.contains("injected session error"), "{fail_sql}: {err}");
            assert!(se.state().avoided, "{fail_sql}");
            // The failing statement is applied before its injected error.
            // Cleanup still restores every variable whose setup may have
            // taken effect.
            assert_restored(&se, fail_sql);
        }
    }

    /// Go `TestPrepareSessionRestoreFailureContinuesCleanup`.
    #[test]
    fn prepare_session_restore_failure_continues_cleanup() {
        let restore_sqls = [
            "set tidb_retry_limit=7",
            "set tidb_enable_1pc=OFF",
            "set tidb_enable_async_commit=OFF",
            "set @@time_zone=%?",
            "set tidb_isolation_read_engines=%?",
        ];
        for fail_sql in restore_sqls {
            let se = MockSession::new_prepare("Asia/Shanghai");
            let restore = prepare_session(&se).unwrap();
            se.fail_after(fail_sql, 1);
            assert!(restore(&se).is_err(), "{fail_sql}");
            assert!(se.state().avoided, "{fail_sql}");
            // Restoration never returns early: all five restore statements run.
            let executed = se.state().executed.clone();
            for sql in restore_sqls {
                assert!(executed.iter().any(|executed| executed == sql), "{fail_sql}: {sql} not run");
            }
            assert_restored(&se, fail_sql);
        }
    }

    /// Go `TestNewScanSessionRestoresStateAndDiscardsPartialSetup`.
    #[test]
    fn new_scan_session_restores_state_and_discards_partial_setup() {
        let tbl = PhysicalTable::default();
        let expire = GoTime::zero();
        let ctx = tidb_gocontext::Context::background();
        for original in [false, true] {
            let se = MockSession::default();
            se.state().internal_sql_scan_user_table = original;
            let (_, restore) = new_scan_session(&ctx, &se, &tbl, &expire).unwrap();
            assert!(se.state().internal_sql_scan_user_table);
            restore(&se).unwrap();
            assert_eq!(se.state().internal_sql_scan_user_table, original);
        }

        for fail_sql in ["set @@tidb_distsql_scan_concurrency=1", "set @@tidb_enable_paging=OFF"] {
            let se = MockSession::default();
            se.fail_after(fail_sql, 1);
            let err = new_scan_session(&ctx, &se, &tbl, &expire).err().unwrap_or_else(|| panic!("{fail_sql}"));
            assert!(err.contains("injected session error"), "{fail_sql}: {err}");
            assert!(se.state().avoided, "{fail_sql}");
        }

        // restore failure continues cleanup
        let se = MockSession::default();
        se.fail_after("set @@tidb_distsql_scan_concurrency=%?", 1);
        let (_, restore) = new_scan_session(&ctx, &se, &tbl, &expire).unwrap();
        assert!(restore(&se).unwrap_err().contains("injected session error"));
        assert!(se.state().avoided);
        assert!(se.state().executed.iter().any(|sql| sql == "set @@tidb_enable_paging=%?"));
    }
}
