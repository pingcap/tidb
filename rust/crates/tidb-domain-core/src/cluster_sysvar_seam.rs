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

//! The route a `SET GLOBAL` statement takes when the cluster's stored
//! sysvars live in `mysql.global_variables`, not just in this process.
//!
//! This is [`crate::cluster_account_seam`]'s twin for the same reason: a
//! `SET GLOBAL` run only against this node's in-memory
//! [`tidb_domain::global_sysvars::GlobalSysvars`] would answer `OK` to a client while
//! every other node in the cluster -- and this node itself, after a restart
//! -- never saw the change.
//!
//! # Ordering, mirroring the account seam exactly
//!
//! 1. open one transaction and read the cluster's own `mysql.global_variables`
//!    through it, building a *scratch* [`GlobalSysvars`] that is the
//!    cluster's current truth (not this node's possibly-stale copy);
//! 2. run the statement's assignments against that scratch table, which
//!    validates them (unknown name, wrong scope, wrong type/value) exactly as
//!    the in-process path already does;
//! 3. plan the row mutations that make `mysql.global_variables` equal the
//!    scratch table's new state, and commit them on that same transaction;
//! 4. only then announce the change on etcd and rebuild the node's live table
//!    from the stored rows ([`notify_update_sys_var_cache`]).
//!
//! The failure invariant is the same as the account seam's: nothing the node
//! serves reads from is touched until the 2PC has committed, and a statement
//! whose commit is rejected -- including a write conflict with a Go TiDB that
//! ran `SET GLOBAL` on the same variable at the same time -- leaves the live
//! table exactly as it was.

use std::sync::Arc;
use tidb_infoschema_issyncer::reload_signal::{ReloadCounters, ReloadError, ReloadLoop, ReloadWake};
use std::time::Duration;

use tidb_pd_client::{EtcdClient, KEY_OP_DEFAULT_RETRY_CNT, SYSVAR_UPDATE_KEY};
use tidb_domain::global_sysvars::GlobalSysvars;


/// Go `session.SetGlobalSysVar` over the domain: an assignment is validated
/// against [`PendingSysvarChange::table`], then committed.
pub trait ClusterSysvarWriter: Send + Sync {
    /// A copy of the node's sysvar cache, sharing its `SetGlobal` hooks, for
    /// one assignment.
    fn begin(&self) -> Result<Box<dyn PendingSysvarChange>, String>;
}

/// One global sysvar assignment, run against a copy of the node's cache
/// before it commits.
pub trait PendingSysvarChange {
    /// The copy of the cache the assignment runs against (Go `Validate` and
    /// `SetGlobalFromHook`).
    fn table(&self) -> GlobalSysvars;

    /// Go `replaceGlobalVariablesTableValue` for `name` (stored as `stored`)
    /// and the aliases its hooks moved (`SetGlobalSysVarOnly`), each on an
    /// internal session of `pool` (Go `ExecRestrictedSQL`), then
    /// `Domain.NotifyUpdateSysVarCache(true)`: the cache is rebuilt from
    /// `mysql.global_variables` and peers are told.
    fn commit(
        self: Box<Self>,
        name: &str,
        stored: &str,
        pool: &dyn tidb_stats_handle_storage::stats_read_writer::StatsSessionPool,
    ) -> Result<(), tidb_terror::MysqlError>;
}

/// Go `Domain.NotifyUpdateSysVarCache(true)`: peers are told, then this node
/// rebuilds its own cache. Both failures are only logged: the rows are already
/// durable, and every reader's own reload tick still finds them.
pub fn notify_update_sys_var_cache(notifier: Option<&EtcdClient>, live: &GlobalSysvars) {
    let notified = notifier.map(|etcd| {
        let ctx = tidb_gocontext::Context::background();
        tidb_ddl_util::put_kv_to_etcd(&ctx, etcd, KEY_OP_DEFAULT_RETRY_CNT, SYSVAR_UPDATE_KEY, b"", None)
    });
    if let Some(Err(error)) = notified {
        tidb_logutil::bg_logger()
            .warn("notify update sysvar cache failed", &[tidb_logutil::zap_error(error)]);
    }
    if let Err(error) = live.rebuild_sys_var_cache() {
        tidb_logutil::bg_logger()
            .error("rebuilding sysvar cache failed", &[tidb_logutil::zap_error(error)]);
    }
}

/// Go `rebuildSysVarCache`'s `do.sysSessionPool`: `live` reads the table
/// through `session_pool` from here on.
pub fn bind_sys_session_pool(live: &GlobalSysvars, session_pool: &Arc<crate::sys_session::DomainSysSessionPool>) {
    live.set_restricted_sql_executor(Arc::new(SysvarPoolExecutor(Arc::downgrade(session_pool))));
}

/// The background half of `mysql.global_variables` freshness: a thread that
/// periodically re-reads the whole table and republishes it into the node's
/// live [`GlobalSysvars`], plus an etcd-nudged wakeup.
///
/// Go source of truth: `pkg/domain/domain.go`'s `LoadSysVarCacheLoop`, which
/// selects between its own 30-second ticker and a `/tidb/sysvars` etcd watch
/// -- this is [`crate::cluster_privileges::load_privilege_in_loop`]'s same
/// tick-plus-nudge shape, aimed at Go's `rebuildSysVarCache` instead of the account registry. Without
/// this, a `SET GLOBAL` a Go peer runs is durable in `mysql.global_variables`
/// the instant it commits but invisible to THIS node until it restarts; with
/// it, the node notices within one tick (or one round trip, if its own etcd
/// watch fires).
///
/// `live` is the node's LIVE table every session already holds a clone of.
///
/// # Errors
/// The first rebuild's failure, a zero `interval`, or a goroutine that could
/// not be created.
pub fn load_sys_var_cache_loop(
    live: GlobalSysvars,
    session_pool: Arc<crate::sys_session::DomainSysSessionPool>,
    interval: Duration,
) -> Result<ReloadLoop, ReloadError> {
    // Each rebuild reads the table through the domain's system sessions
    // (`rebuildSysVarCache` -> `fetchTableValues`), the first one before the
    // loop starts, its failure the caller's.
    bind_sys_session_pool(&live, &session_pool);
    live.rebuild_sys_var_cache()
        .map_err(|error| ReloadError::Load("LoadSysVarCacheLoop", error.to_string()))?;
    load_sys_var_cache_in_loop(
        interval,
        Box::new(move || live.rebuild_sys_var_cache().map(|()| true).map_err(|error| error.to_string())),
    )
}

/// The loop of [`load_sys_var_cache_loop`], over one `reload` pass, which
/// answers whether it published anything.
///
/// # Errors
/// A zero `interval`, or a goroutine that could not be created.
pub fn load_sys_var_cache_in_loop(
    interval: Duration,
    mut reload: Box<dyn FnMut() -> Result<bool, String> + Send>,
) -> Result<ReloadLoop, ReloadError> {
    ReloadLoop::spawn("LoadSysVarCacheLoop", interval, move |signal, counters: Arc<ReloadCounters>| {
        tidb_worker_stack::sql_worker_thread("sysvar-reloader").spawn(tidb_util::misc::recovered(
            "domain",
            "LoadSysVarCacheLoop",
            tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "LoadSysVarCacheLoop exited.", move || {
                while signal.wait(interval) != ReloadWake::Stop {
                    // Go: integration tests with several stores in one
                    // process skip the rebuild.
                    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/domain/skipLoadSysVarCacheLoop")
                        .is_some_and(|value| value.bool())
                    {
                        continue;
                    }
                    let reloaded = reload();
                    tidb_metrics::domain::LOAD_SYS_VAR_CACHE_COUNTER
                        .with_label_values(&[tidb_metrics::ret_label(&reloaded)])
                        .inc();
                    counters.record(&reloaded);
                    if let Err(error) = reloaded {
                        tidb_logutil::bg_logger()
                            .warn("LoadSysVarCacheLoop failed", &[tidb_logutil::zap_error(error)]);
                    }
                }
            }),
        ))
    })
}

#[cfg(test)]
mod reloader_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration as StdDuration;

    /// The loop over a fake read of the table.
    fn loop_over(
        live: GlobalSysvars,
        interval: Duration,
        mut read: Box<dyn FnMut() -> Result<Vec<(String, String)>, String> + Send>,
    ) -> Result<ReloadLoop, ReloadError> {
        load_sys_var_cache_in_loop(
            interval,
            Box::new(move || {
                live.replace_from(&GlobalSysvars::from_cluster_rows(read()?));
                Ok(true)
            }),
        )
    }

    /// The failed etcd puts to `endpoint` that were counted as retryable.
    fn failed_puts(endpoint: &str) -> f64 {
        use prometheus::core::Collector as _;
        let families = tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.collect();
        let metrics = families.iter().flat_map(|family| family.get_metric());
        metrics
            .filter(|metric| metric.get_label().iter().any(|label| label.value().contains(endpoint)))
            .map(|metric| metric.get_counter().get_value())
            .sum()
    }

    /// Go `NotifyUpdateSysVarCache` and `notifyUpdatePrivilege` put their key
    /// with `PutKVToEtcd`, which tries `KeyOpDefaultRetryCnt` times: one lost
    /// request leaves no peer waiting for its own tick.
    #[test]
    fn announcements_are_retried_as_go_does() {
        // Two ports without a listener.
        let ports = [0, 1].map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let endpoints = ports.map(|port| port.local_addr().unwrap().to_string());
        let [sysvars, privileges] =
            endpoints.each_ref().map(|endpoint| EtcdClient::connect(
                [endpoint],
                StdDuration::from_millis(200),
                tidb_kv::driver::tikv_store::process_io_runtime().unwrap(),
            ).unwrap());
        notify_update_sys_var_cache(Some(&sysvars), &GlobalSysvars::new());
        crate::cluster_account_seam::notify_privilege_update(
            Some(&privileges),
            &crate::cluster_privileges::PrivilegeEvent::default(),
        );
        assert_eq!(endpoints.map(|endpoint| failed_puts(&endpoint)), [5.0, 5.0]);
    }

    #[test]
    fn a_reload_pass_publishes_a_fresh_read_into_the_live_table() {
        if tidb_test_isolation::isolate_process_globals() {
            return;
        }
        let live = GlobalSysvars::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let read_calls = Arc::clone(&calls);
        let mut reloader = loop_over(
            live.clone(),
            StdDuration::from_millis(5),
            Box::new(move || {
                read_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![(
                    "require_secure_transport".to_owned(),
                    "ON".to_owned(),
                )])
            }),
        )
        .expect("a nonzero interval spawns");
        // Wait for at least one pass rather than a fixed sleep: the interval
        // is short, but a loaded CI box can still be slower than one tick.
        let deadline = std::time::Instant::now() + StdDuration::from_secs(2);
        while calls.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(StdDuration::from_millis(2));
        }
        reloader.shutdown().expect("shutdown joins cleanly");
        assert!(calls.load(Ordering::SeqCst) >= 1);
        assert_eq!(live.get("require_secure_transport").as_deref(), Ok("ON"));
        assert!(reloader.stats().reloads >= 1);
    }

    /// Go `skipLoadSysVarCacheLoop`: while on, a tick does not rebuild.
    #[test]
    fn skip_load_sys_var_cache_loop_skips_the_rebuild() {
        let _guard = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/domain/skipLoadSysVarCacheLoop",
            "return(true)",
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let read_calls = Arc::clone(&calls);
        let mut reloader = loop_over(
            GlobalSysvars::new(),
            StdDuration::from_millis(5),
            Box::new(move || {
                read_calls.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            }),
        )
        .expect("a nonzero interval spawns");
        tidb_goruntime::proc::sleep(StdDuration::from_millis(100));
        reloader.shutdown().expect("shutdown joins cleanly");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(reloader.stats().passes, 0);
    }

    #[test]
    fn a_failed_read_leaves_the_live_table_untouched() {
        if tidb_test_isolation::isolate_process_globals() {
            return;
        }
        let live = GlobalSysvars::new();
        live.set("autocommit", "OFF".to_owned())
            .expect("a known GLOBAL-scoped variable sets cleanly");
        let mut reloader = loop_over(
            live.clone(),
            StdDuration::from_millis(5),
            Box::new(|| Err("cluster unreachable".to_owned())),
        )
        .expect("a nonzero interval spawns");
        let deadline = std::time::Instant::now() + StdDuration::from_secs(2);
        while reloader.stats().failures == 0 && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(StdDuration::from_millis(2));
        }
        reloader.shutdown().expect("shutdown joins cleanly");
        assert_eq!(live.get("autocommit").as_deref(), Ok("OFF"));
        assert!(reloader.stats().failures >= 1);
    }

    #[test]
    fn zero_interval_is_refused() {
        let live = GlobalSysvars::new();
        match loop_over(
            live,
            Duration::ZERO,
            Box::new(|| Ok(Vec::new())),
        ) {
            Err(ReloadError::ZeroInterval(_)) => {}
            Err(other) => panic!("wrong refusal reason: {other}"),
            Ok(_) => panic!("a zero interval must not spin the reload thread"),
        }
    }

    /// `mysql.global_variables` as a stub: its answer, and how often it was read.
    #[derive(Default)]
    struct StoredRows {
        value: tidb_goruntime::sync::Mutex<Option<&'static str>>,
        reads: AtomicUsize,
        /// Held by a test to stop a read after it has taken its answer.
        gate: tidb_goruntime::sync::Mutex<()>,
    }

    impl tidb_sqlexec::RestrictedSqlExecutor for StoredRows {
        fn parse_with_params(
            &self,
            _: &dyn tidb_sqlexec::ExecutionContext,
            _: &str,
            _: &[tidb_sqlescape::SqlArg<'_>],
        ) -> tidb_sqlexec::Result<tidb_ast::Stmt> {
            Err("not used".into())
        }
        fn exec_restricted_stmt(
            &self,
            _: &dyn tidb_sqlexec::ExecutionContext,
            _: &tidb_ast::Stmt,
            _: &[tidb_sqlexec::OptionFuncAlias],
        ) -> tidb_sqlexec::Result<(Vec<Vec<tidb_datatype::Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
            Err("not used".into())
        }
        fn exec_restricted_sql(
            &self,
            _: &dyn tidb_sqlexec::ExecutionContext,
            _: &[tidb_sqlexec::OptionFuncAlias],
            _: &str,
            _: &[tidb_sqlescape::SqlArg<'_>],
        ) -> tidb_sqlexec::Result<(Vec<Vec<tidb_datatype::Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
            let value = *self.value.lock().unwrap();
            self.reads.fetch_add(1, Ordering::SeqCst);
            drop(self.gate.lock().unwrap());
            let value = value.ok_or("the table cannot be read")?;
            let row = ["auto_increment_increment", value].map(|text| tidb_datatype::Datum::new_string_datum(text));
            Ok((vec![row.into()], Vec::new()))
        }
    }

    fn live_over(stored: &Arc<StoredRows>) -> GlobalSysvars {
        let live = GlobalSysvars::new();
        live.set_restricted_sql_executor(Arc::clone(stored) as _);
        live
    }

    /// Go `NotifyUpdateSysVarCache(true)`: one read of the table, and a
    /// failed one leaves the cache as it was.
    #[test]
    fn a_committed_assignment_rebuilds_the_cache_from_one_read() {
        let stored = Arc::new(StoredRows::default());
        let live = live_over(&stored);
        *stored.value.lock().unwrap() = Some("3");
        notify_update_sys_var_cache(None, &live);
        assert_eq!(live.get("auto_increment_increment").as_deref(), Ok("3"));
        assert_eq!(stored.reads.load(Ordering::SeqCst), 1);
        *stored.value.lock().unwrap() = None;
        notify_update_sys_var_cache(None, &live);
        assert_eq!(live.get("auto_increment_increment").as_deref(), Ok("3"));
    }

    /// Go's `rebuildLock`: a rebuild that read the table before an assignment
    /// committed cannot end after the assignment's own rebuild.
    #[test]
    fn a_slow_rebuild_does_not_undo_a_later_assignment() {
        let stored = Arc::new(StoredRows::default());
        let live = live_over(&stored);
        *stored.value.lock().unwrap() = Some("1");
        let gate = stored.gate.lock().unwrap();
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| live.rebuild_sys_var_cache().unwrap());
            while stored.reads.load(Ordering::SeqCst) == 0 {
                tidb_goruntime::proc::sleep(StdDuration::from_millis(1));
            }
            *stored.value.lock().unwrap() = Some("2");
            scope.spawn(|| notify_update_sys_var_cache(None, &live));
            tidb_goruntime::proc::sleep(StdDuration::from_millis(20));
            drop(gate);
        });
        assert_eq!(live.get("auto_increment_increment").as_deref(), Ok("2"));
    }
}

/// Go `Domain.sysSessionPool`: get a session for fetchTableValues and return
/// it after execution. Weak ownership avoids a domain/pool/cache cycle.
struct SysvarPoolExecutor(std::sync::Weak<crate::sys_session::DomainSysSessionPool>);
impl SysvarPoolExecutor {
    /// Go `Domain.rebuildSysVarCache`: sysSessionPool.Get and deferred Put.
    fn with_executor<T>(
        &self,
        run: impl FnOnce(&dyn tidb_sqlexec::RestrictedSqlExecutor) -> tidb_sqlexec::Result<T>,
    ) -> tidb_sqlexec::Result<T> {
        let pool = self.0.upgrade().ok_or("sysvar session pool is closed")?;
        let session = pool.get()?;
        let result =
            session.with_session_context(|context| run(context.restricted_sql_executor().as_ref()));
        pool.put(&session);
        result
    }
}
impl tidb_sqlexec::RestrictedSqlExecutor for SysvarPoolExecutor {
    /// Go `sqlexec.RestrictedSQLExecutor.ParseWithParams`.
    fn parse_with_params(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<tidb_ast::Stmt> {
        self.with_executor(|exec| exec.parse_with_params(context, sql, args))
    }
    /// Go `sqlexec.RestrictedSQLExecutor.ExecRestrictedStmt`.
    fn exec_restricted_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        stmt: &tidb_ast::Stmt,
        options: &[tidb_sqlexec::OptionFuncAlias],
    ) -> tidb_sqlexec::Result<(
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    )> {
        self.with_executor(|exec| exec.exec_restricted_stmt(context, stmt, options))
    }
    /// Go `sqlexec.RestrictedSQLExecutor.ExecRestrictedSQL`.
    fn exec_restricted_sql(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<(
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    )> {
        self.with_executor(|exec| exec.exec_restricted_sql(context, options, sql, args))
    }
}
