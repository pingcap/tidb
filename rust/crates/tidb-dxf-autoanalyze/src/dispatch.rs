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

//! Go `dispatch.go`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_dxf::{ExtraParams, TaskBase, AUTO_ANALYZE, TASK_STATE_SUCCEED};
use tidb_dxf_handle::HandleError;
use tidb_dxf_storage::TaskManager;
use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_goruntime::chan::Receiver;
use tidb_log::{Field, Value};
use tidb_model::TableInfo;
use tidb_sqlescape::SqlArg;
use tidb_sqlexec::{SqlExecError, Tracker};
use tidb_stats_handle_autoanalyze_exec::{AutoAnalyzeSessionContext, DispatchingSession};
use tidb_stats_handle_types::stats_cache::StatsCacheLoader;
use tidb_stats_handle_util::{AutoAnalyzeProcIdGenerator, AutoAnalyzeTracker};

use crate::proto::TaskMeta;
use crate::task_executor::Sessions;

/// Go `cancelRetryInterval`: how long to wait before trying to cancel a task
/// again.
const CANCEL_RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// Go `cancelWaitTimeout`: how long a killed statement waits for the end of
/// its task. DXF stops a cancelled task within seconds; the limit ends the
/// wait if this node cannot read the task.
const CANCEL_WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Go `Register`: registers the auto-analyze task type to DXF. `sessions` is
/// what the step executor asks of the session tier.
pub fn register(sessions: Sessions) {
    tidb_dxf_scheduler::register_scheduler_factory(
        AUTO_ANALYZE,
        Arc::new(|ctx, task, param| crate::scheduler::new_scheduler(ctx, task, param)),
    );
    tidb_dxf_taskexecutor::register_task_type(
        AUTO_ANALYZE,
        Arc::new(move |ctx, task, param| crate::task_executor::new_task_executor(ctx, task, param, sessions)),
    );
}

/// Whether a kill came from the shutdown of this node.
type KilledByShutdown = dyn Fn() -> bool + Send + Sync;

/// Go `Dispatcher`: runs the auto-analyze statements of a stats handle as DXF
/// tasks.
pub struct Dispatcher {
    stats_cache: Arc<dyn StatsCacheLoader>,
    proc_ids: Arc<dyn AutoAnalyzeProcIdGenerator + Send + Sync>,
    sys_proc_tracker: Arc<dyn Tracker>,
    killed_by_shutdown: Arc<KilledByShutdown>,
}

/// Go `NewDispatcher`. The dispatcher tracks each wait in `sys_proc_tracker`
/// under an ID from `proc_ids`, and loads the new stats into `stats_cache`
/// after a task succeeds. After a kill for which `killed_by_shutdown` reports
/// true, it leaves the task running.
#[must_use]
pub fn new_dispatcher(
    stats_cache: Arc<dyn StatsCacheLoader>,
    proc_ids: Arc<dyn AutoAnalyzeProcIdGenerator + Send + Sync>,
    sys_proc_tracker: Arc<dyn Tracker>,
    killed_by_shutdown: Arc<KilledByShutdown>,
) -> Dispatcher {
    Dispatcher { stats_cache, proc_ids, sys_proc_tracker, killed_by_shutdown }
}

impl tidb_stats_handle_autoanalyze_exec::Dispatcher for Dispatcher {
    fn dispatch(
        &self,
        sctx: &dyn AutoAnalyzeSessionContext,
        table_id: i64,
        sql: &str,
        params: &[SqlArg<'_>],
    ) -> Result<(), SqlExecError> {
        let session = sctx.dispatching_session();
        tidb_intest::assert_with_message(session.is_some(), "the session cannot show the statement of the task");
        let session = session.ok_or("the session cannot dispatch an auto analyze statement")?;
        let table = session.stats_session().get_latest_info_schema().table_info_by_id(table_id).ok_or_else(|| does_not_exist(table_id))?;
        let task_meta = new_task_meta(&table.read(), sql, params)?;
        self.run_as_task(session, task_meta)
    }
}

/// Runs a closure when dropped: Go's `defer`.
struct Defer<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Defer<F> {
    fn new(f: F) -> Self {
        Self(Some(f))
    }
}

impl<F: FnOnce()> Drop for Defer<F> {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}

fn does_not_exist(table_id: i64) -> SqlExecError {
    format!("table {table_id} does not exist").into()
}

impl Dispatcher {
    /// Go `runAsTask`: runs the statement as a DXF task and waits for it as
    /// an auto-analyze process, so that the slot of
    /// `tidb_auto_analyze_concurrency` stays taken and a kill reaches the
    /// task.
    fn run_as_task(&self, sctx: &dyn DispatchingSession, mut task_meta: TaskMeta) -> Result<(), SqlExecError> {
        // On an error DXF is not ready on this node yet. The priority queue analyzes the table again
        // later.
        let task_mgr = tidb_dxf_storage::get_dxf_svc_task_mgr()?;

        let proc_id = self.proc_ids.auto_analyze_proc_id();
        let _release = Defer::new(|| self.proc_ids.release_auto_analyze_proc_id(proc_id));
        task_meta.process_id = proc_id;
        let task_meta = task_meta;
        let meta = serde_json::to_vec(&task_meta)?;
        // The session still holds the runaway checker of its last statement, whose old deadline would
        // get the waiting process killed. Drop it before Track makes the session visible.
        sctx.forget_last_statement();
        let tracker = AutoAnalyzeTracker::new(Arc::clone(&self.sys_proc_tracker));
        tracker.track(proc_id, sctx.track_proc()?)?;
        // Untracking also resets the killer, so no kill signal is left to the next user of the
        // session.
        let _untrack = Defer::new(|| tracker.un_track(proc_id));
        // Tracking resets the killer, so the channel must be taken after it.
        let sql_killer = sctx.sql_killer();
        let killed = sql_killer.get_kill_event_chan();
        let _shown = Defer::new(show_as_running(sctx, &task_meta));
        // A graceful shutdown sets the flag, then kills the processes that show. A process that shows
        // only after that kill stops here: no later kill would end its wait.
        if (self.killed_by_shutdown)() {
            return Err("auto analyze stopped because TiDB shuts down".into());
        }

        let keyspace = sctx.store_keyspace();
        let ctx = tidb_kv::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_DIST_TASK);
        if tidb_kv::is_user_ks(&keyspace) {
            // A DXF service node cannot ask the nodes of this keyspace to flush their stats deltas, so
            // flush them before submitting, as ANALYZE does.
            flush_stats_delta(sctx, &task_meta)
                .map_err(|error| format!("flush stats delta before dispatching auto analyze: {error}"))?;
        }
        // The task keys of a table share a prefix, by which active_task finds them, and end in a UUID:
        // DXF refuses a key that an earlier task has used.
        let key_prefix = format!("{keyspace}/{AUTO_ANALYZE}/{}/", task_meta.table_id);
        let start = Instant::now();
        // A stats owner that shut down or failed can have left a task that covers this statement. If
        // that task succeeds, the statement is done.
        let active = active_task(&ctx, &task_mgr, &key_prefix, &task_meta)?;
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/autoanalyze/afterFindActiveTask", &mut ());
        let wait = |task: &TaskBase| wait_task(&ctx, task, &killed, &self.killed_by_shutdown);
        let adopted = active.filter(|task| wait(task).1.is_ok());
        let is_adopted = adopted.is_some();
        let (task, stopped, mut result) = match adopted {
            Some(task) => (task, false, Ok(())),
            None => {
                // A kill up to here ends the statement before it has a task of its own.
                if let Some(killed) = sql_killer.handle_signal() {
                    return Err(killed.into());
                }
                let task = submit_task(&ctx, &format!("{key_prefix}{}", uuid::Uuid::new_v4()), &keyspace, &meta)?;
                let (stopped, result) = wait(&task);
                (task, stopped, result)
            }
        };
        if result.is_ok() {
            // The statement ran on another node, which does not update the stats cache of this node.
            // Without this load, the priority queue can analyze the table again from the old stats.
            result = self.load_table_stats(sctx, task_meta.table_id);
        }
        if let Some(killed) = sql_killer.handle_signal() {
            result = Err(killed.into());
        }
        if stopped && tidb_config_kerneltype::is_next_gen() {
            fail_left_jobs(sctx, &task_meta, proc_id);
        }
        let mut fields = vec![
            Field::int("taskID", task.id),
            Field::string("taskKey", &task.key),
            Field::bool("adopted", is_adopted),
            Field::string("sql", &task_meta.sql),
            Field::new("params", Value::Array(task_meta.params.iter().cloned().map(Value::Str).collect())),
            Field::duration("cost", start.elapsed()),
        ];
        fields.extend(result.as_ref().err().map(tidb_logutil::zap_error));
        tidb_stats_handle_logutil::stats_logger().info("auto analyze dispatched through DXF", &fields);
        result
    }

    /// Go `loadTableStats`: loads the stats of the table and its partitions
    /// from the storage into the stats cache.
    fn load_table_stats(&self, sctx: &dyn DispatchingSession, table_id: i64) -> Result<(), SqlExecError> {
        // Nothing to load for a table that is gone.
        let latest_schema = sctx.stats_session().get_latest_info_schema();
        let Some(table) = latest_schema.table_info_by_id(table_id) else { return Ok(()) };
        let ids = table.read().physical_table_ids();
        Ok(self.stats_cache.update(&latest_schema, &ids)?)
    }
}

/// Go `flushStatsDelta`: makes the TiDB nodes of this keyspace flush their
/// stats deltas of the table.
fn flush_stats_delta(sctx: &dyn DispatchingSession, meta: &TaskMeta) -> Result<(), SqlExecError> {
    let (db, table) = sctx.table_names(meta.db_id, meta.table_id).ok_or_else(|| does_not_exist(meta.table_id))?;
    sctx.flush_table_stats_delta_for_analyze(&db, &table)
}

/// Go `showAsRunning`: shows the statement as the running query of the
/// session until the returned function is called. The process list of this
/// node then shows it, and `tidb_max_auto_analyze_time` applies to it.
fn show_as_running<'a>(sctx: &'a dyn DispatchingSession, meta: &TaskMeta) -> Box<dyn FnOnce() + 'a> {
    let sql = tidb_sqlescape::escape_sql(&meta.sql, &meta.args())
        .map_or_else(|_| meta.sql.clone(), |sql| String::from_utf8_lossy(&sql).into_owned());
    sctx.show_as_running(&sql)
}

/// Go `newTaskMeta`: the task meta of the statement. The meta holds
/// identifiers only.
fn new_task_meta(table: &TableInfo, sql: &str, params: &[SqlArg<'_>]) -> Result<TaskMeta, SqlExecError> {
    let params = params
        .iter()
        .map(|param| match param {
            SqlArg::String(text) => Ok(String::from_utf8_lossy(text).into_owned()),
            _ => Err(format!("unexpected parameter {param:?} of the auto analyze statement").into()),
        })
        .collect::<Result<_, SqlExecError>>()?;
    Ok(TaskMeta { sql: sql.to_owned(), params, db_id: table.db_id, table_id: table.id, process_id: 0 })
}

/// Go `activeTask`: a pending or running task that covers the statement of
/// `meta`. Matching `key_prefix` is not enough: a former stats owner can have
/// left a task of the table that runs another statement, for example one that
/// analyzes other partitions.
fn active_task(
    ctx: &Context,
    task_mgr: &TaskManager,
    key_prefix: &str,
    meta: &TaskMeta,
) -> Result<Option<TaskBase>, SqlExecError> {
    let tasks = task_mgr.get_active_tasks_by_key_prefix(ctx, key_prefix)?;
    Ok(tasks.into_iter().find(|task| meta.covered_by(&task.meta)).map(|task| task.base))
}

/// Go `submitTask`: submits the statement as a task that runs on one node.
fn submit_task(ctx: &Context, task_key: &str, keyspace: &str, meta: &[u8]) -> Result<TaskBase, SqlExecError> {
    // The task asks for one slot whatever the build concurrency of its statement is: the scan and the
    // sampling of ANALYZE, most of its work, run in TiKV. It is non-preemptible: an interrupted
    // statement must run again from the start.
    let extra_params = ExtraParams { non_preemptible: true, ..ExtraParams::default() };
    tidb_dxf_handle::submit_task_with_extra_params(
        ctx,
        task_key,
        &AUTO_ANALYZE,
        keyspace,
        1,
        target_scope(),
        1,
        &extra_params,
        meta,
    )
    .map(|task| task.base)
    .map_err(|error| {
        // The task may have been created, do not leave it running unobserved.
        if let Err(cancel_error) = tidb_dxf_handle::cancel_task(ctx, task_key) {
            warn_cancel_failed(task_key, &cancel_error);
        }
        error.into()
    })
}

fn warn_cancel_failed(task_key: &str, error: &HandleError) {
    tidb_stats_handle_logutil::stats_logger().warn(
        "cancel auto analyze task failed",
        &[Field::string("taskKey", task_key), tidb_logutil::zap_error(error)],
    );
}

/// Go `targetScope`: the scope of the nodes that run the tasks. On the
/// classic kernel it is empty: DXF then prefers the background nodes, and the
/// scope of the stats owner does not limit the tasks.
fn target_scope() -> &'static str {
    if tidb_config_kerneltype::is_next_gen() {
        tidb_dxf_handle::NEXT_GEN_TARGET_SCOPE
    } else {
        ""
    }
}

/// Go `waitTask`: waits until the task succeeds, and reports whether the task
/// has stopped. A kill also cancels the task and waits for its end, at most
/// [`CANCEL_WAIT_TIMEOUT`]. If the kill comes from the shutdown of this node,
/// the task is not cancelled, and only the wait ends.
fn wait_task(
    ctx: &Context,
    task: &TaskBase,
    killed: &Receiver<()>,
    killed_by_shutdown: &Arc<KilledByShutdown>,
) -> (bool, Result<(), SqlExecError>) {
    let (wait_ctx, stop_waiting) = Context::with_cancel(ctx);
    let stop_waiting = Arc::new(stop_waiting);
    // The wait blocks this goroutine, so a helper goroutine ends it at a kill.
    let (helper_ctx, helper_killed, stop_at_kill) = (wait_ctx.clone(), killed.clone(), Arc::clone(&stop_waiting));
    tidb_goruntime::goroutine::spawn(move || {
        tidb_goruntime::select! {
            recv(helper_killed) -> _ => stop_at_kill.cancel(),
            recv(helper_ctx.done()) -> _ => {}
        }
    });
    let mut waited = tidb_dxf_handle::wait_task_done_or_paused_with_result(&wait_ctx, task.id);
    // At a shutdown, keep the task: the next stats owner waits for it. The task fails only if this
    // node runs the subtask, because the shutdown also kills that statement.
    if waited.is_err() && wait_ctx.err().is_some() && !killed_by_shutdown() {
        let (cancel_ctx, _cancel) = Context::with_timeout(ctx, CANCEL_WAIT_TIMEOUT);
        cancel_task(&cancel_ctx, &task.key);
        waited = tidb_dxf_handle::wait_task_done_or_paused_with_result(&cancel_ctx, task.id);
    }
    stop_waiting.cancel();
    match waited {
        // A task that did not succeed comes with an error.
        Err(error) => (matches!(error, HandleError::Task(_)), Err(error.into())),
        Ok(stopped) if stopped.base.state != TASK_STATE_SUCCEED => {
            (true, Err(format!("auto analyze task {} stopped with state {}", task.id, stopped.base.state).into()))
        }
        Ok(_) => (true, Ok(())),
    }
}

/// Go `failLeftJobs`: fails the unfinished jobs that a crashed next-gen DXF
/// service node leaves. The periodic cleanup skips them if the node restarts
/// with the same IP:Port.
fn fail_left_jobs(sctx: &dyn DispatchingSession, meta: &TaskMeta, proc_id: u64) {
    let Some((db, table)) = sctx.table_names(meta.db_id, meta.table_id) else { return };
    if let Err(error) = tidb_stats_handle_autoanalyze::analyze_jobs::fail_unfinished_analyze_jobs(
        sctx.stats_session(),
        &db,
        &table,
        proc_id,
    ) {
        tidb_stats_handle_logutil::stats_logger().warn(
            "fail the jobs left by an auto analyze task failed",
            &[Field::int("tableID", meta.table_id), tidb_logutil::zap_error(error)],
        );
    }
}

/// Go `cancelTask`: cancels the task, and tries again on failure until `ctx`
/// is done.
fn cancel_task(ctx: &Context, task_key: &str) {
    while let Err(error) = tidb_dxf_handle::cancel_task(ctx, task_key) {
        warn_cancel_failed(task_key, &error);
        tidb_goruntime::select! {
            recv(ctx.done()) -> _ => return,
            recv(tidb_goruntime::chan::after(CANCEL_RETRY_INTERVAL)) -> _ => {}
        }
    }
}
