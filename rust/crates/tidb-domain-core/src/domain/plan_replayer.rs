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

//! Go `pkg/domain/plan_replayer.go`: the capture tasks still to be dumped,
//! the workers that dump them, and the GC of dump files.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tidb_datatype::DatumRow as _;
use tidb_domain::plan_replayer::{exec_error, plan_replayer_ctx, PlanReplayerDumpTask, COLLECTORS_WITH_TASKS};
use tidb_goruntime::chan::{Receiver, Sender};
use tidb_goruntime::sync::{Mutex, RwLock};
use tidb_log::{Field, Value};
use tidb_logutil::zap_error;
use tidb_replayer::PlanReplayerTaskKey;
use tidb_sqlescape::SqlArg;
use tidb_sqlexec::{RestrictedSqlExecutor, SqlExecutor};
use tidb_stats_handle_metrics::domain_metrics;
use tidb_terror::MysqlError;

use super::plan_replayer_dump::{dump_plan_replayer_info, with_dump_session};
use super::{Domain, DomainWorker, UsageWorkerStop};
use crate::sys_session::{DomainSysSession, DomainSysSessionPool};

/// Go `planReplayerHandleLease`.
const PLAN_REPLAYER_HANDLE_LEASE: Duration = Duration::from_secs(10);

/// Runs `run` on one of the domain's system sessions: Go gives the
/// collector, each worker and the GC a session of its own (`createSessions`).
pub(super) fn with_sctx<T>(
    pool: &DomainSysSessionPool,
    run: impl FnOnce(&dyn DomainSysSession) -> Result<T, MysqlError>,
) -> Result<T, MysqlError> {
    pool.with_session(|session| {
        session.with_session_context(|sctx| Ok::<_, tidb_syssession::SysSessionError>(run(sctx)))
    })
    .map_err(|error| MysqlError::of_cause(&error))?
}

/// Go `exec.ExecuteInternal(ctx, sql, args...)` and `DrainRecordSet`.
fn execute_internal(
    pool: &DomainSysSessionPool,
    sql: &str,
    args: &[&str],
) -> Result<Vec<Vec<tidb_datatype::Datum>>, MysqlError> {
    let args: Vec<_> = args.iter().map(|arg| SqlArg::from(*arg)).collect();
    with_sctx(pool, |sctx| {
        tidb_sqlexec::exec_sql(&plan_replayer_ctx(), sctx.sql_executor().as_ref(), sql, &args).map_err(exec_error)
    })
}

/// Go `exec.ExecRestrictedSQL(ctx1, nil, sql, args...)` with its rows dropped.
fn exec_restricted_sql(exec: &dyn RestrictedSqlExecutor, sql: &str, args: &[&str]) -> Result<(), MysqlError> {
    let args: Vec<_> = args.iter().map(|arg| SqlArg::from(*arg)).collect();
    exec.exec_restricted_sql(&plan_replayer_ctx(), &[], sql, &args).map(drop).map_err(exec_error)
}

fn capture_logger() -> tidb_log::Logger {
    tidb_logutil::with_category(&tidb_logutil::bg_logger(), "plan-replayer-capture")
}

fn digest_fields(key: &PlanReplayerTaskKey) -> [Field; 2] {
    [
        Field::string("sql-digest", key.sql_digest.as_str()),
        Field::string("plan-digest", key.plan_digest.as_str()),
    ]
}

/// Go `parseTime`: the time in a dump file's name, between its last `_` and
/// its last `.`.
fn parse_time(s: &str) -> Result<DateTime<Utc>, String> {
    let nanos = s
        .rfind('_')
        .zip(s.rfind('.'))
        .and_then(|(start, end)| s.get(start + 1..end))
        .and_then(|digits| digits.parse().ok());
    nanos.map(DateTime::from_timestamp_nanos).ok_or_else(|| format!("failed to parse the file :{s}"))
}

/// Go `dumpFileGcChecker` is used to gc dump file in circle.
/// For now it is used by `plan replayer` and `trace plan` statement.
pub struct DumpFileGcChecker {
    mu: Mutex<()>,
    gc_lease: Duration,
    paths: Vec<String>,
    /// Go `sctx` and `planReplayerTaskStatus`, which
    /// `SetupDumpFileGCChecker` sets together.
    status: OnceLock<(Arc<DomainSysSessionPool>, Arc<PlanReplayerDumpTaskStatus>)>,
}

impl DumpFileGcChecker {
    /// Go `&dumpFileGcChecker{gcLease: ..., paths: ...}`.
    #[must_use]
    pub fn new(gc_lease: Duration, paths: Vec<String>) -> Self {
        Self { mu: Mutex::default(), gc_lease, paths, status: OnceLock::new() }
    }

    /// Go `GCDumpFiles` periodically cleans the outdated files for plan
    /// replayer and plan trace.
    pub fn gc_dump_files(&self, gc_duration_default: chrono::Duration, gc_duration_for_capture: chrono::Duration) {
        let _guard = self.mu.lock().unwrap_or_else(PoisonError::into_inner);
        for path in &self.paths {
            self.gc_dump_files_by_path(path, gc_duration_default, gc_duration_for_capture);
        }
    }

    fn gc_dump_files_by_path(
        &self,
        path: &str,
        gc_duration_default: chrono::Duration,
        gc_duration_for_capture: chrono::Duration,
    ) {
        let now = Utc::now();
        let gc_target_time_default = now - gc_duration_default;
        let gc_target_time_for_capture = now - gc_duration_for_capture;
        let logger = tidb_logutil::with_category(&tidb_logutil::bg_logger(), "dumpFileGcChecker");
        let storage = match tidb_planner_extstore::get_global_ext_storage() {
            Ok(storage) => storage,
            Err(error) => return logger.warn("get global ext storage failed", &[zap_error(error)]),
        };
        let ctx = tidb_gocontext::Context::background();
        let option = tidb_objstore::storeapi::WalkOption { sub_dir: path.to_owned(), ..Default::default() };
        let walked = storage.walk_dir(&ctx, Some(&option), &mut |file_name, _| {
            let base_name = file_name.rsplit('/').next().unwrap_or_default();
            let filename = Field::string("filename", file_name);
            let create_time = match parse_time(base_name) {
                Ok(create_time) => create_time,
                Err(error) => {
                    logger.warn("parseTime failed", &[zap_error(error), filename]);
                    return Ok(());
                }
            };
            let is_plan_replayer = base_name.contains("replayer");
            let is_plan_replayer_capture = base_name.contains("capture");
            let target = if is_plan_replayer && is_plan_replayer_capture {
                gc_target_time_for_capture
            } else {
                gc_target_time_default
            };
            if create_time > target {
                return Ok(());
            }
            if let Err(error) = storage.delete_file(&ctx, file_name) {
                logger.warn("remove file failed", &[zap_error(error), filename]);
                return Ok(());
            }
            tidb_logutil::bg_logger().info("dumpFileGcChecker successful", &[filename]);
            if let Some((sctx, status)) = self.status.get().filter(|_| is_plan_replayer) {
                delete_plan_replayer_status(sctx, base_name);
                status.clear_finished_task();
            }
            Ok(())
        });
        if let Err(error) = walked {
            logger.warn("walk dir failed", &[zap_error(error), Field::string("path", path)]);
        }
    }
}

fn delete_plan_replayer_status(pool: &DomainSysSessionPool, token: &str) {
    let deleted = with_sctx(pool, |sctx| {
        let sql = "delete from mysql.plan_replayer_status where token = %?";
        exec_restricted_sql(sctx.restricted_sql_executor().as_ref(), sql, &[token])
    });
    if let Err(error) = deleted {
        tidb_logutil::bg_logger().warn(
            "delete mysql.plan_replayer_status record failed",
            &[Field::string("token", token), zap_error(error.error_string())],
        );
    }
}

/// Go `insertPlanReplayerStatus`.
pub(super) fn insert_plan_replayer_status(dom: &Domain, exec: &dyn RestrictedSqlExecutor, records: &[PlanReplayerStatusRecord]) {
    let instance = match dom.server_info() {
        Some(syncer) => {
            let info = syncer.get_local_server_info();
            tidb_go_net::join_host_port_number(&info.static_info.ip, info.static_info.port as u64)
        }
        None => {
            tidb_logutil::bg_logger().warn("failed to get server info", &[zap_error("infoSyncer is not initialized")]);
            "unknown".to_owned()
        }
    };
    for record in records {
        if record.failed_reason.is_empty() {
            insert_plan_replayer_success_status_record(exec, &instance, record);
        } else {
            insert_plan_replayer_error_status_record(exec, &instance, record);
        }
    }
}

/// The line of a status record that was not written; `text` is its fields
/// between the digests and the instance.
fn log_insert_failed(record: &PlanReplayerStatusRecord, text: &[Field], instance: &str, error: &MysqlError) {
    let mut fields = vec![
        Field::string("sqlDigest", record.sql_digest.as_str()),
        Field::string("planDigest", record.plan_digest.as_str()),
    ];
    fields.extend_from_slice(text);
    fields.extend([Field::string("instance", instance), zap_error(error.error_string())]);
    tidb_logutil::bg_logger().warn("insert mysql.plan_replayer_status record failed", &fields);
}

fn insert_plan_replayer_error_status_record(
    exec: &dyn RestrictedSqlExecutor,
    instance: &str,
    record: &PlanReplayerStatusRecord,
) {
    let PlanReplayerStatusRecord { sql_digest, plan_digest, origin_sql, failed_reason, .. } = record;
    let inserted = exec_restricted_sql(
        exec,
        "insert into mysql.plan_replayer_status (sql_digest, plan_digest, origin_sql, fail_reason, instance) values (%?,%?,%?,%?,%?)",
        &[sql_digest, plan_digest, origin_sql, failed_reason, instance],
    );
    if let Err(error) = inserted {
        let text =
            [Field::string("sql", origin_sql.as_str()), Field::string("failReason", failed_reason.as_str())];
        log_insert_failed(record, &text, instance, &error);
    }
}

fn insert_plan_replayer_success_status_record(
    exec: &dyn RestrictedSqlExecutor,
    instance: &str,
    record: &PlanReplayerStatusRecord,
) {
    let PlanReplayerStatusRecord { sql_digest, plan_digest, origin_sql, token, .. } = record;
    let token_field = Field::string("token", token.as_str());
    let inserted = exec_restricted_sql(
        exec,
        "insert into mysql.plan_replayer_status (sql_digest, plan_digest, origin_sql, token, instance) values (%?,%?,%?,%?,%?)",
        &[sql_digest, plan_digest, origin_sql, token, instance],
    );
    let Err(error) = inserted else {
        return;
    };
    let text = [Field::string("sql", origin_sql.as_str()), token_field.clone()];
    log_insert_failed(record, &text, instance, &error);
    // try insert record without original sql
    let inserted = exec_restricted_sql(
        exec,
        "insert into mysql.plan_replayer_status (sql_digest, plan_digest, token, instance) values (%?,%?,%?,%?)",
        &[sql_digest, plan_digest, token, instance],
    );
    if let Err(error) = inserted {
        log_insert_failed(record, &[token_field], instance, &error);
    }
}

/// Go `checkUnHandledReplayerTask`: whether the task has no dump yet.
fn check_un_handled_replayer_task(pool: &DomainSysSessionPool, task: &PlanReplayerTaskKey) -> Result<bool, MysqlError> {
    let sql = "select * from mysql.plan_replayer_status where sql_digest = %? and plan_digest = %? and fail_reason is null";
    execute_internal(pool, sql, &[&task.sql_digest, &task.plan_digest]).map(|rows| rows.is_empty())
}

/// Go `PlanReplayerStatusRecord` indicates record in
/// `mysql.plan_replayer_status`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanReplayerStatusRecord {
    /// Go `SQLDigest`.
    pub sql_digest: String,
    /// Go `PlanDigest`.
    pub plan_digest: String,
    /// Go `OriginSQL`.
    pub origin_sql: String,
    /// Go `Token`.
    pub token: String,
    /// Go `FailedReason`; empty for a dump that succeeded.
    pub failed_reason: String,
}

/// Go `planReplayerHandle`: Go embeds its two halves.
pub struct PlanReplayerHandle {
    collector: PlanReplayerTaskCollectorHandle,
    dump: PlanReplayerTaskDumpHandle,
}

impl std::ops::Deref for PlanReplayerHandle {
    type Target = PlanReplayerTaskCollectorHandle;

    fn deref(&self) -> &Self::Target {
        &self.collector
    }
}

impl PlanReplayerHandle {
    fn new(pool: Arc<DomainSysSessionPool>, capacity: usize) -> Self {
        Self { collector: PlanReplayerTaskCollectorHandle::new(pool), dump: PlanReplayerTaskDumpHandle::new(capacity) }
    }

    /// Go's embedded `planReplayerTaskDumpHandle`.
    #[must_use]
    pub fn dump_handle(&self) -> &PlanReplayerTaskDumpHandle {
        &self.dump
    }

    /// Go `SendTask` send dumpTask in background task handler.
    pub fn send_task(&self, task: PlanReplayerDumpTask) -> bool {
        let (key, is_continues_capture) = (task.key.clone(), task.is_continues_capture);
        if self.dump.try_send(task) {
            // we directly remove the task key if we put task in channel successfully, if the task was failed to dump,
            // the task handle will re-add the task in next loop
            if !is_continues_capture {
                self.collector.remove_task(&key);
            }
            domain_metrics::plan_replayer_capture_task_send_counter().inc();
            return true;
        }
        domain_metrics::plan_replayer_capture_task_discard_counter().inc();
        // directly discard the task if the task channel is full in order not to block the query process
        tidb_logutil::bg_logger().warn("discard one plan replayer dump task", &digest_fields(&key));
        false
    }
}

/// Go `planReplayerTaskCollectorHandle`.
pub struct PlanReplayerTaskCollectorHandle {
    tasks: RwLock<HashSet<PlanReplayerTaskKey>>,
    /// Whether [`COLLECTORS_WITH_TASKS`] counts this collector.
    has_tasks: AtomicBool,
    sctx: Arc<DomainSysSessionPool>,
}

impl Drop for PlanReplayerTaskCollectorHandle {
    fn drop(&mut self) {
        self.set_has_tasks(false);
    }
}

impl PlanReplayerTaskCollectorHandle {
    fn new(sctx: Arc<DomainSysSessionPool>) -> Self {
        Self { tasks: RwLock::default(), has_tasks: AtomicBool::new(false), sctx }
    }

    /// Go `CollectPlanReplayerTask` collects all unhandled plan replayer task.
    ///
    /// # Errors
    /// The failure of one of its queries, which leaves the tasks as they are.
    pub fn collect_plan_replayer_task(&self) -> Result<(), MysqlError> {
        let logger = tidb_logutil::with_category(&tidb_logutil::bg_logger(), "plan-replayer-task");
        let mut tasks = HashSet::new();
        for key in self.collect_all_plan_replayer_task()? {
            let unhandled = check_un_handled_replayer_task(&self.sctx, &key).inspect_err(|error| {
                logger.warn("collect plan replayer task failed", &[zap_error(error.error_string())]);
            })?;
            if unhandled {
                logger.debug("collect plan replayer task success", &digest_fields(&key));
                tasks.insert(key);
            }
        }
        domain_metrics::plan_replayer_register_task_gauge().set(tasks.len() as f64);
        self.setup_tasks(tasks);
        Ok(())
    }

    /// Go `GetTasks` get all tasks.
    #[must_use]
    pub fn get_tasks(&self) -> Vec<PlanReplayerTaskKey> {
        self.tasks.read().unwrap_or_else(PoisonError::into_inner).iter().cloned().collect()
    }

    fn setup_tasks(&self, tasks: HashSet<PlanReplayerTaskKey>) {
        let mut guard = self.tasks.write().unwrap_or_else(PoisonError::into_inner);
        *guard = tasks;
        self.set_has_tasks(!guard.is_empty());
    }

    fn remove_task(&self, task_key: &PlanReplayerTaskKey) {
        let mut guard = self.tasks.write().unwrap_or_else(PoisonError::into_inner);
        guard.remove(task_key);
        self.set_has_tasks(!guard.is_empty());
    }

    fn set_has_tasks(&self, has_tasks: bool) {
        if self.has_tasks.swap(has_tasks, Ordering::AcqRel) != has_tasks {
            if has_tasks {
                COLLECTORS_WITH_TASKS.fetch_add(1, Ordering::AcqRel);
            } else {
                COLLECTORS_WITH_TASKS.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    fn collect_all_plan_replayer_task(&self) -> Result<Vec<PlanReplayerTaskKey>, MysqlError> {
        let rows = execute_internal(&self.sctx, "select sql_digest, plan_digest from mysql.plan_replayer_task", &[])?;
        Ok(rows
            .iter()
            .map(|row| PlanReplayerTaskKey { sql_digest: row.get_string(0), plan_digest: row.get_string(1) })
            .collect())
    }
}

/// Go `planReplayerDumpTaskStatus`.
#[derive(Debug, Default)]
pub struct PlanReplayerDumpTaskStatus {
    /// Go `runningTaskMu`: running task keys, so no two workers dump one key.
    running_tasks: RwLock<HashSet<PlanReplayerTaskKey>>,
    /// Go `finishedTaskMu`: finished task keys, which are not dumped again.
    finished_task: RwLock<HashSet<PlanReplayerTaskKey>>,
}

impl PlanReplayerDumpTaskStatus {
    /// Go `GetRunningTaskStatusLen` used for unit test.
    #[must_use]
    pub fn get_running_task_status_len(&self) -> usize {
        self.running_tasks.read().unwrap_or_else(PoisonError::into_inner).len()
    }

    /// Go `CleanFinishedTaskStatus` clean then finished tasks, only used for
    /// unit test.
    pub fn clean_finished_task_status(&self) {
        self.clear_finished_task();
    }

    fn occupy_running_task_key(&self, task: &PlanReplayerDumpTask) -> bool {
        self.running_tasks.write().unwrap_or_else(PoisonError::into_inner).insert(task.key.clone())
    }

    fn release_running_task_key(&self, task: &PlanReplayerDumpTask) {
        self.running_tasks.write().unwrap_or_else(PoisonError::into_inner).remove(&task.key);
    }

    fn check_task_key_finished_before(&self, task: &PlanReplayerDumpTask) -> bool {
        self.finished_task.read().unwrap_or_else(PoisonError::into_inner).contains(&task.key)
    }

    fn set_task_finished(&self, task: &PlanReplayerDumpTask) {
        self.finished_task.write().unwrap_or_else(PoisonError::into_inner).insert(task.key.clone());
    }

    fn clear_finished_task(&self) {
        self.finished_task.write().unwrap_or_else(PoisonError::into_inner).clear();
    }
}

/// Go `planReplayerTaskDumpWorker`.
pub struct PlanReplayerTaskDumpWorker {
    sctx: Arc<DomainSysSessionPool>,
    task_ch: Receiver<PlanReplayerDumpTask>,
    status: Arc<PlanReplayerDumpTaskStatus>,
}

impl PlanReplayerTaskDumpWorker {
    /// Go `run`: until the task channel is closed.
    fn run(&self, dom: &Weak<Domain>) {
        tidb_logutil::bg_logger().info("planReplayerTaskDumpWorker started.", &[]);
        while let Ok(task) = self.task_ch.recv() {
            let Some(dom) = dom.upgrade() else {
                break;
            };
            self.handle_task(&dom, task);
        }
        tidb_logutil::bg_logger().info("planReplayerTaskDumpWorker exited.", &[]);
    }

    fn handle_task(&self, dom: &Domain, mut task: PlanReplayerDumpTask) {
        let (mut check, mut occupy, mut handle_task) = (true, true, true);
        tidb_util::misc::with_recover("domain", "PlanReplayerTaskDumpWorker", || {
            if task.is_continues_capture && self.status.check_task_key_finished_before(&task) {
                check = false;
                return;
            }
            occupy = self.status.occupy_running_task_key(&task);
            if !occupy {
                return;
            }
            handle_task = self.handle_task_inner(dom, &mut task);
            self.status.release_running_task_key(&task);
        });
        let [sql_digest, plan_digest] = digest_fields(&task.key);
        let flag = |name: &'static str, value| Field::new(name, Value::Bool(value));
        capture_logger().debug(
            "handle task",
            &[sql_digest, plan_digest, flag("check", check), flag("occupy", occupy), flag("handle", handle_task)],
        );
    }

    /// Go `HandleTask` handled task.
    pub fn handle_task_inner(&self, dom: &Domain, task: &mut PlanReplayerDumpTask) -> bool {
        let success = self.dump(dom, task).is_some();
        if success && task.is_continues_capture {
            self.status.set_task_finished(task);
        }
        success
    }

    /// The body of Go `HandleTask`; `None` is its `return false`.
    fn dump(&self, dom: &Domain, task: &mut PlanReplayerDumpTask) -> Option<()> {
        let key = task.key.clone();
        let failed = |message: &str, error: &str| {
            capture_logger().warn(
                message,
                &[
                    Field::string("sqlDigest", key.sql_digest.as_str()),
                    Field::string("planDigest", key.plan_digest.as_str()),
                    zap_error(error),
                ],
            );
        };
        let unhandled = check_un_handled_replayer_task(&self.sctx, &task.key)
            .map_err(|error| failed("check task failed", &error.error_string()))
            .ok()?;
        // the task is processed, thus we directly skip it.
        if !unhandled {
            return Some(());
        }
        let storage = tidb_planner_extstore::get_global_ext_storage()
            .map_err(|error| failed("get global ext storage failed", &error))
            .ok()?;
        let (file, file_name) =
            tidb_replayer::generate_plan_replayer_file(storage.as_ref(), task.is_capture, task.is_continues_capture)
                .map_err(|error| failed("generate task file failed", &error.to_string()))
                .ok()?;
        task.zf = Some(Box::new(file));
        task.file_name = file_name;
        with_sctx(&self.sctx, |sctx| with_dump_session(sctx, |sctx| dump_plan_replayer_info(dom, sctx, task)))
            .map_err(|error| failed("dump task result failed", &error.error_string()))
            .ok()
    }
}

/// Go `planReplayerTaskDumpHandle`.
pub struct PlanReplayerTaskDumpHandle {
    /// Absent once closed.
    task_ch: RwLock<Option<Sender<PlanReplayerDumpTask>>>,
    receiver: Receiver<PlanReplayerDumpTask>,
    status: Arc<PlanReplayerDumpTaskStatus>,
}

impl PlanReplayerTaskDumpHandle {
    fn new(capacity: usize) -> Self {
        let (task_ch, receiver) = tidb_goruntime::chan::bounded(capacity);
        Self { task_ch: RwLock::new(Some(task_ch)), receiver, status: Arc::default() }
    }

    /// Go `Close` make finished flag ture
    fn close(&self) {
        self.task_ch.write().unwrap_or_else(PoisonError::into_inner).take();
    }

    /// Go `handle.taskCH <- task` without blocking: whether the channel took
    /// it. A statement may still finish while the domain closes.
    fn try_send(&self, task: PlanReplayerDumpTask) -> bool {
        let task_ch = self.task_ch.read().unwrap_or_else(PoisonError::into_inner);
        task_ch.as_ref().is_some_and(|task_ch| task_ch.try_send(task).is_ok())
    }

    fn worker(&self, sctx: &Arc<DomainSysSessionPool>) -> PlanReplayerTaskDumpWorker {
        PlanReplayerTaskDumpWorker {
            sctx: Arc::clone(sctx),
            task_ch: self.receiver.clone(),
            status: Arc::clone(&self.status),
        }
    }

    /// Go `GetTaskStatus` used for test.
    #[must_use]
    pub fn get_task_status(&self) -> &Arc<PlanReplayerDumpTaskStatus> {
        &self.status
    }

    /// Go `DrainTask` drain a task for unit test.
    ///
    /// # Panics
    /// The channel is closed.
    #[must_use]
    pub fn drain_task(&self) -> PlanReplayerDumpTask {
        self.receiver.recv().expect("the task channel is open")
    }
}

/// Go `Domain.planReplayerHandle` and the goroutines
/// `StartPlanReplayerHandle` runs for it.
pub(super) struct PlanReplayerRuntime {
    handle: Arc<PlanReplayerHandle>,
    workers: OnceLock<[DomainWorker; 2]>,
}

/// Go `CheckPlanReplayerTaskExists` checks whether plan replayer capture task
/// exists already.
///
/// # Errors
/// The query's failure.
pub fn check_plan_replayer_task_exists(
    exec: &dyn SqlExecutor,
    sql_digest: &str,
    plan_digest: &str,
) -> Result<bool, MysqlError> {
    let sql = "select * from mysql.plan_replayer_task where sql_digest = %? and plan_digest = %?";
    let args = [SqlArg::from(sql_digest), SqlArg::from(plan_digest)];
    tidb_sqlexec::exec_sql(&plan_replayer_ctx(), exec, sql, &args).map(|rows| !rows.is_empty()).map_err(exec_error)
}

impl Domain {
    /// Go `SetupPlanReplayerHandle` setup plan replayer handle; a second call
    /// keeps the first handle.
    pub fn setup_plan_replayer_handle(self: &Arc<Self>) {
        self.plan_replayer.get_or_init(|| {
            let handle = Arc::new(PlanReplayerHandle::new(self.advanced_sys_session_pool(), 16));
            PlanReplayerRuntime { handle, workers: OnceLock::new() }
        });
    }

    /// Go `StartPlanReplayerHandle` start plan replayer handle job.
    pub fn start_plan_replayer_handle(self: &Arc<Self>) {
        let Some(runtime) = self.plan_replayer.get() else {
            return;
        };
        runtime.workers.get_or_init(|| {
            let _scope = tidb_vardef::snapshot::enter(self.vardef());
            let (collecting, dumping) = (Arc::clone(&runtime.handle), Arc::clone(&runtime.handle));
            let (pool, dom) = (self.advanced_sys_session_pool(), Arc::downgrade(self));
            let concurrency = tidb_config::config_tree::config::get_global_config()
                .performance
                .plan_replayer_dump_worker_concurrency;
            [
                spawn("PlanReplayerTaskCollectHandle", move |stop| {
                    tidb_logutil::bg_logger().info("PlanReplayerTaskCollectHandle started", &[]);
                    while !stop.wait(PLAN_REPLAYER_HANDLE_LEASE) {
                        if let Err(error) = collecting.collect_plan_replayer_task() {
                            let error = zap_error(error.error_string());
                            tidb_logutil::bg_logger().warn("plan replayer handle collect tasks failed", &[error]);
                        }
                    }
                    tidb_logutil::bg_logger().info("PlanReplayerTaskCollectHandle exited.", &[]);
                }),
                spawn("PlanReplayerTaskDumpHandle", move |stop| {
                    tidb_logutil::bg_logger().info("PlanReplayerTaskDumpHandle started", &[]);
                    let run = |_| {
                        let (worker, dom) = (dumping.dump.worker(&pool), Weak::clone(&dom));
                        tidb_worker_stack::sql_worker_thread("planReplayerTaskDumpWorker")
                            .spawn(tidb_vardef::snapshot::inherit(move || worker.run(&dom)))
                            .expect("the dump worker's thread starts")
                    };
                    let workers: Vec<_> = (0..concurrency).map(run).collect();
                    while !stop.wait(Duration::from_secs(3600)) {}
                    dumping.dump.close();
                    for worker in workers {
                        let _ = worker.join();
                    }
                    tidb_logutil::bg_logger().info("PlanReplayerTaskDumpHandle exited.", &[]);
                }),
            ]
        });
    }

    /// Go `GetPlanReplayerHandle`, absent until set up.
    #[must_use]
    pub fn get_plan_replayer_handle(&self) -> Option<&Arc<PlanReplayerHandle>> {
        self.plan_replayer.get().map(|runtime| &runtime.handle)
    }

    /// Go `GetPlanReplayerHandle().GetWorker()`.
    #[must_use]
    pub fn get_plan_replayer_worker(self: &Arc<Self>) -> Option<PlanReplayerTaskDumpWorker> {
        Some(self.get_plan_replayer_handle()?.dump.worker(&self.advanced_sys_session_pool()))
    }

    /// Go `GetDumpFileGCChecker`, which `NewDomain` makes.
    #[must_use]
    pub fn get_dump_file_gc_checker(&self) -> &Arc<DumpFileGcChecker> {
        self.dump_file_gc_checker.get_or_init(|| {
            let lease = u64::try_from(tidb_vardef::get_plan_replayer_gc_lease()).unwrap_or(0);
            let instance_id = self.server_info().map(|syncer| syncer.get_local_server_info().static_info.id);
            let paths = vec![
                tidb_replayer::get_plan_replayer_dir_name().to_owned(),
                tidb_domain::optimize_trace::get_optimizer_trace_dir_name(&instance_id.unwrap_or_default()),
                super::extract::get_extract_task_dir_name().to_owned(),
            ];
            Arc::new(DumpFileGcChecker::new(Duration::from_nanos(lease), paths))
        })
    }

    /// Go `SetupDumpFileGCChecker`: the checker also clears the status of the
    /// plan replayer's files.
    pub fn setup_dump_file_gc_checker(self: &Arc<Self>) {
        if let Some(handle) = self.get_plan_replayer_handle() {
            let status = Arc::clone(&handle.dump.status);
            let _ = self.get_dump_file_gc_checker().status.set((self.advanced_sys_session_pool(), status));
        }
    }

    /// Go `DumpFileGcCheckerLoop` creates a goroutine that handles `exit` and
    /// `gc`.
    pub fn dump_file_gc_checker_loop(self: &Arc<Self>) {
        let checker = Arc::clone(self.get_dump_file_gc_checker());
        if checker.gc_lease.is_zero() {
            return;
        }
        self.dump_file_gc_loop.get_or_init(|| {
            let _scope = tidb_vardef::snapshot::enter(self.vardef());
            spawn("dumpFileGcCheckerLoop", move |stop| {
                tidb_logutil::bg_logger().info("dumpFileGcChecker started", &[]);
                while !stop.wait(checker.gc_lease) {
                    let retention = chrono::Duration::nanoseconds(tidb_vardef::plan_replayer_file_retention_time());
                    checker.gc_dump_files(retention, chrono::Duration::days(7));
                }
                tidb_logutil::bg_logger().info("dumpFileGcChecker exited.", &[]);
            })
        });
    }
}

/// Go `do.wg.Run(func() { defer util.Recover(...); ... }, name)`.
fn spawn(name: &'static str, run: impl FnOnce(&UsageWorkerStop) + Send + 'static) -> DomainWorker {
    let stop = Arc::new(UsageWorkerStop::default());
    let running = Arc::clone(&stop);
    let thread = tidb_worker_stack::sql_worker_thread(name)
        .spawn(tidb_vardef::snapshot::inherit(tidb_util::misc::recovered("domain", name, move || run(&running))))
        .expect("the domain's worker thread starts");
    DomainWorker::new(stop, thread)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestDumpGCFileParseTime`.
    #[test]
    fn test_dump_gc_file_parse_time() {
        let now = Utc::now();
        let nanos = now.timestamp_nanos_opt().unwrap();
        assert_eq!(parse_time(&format!("replayer_single_xxxxxx_{nanos}.zip")).unwrap(), now);
        assert!(parse_time(&format!("replayer_single_xxxxxx_{nanos}1.zip")).is_err());
        assert!(parse_time(&format!("replayer_single_xxxxxx_{nanos}._zip")).is_err());
        assert!(parse_time("extract_-brq6zKMarD9ayaifkHc4A==_1678168728477502000.zip").is_ok());
        for (is_capture, is_continues_capture) in [(false, false), (true, false), (false, true), (true, true)] {
            let name = tidb_replayer::generate_plan_replayer_file_name(is_capture, is_continues_capture).unwrap();
            assert!(parse_time(&name).is_ok(), "{name}");
        }
        assert_eq!(parse_time("nounderscore.zip"), Err("failed to parse the file :nounderscore.zip".to_owned()));
        assert!(parse_time("replayer_123").is_err());
        assert!(parse_time("replayer_.zip").is_err());
    }

    /// Go `TestSendTask`: a full channel refuses the task, and so does a
    /// closed one, after which the workers still take what it holds.
    #[test]
    fn test_send_task() {
        let handle = PlanReplayerTaskDumpHandle::new(1);
        assert!(handle.try_send(PlanReplayerDumpTask::default()));
        assert!(!handle.try_send(PlanReplayerDumpTask::default()));
        handle.close();
        assert!(!handle.try_send(PlanReplayerDumpTask::default()));
        assert!(handle.receiver.recv().is_ok());
        assert!(handle.receiver.recv().is_err());
    }

    /// No two workers dump one key at a time.
    #[test]
    fn a_running_task_key_can_only_be_occupied_once() {
        let status = PlanReplayerDumpTaskStatus::default();
        let task = PlanReplayerDumpTask::default();
        assert!(status.occupy_running_task_key(&task));
        assert!(!status.occupy_running_task_key(&task));
        assert_eq!(status.get_running_task_status_len(), 1);
        status.release_running_task_key(&task);
        assert_eq!(status.get_running_task_status_len(), 0);
    }
}
