// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/dxf/importinto/scheduler.go`: the import task's scheduler,
//! which plans each step's subtasks and keeps the job row in step.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};

use tidb_br::utils::register::{RegisterTaskType, TaskRegister};
use tidb_ingestor_ingestctrl::tikv_mode::{new_tikv_mode_switcher, TikvModeSwitcher, DEFAULT_SWITCH_TIKV_MODE_INTERVAL};

use tidb_dxf::*;
use tidb_dxf_scheduler::{BaseScheduler, Scheduler};
use tidb_dxf_storage::{SessionContext, SessionExecutor, TaskHandle};
use tidb_executor_importer::job as importer_job;
use tidb_gocontext::Context;
use tidb_log::{Field, Value};
use tidb_logutil::{zap_error, Logger};

use crate::metrics::METRICS_MANAGER;
use crate::planner::{get_step_of_encode, LogicalPlan};
use crate::proto::{CollectConflictsStepMeta, TaskMeta};
use crate::{plain, Error};

/// Go `warningIndexCount`: importing into a table with more indexes is known
/// to be slow.
const WARNING_INDEX_COUNT: usize = 32;
/// Go `registerTaskTTL`.
const REGISTER_TASK_TTL: Duration = Duration::from_secs(10 * 60);
/// Go `refreshTaskTTLInterval`.
const REFRESH_TASK_TTL_INTERVAL: Duration = Duration::from_secs(3 * 60);

/// Go `taskInfo`: the task's registration in PD's etcd.
struct TaskInfo {
    task_id: i64,
    /// Go `store`, through the task's runtime.
    runtime: Option<tidb_dxf_dxfutil::TaskRuntime>,
    last_register_time: Option<Instant>,
    /// Initialized lazily in `register`.
    task_register: Option<TaskRegister>,
}

impl TaskInfo {
    /// Go `taskInfo.register`: refreshes the registration every
    /// `refreshTaskTTLInterval`; a failure is only logged.
    fn register(&mut self, logger: &Logger) {
        if self.last_register_time.is_some_and(|t| t.elapsed() < REFRESH_TASK_TTL_INTERVAL) {
            return;
        }
        if self.task_register.is_none() {
            let etcd = crate::task_import_store(self.runtime.as_ref())
                .and_then(|store| store.etcd().map_err(plain))
                .and_then(|etcd| etcd.ok_or_else(|| plain("the store has no etcd endpoints")));
            let etcd = match etcd {
                Ok(etcd) => etcd,
                Err(error) => {
                    logger.warn("get etcd client failed", &[zap_error(&error)]);
                    return;
                }
            };
            self.task_register = Some(TaskRegister::new_with_ttl(
                etcd,
                REGISTER_TASK_TTL,
                RegisterTaskType::ImportInto,
                &self.task_id.to_string(),
            ));
        }
        let register = self.task_register.as_mut().expect("the register is set above");
        match register.register_task_once() {
            Ok(()) => logger.info("register task to pd or refresh lease success", &[]),
            Err(e) => logger.warn("register task failed", &[Field::string("error", e)]),
        }
        // Go sets it even when the register failed: the TTL is 10min and the
        // refresh interval 3min, so there are 2 more tries before it expires.
        self.last_register_time = Some(Instant::now());
    }

    /// Go `taskInfo.close`.
    fn close(&mut self, logger: &Logger) {
        if let Some(mut register) = self.task_register.take() {
            match register.close() {
                Ok(()) => logger.info("unregister task success", &[]),
                Err(e) => logger.warn("unregister task failed", &[Field::string("error", e)]),
            }
        }
    }
}

/// Go `importScheduler`.
pub struct ImportScheduler {
    base: BaseScheduler,
    /// Go `GlobalSort` and `sourceStep`.
    state: Mutex<(bool, Step)>,
    /// Go `mu`, held while switching TiKV's mode.
    mu: Mutex<()>,
    /// Go `lastSwitchTime`: TiKV's import mode is global, so one time
    /// serves every task.
    last_switch_time: Mutex<Option<Instant>>,
    /// Go `taskInfoMap`.
    task_infos: Mutex<HashMap<i64, TaskInfo>>,
    /// Go `currTaskID`.
    curr_task_id: AtomicI64,
    /// Go `disableTiKVImportMode`.
    disable_tikv_import_mode: AtomicBool,
    /// Go `taskKSTaskMgr`: the task manager over the task keyspace's
    /// sessions, which hold the import job; unset is the scheduler's own.
    task_ks_task_mgr: std::sync::OnceLock<Option<Arc<tidb_dxf_storage::TaskManager>>>,
}

/// Go `importinto`'s `init`: the scheduler factory.
pub(crate) fn register() {
    tidb_dxf_scheduler::register_scheduler_factory(
        IMPORT_INTO,
        Arc::new(|ctx, task, param| new_import_scheduler(ctx, task, param)),
    );
}

/// Go `NewImportScheduler`.
#[must_use]
pub fn new_import_scheduler(ctx: &Context, task: Task, param: tidb_dxf_scheduler::Param) -> Arc<ImportScheduler> {
    let metrics = METRICS_MANAGER.get_or_create_metrics(task.base.id);
    let ctx = tidb_lightning_metric::with_common_metric(ctx, metrics);
    let scheduler = Arc::new(ImportScheduler {
        base: BaseScheduler::new(&ctx, task, param),
        state: Mutex::new((false, IMPORT_STEP_IMPORT)),
        mu: Mutex::new(()),
        last_switch_time: Mutex::new(None),
        task_infos: Mutex::new(HashMap::new()),
        curr_task_id: AtomicI64::new(0),
        disable_tikv_import_mode: AtomicBool::new(false),
        task_ks_task_mgr: std::sync::OnceLock::new(),
    });
    let extension: Arc<dyn tidb_dxf_scheduler::Extension> = scheduler.clone();
    scheduler.base.set_extension(Arc::downgrade(&extension));
    scheduler
}

fn storage_err(e: Error) -> tidb_dxf_storage::StorageError {
    match e.downcast_ref::<tidb_terror::TerrorError>() {
        Some(t) => tidb_dxf_storage::StorageError::Terror(t.clone()),
        None => tidb_dxf_storage::StorageError::Other(e.to_string()),
    }
}

/// Runs `f` on a new session, retried like Go's `handle.RunWithRetry`.
fn with_retry(
    sch: &ImportScheduler,
    ctx: &Context,
    logger: &Logger,
    new_txn: bool,
    f: &mut dyn FnMut(&dyn SessionContext) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut backoffer = tidb_dxf_scheduler::new_retry_backoffer();
    let mut last: Option<Error> = None;
    let result = tidb_dxf_handle::run_with_retry(
        ctx,
        tidb_dxf_scheduler::retry_sql_times(),
        &mut backoffer,
        logger,
        |ctx| {
            let mut run = |se: &dyn SessionContext| {
                f(se).map_err(|e| {
                    last = Some(e.clone());
                    storage_err(e)
                })
            };
            let task_manager = sch.get_task_mgr_for_accessing_import_job();
            let result = if new_txn { task_manager.with_new_txn(ctx, &mut run) } else { task_manager.with_new_session(&mut run) };
            (true, result)
        },
    );
    result.map_err(|e| last.take().unwrap_or_else(|| Arc::new(std::io::Error::other(e.to_string()))))
}

/// Go `writePreparedChunkMap`: the chunk map to the sort store, so the task
/// meta stays small.
fn write_prepared_chunk_map(
    ctx: &Context,
    task_id: i64,
    plan: &tidb_executor_importer::Plan,
    chunk_map: std::collections::BTreeMap<i32, Vec<tidb_executor_importer::chunk_process::Chunk>>,
) -> Result<String, Error> {
    let store = crate::planner::sort_store(ctx, plan)?;
    let meta = crate::proto::PreparedMeta {
        external_path: tidb_ingestor_globalsort::prepared_meta_path(task_id),
        chunk_map: Some(chunk_map),
    };
    let result = meta.write_external(ctx, store.as_ref());
    store.close();
    result.map(|()| meta.external_path)
}

fn lock<T>(m: &Mutex<T>) -> tidb_goruntime::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl ImportScheduler {
    /// Go `isImporting2TiKV`.
    fn is_importing_2_tikv(task: &Task) -> bool {
        task.base.step == IMPORT_STEP_IMPORT || task.base.step == IMPORT_STEP_WRITE_AND_INGEST
    }

    /// Go `updateCurrentTask`: under Raft-KV2 the local backend switches the
    /// mode itself.
    fn update_current_task(&self, task: &Task) {
        if self.curr_task_id.swap(task.base.id, Ordering::SeqCst) != task.base.id {
            if let Ok(meta) = TaskMeta::from_json(&task.meta) {
                self.disable_tikv_import_mode
                    .store(meta.plan.disable_tikv_import_mode || meta.plan.is_raft_kv2, Ordering::SeqCst);
            }
        }
    }

    /// Go `TaskRuntime.Store()`.
    fn store(&self) -> Result<Arc<dyn crate::ImportStore>, Error> {
        crate::task_import_store(self.base.param.task_runtime.as_ref())
    }

    /// The mode switcher over the store's import client.
    fn tikv_mode_switcher(&self, logger: &Logger) -> Option<impl TikvModeSwitcher> {
        match self.store().and_then(|store| store.import_client().map_err(plain)) {
            Ok(client) => Some(new_tikv_mode_switcher(client)),
            Err(error) => {
                logger.warn("get tikv mode switcher failed", &[zap_error(&error)]);
                None
            }
        }
    }

    /// Go `switchTiKVMode`: only the steps that write to TiKV run in import
    /// mode (in import mode the post-process checksum's coprocessor requests
    /// time out), refreshed every `DefaultSwitchTiKVModeInterval`.
    fn switch_tikv_mode(&self, ctx: &Context, task: &Task) {
        self.update_current_task(task);
        if self.disable_tikv_import_mode.load(Ordering::SeqCst) || !Self::is_importing_2_tikv(task) {
            return;
        }
        let due = || lock(&self.last_switch_time).is_none_or(|t| t.elapsed() >= DEFAULT_SWITCH_TIKV_MODE_INTERVAL);
        if !due() {
            return;
        }
        let _guard = lock(&self.mu);
        if !due() {
            return;
        }
        let Some(switcher) = self.tikv_mode_switcher(self.base.get_logger()) else { return };
        switcher.to_import_mode(ctx, &[]);
        *lock(&self.last_switch_time) = Some(Instant::now());
    }

    /// Go `switchTiKV2NormalMode`.
    fn switch_tikv_2_normal_mode(&self, ctx: &Context, task: &Task, logger: &Logger) {
        self.update_current_task(task);
        if self.disable_tikv_import_mode.load(Ordering::SeqCst) {
            return;
        }
        let _guard = lock(&self.mu);
        let Some(switcher) = self.tikv_mode_switcher(logger) else { return };
        switcher.to_normal_mode(ctx, &[]);
        // Clear it, so the next task can switch TiKV mode again.
        *lock(&self.last_switch_time) = None;
    }

    /// Go `registerTask`.
    fn register_task(&self, task: &Task) {
        let mut infos = lock(&self.task_infos);
        let info = infos.entry(task.base.id).or_insert_with(|| TaskInfo {
            task_id: task.base.id,
            runtime: self.base.param.task_runtime.clone(),
            last_register_time: None,
            task_register: None,
        });
        info.register(self.base.get_logger());
    }

    /// Go `unregisterTask`.
    fn unregister_task(&self, task: &Task) {
        let info = lock(&self.task_infos).remove(&task.base.id);
        if let Some(mut info) = info {
            info.close(self.base.get_logger());
        }
    }

    fn global_sort(&self) -> bool {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).0
    }

    fn source_step(&self) -> Step {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).1
    }

    /// Go `getTaskMgrForAccessingImportJob`: the import job is stored in the
    /// task's keyspace, so a scheduler running for a user keyspace (from the
    /// SYSTEM keyspace) reaches it through the task runtime's sessions.
    fn get_task_mgr_for_accessing_import_job(&self) -> &dyn SessionExecutor {
        let task_ks_task_mgr = self.task_ks_task_mgr.get_or_init(|| match &self.base.param.task_runtime {
            Some(runtime) if tidb_kv::is_user_keyspace(crate::job::kernel_type(), &runtime.store_keyspace()) => {
                Some(Arc::new(tidb_dxf_storage::TaskManager::new(runtime.sys_session_pool())))
            }
            _ => None,
        });
        match task_ks_task_mgr {
            Some(task_manager) => task_manager.as_ref(),
            None => &self.base,
        }
    }

    /// Go `startJob`.
    fn start_job(&self, ctx: &Context, logger: &Logger, meta: &TaskMeta, step: &str) -> Result<(), Error> {
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/importinto/syncBeforeJobStarted", &mut meta.job_id.clone());
        let result = with_retry(self, ctx, logger, false, &mut |se| {
            importer_job::start_job(ctx, se.sql_executor().as_ref(), meta.job_id, step).map_err(crate::driver)
        });
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/importinto/syncAfterJobStarted", &mut ());
        result
    }

    /// Go `checkImportJobNotCancelled`: a next-gen job may have been taken
    /// as dangling and cancelled, since its task is submitted in another
    /// transaction. Classic creates both in one transaction.
    fn check_import_job_not_cancelled(&self, ctx: &Context, logger: &Logger, meta: &TaskMeta) -> Result<(), Error> {
        if !tidb_config_kerneltype::is_next_gen() {
            return Ok(());
        }
        let mut backoffer = tidb_dxf_scheduler::new_retry_backoffer();
        let mut last: Option<Error> = None;
        let result = tidb_dxf_handle::run_with_retry(
            ctx,
            tidb_dxf_scheduler::retry_sql_times(),
            &mut backoffer,
            logger,
            |ctx| {
                let mut retryable = true;
                let result = self.get_task_mgr_for_accessing_import_job().with_new_session(&mut |se| {
                    let job = match importer_job::get_job(ctx, se.sql_executor().as_ref(), meta.job_id, "", true) {
                        Ok(job) => job,
                        Err(e) => {
                            // Only if another client deleted it.
                            let e = crate::driver(e);
                            if tidb_exeerrors::ERR_LOAD_DATA_JOB_NOT_FOUND.equal(Some(e.as_ref() as &(dyn std::error::Error + 'static))) {
                                retryable = false;
                            }
                            last = Some(e.clone());
                            return Err(storage_err(e));
                        }
                    };
                    if job.is_cancelled() {
                        retryable = false;
                        let e = plain(format!("import job {} cancelled by user", job.id));
                        last = Some(e.clone());
                        return Err(storage_err(e));
                    }
                    Ok(())
                });
                (retryable, result)
            },
        );
        result.map_err(|e| last.take().unwrap_or_else(|| Arc::new(std::io::Error::other(e.to_string()))))
    }

    /// Go `updatePreparedJobInfo`.
    fn update_prepared_job_info(
        &self,
        ctx: &Context,
        logger: &Logger,
        job_id: i64,
        plan: &tidb_executor_importer::Plan,
    ) -> Result<(), Error> {
        with_retry(self, ctx, logger, false, &mut |se| {
            importer_job::update_job_prepared_info(ctx, se.sql_executor().as_ref(), job_id, plan.total_file_size, &plan.format)
                .map_err(crate::driver)
        })
    }

    /// Go `job2Step`.
    fn job_2_step(&self, ctx: &Context, logger: &Logger, meta: &TaskMeta, step: &str) -> Result<(), Error> {
        with_retry(self, ctx, logger, false, &mut |se| {
            importer_job::job_2_step(ctx, se.sql_executor().as_ref(), meta.job_id, step).map_err(crate::driver)
        })
    }

    /// Go `checkImportTableEmpty` (`ddl.CheckImportIntoTableIsEmpty`).
    fn check_import_table_empty(&self, _ctx: &Context, meta: &TaskMeta) -> Result<(), Error> {
        let table = meta.plan.table_info.as_ref().ok_or_else(|| plain("import plan has no table info"))?;
        let empty = self.store()?.table_is_empty(table).map_err(plain)?;
        if empty {
            return Ok(());
        }
        Err(crate::driver(tidb_driver_error::DriverError::from(
            tidb_exeerrors::ERR_LOAD_DATA_PRE_CHECK_FAILED.fast_gen_by_args(&["target table is not empty".into()]),
        )))
    }

    /// Go `finishJob`: the table's stats meta gets the imported rows, and
    /// the job finishes, in one transaction.
    fn finish_job(&self, ctx: &Context, logger: &Logger, task: &Task, meta: &TaskMeta) -> Result<(), Error> {
        self.unregister_task(task);
        let table_id = meta.plan.table_info.as_ref().map_or(0, |t| t.id);
        let rows = meta.summary.imported_rows;
        with_retry(self, ctx, logger, true, &mut |se| {
            // Go `statsstorage.UpdateStatsMeta` at the transaction's start
            // TS; a failure is only logged.
            if let Err(error) = update_stats_meta(ctx, se, table_id, rows) {
                logger.warn("flush table stats failed", &[zap_error(&error)]);
            }
            importer_job::finish_job(ctx, se.sql_executor().as_ref(), meta.job_id, Some(&meta.summary))
                .map_err(crate::driver)
        })
    }

    /// Go `failJob`.
    fn fail_job(
        &self,
        ctx: &Context,
        logger: &Logger,
        task: &Task,
        meta: &TaskMeta,
        error_msg: &str,
    ) -> Result<(), Error> {
        self.switch_tikv_2_normal_mode(ctx, task, logger);
        self.unregister_task(task);
        with_retry(self, ctx, logger, false, &mut |se| {
            importer_job::fail_job(ctx, se.sql_executor().as_ref(), meta.job_id, error_msg, Some(&meta.summary))
                .map_err(crate::driver)
        })
    }

    /// Go `cancelJob`.
    fn cancel_job(&self, ctx: &Context, logger: &Logger, task: &Task, meta: &TaskMeta) -> Result<(), Error> {
        self.switch_tikv_2_normal_mode(ctx, task, logger);
        self.unregister_task(task);
        with_retry(self, ctx, logger, false, &mut |se| {
            importer_job::cancel_job(ctx, se.sql_executor().as_ref(), meta.job_id).map_err(crate::driver)
        })
    }

    /// Go `switchTableMode2NormalMode`: a failure is only logged.
    fn switch_table_mode_to_normal(&self, ctx: &Context, meta: &TaskMeta, logger: &Logger) {
        if tidb_config_kerneltype::is_next_gen() {
            return;
        }
        let Some(table) = meta.plan.table_info.as_ref() else { return };
        if meta.plan.db_id == 0 || table.id == 0 {
            return;
        }
        let target = tidb_model::AlterTableModeTarget {
            schema_id: meta.plan.db_id,
            table_id: table.id,
            target_mode: tidb_model::TableMode::NORMAL,
            ..Default::default()
        };
        let result = self.base.with_new_txn(ctx, &mut |se| {
            se.sql_server()
                .get_runtime()
                .alter_table_mode(ctx, &target)
                .map_err(tidb_dxf_storage::StorageError::Other)
        });
        if let Err(e) = result {
            logger.warn(
                "alter table mode to normal failure",
                &[
                    zap_error(&e),
                    Field::new("dbID", Value::I64(meta.plan.db_id)),
                    Field::new("tableID", Value::I64(table.id)),
                ],
            );
        }
    }
}

/// Go `statsstorage.UpdateStatsMeta` of one unlocked table's delta.
fn update_stats_meta(ctx: &Context, se: &dyn SessionContext, table_id: i64, rows: i64) -> tidb_dxf_storage::Result<()> {
    let start_ts = tidb_dxf_storage::exec_sql(ctx, se, "select @@tidb_current_ts", &[])?
        .first()
        .and_then(|r| r.first())
        .and_then(|d| d.sql_string().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or_default();
    tidb_dxf_storage::exec_sql(ctx, se, &format!("select * from mysql.stats_meta where table_id in ({table_id}) for update"), &[])?;
    let sql = format!(
        "insert into mysql.stats_meta (version, table_id, modify_count, count) values ({start_ts}, {table_id}, {rows}, {rows}) \
         on duplicate key update version = values(version), modify_count = modify_count + values(modify_count), \
         count = count + values(count)"
    );
    tidb_dxf_storage::exec_sql(ctx, se, &sql, &[]).map(|_| ())
}

impl Scheduler for ImportScheduler {
    /// Go `Init`.
    fn init(&self) -> Result<(), Error> {
        let task = self.base.get_task();
        let result = TaskMeta::from_json(&task.meta)
            .map_err(|e| plain(format!("unmarshal task meta failed: {e}")))
            .and_then(|meta| {
                *self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
                    (!meta.plan.cloud_storage_uri.is_empty(), get_step_of_encode(&meta.plan));
                self.base.init()
            });
        if result.is_err() {
            // `close` is not called when `init` failed.
            METRICS_MANAGER.unregister(task.base.id);
        }
        result
    }
    fn schedule_task(&self) {
        self.base.schedule_task();
    }
    /// Go `Close`: a new owner may have adopted the registration lease, so
    /// only the local state is released; the terminal job paths revoke it.
    fn close(&self) {
        lock(&self.task_infos).clear();
        METRICS_MANAGER.unregister(self.base.get_task().base.id);
        self.base.close();
    }
    fn get_task(&self) -> Arc<Task> {
        self.base.get_task()
    }
}

/// Go `updateTaskSummary`.
fn update_task_summary(
    h: &dyn TaskHandle,
    task: &mut Task,
    meta: &mut TaskMeta,
    next_step: Step,
    p: &LogicalPlan,
) -> Result<(), Error> {
    match next_step {
        IMPORT_STEP_ENCODE_AND_SORT | IMPORT_STEP_IMPORT | IMPORT_STEP_QUERY => meta.summary.encode_summary = p.summary.get(),
        IMPORT_STEP_MERGE_SORT => meta.summary.merge_summary = p.summary.get(),
        IMPORT_STEP_WRITE_AND_INGEST => meta.summary.ingest_summary = p.summary.get(),
        IMPORT_STEP_COLLECT_CONFLICTS => meta.summary.collect_conflicts_summary = p.summary.get(),
        IMPORT_STEP_CONFLICT_RESOLUTION => meta.summary.resolve_conflicts_summary = p.summary.get(),
        IMPORT_STEP_POST_PROCESS => {
            let summaries = h
                .get_previous_subtask_summary(task.base.id, get_step_of_encode(&meta.plan))
                .map_err(|e| Arc::new(e) as Error)?;
            for s in &summaries {
                meta.summary.imported_rows += s.row_cnt.load(std::sync::atomic::Ordering::SeqCst);
            }
            if meta.plan.is_global_sort() {
                let metas = h
                    .get_previous_subtask_metas(task.base.id, IMPORT_STEP_COLLECT_CONFLICTS)
                    .map_err(|e| Arc::new(e) as Error)?;
                let mut conflicted = 0u64;
                for bs in metas {
                    let m: CollectConflictsStepMeta = crate::proto::unmarshal(&bs)?;
                    if m.too_many_conflicts_from_index {
                        meta.summary.too_many_conflicts = true;
                        continue;
                    }
                    conflicted += m.conflicted_row_count as u64;
                }
                meta.summary.imported_rows -= conflicted as i64;
                meta.summary.conflict_row_cnt = conflicted;
            }
        }
        _ => {}
    }
    task.meta = meta.to_json();
    Ok(())
}

/// Counts a scheduling event of the task.
fn schedule_event(task_id: i64, event: &str) {
    tidb_dxf_dxfmetric::SCHEDULE_EVENT_COUNTER.with_label_values(&[&task_id.to_string(), event]).inc();
}

/// Go `GenerateExecID` of a server info JSON: `ip:port`.
fn exec_id_of(info: &serde_json::Value) -> String {
    let ip = info.get("ip").and_then(serde_json::Value::as_str).unwrap_or_default();
    let port = info.get("listening_port").and_then(serde_json::Value::as_u64).unwrap_or_default();
    if ip.contains(':') {
        format!("[{ip}]:{port}")
    } else {
        format!("{ip}:{port}")
    }
}
impl tidb_dxf_scheduler::Extension for ImportScheduler {
    /// Go `OnTick`: only a running task switches TiKV's mode and registers
    /// itself.
    fn on_tick(&self, ctx: &Context, task: &Task) {
        if task.base.state != TASK_STATE_RUNNING {
            return;
        }
        self.switch_tikv_mode(ctx, task);
        self.register_task(task);
    }

    /// Go `OnNextSubtasksBatch`.
    fn on_next_subtasks_batch(
        &self,
        ctx: &Context,
        h: &dyn TaskHandle,
        task: &mut Task,
        node_cnt: usize,
        next_step: Step,
    ) -> Result<Vec<Vec<u8>>, Error> {
        let node_cnt = if tidb_config_kerneltype::is_next_gen() { task.base.max_node_count } else { node_cnt as isize };
        let mut meta = TaskMeta::from_json(&task.meta)?;
        let table = meta.plan.table_info.as_ref().ok_or_else(|| plain("import plan has no table info"))?;
        let logger = self.base.get_logger().with_fields(&[
            Field::string("curr-step", step_2_str(&task.base.tp, task.base.step)),
            Field::string("next-step", step_2_str(&task.base.tp, next_step)),
            Field::new("node-count", Value::I64(node_cnt as i64)),
            Field::string("db-name", &*meta.plan.db_name),
            Field::string("table-name", table.name.original()),
            Field::new("db-id", Value::I64(meta.plan.db_id)),
            Field::new("table-id", Value::I64(table.id)),
        ]);
        logger.info("on next subtasks batch", &[]);
        self.check_import_job_not_cancelled(ctx, &logger, &meta)?;
        if !tidb_config_kerneltype::is_next_gen() && task.base.step == STEP_INIT {
            self.check_import_table_empty(ctx, &meta)?;
        }
        let source_step = self.source_step();
        let global_sort = self.global_sort();
        let mut previous = std::collections::HashMap::new();
        match next_step {
            IMPORT_STEP_IMPORT | IMPORT_STEP_ENCODE_AND_SORT | IMPORT_STEP_QUERY => {
                if let Some(metrics) = tidb_lightning_metric::get_common_metric(ctx) {
                    metrics
                        .bytes_counter
                        .with_label_values(&[tidb_lightning_metric::STATE_TOTAL_RESTORE])
                        .inc_by(meta.plan.total_file_size as f64);
                }
                let step = if global_sort { importer_job::JOB_STEP_GLOBAL_SORTING } else { importer_job::JOB_STEP_IMPORTING };
                // `on_prepare` has already started the job.
                if task.base.extra_params.prepare_mode == tidb_dxf::PREPARE_MODE_REQUIRED {
                    self.job_2_step(ctx, &logger, &meta, step)?;
                } else {
                    self.start_job(ctx, &logger, &meta, step)?;
                }
                if tidb_executor_importer::kv_encode::get_num_of_index_gen_kv(table) > WARNING_INDEX_COUNT {
                    schedule_event(task.base.id, tidb_dxf_dxfmetric::EVENT_TOO_MANY_IDX);
                }
            }
            IMPORT_STEP_MERGE_SORT => {
                let metas = h.get_previous_subtask_metas(task.base.id, source_step).map_err(|e| Arc::new(e) as Error)?;
                previous.insert(source_step, metas);
            }
            IMPORT_STEP_WRITE_AND_INGEST => {
                if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/dxf/importinto/failWhenDispatchWriteIngestSubtask").is_some() {
                    return Err(plain("injected error"));
                }
                // The merge sort may skip a group, so the encode metas are
                // needed too.
                let encoded = h.get_previous_subtask_metas(task.base.id, source_step).map_err(|e| Arc::new(e) as Error)?;
                let merged =
                    h.get_previous_subtask_metas(task.base.id, IMPORT_STEP_MERGE_SORT).map_err(|e| Arc::new(e) as Error)?;
                previous.insert(source_step, encoded);
                previous.insert(IMPORT_STEP_MERGE_SORT, merged);
                self.job_2_step(ctx, &logger, &meta, importer_job::JOB_STEP_IMPORTING)?;
            }
            IMPORT_STEP_COLLECT_CONFLICTS | IMPORT_STEP_CONFLICT_RESOLUTION => {
                for step in [source_step, IMPORT_STEP_MERGE_SORT, IMPORT_STEP_WRITE_AND_INGEST] {
                    let metas = h.get_previous_subtask_metas(task.base.id, step).map_err(|e| Arc::new(e) as Error)?;
                    previous.insert(step, metas);
                }
                self.job_2_step(ctx, &logger, &meta, importer_job::JOB_STEP_RESOLVING_CONFLICTS)?;
            }
            IMPORT_STEP_POST_PROCESS => {
                self.switch_tikv_2_normal_mode(ctx, task, &logger);
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/dxf/importinto/clearLastSwitchTime", |_| {
                    *lock(&self.last_switch_time) = None;
                });
                self.job_2_step(ctx, &logger, &meta, importer_job::JOB_STEP_VALIDATING)?;
                if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/dxf/importinto/failWhenDispatchPostProcessSubtask").is_some() {
                    return Err(plain("injected error after ImportStepImport"));
                }
                let metas = h.get_previous_subtask_metas(task.base.id, source_step).map_err(|e| Arc::new(e) as Error)?;
                let conflicts = h
                    .get_previous_subtask_metas(task.base.id, IMPORT_STEP_COLLECT_CONFLICTS)
                    .map_err(|e| Arc::new(e) as Error)?;
                previous.insert(source_step, metas);
                previous.insert(IMPORT_STEP_COLLECT_CONFLICTS, conflicts);
                let summary = serde_json::to_string(&meta.summary).map_err(|e| Arc::new(e) as Error)?;
                logger.info("move to post-process step", &[Field::new("result", Value::Reflect(summary))]);
            }
            STEP_DONE => return Ok(Vec::new()),
            // Go names the task's current step.
            _ => return Err(plain(format!("unknown step {}", task.base.step.0))),
        }
        let plan_ctx = tidb_dxf_planner::PlanCtx {
            ctx: ctx.clone(),
            task_id: task.base.id,
            previous_subtask_metas: previous,
            global_sort,
            next_task_step: next_step,
            execute_nodes_cnt: node_cnt,
            thread_cnt: task.base.get_runtime_slots(),
            store: self.base.param.task_runtime.as_ref().map(|runtime| runtime.store()),
            ..Default::default()
        };
        let mut logical = LogicalPlan::default();
        tidb_dxf_planner::LogicalPlan::from_task_meta(&mut logical, &task.meta).map_err(crate::planner::unbox)?;
        let physical =
            tidb_dxf_planner::LogicalPlan::to_physical_plan(&logical, &plan_ctx).map_err(crate::planner::unbox)?;
        let metas = physical.to_subtask_metas(&plan_ctx, next_step).map_err(crate::planner::unbox)?;
        update_task_summary(h, task, &mut meta, next_step, &logical)?;
        logger.info("generate subtasks", &[Field::new("subtask-count", Value::I64(metas.len() as i64))]);
        if next_step == IMPORT_STEP_MERGE_SORT && !metas.is_empty() {
            schedule_event(task.base.id, tidb_dxf_dxfmetric::EVENT_MERGE_SORT);
        }
        Ok(metas)
    }

    /// Go `OnDone`.
    fn on_done(&self, ctx: &Context, _: &dyn TaskHandle, task: &mut Task) -> Result<(), Error> {
        let logger =
            self.base.get_logger().with_fields(&[Field::string("step", step_2_str(&task.base.tp, task.base.step))]);
        let mut done = vec![Field::string("state", task.base.state.to_string())];
        done.extend(task.error.as_ref().map(zap_error));
        logger.info("task done", &done);
        let meta = TaskMeta::from_json(&task.meta)?;
        self.switch_table_mode_to_normal(ctx, &meta, &logger);
        if task.base.state == TASK_STATE_REVERTING {
            if let Some(error) = &task.error {
                if tidb_dxf_storage::is_cancelled_err(Some(error.as_ref())) {
                    return self.cancel_job(ctx, &logger, task, &meta);
                }
                return self.fail_job(ctx, &logger, task, &meta, &error.to_string());
            }
            return self.fail_job(ctx, &logger, task, &meta, "");
        }
        self.finish_job(ctx, &logger, task, &meta)
    }

    /// Go `GetEligibleInstances`.
    fn get_eligible_instances(&self, _: &Context, task: &Task) -> Result<Vec<String>, Error> {
        let meta = TaskMeta::from_json(&task.meta)?;
        Ok(meta.eligible_instances.unwrap_or_default().iter().map(exec_id_of).collect())
    }

    /// Go `IsRetryableErr`.
    fn is_retryable_err(&self, err: &(dyn std::error::Error + 'static)) -> bool {
        tidb_lightning_common::is_retryable_error(err)
    }

    /// Go `GetNextStep`.
    fn get_next_step(&self, task: &TaskBase) -> Step {
        match task.step {
            STEP_INIT | STEP_PREPARED => self.source_step(),
            IMPORT_STEP_ENCODE_AND_SORT | IMPORT_STEP_QUERY => IMPORT_STEP_MERGE_SORT,
            IMPORT_STEP_MERGE_SORT => IMPORT_STEP_WRITE_AND_INGEST,
            IMPORT_STEP_WRITE_AND_INGEST => IMPORT_STEP_COLLECT_CONFLICTS,
            IMPORT_STEP_COLLECT_CONFLICTS => IMPORT_STEP_CONFLICT_RESOLUTION,
            IMPORT_STEP_IMPORT | IMPORT_STEP_CONFLICT_RESOLUTION => IMPORT_STEP_POST_PROCESS,
            _ => STEP_DONE,
        }
    }

    /// Go `OnPrepare`: a next-gen global-sort import lists its files, sizes
    /// its resources and splits its chunks here, after submission.
    fn on_prepare(&self, ctx: &Context, _: &dyn TaskHandle, task: &mut Task) -> Result<(), Error> {
        let mut meta = TaskMeta::from_json(&task.meta).map_err(|e| plain(format!("unmarshal task meta failed: {e}")))?;
        let logger = self.base.get_logger();
        self.check_import_job_not_cancelled(ctx, logger, &meta)?;
        self.start_job(ctx, logger, &meta, importer_job::JOB_STEP_PREPARING)?;
        let mut controller = crate::planner::build_controller_for_plan(&meta.plan, &meta.stmt)?.with_logger(logger.clone());
        let result = (|| -> Result<String, Error> {
            let is_auto_detecting_format = controller.plan.format == "auto";
            controller.init_data_files(ctx).map_err(crate::driver)?;
            controller.check_import_data_size().map_err(crate::driver)?;
            let keyspace = self.store()?.keyspace();
            controller.cal_resource_params(ctx, &keyspace).map_err(crate::driver)?;
            self.update_prepared_job_info(ctx, logger, meta.job_id, &controller.plan)?;
            // Go keeps the old behavior here: the CSV-only options are not
            // used for another detected format anyway.
            if is_auto_detecting_format && controller.plan.format != "csv" {
                controller.plan.check_non_csv_format_options().map_err(crate::driver)?;
            }
            controller.set_execute_node_cnt(controller.plan.max_node_cnt);
            let chunk_map = controller.populate_chunks(ctx).map_err(plain)?;
            write_prepared_chunk_map(ctx, task.base.id, &controller.plan, chunk_map)
        })();
        controller.close();
        let chunk_map_path = result?;
        meta.plan = controller.plan.clone();
        meta.prepared_meta_external_path = chunk_map_path;
        task.meta = meta.to_json();
        task.base.required_slots = controller.plan.thread_cnt as isize;
        task.base.max_node_count = controller.plan.max_node_cnt as isize;
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/importinto/afterPrepare", task);
        Ok(())
    }

    /// Go `ModifyMeta`.
    fn modify_meta(&self, old: &[u8], _: &[Modification]) -> Result<Vec<u8>, Error> {
        Ok(old.to_vec())
    }
}
