// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/dxf/importinto/task_executor.go` and `subtask_executor.go`: the
//! import task's executor. For local sort, the `import` step encodes each
//! subtask's chunks into a data and an index engine and ingests them; the
//! `post-process` step rebases the allocators and verifies the checksum.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_config_configtypes::bytes_size;
use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
use tidb_dxf::*;
use tidb_dxf_execute::{FrameworkInfoSlot, StepExecFrameworkInfo, StepExecutor, SubtaskSummary};
use tidb_dxf_storage::SessionContext;
use tidb_dxf_taskexecutor::{BaseTaskExecutor, TaskExecutor};
use tidb_executor_importer::chunk_process::{Chunk, ChunkError, IndexRouteWriter, QueryChunk};
use tidb_executor_importer::kv_encode::GenKVIndex;
use tidb_executor_importer::query_source::QuerySource;
use tidb_executor_importer::table_import::{self, DiskQuotaCheck, TableImporter, INDEX_ENGINE_ID};
use tidb_gocontext::Context;
use tidb_ingestor_engineapi::{Engine as _, OnDuplicateKey};
use tidb_lightning_backend::{EngineWriter as _, OpenedEngine};
use tidb_lightning_log::begin_logutil_task;
use tidb_lightning_verification::KvGroupChecksum;
use tidb_log::{Field, Level, Value};
use tidb_logutil::{zap_error, Logger};
use tidb_objstore::storeapi::Storage as ObjStore;
use tidb_objstore_recording::AccessStats;

use crate::metrics::METRICS_MANAGER;
use crate::planner::build_controller_for_plan;
use crate::proto::{
    BaseExternalMeta as _, self, allocator_type_code, Checksum, ImportStepMeta, MergeSortStepMeta, PostProcessStepMeta, TaskMeta, WriteIngestStepMeta,
};
use crate::{plain, Error};

type StepResult<T> = tidb_dxf_execute::Result<T>;

pub(crate) fn step_err(e: Error) -> tidb_dxf_execute::Error {
    // Go returns the error value itself: a `*errors.Error` or
    // `errors.Annotate` stays one, so DXF's `serializeErr` reads its
    // `GetErrStackMsg` instead of the coded text.
    if let Some(e) = e.downcast_ref::<tidb_terror::TerrorError>() {
        return Box::new(e.clone());
    }
    if let Some(e) = e.downcast_ref::<tidb_terror::WithMessage>() {
        return Box::new(e.clone());
    }
    Box::new(ArcStepError(e))
}

/// An [`Error`] as a step executor's error, keeping its source chain.
#[derive(Debug)]
struct ArcStepError(Error);

impl std::fmt::Display for ArcStepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for ArcStepError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// The error a task's end reports.
pub(crate) fn as_std(result: &Result<(), Error>) -> Option<&(dyn std::error::Error + 'static)> {
    result.as_ref().err().map(|e| e.as_ref() as &(dyn std::error::Error + 'static))
}

/// zap `Stringer("obj-store-access", accessRec)`.
fn obj_store_access(stats: &AccessStats) -> Field {
    Field::string("obj-store-access", stats.to_string())
}

/// Go `importinto`'s `init`: the task executor factory.
pub(crate) fn register() {
    tidb_dxf_taskexecutor::register_task_type(IMPORT_INTO, Arc::new(|ctx, task, param| new_import_executor(ctx, task, param)));
}

/// Go `NewImportExecutor`.
pub fn new_import_executor(ctx: &Context, task: Task, param: tidb_dxf_taskexecutor::Param) -> Arc<ImportExecutor> {
    let metrics = METRICS_MANAGER.get_or_create_metrics(task.base.id);
    let ctx = tidb_lightning_metric::with_common_metric(ctx, metrics);
    let executor = Arc::new(ImportExecutor { base: BaseTaskExecutor::new(&ctx, task, param) });
    let extension: Arc<dyn tidb_dxf_taskexecutor::Extension> = executor.clone();
    executor.base.set_extension(Arc::downgrade(&extension));
    executor
}

/// Go `importExecutor`.
pub struct ImportExecutor {
    base: BaseTaskExecutor,
}

impl TaskExecutor for ImportExecutor {
    fn init(&self, ctx: &Context) -> Result<(), Error> {
        self.base.init(ctx)
    }
    fn run(&self) {
        self.base.run();
    }
    fn get_task_base(&self) -> TaskBase {
        self.base.get_task_base()
    }
    fn cancel_running_subtask(&self) {
        self.base.cancel_running_subtask();
    }
    fn cancel(&self) {
        self.base.cancel();
    }
    fn drain(&self) {
        self.base.drain();
    }
    fn close(&self) {
        METRICS_MANAGER.unregister(self.base.get_task_base().id);
        self.base.close();
    }
    fn is_retryable_error(&self, e: &(dyn std::error::Error + 'static)) -> bool {
        tidb_dxf_taskexecutor::Extension::is_retryable_error(self, e)
    }
}

impl tidb_dxf_taskexecutor::Extension for ImportExecutor {
    /// Go `IsIdempotent`.
    fn is_idempotent(&self, _: &Subtask) -> bool {
        true
    }

    /// Go `GetStepExecutor`.
    fn get_step_executor(&self, task: &Task) -> Result<Arc<dyn StepExecutor>, Error> {
        let meta = TaskMeta::from_json(&task.meta)?;
        let task_id = task.base.id;
        let logger = tidb_logutil::err_verbose_logger().with_fields(&[
            Field::new("task-id", Value::I64(task_id)),
            Field::string("task-key", &*task.base.key),
            Field::string("step", step_2_str(&task.base.tp, task.base.step)),
        ]);
        let indices_gen_kv: Arc<IndicesGenKV> =
            Arc::new(meta.plan.table_info.as_ref().map(tidb_executor_importer::kv_encode::get_indices_gen_kv).unwrap_or_default());
        logger.info("got indices that generate kv", &[indices_field(&indices_gen_kv)]);
        let runtime = self.base.param.task_runtime.clone();
        let summary = Arc::new(SubtaskSummary::default());
        let info = FrameworkInfoSlot::default();
        match task.base.step {
            IMPORT_STEP_IMPORT | IMPORT_STEP_ENCODE_AND_SORT | IMPORT_STEP_QUERY => Ok(Arc::new(ImportStepExecutor {
                info,
                task_id,
                meta,
                logger,
                runtime,
                indices_gen_kv,
                env: Mutex::new(None),
                concurrency: std::sync::OnceLock::new(),
                summary,
            })),
            IMPORT_STEP_MERGE_SORT => {
                Ok(Arc::new(MergeSortStepExecutor { info, task_id, meta, logger, indices_gen_kv, summary }))
            }
            IMPORT_STEP_WRITE_AND_INGEST => Ok(Arc::new(WriteAndIngestStepExecutor {
                info,
                task_id,
                meta,
                logger,
                runtime,
                table_importer: StepImporter::default(),
                indices_gen_kv,
                summary,
            })),
            IMPORT_STEP_COLLECT_CONFLICTS => Ok(Arc::new(crate::collect_conflicts::CollectConflictsStepExecutor {
                info,
                task_id,
                meta,
                logger,
                runtime,
                table_importer: StepImporter::default(),
                summary,
            })),
            IMPORT_STEP_CONFLICT_RESOLUTION => Ok(Arc::new(crate::conflict_resolution::ConflictResolutionStepExecutor {
                info,
                task_id,
                meta,
                logger,
                runtime,
                table_importer: StepImporter::default(),
                summary,
            })),
            IMPORT_STEP_POST_PROCESS => Ok(Arc::new(PostProcessStepExecutor {
                info,
                task_id,
                meta,
                logger,
                runtime,
                task_table: self.base.get_task_table().clone(),
            })),
            step => Err(plain(format!("unknown step {} for import task {}", step.0, task.base.id))),
        }
    }

    /// Go `IsRetryableError`.
    fn is_retryable_error(&self, e: &(dyn std::error::Error + 'static)) -> bool {
        tidb_lightning_common::is_retryable_error(e)
    }
}

/// Go `map[int64]importer.GenKVIndex`: the indexes that generate KVs, by ID.
type IndicesGenKV = BTreeMap<i64, GenKVIndex>;

/// zap `Any("indices", indicesGenKV)`, whose JSON holds only the exported
/// `Unique`.
fn indices_field(indices: &IndicesGenKV) -> Field {
    // Go sorts a map's keys as strings.
    let by_key: BTreeMap<String, bool> = indices.iter().map(|(id, index)| (id.to_string(), index.unique)).collect();
    let entries: Vec<String> = by_key.iter().map(|(id, unique)| format!("\"{id}\":{{\"Unique\":{unique}}}")).collect();
    Field::new("indices", Value::Reflect(format!("{{{}}}", entries.join(","))))
}

/// Go `importStepExecutor`.
struct ImportStepExecutor {
    info: FrameworkInfoSlot,
    task_id: i64,
    meta: TaskMeta,
    logger: Logger,
    /// The task's runtime: Go's `store`, and `queryRuntime`, whose system
    /// sessions run the SELECT of a query import.
    runtime: Option<tidb_dxf_dxfutil::TaskRuntime>,
    indices_gen_kv: Arc<IndicesGenKV>,
    /// What `init` makes and `cleanup` takes down.
    env: Mutex<Option<ImportStepEnv>>,
    /// Go `concurrency` once `estimateConcOnce` has run: the workers that
    /// encode and sort, set by the first subtask.
    concurrency: std::sync::OnceLock<usize>,
    summary: Arc<SubtaskSummary>,
}

struct ImportStepEnv {
    table_importer: Arc<TableImporter>,
    /// Local sort only.
    disk_quota_check: Option<DiskQuotaCheck>,
    writers: WriterBufs,
}

/// The step's CPU and its KV writers' memory, taken when the step starts.
#[derive(Clone, Copy)]
struct WriterBufs {
    cpu: usize,
    /// Go `dataKVMemSizePerCon`.
    data_kv_mem_size_per_con: u64,
    /// Go `perIndexKVMemSizePerCon`.
    per_index_kv_mem_size_per_con: u64,
    data_block_size: usize,
    index_block_size: usize,
}

/// Go `readerMemBudgetRatio`: reserves total task memory for the Parquet
/// reader and decode overhead when estimating concurrency.
const READER_MEM_BUDGET_RATIO: f64 = 0.3;

/// Go `queryMemBudgetRatio`: the share of subtask memory for the SELECT of
/// a query import, leaving the rest to encoding and sort writers.
const QUERY_MEM_BUDGET_RATIO: f64 = 0.25;

impl StepExecFrameworkInfo for ImportStepExecutor {
    fn framework_info_slot(&self) -> &FrameworkInfoSlot {
        &self.info
    }
}

/// Go `importStepExecutor`'s `execute.Collector`: bytes read are the
/// processed units, encoded rows the row count.
struct SummaryCollector(Arc<SubtaskSummary>);

impl tidb_dxf_execute::Collector for SummaryCollector {
    fn accepted(&self, bytes: i64) {
        self.0.processed.fetch_add(bytes, Ordering::SeqCst);
    }
    fn processed(&self, _: i64, rows: i64) {
        self.0.row_cnt.fetch_add(rows, Ordering::SeqCst);
    }
}

impl ImportStepExecutor {
    /// Go `RunSubtask`, but for its error's normalization.
    fn run(&self, ctx: &Context, subtask: &mut Subtask) -> Result<(), Error> {
        let logger = self.logger.with_fields(&[Field::new("subtask-id", Value::I64(subtask.base.id))]);
        let task = begin_logutil_task(logger.clone(), "run subtask");
        let mut access_rec = Arc::<AccessStats>::default();
        let sorted = Arc::new(Mutex::new(SortedMetas::default()));
        let result = self.encode_and_import(ctx, subtask, &logger, &mut access_rec, &sorted);
        let (data_kv_files, index_kv_files) = {
            let sorted = sorted.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (sorted.data_kv_file_count, sorted.index_kv_file_count)
        };
        task.end2(
            Level::Error,
            as_std(&result),
            &[
                Field::new("data-kv-files", Value::I64(data_kv_files)),
                Field::new("index-kv-files", Value::I64(index_kv_files)),
                obj_store_access(&access_rec),
            ],
        );
        result
    }

    /// Reads the subtask's meta, then encodes its chunks and imports or
    /// uploads their KVs.
    fn encode_and_import(
        &self,
        ctx: &Context,
        subtask: &mut Subtask,
        logger: &Logger,
        access_rec: &mut Arc<AccessStats>,
        sorted: &Arc<Mutex<SortedMetas>>,
    ) -> Result<(), Error> {
        let (ti, bufs) = {
            let env = self.env.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let env = env.as_ref().ok_or_else(|| plain("import step executor is not initialized"))?;
            (Arc::clone(&env.table_importer), env.writers)
        };
        let mut meta: ImportStepMeta = proto::unmarshal(&subtask.meta)?;
        let recorded = if ti.controller.plan.is_global_sort() {
            let recorded = crate::planner::new_obj_store_with_recording(
                ctx,
                &ti.controller.plan,
                &self.summary,
                self.get_meter_recorder(),
            )?;
            *access_rec = Arc::clone(&recorded.rec);
            Some(recorded)
        } else {
            None
        };
        if let Some(recorded) = &recorded {
            meta.read_json_from_external_storage(ctx, recorded.store.as_ref())?;
        }
        let chunks = meta.chunks.take().unwrap_or_default();
        logger.info("start processing chunks", &[Field::new("chunkCount", Value::I64(chunks.len() as i64))]);

        let result = SharedVars::new(ctx, &ti, meta.id, sorted, recorded.as_ref().map(|r| &r.store)).and_then(|shared| {
            let concurrency = *self.concurrency.get_or_init(|| self.estimate_and_set_concurrency(ctx, &ti, &chunks, bufs.cpu));
            self.process_chunks(ctx, &shared, subtask.base.id, chunks, concurrency, bufs, logger)?;
            self.on_finished(ctx, subtask, shared)
        });
        if result.is_err() {
            if let Some(backend) = ti.backend() {
                backend.cleanup_all_local_engines();
            }
        }
        result
    }

    /// Go `estimateAndSetConcurrency`: the concurrency the memory allows when
    /// every worker reads a Parquet file as large as the largest one's first
    /// row group needs; `concurrency` for the other formats, and when the
    /// memory cannot be estimated.
    fn estimate_and_set_concurrency(&self, ctx: &Context, ti: &TableImporter, chunks: &[Chunk], concurrency: usize) -> usize {
        if chunks.first().is_none_or(|chunk| chunk.r#type != tidb_lightning_mydump::SourceType::Parquet) {
            return concurrency;
        }
        // Go keeps the first of the largest chunks.
        let target_chunk =
            chunks[1..].iter().fold(&chunks[0], |target, chunk| if chunk.file_size > target.file_size { chunk } else { target });
        let peak_mem = match ti.estimate_parquet_reader_memory(ctx, &target_chunk.path, target_chunk.file_size) {
            Ok(peak_mem) => peak_mem,
            Err(error) => {
                self.logger.warn(
                    "failed to estimate parquet reader memory, using CPU-based concurrency",
                    &[zap_error(&error)],
                );
                return concurrency;
            }
        };
        let total_mem = self.get_resource().mem.capacity();
        let reader_mem_budget = (total_mem as f64 * READER_MEM_BUDGET_RATIO) as i64;
        let mem_concurrency = mem_based_concurrency(reader_mem_budget, peak_mem, concurrency);
        if mem_concurrency < concurrency {
            let size = |name, bytes: i64| Field::string(name, bytes_size(bytes as f64));
            self.logger.warn(
                "adjusting concurrency based on parquet memory estimation; consider reducing parquet data page size or row group size to lower reader memory usage",
                &[
                    Field::new("cpu-concurrency", Value::I64(concurrency as i64)),
                    Field::new("mem-concurrency", Value::I64(mem_concurrency as i64)),
                    size("total-mem", total_mem),
                    size("reader-mem-budget", reader_mem_budget),
                    size("peak-mem-per-reader", peak_mem),
                ],
            );
        }
        mem_concurrency
    }

    /// Go's pipeline of `SimpleDataSource`, `encodeAndSortOperator` and, for a
    /// query import, `importQueryOperator`.
    #[allow(clippy::too_many_arguments)]
    fn process_chunks(
        &self,
        ctx: &Context,
        shared: &SharedVars<'_>,
        subtask_id: i64,
        mut chunks: Vec<Chunk>,
        concurrency: usize,
        bufs: WriterBufs,
        logger: &Logger,
    ) -> Result<(), Error> {
        let mut query = None;
        if let Some(q) = &self.meta.plan.query_source {
            // Every encoder reads the query's rows, one task each, at the
            // captured statement time.
            let (selected_tx, selected_rx) = tidb_goruntime::chan::bounded::<QueryChunk>(1);
            shared.table_importer.set_selected_chunk_ch(selected_rx);
            chunks = (0..concurrency).map(|_| Chunk { timestamp: q.encode_timestamp, ..Chunk::default() }).collect();
            query = Some((q, selected_tx));
        }
        let (group, group_ctx) = ErrorGroupWithRecover::with_ctx(ctx, |error| ChunkError::from(error).0);
        let op = EncodeAndSortOperator { ctx: &group_ctx, exec: self, shared, subtask_id, bufs, logger };
        let next = AtomicUsize::new(0);
        tidb_goruntime::thread::scope(|scope| {
            for _ in 0..concurrency.max(1) {
                scope.spawn(|| group.run(|| op.run_a_worker(&chunks, &next)));
            }
            if let Some((q, selected)) = query {
                let (group, op) = (&group, &op);
                scope.spawn(move || {
                    // A failure stops the encode workers before they see the
                    // end of the output.
                    group.run(|| self.read_query(op, q, &selected));
                    drop(selected);
                });
            }
        });
        group.wait()?;
        // A canceled source leaves chunks that no worker took.
        if next.into_inner() < chunks.len() {
            if let Some(error) = ctx.err() {
                return Err(Arc::new(error));
            }
        }
        Ok(())
    }

    /// Go `readQuery`: runs the SELECT on a session of the task runtime's
    /// system session pool, which is destroyed after.
    fn read_query(
        &self,
        op: &EncodeAndSortOperator<'_>,
        q: &QuerySource,
        selected: &tidb_goruntime::chan::Sender<QueryChunk>,
    ) -> Result<(), Error> {
        let runtime = self.runtime.as_ref().ok_or_else(|| plain("the import query step has no task runtime"))?;
        let session = runtime.sys_session_pool().get().map_err(|e| plain(e.to_string()))?;
        let exec_details = Arc::<tikv_client::util::ExecDetails>::default();
        let query = crate::ImportQuery {
            source: q,
            import_sql: &self.meta.stmt,
            column_cnt: op.shared.table_importer.controller.get_field_count(),
            mem_quota: (self.get_resource().mem.capacity() as f64 * QUERY_MEM_BUDGET_RATIO) as i64,
            exec_details: &exec_details,
        };
        let result = session
            .with_session_context(|se: &dyn SessionContext| {
                Ok::<_, tidb_syssession::SysSessionError>(crate::run_import_query(op.ctx, se, &query, selected))
            })
            .map_err(|e| plain(e.to_string()))
            .and_then(|r| r);
        // Go `pool.Destroy(resource)`: the session took the submitter's
        // states.
        session.close();
        let traffic = exec_details.snapshot().traffic;
        let received = traffic.received_kv_total + traffic.received_mpp_total;
        if received > 0 {
            self.get_meter_recorder().inc_cluster_read_bytes(received as u64);
        }
        result
    }

    /// Go `onFinished`.
    fn on_finished(&self, ctx: &Context, subtask: &mut Subtask, shared: SharedVars<'_>) -> Result<(), Error> {
        let mut meta: ImportStepMeta = proto::unmarshal(&subtask.meta)?;
        let ti = shared.table_importer;
        let engine_id = [Field::new("engine-id", Value::I64(i64::from(meta.id)))];
        self.logger.info("on subtask finished", &engine_id);
        if let Some((data_engine, index_engine)) = shared.engines {
            for (message, engine) in [("import data engine", data_engine), ("import index engine", index_engine)] {
                self.logger.info(message, &engine_id);
                let closed = engine.close(ctx).map_err(|e| table_import::backend_error(e).0)?;
                ti.import_and_cleanup(ctx, &closed).map_err(|e| e.0)?;
            }
        }
        let checksum = shared.checksum.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner);
        meta.checksum = Some(checksum.get_inner_checksums().iter().map(|(id, c)| (*id, Checksum::from_kv_checksum(c))).collect());
        meta.max_ids = Some(ti.max_ids().into_iter().map(|(tp, v)| (allocator_type_code(tp), v)).collect());
        {
            let mut sorted = shared.sorted.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            meta.sorted_data_meta = Some(std::mem::take(&mut sorted.data));
            meta.sorted_index_metas = Some(std::mem::take(&mut sorted.indexes));
            meta.recorded_conflict_kv_count = sorted.recorded_conflict_kv_count;
        }
        // With global sort, the external fields go to external storage.
        if let Some(store) = shared.global_sort_store {
            meta.external_path = tidb_ingestor_globalsort::subtask_meta_path(self.task_id, subtask.base.id);
            meta.write_json_to_external_storage(ctx, store.as_ref())?;
        }
        subtask.meta = meta.marshal();
        Ok(())
    }
}

/// Go `SharedVars`: what the workers of one subtask share.
struct SharedVars<'a> {
    table_importer: &'a TableImporter,
    /// Local sort: the subtask's data and index engines.
    engines: Option<(OpenedEngine<'a>, OpenedEngine<'a>)>,
    checksum: Mutex<KvGroupChecksum>,
    sorted: &'a Arc<Mutex<SortedMetas>>,
    /// Global sort: where the sorted files go.
    global_sort_store: Option<&'a Arc<dyn ObjStore>>,
}

impl<'a> SharedVars<'a> {
    fn new(
        ctx: &Context,
        table_importer: &'a TableImporter,
        engine_id: i32,
        sorted: &'a Arc<Mutex<SortedMetas>>,
        global_sort_store: Option<&'a Arc<dyn ObjStore>>,
    ) -> Result<Self, Error> {
        // Each subtask has an index engine of its own, not one for the whole
        // import: the scheduler would not wait for an import at cleanup.
        let engines = if global_sort_store.is_none() {
            Some((
                table_importer.open_data_engine(ctx, engine_id).map_err(plain)?,
                table_importer.open_index_engine(ctx, INDEX_ENGINE_ID - engine_id).map_err(plain)?,
            ))
        } else {
            None
        };
        let checksum = Mutex::new(KvGroupChecksum::with_keyspace(table_importer.get_key_space()));
        Ok(Self { table_importer, engines, checksum, sorted, global_sort_store })
    }
}

/// Go `encodeAndSortOperator`: encodes and sorts the chunks of one subtask,
/// i.e. one engine, each worker one chunk at a time.
struct EncodeAndSortOperator<'a> {
    /// Go `workerpool.Context`: canceled by the first failure.
    ctx: &'a Context,
    exec: &'a ImportStepExecutor,
    shared: &'a SharedVars<'a>,
    subtask_id: i64,
    bufs: WriterBufs,
    /// The subtask's logger.
    logger: &'a Logger,
}

impl EncodeAndSortOperator<'_> {
    /// Go `WorkerPool.runAWorker`: a worker handles chunks until there are no
    /// more, or one failed.
    fn run_a_worker(&self, chunks: &[Chunk], next: &AtomicUsize) -> Result<(), Error> {
        let mut worker = ChunkWorker::new(self);
        let mut result = Ok(());
        while result.is_ok() && self.ctx.err().is_none() {
            let Some(chunk) = chunks.get(next.fetch_add(1, Ordering::SeqCst)) else { break };
            result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker.handle_task(chunk))).unwrap_or_else(|panic| {
                // Go `importStepMinimalTask.RecoverArgs`.
                tidb_util::misc::recover(&IMPORT_INTO.to_string(), "importStepMininalTask", panic);
                Err(plain("panic occurred during import, please check log"))
            });
        }
        result.and(worker.close())
    }
}

/// Go `chunkWorker`.
struct ChunkWorker<'a> {
    op: &'a EncodeAndSortOperator<'a>,
    /// Global sort: the data writer and the index writer.
    writers: Option<(tidb_ingestor_simplesst::EngineWriter, IndexRouteWriter)>,
}

impl<'a> ChunkWorker<'a> {
    /// Go `newChunkWorker`.
    fn new(op: &'a EncodeAndSortOperator<'a>) -> Self {
        let Some(store) = op.shared.global_sort_store else { return Self { op, writers: None } };
        let bufs = op.bufs;
        // In case of a network partition, 2 nodes might run the same subtask.
        let worker_uuid = uuid::Uuid::new_v4().to_string();
        let on_dup_key = op.exec.meta.plan.get_on_dup_key_mode().to_owned();
        let prefix = subtask_prefix(op.exec.task_id, op.subtask_id);
        let tikv_codec = op.shared.table_importer.ingestor().get_tikv_codec();
        // Sorted data KV path: /{taskID}/{subtaskID}/data/{workerID}.
        let sorted = Arc::clone(op.shared.sorted);
        let data_writer = tidb_ingestor_simplesst::WriterBuilder::new()
            .set_on_close_func(Arc::new(move |s: &tidb_ingestor_simplesst::WriterSummary| {
                sorted.lock().unwrap_or_else(std::sync::PoisonError::into_inner).merge_data_summary(s);
            }))
            .set_memory_size_limit(bufs.data_kv_mem_size_per_con)
            .set_block_size(bufs.data_block_size)
            .set_on_dup(get_on_dup_for_conflicted_kv(&on_dup_key))
            .set_tikv_codec(Some(Arc::clone(&tikv_codec)))
            .build(
                Arc::clone(store),
                &prefix,
                &tidb_objstore::gopath::join(&[tidb_ingestor_globalsort::DATA_KV_GROUP, &worker_uuid]),
            );
        // Sorted index KV path: /{taskID}/{subtaskID}/index/{indexID}/{workerID}.
        let (store, sorted, indices_gen_kv) =
            (Arc::clone(store), Arc::clone(op.shared.sorted), Arc::clone(&op.exec.indices_gen_kv));
        let index_writer_fn = move |index_id| {
            let on_dup = get_on_dup_for_index(&indices_gen_kv, index_id, &on_dup_key).map_err(|e| e.to_string())?;
            let sorted = Arc::clone(&sorted);
            Ok(tidb_ingestor_simplesst::WriterBuilder::new()
                .set_on_close_func(Arc::new(move |s: &tidb_ingestor_simplesst::WriterSummary| {
                    sorted.lock().unwrap_or_else(std::sync::PoisonError::into_inner).merge_index_summary(index_id, s);
                }))
                .set_memory_size_limit(bufs.per_index_kv_mem_size_per_con)
                .set_block_size(bufs.index_block_size)
                .set_on_dup(on_dup)
                .set_tikv_codec(Some(Arc::clone(&tikv_codec)))
                .build(
                    Arc::clone(&store),
                    &prefix,
                    &tidb_objstore::gopath::join(&[
                        "index",
                        &tidb_ingestor_globalsort::index_id_2_kv_group(index_id),
                        &worker_uuid,
                    ]),
                ))
        };
        let index_writer = IndexRouteWriter::new(op.exec.logger.clone(), Box::new(index_writer_fn));
        Self { op, writers: Some((tidb_ingestor_simplesst::EngineWriter::new(data_writer), index_writer)) }
    }

    /// Go `HandleTask` and `importMinimalTaskExecutor.Run`.
    fn handle_task(&mut self, chunk: &Chunk) -> Result<(), Error> {
        sort_chunk_failpoint()?;
        let EncodeAndSortOperator { ctx, exec, shared, logger, .. } = self.op;
        let ti = shared.table_importer;
        let collector = SummaryCollector(Arc::clone(&exec.summary));
        let mut checksum = KvGroupChecksum::with_keyspace(ti.get_key_space());
        if let Some((data_engine, index_engine)) = &shared.engines {
            tidb_executor_importer::engine_process::process_chunk(
                ctx,
                chunk,
                ti,
                data_engine,
                index_engine,
                logger,
                &mut checksum,
                Some(&collector),
            )
        } else {
            let (data_writer, index_writer) = self.writers.as_mut().expect("a global sort worker has writers");
            tidb_executor_importer::engine_process::process_chunk_with_writer(
                ctx,
                chunk,
                ti,
                data_writer,
                index_writer,
                logger,
                &mut checksum,
                Some(&collector),
            )
        }
        .map_err(|e| e.0)?;
        shared.checksum.lock().unwrap_or_else(std::sync::PoisonError::into_inner).add(&checksum);
        Ok(())
    }

    /// Go `Close`. A failure cannot be ignored: the files are uploaded here.
    fn close(self) -> Result<(), Error> {
        let Some((mut data_writer, mut index_writer)) = self.writers else { return Ok(()) };
        // A canceled context would keep the writers from closing.
        let fresh = self.op.ctx.err().map(|_| Context::with_timeout(&Context::background(), MAX_WAIT_DURATION));
        let ctx = fresh.as_ref().map_or(self.op.ctx, |(ctx, _)| ctx);
        data_writer.close(ctx).map_err(|e| Arc::new(e) as Error)?;
        index_writer.close(ctx).map_err(|e| Arc::new(e) as Error)?;
        Ok(())
    }
}

/// Go `maxWaitDuration`.
const MAX_WAIT_DURATION: std::time::Duration = std::time::Duration::from_secs(30);

/// Go `importMinimalTaskExecutor.Run`'s `errorWhenSortChunk` failpoint
/// before a chunk is encoded.
fn sort_chunk_failpoint() -> Result<(), Error> {
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/dxf/importinto/beforeSortChunk", |_| {});
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/dxf/importinto/errorWhenSortChunk").is_some() {
        return Err(plain("occur an error when sort chunk"));
    }
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/importinto/syncBeforeSortChunk", &mut ());
    Ok(())
}

/// How many of `concurrency` Parquet readers of `peak_mem` bytes fit in
/// `reader_mem_budget`, at least one.
fn mem_based_concurrency(reader_mem_budget: i64, peak_mem: i64, concurrency: usize) -> usize {
    if peak_mem <= 0 {
        return concurrency;
    }
    concurrency.min(((reader_mem_budget / peak_mem) as usize).max(1))
}

/// Go `SharedVars`' sorted metas of an encode subtask.
#[derive(Default)]
struct SortedMetas {
    data: tidb_ingestor_globalsort::SortedKVMeta,
    indexes: BTreeMap<i64, tidb_ingestor_globalsort::SortedKVMeta>,
    recorded_conflict_kv_count: u64,
    data_kv_file_count: i64,
    index_kv_file_count: i64,
}

impl SortedMetas {
    /// Go `mergeDataSummary`.
    fn merge_data_summary(&mut self, s: &tidb_ingestor_simplesst::WriterSummary) {
        self.data.merge_summary(s);
        self.data_kv_file_count += s.kv_file_count;
        self.recorded_conflict_kv_count += s.conflict_info.count;
    }

    /// Go `mergeIndexSummary`.
    fn merge_index_summary(&mut self, index_id: i64, s: &tidb_ingestor_simplesst::WriterSummary) {
        self.index_kv_file_count += s.kv_file_count;
        self.recorded_conflict_kv_count += s.conflict_info.count;
        match self.indexes.get_mut(&index_id) {
            Some(meta) => meta.merge_summary(s),
            None => {
                self.indexes.insert(index_id, tidb_ingestor_globalsort::SortedKVMeta::new(Some(s)));
            }
        }
    }
}

/// Go `config.MaxTxnEntrySizeLimit`: 120 MiB.
const MAX_TXN_ENTRY_SIZE_LIMIT: usize = 120 << 20;
/// Go `writerMemBudgetRatio`.
const WRITER_MEM_BUDGET_RATIO: f64 = 0.5;

/// Go `getWriterMemorySizeLimit`: the data writer's and each index
/// writer's memory, from half the memory per core in `index + 3` shares.
fn get_writer_memory_size_limit(resource: &StepResource, plan: &tidb_executor_importer::Plan) -> (u64, u64) {
    let index_kv_group_cnt = plan
        .desired_table_info
        .as_ref()
        .map_or(0, tidb_executor_importer::kv_encode::get_num_of_index_gen_kv);
    let mem_per_share = resource.memory_per_core() as f64 * WRITER_MEM_BUDGET_RATIO / (index_kv_group_cnt + 3) as f64;
    ((mem_per_share * 3.0) as u64, mem_per_share as u64)
}

/// Go `subtaskPrefix`.
fn subtask_prefix(task_id: i64, subtask_id: i64) -> String {
    tidb_objstore::gopath::join(&[&task_id.to_string(), &subtask_id.to_string()])
}

/// Go `getOnDupForConflictedKV`.
fn get_on_dup_for_conflicted_kv(on_dup_key_mode: &str) -> OnDuplicateKey {
    if on_dup_key_mode == "capture" {
        OnDuplicateKey::Record
    } else {
        OnDuplicateKey::Error
    }
}

/// Go `getOnDupForKVGroup`.
fn get_on_dup_for_kv_group(
    indices_gen_kv: &IndicesGenKV,
    kv_group: &str,
    on_dup_key_mode: &str,
) -> Result<OnDuplicateKey, Error> {
    if kv_group == tidb_ingestor_globalsort::DATA_KV_GROUP {
        return Ok(get_on_dup_for_conflicted_kv(on_dup_key_mode));
    }
    let index_id = tidb_ingestor_globalsort::kv_group_2_index_id(kv_group).map_err(crate::planner::global_sort_error)?;
    get_on_dup_for_index(indices_gen_kv, index_id, on_dup_key_mode)
}

/// Go `getOnDupForIndex`: a unique index conflicts like the data; a
/// non-unique one only repeats the same row.
fn get_on_dup_for_index(
    indices_gen_kv: &IndicesGenKV,
    index_id: i64,
    on_dup_key_mode: &str,
) -> Result<OnDuplicateKey, Error> {
    let Some(info) = indices_gen_kv.get(&index_id) else {
        return Err(plain(format!("unknown index {index_id}")));
    };
    if on_dup_key_mode == "error" {
        return Ok(OnDuplicateKey::Error);
    }
    if info.unique {
        return Ok(get_on_dup_for_conflicted_kv(on_dup_key_mode));
    }
    Ok(OnDuplicateKey::Remove)
}

/// Go `normalizeSubtaskErr`: a duplicate key becomes
/// `ErrLoadDataDuplicateKeyConflict`. Go's `ErrFoundDuplicateKeys.Equal`
/// compares the error's cause; the writers keep it as the error's source.
fn normalize_subtask_err(e: Error) -> Error {
    if tidb_lightning_common::errors::is_found_duplicate_keys(e.as_ref()) {
        return Arc::new(tidb_exeerrors::ERR_LOAD_DATA_DUPLICATE_KEY_CONFLICT.fast_gen_by_args(&[]));
    }
    e
}


impl StepExecutor for ImportStepExecutor {
    /// Go `Init`.
    fn init(&self, ctx: &Context) -> StepResult<()> {
        self.logger.info("init subtask env", &[]);
        if self.meta.plan.query_source.is_some() {
            let node_new_collate = tidb_datatype::new_collation_enabled();
            let task_new_collate = self.meta.plan.get_use_new_collate_or_default(node_new_collate);
            if task_new_collate != node_new_collate {
                return Err(step_err(plain(format!(
                    "import query needs new collation {task_new_collate}, but this node has {node_new_collate}"
                ))));
            }
        }
        let resource = self.get_resource();
        let cpu = resource.cpu.capacity().max(1) as usize;
        let table_importer =
            Arc::new(get_table_importer(ctx, self.task_id, &self.meta, self.runtime.as_ref(), &self.logger).map_err(step_err)?);
        // The importer is made with the plan's thread count, not the
        // resource's CPU.
        table_importer.ingestor().cfg.worker_concurrency.set(cpu);
        // Only local sort uses the disk.
        let disk_quota_check = table_importer.backend().is_some().then(|| table_importer.start_disk_quota_check(ctx));
        let (data_kv_mem_size_per_con, per_index_kv_mem_size_per_con) =
            get_writer_memory_size_limit(&resource, &table_importer.controller.plan);
        let writers = WriterBufs {
            cpu,
            data_kv_mem_size_per_con,
            per_index_kv_mem_size_per_con,
            data_block_size: tidb_ingestor_simplesst::get_adjusted_block_size(data_kv_mem_size_per_con, MAX_TXN_ENTRY_SIZE_LIMIT),
            index_block_size: tidb_ingestor_simplesst::get_adjusted_block_size(
                per_index_kv_mem_size_per_con,
                tidb_ingestor_simplesst::DEFAULT_BLOCK_SIZE,
            ),
        };
        let size = |name, bytes: f64| Field::string(name, bytes_size(bytes));
        self.logger.info(
            "KV writer memory buf info",
            &[
                size("data-buf-limit", writers.data_kv_mem_size_per_con as f64),
                size("per-index-buf-limit", writers.per_index_kv_mem_size_per_con as f64),
                size("data-buf-block-size", writers.data_block_size as f64),
                size("index-buf-block-size", writers.index_block_size as f64),
            ],
        );
        *self.env.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some(ImportStepEnv { table_importer, disk_quota_check, writers });
        Ok(())
    }

    fn run_subtask(&self, ctx: &Context, subtask: &mut Subtask) -> StepResult<()> {
        self.run(ctx, subtask).map_err(|e| step_err(normalize_subtask_err(e)))
    }

    fn realtime_summary(&self) -> Option<Arc<SubtaskSummary>> {
        Some(self.summary.clone())
    }

    fn reset_summary(&self) {
        self.summary.reset();
    }

    /// Go `Cleanup`.
    fn cleanup(&self, _: &Context) -> StepResult<()> {
        self.logger.info("cleanup subtask env", &[]);
        let env = self.env.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(env) = env {
            if let Some(check) = env.disk_quota_check {
                check.stop();
            }
            env.table_importer.close();
        }
        Ok(())
    }

    fn task_meta_modified(&self, _: &Context, _: &[u8]) -> StepResult<()> {
        Ok(())
    }

    fn resource_modified(&self, _: &Context, _: &StepResource) -> StepResult<()> {
        Ok(())
    }
}

/// Go `mergeSortStepExecutor`.
struct MergeSortStepExecutor {
    info: FrameworkInfoSlot,
    task_id: i64,
    meta: TaskMeta,
    logger: Logger,
    indices_gen_kv: Arc<IndicesGenKV>,
    summary: Arc<SubtaskSummary>,
}

impl StepExecFrameworkInfo for MergeSortStepExecutor {
    fn framework_info_slot(&self) -> &FrameworkInfoSlot {
        &self.info
    }
}

impl MergeSortStepExecutor {
    /// Go `RunSubtask`, but for its error's normalization.
    fn run(&self, ctx: &Context, subtask: &mut Subtask) -> Result<(), Error> {
        let mut sm: MergeSortStepMeta = proto::unmarshal(&subtask.meta)?;
        let recorded = crate::planner::new_obj_store_with_recording(
            ctx,
            &self.meta.plan,
            &self.summary,
            self.get_meter_recorder(),
        )?;
        sm.read_json_from_external_storage(ctx, recorded.store.as_ref())?;
        let logger = self.logger.with_fields(&[
            Field::new("subtask-id", Value::I64(subtask.base.id)),
            Field::string("kv-group", &*sm.kv_group),
        ]);
        let task = begin_logutil_task(logger.clone(), "run subtask");
        let result = self.merge_sort(ctx, subtask, &sm, &recorded.store, &logger);
        task.end2(Level::Error, as_std(&result), &[obj_store_access(&recorded.rec)]);
        result
    }

    /// Merges the overlapping files of the subtask's KV group.
    fn merge_sort(
        &self,
        ctx: &Context,
        subtask: &mut Subtask,
        sm: &MergeSortStepMeta,
        store: &Arc<dyn ObjStore>,
        logger: &Logger,
    ) -> Result<(), Error> {
        let sorted = Arc::new(Mutex::new(tidb_ingestor_globalsort::SortedKVMeta::default()));
        let sink = Arc::clone(&sorted);
        let on_writer_close: tidb_ingestor_simplesst::OnWriterCloseFunc =
            Arc::new(move |s| sink.lock().unwrap_or_else(std::sync::PoisonError::into_inner).merge_summary(s));
        let on_dup = get_on_dup_for_kv_group(&self.indices_gen_kv, &sm.kv_group, self.meta.plan.get_on_dup_key_mode())?;
        let res = self.get_resource();
        let op = tidb_ingestor_globalsort::MergeOperator::new(
            ctx,
            Arc::clone(store),
            res.memory_per_core(),
            &subtask_prefix(self.task_id, subtask.base.id),
            tidb_ingestor_simplesst::DEFAULT_ONE_WRITER_BLOCK_SIZE,
            on_writer_close,
            Some(Arc::new(tidb_ingestor_globalsort::MergeCollector::new(ctx, Some(self.summary.clone())))),
            res.cpu.capacity().max(1) as usize,
            false,
            on_dup,
        );
        tidb_ingestor_globalsort::merge_overlapping_files(ctx, sm.data_files.as_deref().unwrap_or_default(), &op)
            .map_err(crate::planner::global_sort_error)?;
        let sorted = std::mem::take(&mut *sorted.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        logger.info(
            "merge sort finished",
            &[
                Field::new("total-kv-size", Value::U64(sorted.total_kv_size)),
                Field::new("total-kv-count", Value::U64(sorted.total_kv_cnt)),
                Field::string("start-key", &*tidb_redact::key(&sorted.start_key)),
                Field::string("end-key", &*tidb_redact::key(&sorted.end_key)),
            ],
        );
        // Go `onFinished`: the subtask's sorted meta always goes to external
        // storage.
        let mut meta: MergeSortStepMeta = proto::unmarshal(&subtask.meta)?;
        meta.recorded_conflict_kv_count = sorted.conflict_info.count;
        meta.sorted_kv_meta = sorted;
        meta.external_path = tidb_ingestor_globalsort::subtask_meta_path(self.task_id, subtask.base.id);
        meta.write_json_to_external_storage(ctx, store.as_ref())?;
        subtask.meta = meta.marshal();
        Ok(())
    }
}

impl StepExecutor for MergeSortStepExecutor {
    fn init(&self, _: &Context) -> StepResult<()> {
        Ok(())
    }

    fn run_subtask(&self, ctx: &Context, subtask: &mut Subtask) -> StepResult<()> {
        self.run(ctx, subtask).map_err(|e| step_err(normalize_subtask_err(e)))
    }

    fn realtime_summary(&self) -> Option<Arc<SubtaskSummary>> {
        Some(self.summary.clone())
    }

    fn reset_summary(&self) {
        self.summary.reset();
    }

    /// Go `Cleanup`.
    fn cleanup(&self, _: &Context) -> StepResult<()> {
        self.logger.info("cleanup subtask env", &[]);
        Ok(())
    }

    fn task_meta_modified(&self, _: &Context, _: &[u8]) -> StepResult<()> {
        Ok(())
    }

    fn resource_modified(&self, _: &Context, _: &StepResource) -> StepResult<()> {
        Ok(())
    }
}

/// Go `writeAndIngestStepExecutor`.
struct WriteAndIngestStepExecutor {
    info: FrameworkInfoSlot,
    task_id: i64,
    meta: TaskMeta,
    logger: Logger,
    /// The task's runtime, whose store Go keeps as `store`.
    runtime: Option<tidb_dxf_dxfutil::TaskRuntime>,
    table_importer: StepImporter,
    indices_gen_kv: Arc<IndicesGenKV>,
    summary: Arc<SubtaskSummary>,
}

impl StepExecFrameworkInfo for WriteAndIngestStepExecutor {
    fn framework_info_slot(&self) -> &FrameworkInfoSlot {
        &self.info
    }
}

impl WriteAndIngestStepExecutor {
    /// Go `RunSubtask`, but for its error's normalization.
    fn run(&self, ctx: &Context, subtask: &mut Subtask) -> Result<(), Error> {
        let ti = self.table_importer.get()?;
        let mut sm: WriteIngestStepMeta = proto::unmarshal(&subtask.meta)?;
        let recorded = crate::planner::new_obj_store_with_recording(
            ctx,
            &self.meta.plan,
            &self.summary,
            self.get_meter_recorder(),
        )?;
        sm.read_json_from_external_storage(ctx, recorded.store.as_ref())?;
        let logger = self.logger.with_fields(&[
            Field::new("subtask-id", Value::I64(subtask.base.id)),
            Field::string("kv-group", &*sm.kv_group),
        ]);
        let task = begin_logutil_task(logger, "run subtask");
        let result = self.write_and_ingest(ctx, subtask, sm, &ti, &recorded.store);
        task.end2(Level::Error, as_std(&result), &[obj_store_access(&recorded.rec)]);
        result
    }

    /// Writes and ingests the sorted files of the subtask's range.
    fn write_and_ingest(
        &self,
        ctx: &Context,
        subtask: &mut Subtask,
        sm: WriteIngestStepMeta,
        ti: &TableImporter,
        store: &Arc<dyn ObjStore>,
    ) -> Result<(), Error> {
        let ingestor = ti.ingestor();
        let split_keys = sm.range_split_keys.unwrap_or_default();
        // Compatible with metas from before range job keys.
        let job_keys = sm.range_job_keys.unwrap_or_else(|| split_keys.clone());
        let on_dup = get_on_dup_for_kv_group(&self.indices_gen_kv, &sm.kv_group, self.meta.plan.get_on_dup_key_mode())?;
        // Go `ingestCollector`.
        let (summary, is_data) = (self.summary.clone(), sm.kv_group == tidb_ingestor_globalsort::DATA_KV_GROUP);
        let meter_rec = self.get_meter_recorder();
        ingestor.set_collector(Some(Arc::new(move |bytes, rows| {
            summary.processed.fetch_add(bytes, Ordering::SeqCst);
            if is_data {
                summary.row_cnt.fetch_add(rows, Ordering::SeqCst);
            }
            // since the region job might be retried, this value might be larger than
            // the total KV size.
            meter_rec.inc_cluster_write_bytes(bytes as u64);
        })));
        // A subtask meta of an old version has no TS.
        let ts = if sm.ts == 0 { self.current_version()? } else { sm.ts };
        let resource = self.get_resource();
        let mut engine = tidb_ingestor_globalsort::Engine::new(
            tidb_ingestor_globalsort::EngineConfig {
                ext_store: Arc::clone(store),
                data_files: sm.data_files.unwrap_or_default(),
                stat_files: sm.stat_files.unwrap_or_default(),
                start_key: sm.sorted_kv_meta.start_key,
                end_key: sm.sorted_kv_meta.end_key,
                job_keys,
                split_keys,
                total_file_size: sm.sorted_kv_meta.total_kv_size as i64,
                total_kv_count: 0,
                check_hotspot: false,
                mem_capacity: resource.mem.capacity(),
                on_dup,
                file_prefix: subtask_prefix(self.task_id, subtask.base.id),
            },
            resource.cpu.capacity().max(1) as usize,
            ts,
        );
        let result = ingestor
            .ingest_external_engine(
                ctx,
                &mut engine,
                table_import::SPLIT_REGION_SIZE as u64,
                table_import::SPLIT_REGION_KEYS as usize,
            )
            .map_err(ingest_error)
            .and_then(|()| self.on_finished(ctx, subtask, store, engine.conflict_info()));
        if let Err(error) = engine.close() {
            self.logger.warn("failed to close engine", &[zap_error(&error)]);
        }
        result
    }

    /// Go `store.CurrentVersion(GlobalTxnScope)`.
    fn current_version(&self) -> Result<u64, Error> {
        let store = crate::conflict_resolution::kv_store(self.runtime.as_ref())?;
        store.current_version().map_err(|e| plain(e.to_string()))
    }

    /// Go `onFinished`.
    fn on_finished(
        &self,
        ctx: &Context,
        subtask: &mut Subtask,
        store: &Arc<dyn ObjStore>,
        conflict_info: tidb_ingestor_engineapi::ConflictInfo,
    ) -> Result<(), Error> {
        // With no conflict recorded the meta is not rewritten, which saves a
        // PUT request.
        if conflict_info.count == 0 {
            return Ok(());
        }
        let mut meta: WriteIngestStepMeta = proto::unmarshal(&subtask.meta)?;
        meta.recorded_conflict_kv_count = conflict_info.count;
        meta.sorted_kv_meta.conflict_info = conflict_info;
        meta.external_path = tidb_ingestor_globalsort::subtask_meta_path(self.task_id, subtask.base.id);
        meta.write_json_to_external_storage(ctx, store.as_ref())?;
        subtask.meta = meta.marshal();
        Ok(())
    }
}

/// An ingest error, keeping a Go `*errors.Error`.
fn ingest_error(e: tidb_ingestor_ingestctrl::Error) -> Error {
    match e {
        tidb_ingestor_ingestctrl::Error::Ingest(t) => Arc::new(t),
        tidb_ingestor_ingestctrl::Error::Source(e) => e,
        e => plain(e.to_string()),
    }
}

impl StepExecutor for WriteAndIngestStepExecutor {
    /// Go `Init`.
    fn init(&self, ctx: &Context) -> StepResult<()> {
        let ti = get_table_importer(ctx, self.task_id, &self.meta, self.runtime.as_ref(), &self.logger).map_err(step_err)?;
        ti.ingestor().cfg.worker_concurrency.set(self.get_resource().cpu.capacity().max(1) as usize);
        self.table_importer.set(ti);
        Ok(())
    }

    fn run_subtask(&self, ctx: &Context, subtask: &mut Subtask) -> StepResult<()> {
        self.run(ctx, subtask).map_err(|e| step_err(normalize_subtask_err(e)))
    }

    fn realtime_summary(&self) -> Option<Arc<SubtaskSummary>> {
        Some(self.summary.clone())
    }

    fn reset_summary(&self) {
        self.summary.reset();
    }

    /// Go `Cleanup`.
    fn cleanup(&self, _: &Context) -> StepResult<()> {
        self.table_importer.cleanup(&self.logger);
        Ok(())
    }

    fn task_meta_modified(&self, _: &Context, _: &[u8]) -> StepResult<()> {
        Ok(())
    }

    fn resource_modified(&self, _: &Context, _: &StepResource) -> StepResult<()> {
        Ok(())
    }
}

/// The `tableImporter` Go's step executors keep from `Init` to `Cleanup`.
#[derive(Default)]
pub(crate) struct StepImporter(Mutex<Option<Arc<TableImporter>>>);

impl StepImporter {
    fn slot(&self) -> tidb_goruntime::sync::MutexGuard<'_, Option<Arc<TableImporter>>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn set(&self, ti: TableImporter) {
        *self.slot() = Some(Arc::new(ti));
    }

    pub(crate) fn get(&self) -> Result<Arc<TableImporter>, Error> {
        self.slot().clone().ok_or_else(|| plain("the step executor is not initialized"))
    }

    /// The executors' `Cleanup`.
    pub(crate) fn cleanup(&self, logger: &Logger) {
        logger.info("cleanup subtask env", &[]);
        if let Some(ti) = self.slot().take() {
            ti.close();
        }
    }
}

/// Go `getTableImporter`.
pub(crate) fn get_table_importer(
    ctx: &Context,
    task_id: i64,
    meta: &TaskMeta,
    runtime: Option<&tidb_dxf_dxfutil::TaskRuntime>,
    logger: &Logger,
) -> Result<TableImporter, Error> {
    let mut controller = build_controller_for_plan(&meta.plan, &meta.stmt)?.with_logger(logger.clone());
    controller.init_data_store(ctx).map_err(crate::driver)?;
    let id = task_id.to_string();
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/dxf/importinto/createTableImporterForTest").is_some() {
        // Go `NewTableImporterForTest` over the store's codec: a mock store
        // has no import store, and its codec has no keyspace.
        let keyspace = crate::task_import_store(runtime).map(|store| store.keyspace()).unwrap_or_default();
        return TableImporter::new_for_test(ctx, controller, &id, keyspace).map_err(plain);
    }
    let store = crate::task_import_store(runtime)?;
    let client = store.import_client().map_err(plain)?;
    TableImporter::new(ctx, controller, &id, client, store.keyspace()).map_err(plain)
}

/// Go `postProcessStepExecutor`.
struct PostProcessStepExecutor {
    info: FrameworkInfoSlot,
    task_id: i64,
    meta: TaskMeta,
    logger: Logger,
    /// The task's runtime, whose store Go keeps as `store`.
    runtime: Option<tidb_dxf_dxfutil::TaskRuntime>,
    task_table: Arc<dyn tidb_dxf_taskexecutor::TaskTable>,
}

impl StepExecFrameworkInfo for PostProcessStepExecutor {
    fn framework_info_slot(&self) -> &FrameworkInfoSlot {
        &self.info
    }
}

/// The session `RemoteChecksumTableBySQL` runs in.
struct SessionChecksum<'a> {
    ctx: &'a Context,
    se: &'a dyn SessionContext,
}

fn storage_driver_err(e: tidb_dxf_storage::StorageError) -> tidb_driver_error::DriverError {
    match e {
        tidb_dxf_storage::StorageError::Terror(t) => tidb_driver_error::DriverError::from(t),
        e => unknown_driver_error(e),
    }
}

impl table_import::ChecksumSession for SessionChecksum<'_> {
    fn exec_sql(&self, sql: &str) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_driver_error::DriverError> {
        // Go `util.WithInternalSourceType(checkCtx, tidbkv.InternalImportInto)`.
        let ctx = tidb_dxf_storage::with_internal_source_type(self.ctx, tidb_kv::INTERNAL_IMPORT_INTO);
        tidb_sqlexec::exec_sql(&ctx, self.se.sql_executor().as_ref(), sql, &[])
            .map_err(tidb_driver_error::sql_exec_driver_error)
    }
    fn set_system_var(&self, name: &str, value: &str) -> Result<(), tidb_driver_error::DriverError> {
        self.se.set_system_var(name, value).map_err(storage_driver_err)
    }
    fn distsql_scan_concurrency(&self) -> usize {
        tidb_dxf_storage::exec_sql(self.ctx, self.se, "select @@tidb_distsql_scan_concurrency", &[])
            .ok()
            .and_then(|rows| rows.first().and_then(|r| r.first()).and_then(|d| d.sql_string().ok()))
            .and_then(|s| s.parse().ok())
            .unwrap_or(15)
    }
    fn set_distsql_scan_concurrency(&self, n: usize) {
        let _ = self.se.set_system_var("tidb_distsql_scan_concurrency", &n.to_string());
    }
    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
        self.se.sql_killer()
    }
}

/// The store's allocators, as `RebaseAllocatorBases` rebases them.
struct StoreRebaser(Arc<dyn crate::ImportStore>);

impl table_import::AllocatorRebaser for StoreRebaser {
    fn rebase(
        &self,
        db_id: i64,
        table: &tidb_model::TableInfo,
        tp: tidb_lightning_backend_kv::AllocatorType,
        _unsigned: bool,
        _cache: i64,
        base: i64,
    ) -> Result<(), tidb_driver_error::DriverError> {
        self.0
            .rebase_allocator(db_id, table, tp, base)
            .map_err(unknown_driver_error)
    }
}

/// Runs `f` in the session that `with_new_session` (Go
/// `TaskTable.WithNewSession`) opens, keeping its error's value.
fn in_new_session(
    with_new_session: impl FnOnce(
        &mut dyn FnMut(&dyn SessionContext) -> tidb_dxf_storage::Result<()>,
    ) -> tidb_dxf_storage::Result<()>,
    f: impl Fn(&dyn SessionContext) -> Result<(), table_import::VerifyChecksumError>,
) -> Result<(), Error> {
    let mut failure: Option<Error> = None;
    let result = with_new_session(&mut |se| {
        f(se).map_err(|e| {
            let e = crate::verify_checksum_error(e);
            let text = e.to_string();
            failure = Some(e);
            tidb_dxf_storage::StorageError::Other(text)
        })
    });
    result.map_err(|e| failure.unwrap_or_else(|| Arc::new(e)))
}

impl PostProcessStepExecutor {
    /// Go `postProcess`.
    fn post_process(&self, ctx: &Context, meta: &PostProcessStepMeta, logger: &Logger) -> Result<(), Error> {
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/importinto/syncBeforePostProcess", &mut self.meta.job_id.clone());
        let call_log = begin_logutil_task(logger.clone(), "post process");
        let result = self.rebase_and_verify(ctx, meta, logger, &call_log);
        call_log.end(Level::Error, as_std(&result), &[]);
        result
    }

    /// Rebases the allocators, then verifies the checksum.
    fn rebase_and_verify(
        &self,
        ctx: &Context,
        meta: &PostProcessStepMeta,
        logger: &Logger,
        call_log: &tidb_lightning_log::Logger,
    ) -> Result<(), Error> {
        let plan = &self.meta.plan;
        let store = crate::task_import_store(self.runtime.as_ref())?;
        let max_ids = meta
            .max_ids
            .clone()
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(code, v)| proto::allocator_type_of(code).map(|tp| (tp, v)))
            .collect();
        table_import::rebase_allocator_bases(&StoreRebaser(Arc::clone(&store)), &max_ids, plan, logger).map_err(crate::driver)?;
        let mut local = KvGroupChecksum::new_kv_group_checksum_for_add();
        for (id, c) in meta.checksum.iter().flatten() {
            call_log.info(
                "kv group checksum",
                &[
                    Field::new("groupId", Value::I64(*id)),
                    Field::new("size", Value::U64(c.size)),
                    Field::new("kvs", Value::U64(c.kvs)),
                    Field::new("checksum", Value::U64(c.sum)),
                ],
            );
            local.add_raw_group(*id, c.size, c.kvs, c.sum);
        }
        let encode_step_checksum = local.merged_checksum();
        let deleted_rows_checksum = meta.deleted_rows_checksum.to_kv_checksum();
        let mut final_checksum = encode_step_checksum.clone();
        final_checksum.sub(&deleted_rows_checksum);
        call_log.info(
            "checksum info",
            &[
                Field::string("encodeStepSum", encode_step_checksum.to_string()),
                Field::string("deletedRowsSum", deleted_rows_checksum.to_string()),
                Field::string("final", final_checksum.to_string()),
            ],
        );
        if meta.too_many_conflicts_from_index {
            call_log.info(
                "too many conflicts from index, skip verify checksum, as the checksum of deleted rows may be inaccurate",
                &[],
            );
            return Ok(());
        }
        let ctx = tidb_dxf_storage::with_internal_source_type(ctx, tidb_kv::INTERNAL_DIST_TASK);
        if tidb_config_kerneltype::is_next_gen() {
            let manager = store
                .checksum_manager_for_import_into(
                    self.task_id,
                    plan.distsql_scan_concurrency as u64,
                    table_import::get_backoff_weight(plan) as i32,
                )
                .map_err(plain)?;
            let result = table_import::verify_checksum(&ctx, plan, &final_checksum, logger, || {
                let table = plan.table_info.as_ref().ok_or_else(|| unknown_driver_error("import plan has no table info"))?;
                manager
                    .checksum_table(&ctx, &plan.db_name, table.name.lowercase(), table)
                    .map_err(|error| unknown_driver_error(error))
            });
            manager.close();
            return result.map_err(crate::verify_checksum_error);
        }
        in_new_session(
            |f| self.task_table.with_new_session(f),
            |se| {
                let session = SessionChecksum { ctx: &ctx, se };
                table_import::verify_checksum(&ctx, plan, &final_checksum, logger, || {
                    table_import::remote_checksum_table_by_sql(&ctx, &session, plan, logger)
                })
            },
        )
    }
}

/// An error without a MySQL code of its own.
fn unknown_driver_error(error: impl std::fmt::Display) -> tidb_driver_error::DriverError {
    tidb_driver_error::DriverError::from(tidb_terror::MysqlError::unknown(error.to_string()))
}

impl StepExecutor for PostProcessStepExecutor {
    fn init(&self, _: &Context) -> StepResult<()> {
        Ok(())
    }

    /// Go `RunSubtask`.
    fn run_subtask(&self, ctx: &Context, subtask: &mut Subtask) -> StepResult<()> {
        let logger = self.logger.with_fields(&[Field::new("subtask-id", Value::I64(subtask.base.id))]);
        let task = begin_logutil_task(logger.clone(), "run subtask");
        let result = proto::unmarshal::<PostProcessStepMeta>(&subtask.meta).and_then(|meta| {
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/dxf/importinto/waitBeforePostProcess", |_| {
                tidb_goruntime::proc::sleep(std::time::Duration::from_secs(5));
            });
            self.post_process(ctx, &meta, &logger)
        });
        task.end(Level::Error, as_std(&result), &[]);
        result.map_err(step_err)
    }

    fn realtime_summary(&self) -> Option<Arc<SubtaskSummary>> {
        None
    }

    fn reset_summary(&self) {}

    fn cleanup(&self, _: &Context) -> StepResult<()> {
        Ok(())
    }

    fn task_meta_modified(&self, _: &Context, _: &[u8]) -> StepResult<()> {
        Ok(())
    }

    fn resource_modified(&self, _: &Context, _: &StepResource) -> StepResult<()> {
        Ok(())
    }
}

/// Go `importer.PostProcess` for an import outside DXF (IMPORT INTO ...
/// FROM SELECT): rebases the allocators, then verifies the checksum over a
/// new session of the task manager (Go's `newSCtx`).
///
/// # Errors
/// The rebase failed, the checksum could not be read or did not match.
pub fn post_process_with_new_session(
    ctx: &Context,
    plan: &tidb_executor_importer::Plan,
    max_ids: &BTreeMap<tidb_lightning_backend_kv::AllocatorType, i64>,
    local_checksum: &KvGroupChecksum,
    logger: &Logger,
) -> Result<(), Error> {
    let store = StoreRebaser(crate::import_store()?);
    let manager = tidb_dxf_storage::get_task_manager().map_err(|e| Arc::new(e) as Error)?;
    in_new_session(
        |f| manager.with_new_session(f),
        |se| table_import::post_process(ctx, &SessionChecksum { ctx, se }, &store, max_ids, plan, local_checksum, logger),
    )
}

#[cfg(test)]
mod global_sort_tests {
    use super::*;

    /// Go `estimateAndSetConcurrency`'s arithmetic: at least one reader, never
    /// more than the CPU allows.
    #[test]
    fn parquet_reader_memory_lowers_the_concurrency() {
        const MIB: i64 = 1 << 20;
        assert_eq!(mem_based_concurrency(300 * MIB, 100 * MIB, 8), 3);
        assert_eq!(mem_based_concurrency(300 * MIB, 400 * MIB, 8), 1);
        assert_eq!(mem_based_concurrency(300 * MIB, MIB, 8), 8);
        assert_eq!(mem_based_concurrency(300 * MIB, 0, 8), 8);
    }

    fn indices() -> IndicesGenKV {
        BTreeMap::from([
            (1, GenKVIndex { name: "u".into(), unique: true }),
            (2, GenKVIndex { name: "k".into(), unique: false }),
        ])
    }

    /// Go `getOnDupForKVGroup` / `getOnDupForIndex`.
    #[test]
    fn on_dup_for_kv_groups() {
        let i = indices();
        assert_eq!(get_on_dup_for_kv_group(&i, "data", "error").unwrap(), OnDuplicateKey::Error);
        assert_eq!(get_on_dup_for_kv_group(&i, "data", "capture").unwrap(), OnDuplicateKey::Record);
        assert_eq!(get_on_dup_for_kv_group(&i, "1", "capture").unwrap(), OnDuplicateKey::Record);
        assert_eq!(get_on_dup_for_kv_group(&i, "1", "error").unwrap(), OnDuplicateKey::Error);
        assert_eq!(get_on_dup_for_kv_group(&i, "2", "capture").unwrap(), OnDuplicateKey::Remove);
        assert_eq!(get_on_dup_for_kv_group(&i, "2", "error").unwrap(), OnDuplicateKey::Error);
        assert_eq!(get_on_dup_for_kv_group(&i, "3", "error").unwrap_err().to_string(), "unknown index 3");
        assert!(get_on_dup_for_kv_group(&i, "x", "error").is_err());
    }

    /// Go `normalizeSubtaskErr`: `ErrFoundDuplicateKeys`, as itself or as
    /// the cause of a writer's error, becomes `ErrLoadDataDuplicateKeyConflict`;
    /// its text alone does not.
    #[test]
    fn duplicate_key_errors_are_normalized() {
        let dup = tidb_ingestor_simplesst::found_duplicate_keys(b"k", b"v");
        let want = "[executor:8167]Duplicate key conflict found. Please resolve conflicts in the input dataset, or set on_duplicate_key to a strategy that can handle conflicts, for example 'capture'";
        assert_eq!(normalize_subtask_err(Arc::new(dup.clone())).to_string(), want);
        let tidb_ingestor_simplesst::Error::FoundDuplicateKeys { error: t, .. } = dup else { unreachable!() };
        assert_eq!(normalize_subtask_err(Arc::new(t.clone())).to_string(), want);
        let writer_error = tidb_lightning_backend::Error::from_cause(tidb_ingestor_simplesst::Error::Terror(t.clone()));
        assert_eq!(normalize_subtask_err(Arc::new(writer_error)).to_string(), want);
        let text = format!("when writing: {t}");
        assert_eq!(normalize_subtask_err(plain(text.clone())).to_string(), text);
        assert_eq!(normalize_subtask_err(plain("other")).to_string(), "other");
    }

    /// Go `getWriterMemorySizeLimit` and `subtaskPrefix`.
    #[test]
    fn writer_memory_and_prefix() {
        let res = StepResource { cpu: tidb_dxf::Allocatable::new(4), mem: tidb_dxf::Allocatable::new(8 << 30) };
        let plan = tidb_executor_importer::Plan::default();
        // No index: half of 2 GiB per core in 3 float shares, 3 of them for
        // the data writer.
        assert_eq!(get_writer_memory_size_limit(&res, &plan), (1 << 30, 357_913_941));
        assert_eq!(subtask_prefix(7, 30), "7/30");
    }
}
