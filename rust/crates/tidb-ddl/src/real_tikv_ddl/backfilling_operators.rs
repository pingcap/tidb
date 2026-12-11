// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/backfilling_operators.go`: the ingest pipeline's operators
//! over Go's `pkg/dxf/operator`. A table scan task source splits the range
//! into region tasks, the table scan operator reads each task's rows, the
//! index ingest operator encodes them (`writeChunk`) into the engines'
//! writers, and the result sink imports the engines as their quota fills.
use super::ingest::{expected_ingest_worker_cnt, PipelineError};
use super::*;
use operator::{
    compose, AsyncOperator, AsyncPipeline, Context, Operator, OperatorError, SimpleDataChannel,
    TunableOperator, WithSink, WithSource,
};
use std::sync::atomic::{AtomicI64, AtomicUsize};
use std::thread::JoinHandle;
use tidb_ddl_build::table_backfill::IngestRows;
use tidb_ddl_ingest::backend::BackendCtx;
use tidb_dxf_execute::Collector;
use tidb_resourcemanager_pool_workerpool::{TaskMayPanic, Worker, WorkerPool};

/// Go `metrics.LblAddIndex`.
const LBL_ADD_INDEX: &str = "add_index";

/// Go `dbterror.ErrReorgPanic`, which a panicking task reports.
fn reorg_panic() -> OperatorError {
    OperatorError::from_error(PipelineError::Ingest(tidb_ddl_ingest::Error::Database(
        tidb_dbterror::ERR_REORG_PANIC.gen_with_stack_by_args(&[]),
    )))
}

fn operator_error(error: PipelineError) -> OperatorError {
    OperatorError::from_error(error)
}

/// What Go's operators reach through `store`, `sessPool`, `tbl` and
/// `copCtx`: the transaction opener the scan reads through, the backfiller
/// that decodes a table's rows and encodes its index entries, the
/// reorganization (the table and the indexes being added) and the physical
/// table scanned. `warnings` collects the scan's decode warnings for the
/// job.
pub struct ScanContext<S: StoreClient> {
    /// Go `store`.
    pub opener: Arc<RealOptimisticTransactionOpener<S>>,
    /// The scan transactions' RPC deadline.
    pub timeout: Duration,
    /// Go `sessPool` and the table codecs.
    pub backfiller: Arc<dyn IndexBackfiller + Send>,
    /// Go `tbl.Meta()` and the indexes being added.
    pub reorg: Arc<AddIndexReorg>,
    /// Go `tbl.GetPhysicalID()`.
    pub physical_id: i64,
    /// The scan's decode warnings, each code's first one and its count.
    pub warnings: Arc<Mutex<Vec<(u16, String, i64)>>>,
}

impl<S: StoreClient> ScanContext<S> {
    /// Go `NewReorgCopContext(reorgMeta, tblInfo, idxInfos, ...)`: the scan
    /// of `job`'s table for the indexes `index_ids`, through `backfiller`.
    #[must_use]
    pub fn new(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        timeout: Duration,
        backfiller: Arc<dyn IndexBackfiller + Send>,
        job: &tidb_model::Job,
        table: tidb_model::TableInfo,
        index_ids: Vec<i64>,
        physical_id: i64,
    ) -> Arc<Self> {
        let meta = crate::backfilling_dist_executor::BackfillTaskMeta {
            job: job.clone(),
            ele_ids: Some(index_ids),
            ..Default::default()
        };
        Arc::new(Self {
            opener,
            timeout,
            backfiller,
            reorg: Arc::new(super::dist::reorg_for_task(&meta, table)),
            physical_id,
            warnings: Arc::default(),
        })
    }
}

/// Go `TableScanTask`: the start key and the end key of a region.
#[derive(Clone, Debug)]
pub struct TableScanTask {
    /// Go `ID`.
    pub id: usize,
    /// Go `Start`.
    pub start: Vec<u8>,
    /// Go `End`.
    pub end: Vec<u8>,
}

impl TaskMayPanic<OperatorError> for TableScanTask {
    /// Go `TableScanTask.RecoverArgs`.
    fn recover_args(&self) -> (String, String, Option<OperatorError>) {
        (
            LBL_ADD_INDEX.to_owned(),
            "TableScanTask".to_owned(),
            Some(reorg_panic()),
        )
    }
}

/// Go `IndexRecordChunk`: one chunk read from its `TableScanTask`.
pub struct IndexRecordChunk {
    /// Go `ID`.
    pub id: usize,
    /// Go `Chunk`.
    pub chunk: Option<IngestRows>,
    /// Go `Done`.
    pub done: bool,
    /// Go `tableScanRowCount`: the rows the task scanned for this chunk.
    pub table_scan_row_count: i64,
}

impl TaskMayPanic<OperatorError> for IndexRecordChunk {
    /// Go `IndexRecordChunk.RecoverArgs`.
    fn recover_args(&self) -> (String, String, Option<OperatorError>) {
        (
            LBL_ADD_INDEX.to_owned(),
            "IndexRecordChunk".to_owned(),
            Some(reorg_panic()),
        )
    }
}

/// Go `IndexWriteResult`: the result of writing a chunk to the engines.
#[derive(Clone, Debug)]
pub struct IndexWriteResult {
    /// Go `ID`.
    pub id: usize,
    /// Go `RowCnt`.
    pub row_cnt: usize,
}

impl TaskMayPanic<OperatorError> for IndexWriteResult {
    fn recover_args(&self) -> (String, String, Option<OperatorError>) {
        (
            LBL_ADD_INDEX.to_owned(),
            "IndexWriteResult".to_owned(),
            Some(reorg_panic()),
        )
    }
}

/// Go `newTaskIDAllocator`.
#[derive(Default)]
struct TaskIdAllocator {
    id: usize,
}

impl TaskIdAllocator {
    fn alloc(&mut self) -> usize {
        let id = self.id;
        self.id += 1;
        id
    }
}

/// Go `TableScanTaskSource`: produces `TableScanTask`s by splitting the
/// table's records into region ranges.
pub struct TableScanTaskSource {
    ctx: Arc<Context>,
    region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    physical_id: i64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    cp_op: Option<Arc<dyn BackendCtx>>,
    sink: Mutex<Option<SimpleDataChannel<TableScanTask>>>,
    err_group: Mutex<Option<JoinHandle<Result<(), OperatorError>>>>,
}

impl TableScanTaskSource {
    /// Go `NewTableScanTaskSource`; `region_store` is Go `store`'s region
    /// cache.
    #[must_use]
    pub fn new(
        ctx: Arc<Context>,
        region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
        physical_id: i64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        cp_op: Option<Arc<dyn BackendCtx>>,
    ) -> Self {
        Self {
            ctx,
            region_store,
            physical_id,
            start_key,
            end_key,
            cp_op,
            sink: Mutex::new(None),
            err_group: Mutex::new(None),
        }
    }
}

/// Go `TableScanTaskSource.adjustStartKey`: skip the ranges the checkpoint
/// manager says are processed.
fn adjust_start_key(
    cp_op: Option<&Arc<dyn BackendCtx>>,
    start: &[u8],
    end: &[u8],
) -> (Vec<u8>, bool) {
    let Some(cp_op) = cp_op else {
        return (start.to_vec(), false);
    };
    let cp_key = cp_op.next_start_key();
    if cp_key.is_empty() {
        return (start.to_vec(), false);
    }
    if cp_key.as_slice() < start || cp_key.as_slice() > end {
        tidb_logutil::bg_logger().error(
            "invalid checkpoint key",
            &[
                tidb_log::Field::new(
                    "last_process_key",
                    tidb_log::Value::Str(hex_string(&cp_key)),
                ),
                tidb_log::Field::new("start", tidb_log::Value::Str(hex_string(start))),
                tidb_log::Field::new("end", tidb_log::Value::Str(hex_string(end))),
            ],
        );
        return (start.to_vec(), false);
    }
    let done = cp_key.as_slice() == end;
    (cp_key, done)
}

fn hex_string(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Go `TableScanTaskSource.generateTasks`.
fn generate_tasks(
    ctx: &Context,
    sink: &SimpleDataChannel<TableScanTask>,
    region_store: Option<&dyn tidb_kv::region_map::RegionStore>,
    physical_id: i64,
    start_key: &[u8],
    end_key: &[u8],
    cp_op: Option<&Arc<dyn BackendCtx>>,
) -> Result<(), OperatorError> {
    let mut task_id_alloc = TaskIdAllocator::default();
    let (mut start_key, done) = adjust_start_key(cp_op, start_key, end_key);
    if done {
        // All table data are done.
        return Ok(());
    }
    loop {
        let kv_ranges = super::super::backfilling::load_table_ranges(
            region_store,
            physical_id,
            &start_key,
            end_key,
            super::super::backfilling::BACKFILL_TASK_CHAN_SIZE,
        )
        .map_err(|error| operator_error(PipelineError::Storage(error)))?;
        let Some(last) = kv_ranges.last() else {
            break;
        };
        let next_start = last.1.clone();
        for task in get_batch_table_scan_task(physical_id, kv_ranges, &mut task_id_alloc) {
            if !sink.send_or_done(task, ctx) {
                return Err(ctx.err().unwrap_or_else(OperatorError::canceled));
            }
        }
        start_key = next_start;
        if start_key.as_slice() >= end_key {
            break;
        }
    }
    Ok(())
}

/// Go `TableScanTaskSource.getBatchTableScanTask`.
fn get_batch_table_scan_task(
    physical_id: i64,
    kv_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    task_id_alloc: &mut TaskIdAllocator,
) -> Vec<TableScanTask> {
    let prefix = tidb_tablecodec::table_key::gen_table_record_prefix(physical_id);
    kv_ranges
        .into_iter()
        .map(|(start, end)| TableScanTask {
            id: task_id_alloc.alloc(),
            start: if start.is_empty() {
                prefix.clone()
            } else {
                start
            },
            end: if end.is_empty() {
                tidb_kv::Key::from_bytes(prefix.clone())
                    .prefix_next()
                    .as_bytes()
                    .to_vec()
            } else {
                end
            },
        })
        .collect()
}

impl WithSink<TableScanTask> for TableScanTaskSource {
    /// Go `TableScanTaskSource.SetSink`.
    fn set_sink(&self, sink: SimpleDataChannel<TableScanTask>) {
        *self.sink.lock().unwrap() = Some(sink);
    }
}

impl Operator for TableScanTaskSource {
    /// Go `TableScanTaskSource.Open`.
    fn open(&self) -> Result<(), OperatorError> {
        let ctx = Arc::clone(&self.ctx);
        let sink = self
            .sink
            .lock()
            .unwrap()
            .clone()
            .expect("TableScanTaskSource sink is required");
        let region_store = self.region_store.clone();
        let physical_id = self.physical_id;
        let (start_key, end_key) = (self.start_key.clone(), self.end_key.clone());
        let cp_op = self.cp_op.clone();
        let handle = std::thread::Builder::new()
            .name("table-scan-task-source".to_owned())
            .spawn(tidb_cpuprofile::labels::inherit(move || {
                // Go `defer src.sink.Finish()`.
                let result = generate_tasks(
                    &ctx,
                    &sink,
                    region_store.as_deref(),
                    physical_id,
                    &start_key,
                    &end_key,
                    cp_op.as_ref(),
                );
                sink.finish();
                result
            }))
            .map_err(|error| OperatorError::new(error.to_string()))?;
        *self.err_group.lock().unwrap() = Some(handle);
        Ok(())
    }

    /// Go `TableScanTaskSource.Close`: the task generation's error.
    fn close(&self) -> Result<(), OperatorError> {
        match self.err_group.lock().unwrap().take() {
            Some(handle) => handle.join().unwrap_or_else(|_| Err(reorg_panic())),
            None => Ok(()),
        }
    }

    fn operator_string(&self) -> String {
        "TableScanTaskSource".to_owned()
    }
}
/// Go `TableScanOperator`: scans the table records of each task's range.
pub struct TableScanOperator {
    inner: AsyncOperator<TableScanTask, IndexRecordChunk>,
    total_count: Arc<AtomicI64>,
}

impl TableScanOperator {
    /// Go `NewTableScanOperator`.
    #[must_use]
    pub fn new<S: StoreClient + 'static>(
        ctx: Arc<Context>,
        scan: Arc<ScanContext<S>>,
        concurrency: usize,
        hint_batch_size: usize,
        reorg_meta: Option<tidb_model::GoShared<tidb_model::DDLReorgMeta>>,
        cp_op: Option<Arc<dyn BackendCtx>>,
        collector: Arc<dyn Collector>,
    ) -> Self {
        let total_count = Arc::new(AtomicI64::new(0));
        let pool = {
            let (ctx, total_count) = (Arc::clone(&ctx), Arc::clone(&total_count));
            WorkerPool::new(
                "TableScanOperator".to_owned(),
                tidb_resourcemanager_util::Component::Ddl,
                concurrency as isize,
                move || {
                    Some(Box::new(TableScanWorker {
                        ctx: Arc::clone(&ctx),
                        scan: Arc::clone(&scan),
                        se: None,
                        cp_op: cp_op.clone(),
                        reorg_meta: reorg_meta.clone(),
                        hint_batch_size,
                        total_count: Arc::clone(&total_count),
                        collector: Arc::clone(&collector),
                    })
                        as Box<
                            dyn Worker<TableScanTask, IndexRecordChunk, OperatorError>,
                        >)
                },
                Vec::new(),
            )
        };
        Self {
            inner: AsyncOperator::new(ctx, pool),
            total_count,
        }
    }

    /// Go `TunableOperator.GetWorkerPoolSize`.
    #[must_use]
    pub fn get_worker_pool_size(&self) -> i32 {
        self.inner.worker_pool_size()
    }

    /// Go `TunableOperator.TuneWorkerPoolSize`.
    pub fn tune_worker_pool_size(&self, worker_num: i32, wait: bool) {
        self.inner.tune_worker_pool_size(worker_num, wait);
    }
}

impl WithSource<TableScanTask> for TableScanOperator {
    fn set_source(&self, channel: SimpleDataChannel<TableScanTask>) {
        self.inner.set_source(channel);
    }
}

impl WithSink<IndexRecordChunk> for TableScanOperator {
    fn set_sink(&self, channel: SimpleDataChannel<IndexRecordChunk>) {
        self.inner.set_sink(channel);
    }
}

impl Operator for TableScanOperator {
    fn open(&self) -> Result<(), OperatorError> {
        self.inner.open()
    }

    /// Go `TableScanOperator.Close`.
    fn close(&self) -> Result<(), OperatorError> {
        let result = self.inner.close();
        tidb_logutil::bg_logger().info(
            "table scan operator total count",
            &[tidb_log::Field::new(
                "count",
                tidb_log::Value::I64(self.total_count.load(Ordering::SeqCst)),
            )],
        );
        result
    }

    fn operator_string(&self) -> String {
        self.inner.operator_string()
    }

    fn tunable(&self) -> Option<&dyn TunableOperator> {
        Some(&self.inner)
    }
}

/// Go `tableScanWorker`.
struct TableScanWorker<S: StoreClient> {
    ctx: Arc<Context>,
    scan: Arc<ScanContext<S>>,
    /// Go `se`: the pooled session whose transaction the scan reads at.
    se: Option<tidb_ddl_session::DdlSession>,
    cp_op: Option<Arc<dyn BackendCtx>>,
    reorg_meta: Option<tidb_model::GoShared<tidb_model::DDLReorgMeta>>,
    hint_batch_size: usize,
    total_count: Arc<AtomicI64>,
    collector: Arc<dyn Collector>,
}

impl<S: StoreClient + 'static> Worker<TableScanTask, IndexRecordChunk, OperatorError>
    for TableScanWorker<S>
{
    /// Go `tableScanWorker.HandleTask`.
    fn handle_task(
        &mut self,
        task: TableScanTask,
        sender: &mut dyn FnMut(IndexRecordChunk),
    ) -> Result<(), OperatorError> {
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/ddl/injectPanicForTableScan",
            |_| {
                panic!("mock panic");
            },
        );
        crate::job_ctx::attach_top_profiling_info(
            self.scan.reorg.job_id,
            &self.scan.reorg.query.to_utf8_lossy_go(),
        );
        if self.se.is_none() {
            // Go `sessPool.Get()`: each worker scans on a pooled internal
            // session, so the session manager lists its snapshot among the
            // internal sessions' start timestamps.
            self.se = self
                .scan
                .backfiller
                .session_pool()
                .and_then(|pool| pool.open_sql_session().ok());
        }
        self.scan_records(task, sender)
    }

    /// Go `tableScanWorker.Close`: the session goes back to the pool.
    fn close(&mut self) -> Result<(), OperatorError> {
        self.se = None;
        Ok(())
    }
}

impl<S: StoreClient + 'static> TableScanWorker<S> {
    /// Go `tableScanWorker.getChunk`'s capacity: the job's current batch
    /// size, which `TaskMetaModified` updates in place.
    fn batch_size(&self) -> usize {
        self.reorg_meta
            .as_ref()
            .map_or(self.hint_batch_size, |meta| {
                meta.read()
                    .get_batch_size(crate::index::reorg_defaults())
                    .max(1) as usize
            })
            .max(1)
    }

    /// Go `tableScanWorker.scanRecords` in `wrapInBeginRollback`: the task's
    /// rows at the start timestamp of a transaction the pooled session opens
    /// and rolls back. Local ingest sends the chunks only after the scan's
    /// transaction ends, since it may import while it receives them.
    fn scan_records(
        &mut self,
        task: TableScanTask,
        sender: &mut dyn FnMut(IndexRecordChunk),
    ) -> Result<(), OperatorError> {
        tidb_logutil::bg_logger().info(
            "start a table scan task",
            &[tidb_log::Field::new(
                "id",
                tidb_log::Value::I64(task.id as i64),
            )],
        );
        let mut enable_streaming = self
            .reorg_meta
            .as_ref()
            .is_some_and(|meta| meta.read().use_cloud_storage);
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/checkEnableStreaming",
            &mut enable_streaming,
        );
        let cp_op = self.cp_op.clone();
        let total_count = Arc::clone(&self.total_count);
        let mut send_result = |chunk: IndexRecordChunk| {
            let (id, rows, done) = (chunk.id, chunk.table_scan_row_count, chunk.done);
            sender(chunk);
            if let Some(cp_op) = &cp_op {
                cp_op.update_chunk(id, rows, done);
            }
            total_count.fetch_add(rows, Ordering::SeqCst);
        };
        let mut start_ts = match self.se.as_ref() {
            Some(se) => {
                se.begin(&tidb_sqlexec::BackgroundContext)
                    .map_err(|error| {
                        operator_error(PipelineError::Sql(LockSqlError::from(
                            tidb_ddl_build::session_pool::session_error(error),
                        )))
                    })?;
                // Go `txn, err := se.Txn(); startTS := txn.StartTS()`.
                match se.txn() {
                    Ok(Some(txn)) => Some(txn.start_ts()),
                    Ok(None) => {
                        se.rollback();
                        return Err(operator_error(PipelineError::Sql(LockSqlError::from(
                            tidb_terror::MysqlError::unknown("the session has no transaction"),
                        ))));
                    }
                    Err(error) => {
                        se.rollback();
                        return Err(operator_error(PipelineError::Sql(LockSqlError::from(
                            tidb_ddl_build::session_pool::session_error(error),
                        ))));
                    }
                }
            }
            None => None,
        };
        if let Some(start_ts) = start_ts.as_mut() {
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/ddl/wrapInBeginRollbackStartTS",
                start_ts,
            );
        }
        let batch_size = self.batch_size();
        let mut results = Vec::new();
        let scan = Arc::clone(&self.scan);
        let ctx = Arc::clone(&self.ctx);
        let collector = Arc::clone(&self.collector);
        let reorg_meta = self.reorg_meta.clone();
        let result = reorg_transaction_at(
            &scan.opener,
            scan.timeout,
            &crate::job_ctx::backfill_request_source(scan.reorg.job_id),
            start_ts,
            |_, snapshot, buffer, _| {
                let result = (|| {
                    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockScanRecordError")
                        .is_some()
                    {
                        return Err(operator_error(PipelineError::Ingest(
                            tidb_ddl_ingest::Error::Other("mock scan record error".into()),
                        )));
                    }
                    if let Some(meta) = &reorg_meta {
                        // Go passes the worker's `*model.DDLReorgMeta`.
                        tidb_failpoint::inject_call(
                            "github.com/pingcap/tidb/pkg/ddl/scanRecordExec",
                            &mut meta.clone(),
                        );
                    }
                    if let Some(cp_op) = &cp_op {
                        cp_op.add_chunk(task.id, task.end.clone());
                    }
                    let mut start = task.start.clone();
                    loop {
                        if let Some(error) = ctx.err() {
                            return Err(error);
                        }
                        tidb_failpoint::inject_call(
                            "github.com/pingcap/tidb/pkg/ddl/beforeGetChunk",
                            &mut (),
                        );
                        let work = AddIndexReorgWork::Ingest {
                            physical_id: scan.physical_id,
                            start: &start,
                            end: &task.end,
                            batch_size,
                        };
                        let fetched = scan.backfiller.reorg_add_index(
                            &scan.reorg,
                            work,
                            snapshot.clone(),
                            buffer,
                        );
                        if let Some(value) = tidb_failpoint::eval(
                            "github.com/pingcap/tidb/pkg/ddl/mockScanRecordPartialError",
                        ) {
                            if value.bool() {
                                return Err(operator_error(PipelineError::Ingest(
                                    tidb_ddl_ingest::Error::Other("mock partial scan error".into()),
                                )));
                            }
                        }
                        let rows = match fetched {
                            Ok(AddIndexReorgAnswer::Ingest(rows)) => rows,
                            Err(error) => return Err(operator_error(PipelineError::Sql(error))),
                            Ok(_) => {
                                return Err(operator_error(PipelineError::Storage(
                                    ClusterDdlError::backfill_message(
                                        "ingest scan answered something else",
                                    ),
                                )));
                            }
                        };
                        collector.accepted(rows.batch.read_bytes as i64);
                        let done = rows.batch.done;
                        start = rows.batch.next_key.clone();
                        super::super::backfilling::merge_warnings(
                            &mut scan.warnings.lock().unwrap(),
                            rows.batch.warnings.clone(),
                        );
                        let chunk = IndexRecordChunk {
                            id: task.id,
                            done,
                            table_scan_row_count: rows.num_rows() as i64,
                            chunk: Some(rows),
                        };
                        if enable_streaming {
                            send_result(chunk);
                        } else {
                            results.push(chunk);
                        }
                        if done {
                            break;
                        }
                    }
                    Ok(())
                })();
                buffer.reset();
                Ok((result, Vec::new()))
            },
        );
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/wrapInBeginRollbackAfterFn",
            &mut (),
        );
        if let Some(se) = self.se.as_ref() {
            se.rollback();
        }
        if !enable_streaming {
            for chunk in results {
                send_result(chunk);
            }
        }
        result.map_err(|error| operator_error(PipelineError::Storage(error)))?
    }
}
/// Go `IndexIngestOperator`: writes each chunk's index records to the
/// ingest engines.
pub struct IndexIngestOperator {
    inner: AsyncOperator<IndexRecordChunk, IndexWriteResult>,
}

impl IndexIngestOperator {
    /// Go `NewIndexIngestOperator`. `engines` are in the order of the
    /// reorganization's indexes; `mem_cache_size` is the writers' memory
    /// cache (Go `getLocalWriterConfig`).
    #[must_use]
    pub fn new<S: StoreClient + 'static>(
        ctx: Arc<Context>,
        scan: Arc<ScanContext<S>>,
        engines: Vec<Arc<dyn tidb_ddl_ingest::engine::IngestEngine>>,
        concurrency: usize,
        mem_cache_size: usize,
        collector: Arc<dyn Collector>,
    ) -> Self {
        let writer_id_alloc = Arc::new(AtomicUsize::new(0));
        let pool = {
            let ctx = Arc::clone(&ctx);
            WorkerPool::new(
                "indexIngestOperator".to_owned(),
                tidb_resourcemanager_util::Component::Ddl,
                concurrency as isize,
                move || {
                    let mut writers = Vec::with_capacity(engines.len());
                    for engine in &engines {
                        let writer_id = writer_id_alloc.fetch_add(1, Ordering::SeqCst) + 1;
                        match Arc::clone(engine).create_writer(writer_id, mem_cache_size) {
                            Ok(writer) => writers.push(writer),
                            Err(error) => {
                                tidb_logutil::bg_logger().error(
                                    "create index ingest worker failed",
                                    &[tidb_log::Field::new(
                                        "error",
                                        tidb_log::Value::Str(error.to_string()),
                                    )],
                                );
                                ctx.on_error(operator_error(PipelineError::Ingest(error)));
                                return None;
                            }
                        }
                    }
                    // Go `initIndexConditionCheckers` and `initSessCtx`.
                    let encoder = match scan.backfiller.ingest_chunk_encoder(&scan.reorg) {
                        Ok(encoder) => encoder,
                        Err(error) => {
                            ctx.on_error(operator_error(PipelineError::Sql(error)));
                            return None;
                        }
                    };
                    Some(Box::new(IndexIngestWorker {
                        scan: Arc::clone(&scan),
                        writers,
                        encoder,
                        collector: Arc::clone(&collector),
                    })
                        as Box<
                            dyn Worker<IndexRecordChunk, IndexWriteResult, OperatorError>,
                        >)
                },
                Vec::new(),
            )
        };
        Self {
            inner: AsyncOperator::new(ctx, pool),
        }
    }

    /// Go `TunableOperator.GetWorkerPoolSize`.
    #[must_use]
    pub fn get_worker_pool_size(&self) -> i32 {
        self.inner.worker_pool_size()
    }

    /// Go `TunableOperator.TuneWorkerPoolSize`.
    pub fn tune_worker_pool_size(&self, worker_num: i32, wait: bool) {
        self.inner.tune_worker_pool_size(worker_num, wait);
    }
}

impl WithSource<IndexRecordChunk> for IndexIngestOperator {
    fn set_source(&self, channel: SimpleDataChannel<IndexRecordChunk>) {
        self.inner.set_source(channel);
    }
}

impl WithSink<IndexWriteResult> for IndexIngestOperator {
    fn set_sink(&self, channel: SimpleDataChannel<IndexWriteResult>) {
        self.inner.set_sink(channel);
    }
}

impl Operator for IndexIngestOperator {
    fn open(&self) -> Result<(), OperatorError> {
        self.inner.open()
    }

    fn close(&self) -> Result<(), OperatorError> {
        self.inner.close()
    }

    fn operator_string(&self) -> String {
        self.inner.operator_string()
    }

    fn tunable(&self) -> Option<&dyn TunableOperator> {
        Some(&self.inner)
    }
}

/// Go `indexIngestWorker`.
struct IndexIngestWorker<S: StoreClient> {
    scan: Arc<ScanContext<S>>,
    writers: Vec<Box<dyn tidb_ddl_ingest::engine::IngestWriter>>,
    encoder: Box<dyn IngestChunkEncoder>,
    collector: Arc<dyn Collector>,
}

impl<S: StoreClient + 'static> Worker<IndexRecordChunk, IndexWriteResult, OperatorError>
    for IndexIngestWorker<S>
{
    /// Go `indexIngestWorker.HandleTask`.
    fn handle_task(
        &mut self,
        chunk: IndexRecordChunk,
        send: &mut dyn FnMut(IndexWriteResult),
    ) -> Result<(), OperatorError> {
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/mockIndexIngestWorkerFault",
            &mut (),
        );
        crate::job_ctx::attach_top_profiling_info(
            self.scan.reorg.job_id,
            &self.scan.reorg.query.to_utf8_lossy_go(),
        );
        let bytes = self.write_chunk(&chunk)?;
        self.collector.processed(bytes, chunk.table_scan_row_count);
        send(IndexWriteResult {
            id: chunk.id,
            row_cnt: chunk.table_scan_row_count as usize,
        });
        Ok(())
    }

    /// Go `indexIngestWorker.Close`: an external writer flushes its last
    /// files, and its duplicate key is the index's key-exists error.
    fn close(&mut self) -> Result<(), OperatorError> {
        let mut gerr = None;
        for (position, writer) in self.writers.iter_mut().enumerate() {
            if let Err(error) = writer.close() {
                let index_id = self.scan.reorg.index_ids[position];
                let index = self
                    .scan
                    .reorg
                    .table
                    .indices
                    .iter_deref()
                    .find(|index| index.read().id == index_id)
                    .expect("a registered index");
                gerr = Some(tidb_ddl_ingest::util::try_convert_to_key_exists_err(
                    error,
                    &index.read(),
                    &self.scan.reorg.table,
                ));
            }
        }
        match gerr {
            Some(error) => Err(operator_error(PipelineError::Ingest(error))),
            None => Ok(()),
        }
    }
}

impl<S: StoreClient + 'static> IndexIngestWorker<S> {
    /// Go `indexIngestWorker.WriteChunk` and `writeChunk`: the chunk's index
    /// KVs, each to its index's writer. Answers the bytes written.
    fn write_chunk(&mut self, chunk: &IndexRecordChunk) -> Result<i64, OperatorError> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockWriteLocalError").is_some() {
            return Err(operator_error(PipelineError::Ingest(
                tidb_ddl_ingest::Error::Other("mock write local error".into()),
            )));
        }
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/writeLocalExec",
            &mut chunk.done.clone(),
        );
        let Some(rows) = &chunk.chunk else {
            return Ok(0);
        };
        if rows.rows.is_empty() {
            return Ok(0);
        }
        let entries = self
            .encoder
            .encode(self.scan.physical_id, rows)
            .map_err(|error| operator_error(PipelineError::Sql(error)))?;
        let mut kv_bytes = 0i64;
        for entry in entries {
            let position = self
                .scan
                .reorg
                .index_ids
                .iter()
                .position(|id| *id == entry.index_id)
                .expect("an entry of a registered index");
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockLocalWriterPanic")
                .is_some()
            {
                panic!("mock panic");
            }
            if let Err(error) =
                self.writers[position].write_row(&entry.key, &entry.value, &entry.row_id)
            {
                let index = self
                    .scan
                    .reorg
                    .table
                    .indices
                    .iter_deref()
                    .find(|index| index.read().id == entry.index_id)
                    .expect("an entry of a registered index");
                let error = tidb_ddl_ingest::util::try_convert_to_key_exists_err(
                    error,
                    &index.read(),
                    &self.scan.reorg.table,
                );
                return Err(operator_error(PipelineError::Ingest(error)));
            }
            kv_bytes += (entry.key.len() + entry.value.len()) as i64;
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockLocalWriterError")
                .is_some()
            {
                return Err(operator_error(PipelineError::Ingest(
                    tidb_ddl_ingest::Error::Other("mock engine error".into()),
                )));
            }
        }
        Ok(kv_bytes)
    }
}

/// Go `*simplesst.Writer` as an `ingest.Writer`: the sorted KV files of one
/// index in external storage.
struct ExternalWriter {
    writer: tidb_ingestor_simplesst::Writer,
    ctx: tidb_gocontext::Context,
}

fn external_writer_error(error: tidb_ingestor_simplesst::Error) -> tidb_ddl_ingest::Error {
    tidb_ddl_ingest::Error::Backend(tidb_ingestor_ingestctrl::Error::Source(Arc::new(error)))
}

impl tidb_ddl_ingest::engine::IngestWriter for ExternalWriter {
    fn write_row(
        &mut self,
        key: &[u8],
        value: &[u8],
        _handle: &[u8],
    ) -> tidb_ddl_ingest::Result<()> {
        self.writer
            .write_row(&self.ctx, key, value)
            .map_err(external_writer_error)
    }

    fn written_bytes(&self) -> i64 {
        self.writer.written_bytes()
    }

    fn close(&mut self) -> tidb_ddl_ingest::Result<()> {
        self.writer.close(&self.ctx).map_err(external_writer_error)
    }
}

/// Go `WriteExternalStoreOperator`: writes each chunk's index records to
/// external storage, one sorted writer per index.
pub struct WriteExternalStoreOperator {
    inner: AsyncOperator<IndexRecordChunk, IndexWriteResult>,
    total_count: Arc<AtomicI64>,
}

impl WriteExternalStoreOperator {
    /// Go `NewWriteExternalStoreOperator`: each worker's writers put their
    /// files under `<task ID>/<subtask ID>`, encode keys with `tikv_codec`,
    /// and `on_close` gets each writer's summary.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new<S: StoreClient + 'static>(
        ctx: Arc<Context>,
        scan: Arc<ScanContext<S>>,
        task_id: i64,
        subtask_id: i64,
        store: Arc<dyn tidb_objstore::storeapi::Storage>,
        concurrency: usize,
        on_close: tidb_ingestor_simplesst::OnWriterCloseFunc,
        memory_quota: u64,
        collector: Arc<dyn Collector>,
        tikv_codec: Option<tidb_ingestor_simplesst::KeyCodec>,
    ) -> Self {
        let mut on_duplicate_key = tidb_ingestor_engineapi::OnDuplicateKey::Error;
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/ddl/ignoreReadIndexDupKey",
            |_| {
                on_duplicate_key = tidb_ingestor_engineapi::OnDuplicateKey::Ignore;
            },
        );
        let total_count = Arc::new(AtomicI64::new(0));
        let block_size = tidb_ingestor_simplesst::get_adjusted_block_size(
            memory_quota,
            tidb_ingestor_simplesst::DEFAULT_BLOCK_SIZE,
        );
        let pool = {
            let ctx = Arc::clone(&ctx);
            let total_count = Arc::clone(&total_count);
            WorkerPool::new(
                "WriteExternalStoreOperator".to_owned(),
                tidb_resourcemanager_util::Component::Ddl,
                concurrency as isize,
                move || {
                    let prefix = format!("{task_id}/{subtask_id}");
                    let writers = (0..scan.reorg.index_ids.len())
                        .map(|offset| {
                            let writer = tidb_ingestor_simplesst::WriterBuilder::new()
                                .set_on_close_func(Arc::clone(&on_close))
                                .set_memory_size_limit(memory_quota)
                                .set_block_size(block_size)
                                .set_group_offset(offset as i64)
                                .set_on_dup(on_duplicate_key)
                                .set_tikv_codec(tikv_codec.clone())
                                .build(
                                    Arc::clone(&store),
                                    &prefix,
                                    &uuid::Uuid::new_v4().to_string(),
                                );
                            Box::new(ExternalWriter {
                                writer,
                                ctx: tidb_gocontext::Context::background(),
                            })
                                as Box<dyn tidb_ddl_ingest::engine::IngestWriter>
                        })
                        .collect();
                    // Go `initIndexConditionCheckers`.
                    let encoder = match scan.backfiller.ingest_chunk_encoder(&scan.reorg) {
                        Ok(encoder) => encoder,
                        Err(error) => {
                            ctx.on_error(operator_error(PipelineError::Sql(error)));
                            return None;
                        }
                    };
                    Some(Box::new(CountingWorker {
                        inner: IndexIngestWorker {
                            scan: Arc::clone(&scan),
                            writers,
                            encoder,
                            collector: Arc::clone(&collector),
                        },
                        total_count: Arc::clone(&total_count),
                    })
                        as Box<
                            dyn Worker<IndexRecordChunk, IndexWriteResult, OperatorError>,
                        >)
                },
                Vec::new(),
            )
        };
        Self {
            inner: AsyncOperator::new(ctx, pool),
            total_count,
        }
    }
}

/// Go `indexIngestWorker.totalCount`, which only the global-sort writers
/// keep.
struct CountingWorker<S: StoreClient> {
    inner: IndexIngestWorker<S>,
    total_count: Arc<AtomicI64>,
}

impl<S: StoreClient + 'static> Worker<IndexRecordChunk, IndexWriteResult, OperatorError>
    for CountingWorker<S>
{
    fn handle_task(
        &mut self,
        chunk: IndexRecordChunk,
        send: &mut dyn FnMut(IndexWriteResult),
    ) -> Result<(), OperatorError> {
        let scanned = chunk.table_scan_row_count;
        self.inner.handle_task(chunk, send)?;
        self.total_count.fetch_add(scanned, Ordering::SeqCst);
        Ok(())
    }

    fn close(&mut self) -> Result<(), OperatorError> {
        self.inner.close()
    }
}

impl WithSource<IndexRecordChunk> for WriteExternalStoreOperator {
    fn set_source(&self, channel: SimpleDataChannel<IndexRecordChunk>) {
        self.inner.set_source(channel);
    }
}

impl WithSink<IndexWriteResult> for WriteExternalStoreOperator {
    fn set_sink(&self, channel: SimpleDataChannel<IndexWriteResult>) {
        self.inner.set_sink(channel);
    }
}

impl Operator for WriteExternalStoreOperator {
    fn open(&self) -> Result<(), OperatorError> {
        self.inner.open()
    }

    /// Go `WriteExternalStoreOperator.Close`.
    fn close(&self) -> Result<(), OperatorError> {
        let result = self.inner.close();
        tidb_logutil::bg_logger().info(
            "write external storage operator total count",
            &[tidb_log::Field::new(
                "count",
                tidb_log::Value::I64(self.total_count.load(Ordering::SeqCst)),
            )],
        );
        result
    }

    fn operator_string(&self) -> String {
        self.inner.operator_string()
    }

    fn tunable(&self) -> Option<&dyn TunableOperator> {
        Some(&self.inner)
    }
}

/// Go `indexWriteResultSink`: imports the engines once their memory quota
/// is exceeded, and flushes them all once every result arrived.
pub struct IndexWriteResultSink {
    ctx: Arc<Context>,
    backend_ctx: Option<Arc<dyn BackendCtx>>,
    source: Mutex<Option<SimpleDataChannel<IndexWriteResult>>>,
    err_group: Mutex<Option<JoinHandle<Result<(), OperatorError>>>>,
}

impl IndexWriteResultSink {
    /// Go `newIndexWriteResultSink`.
    #[must_use]
    pub fn new(ctx: Arc<Context>, backend_ctx: Option<Arc<dyn BackendCtx>>) -> Self {
        Self {
            ctx,
            backend_ctx,
            source: Mutex::new(None),
            err_group: Mutex::new(None),
        }
    }
}

/// Go `indexWriteResultSink.collectResult`.
fn collect_result(
    ctx: &Context,
    backend_ctx: Option<&Arc<dyn BackendCtx>>,
    source: &SimpleDataChannel<IndexWriteResult>,
) -> Result<(), OperatorError> {
    let receiver = source.receiver();
    let [own, parent] = ctx.done();
    let background = tidb_gocontext::Context::background();
    loop {
        crossbeam_channel::select! {
            recv(own) -> _ => return Err(OperatorError::canceled()),
            recv(parent) -> _ => return Err(OperatorError::canceled()),
            recv(receiver) -> result => {
                let Ok(result) = result else {
                    // The worker pool also closes the channel after the
                    // context is canceled; do not start the final flush and
                    // import then.
                    if let Some(error) = ctx.err() {
                        return Err(error);
                    }
                    let flushed = flush(&background, backend_ctx);
                    if let Err(error) = &flushed {
                        ctx.on_error(error.clone());
                    }
                    return flushed;
                };
                if let Some(backend_ctx) = backend_ctx {
                    if let Err(error) = backend_ctx.ingest_if_quota_exceeded(&background, result.id, result.row_cnt as i64) {
                        let error = operator_error(PipelineError::Ingest(error));
                        ctx.on_error(error.clone());
                        return Err(error);
                    }
                }
            }
        }
    }
}

/// Go `indexWriteResultSink.flush`.
fn flush(
    ctx: &tidb_gocontext::Context,
    backend_ctx: Option<&Arc<dyn BackendCtx>>,
) -> Result<(), OperatorError> {
    let Some(backend_ctx) = backend_ctx else {
        return Ok(());
    };
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockFlushError").is_some() {
        return Err(operator_error(PipelineError::Ingest(
            tidb_ddl_ingest::Error::Other("mock flush error".into()),
        )));
    }
    backend_ctx
        .ingest(ctx)
        .map_err(|error| operator_error(PipelineError::Ingest(error)))
}

impl WithSource<IndexWriteResult> for IndexWriteResultSink {
    fn set_source(&self, source: SimpleDataChannel<IndexWriteResult>) {
        *self.source.lock().unwrap() = Some(source);
    }
}

impl Operator for IndexWriteResultSink {
    /// Go `indexWriteResultSink.Open`.
    fn open(&self) -> Result<(), OperatorError> {
        let ctx = Arc::clone(&self.ctx);
        let backend_ctx = self.backend_ctx.clone();
        let source = self
            .source
            .lock()
            .unwrap()
            .clone()
            .expect("indexWriteResultSink source is required");
        let handle = std::thread::Builder::new()
            .name("index-write-result-sink".to_owned())
            .spawn(tidb_cpuprofile::labels::inherit(move || {
                collect_result(&ctx, backend_ctx.as_ref(), &source)
            }))
            .map_err(|error| OperatorError::new(error.to_string()))?;
        *self.err_group.lock().unwrap() = Some(handle);
        Ok(())
    }

    /// Go `indexWriteResultSink.Close`.
    fn close(&self) -> Result<(), OperatorError> {
        match self.err_group.lock().unwrap().take() {
            Some(handle) => handle.join().unwrap_or_else(|_| Err(reorg_panic())),
            None => Ok(()),
        }
    }

    fn operator_string(&self) -> String {
        "indexWriteResultSink".to_owned()
    }
}

/// Go `tempIndexScanTask`: one region range of a temporary index.
#[derive(Clone, Debug)]
pub struct TempIndexScanTask {
    /// Go `ID`.
    pub id: usize,
    /// Go `Start`.
    pub start: Vec<u8>,
    /// Go `End`.
    pub end: Vec<u8>,
}

impl TaskMayPanic<OperatorError> for TempIndexScanTask {
    /// Go `tempIndexScanTask.RecoverArgs`.
    fn recover_args(&self) -> (String, String, Option<OperatorError>) {
        (
            LBL_ADD_INDEX.to_owned(),
            "TempIndexScanTask".to_owned(),
            Some(reorg_panic()),
        )
    }
}

/// Go `tempIdxResult`: one merged batch.
#[derive(Clone, Debug, Default)]
pub struct TempIdxResult {
    /// Go `scanCount`.
    pub scan_count: u64,
    /// Go `addCount`.
    pub add_count: u64,
    /// Go `nextKey`.
    pub next_key: Vec<u8>,
    /// Go `done`.
    pub done: bool,
}

impl TaskMayPanic<OperatorError> for TempIdxResult {
    fn recover_args(&self) -> (String, String, Option<OperatorError>) {
        (
            LBL_ADD_INDEX.to_owned(),
            "tempIdxResult".to_owned(),
            Some(reorg_panic()),
        )
    }
}

/// Go `TempIndexScanTaskSource`: produces `TempIndexScanTask`s by splitting
/// a temporary index range into region ranges.
pub struct TempIndexScanTaskSource {
    ctx: Arc<Context>,
    region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    physical_id: i64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    sink: Mutex<Option<SimpleDataChannel<TempIndexScanTask>>>,
    err_group: Mutex<Option<JoinHandle<Result<(), OperatorError>>>>,
}

impl TempIndexScanTaskSource {
    /// Go `NewTempIndexScanTaskSource`; `region_store` is Go `store`'s
    /// region cache.
    #[must_use]
    pub fn new(
        ctx: Arc<Context>,
        region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
        physical_id: i64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
    ) -> Self {
        Self {
            ctx,
            region_store,
            physical_id,
            start_key,
            end_key,
            sink: Mutex::new(None),
            err_group: Mutex::new(None),
        }
    }
}

/// Go `TempIndexScanTaskSource.generateTasks`.
fn generate_temp_index_tasks(
    ctx: &Context,
    sink: &SimpleDataChannel<TempIndexScanTask>,
    region_store: Option<&dyn tidb_kv::region_map::RegionStore>,
    physical_id: i64,
    start_key: &[u8],
    end_key: &[u8],
) -> Result<(), OperatorError> {
    let mut task_id_alloc = TaskIdAllocator::default();
    let mut start_key = start_key.to_vec();
    loop {
        let kv_ranges = super::super::backfilling::load_table_ranges(
            region_store,
            physical_id,
            &start_key,
            end_key,
            super::super::backfilling::BACKFILL_TASK_CHAN_SIZE,
        )
        .map_err(|error| operator_error(PipelineError::Storage(error)))?;
        let Some(last) = kv_ranges.last() else {
            break;
        };
        let next_start = last.1.clone();
        for task in get_batch_temp_index_scan_task(physical_id, kv_ranges, &mut task_id_alloc) {
            if !sink.send_or_done(task, ctx) {
                return Err(ctx.err().unwrap_or_else(OperatorError::canceled));
            }
        }
        start_key = next_start;
        if start_key.as_slice() >= end_key {
            break;
        }
    }
    Ok(())
}

/// Go `TempIndexScanTaskSource.getBatchTempIndexScanTask`.
fn get_batch_temp_index_scan_task(
    physical_id: i64,
    kv_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    task_id_alloc: &mut TaskIdAllocator,
) -> Vec<TempIndexScanTask> {
    let prefix = tidb_tablecodec::table_key::gen_table_index_prefix(physical_id);
    kv_ranges
        .into_iter()
        .map(|(start, end)| TempIndexScanTask {
            id: task_id_alloc.alloc(),
            start: if start.is_empty() {
                prefix.clone()
            } else {
                start
            },
            end: if end.is_empty() {
                tidb_kv::Key::from_bytes(prefix.clone())
                    .prefix_next()
                    .as_bytes()
                    .to_vec()
            } else {
                end
            },
        })
        .collect()
}

impl WithSink<TempIndexScanTask> for TempIndexScanTaskSource {
    /// Go `TempIndexScanTaskSource.SetSink`.
    fn set_sink(&self, sink: SimpleDataChannel<TempIndexScanTask>) {
        *self.sink.lock().unwrap() = Some(sink);
    }
}

impl Operator for TempIndexScanTaskSource {
    /// Go `TempIndexScanTaskSource.Open`.
    fn open(&self) -> Result<(), OperatorError> {
        let ctx = Arc::clone(&self.ctx);
        let sink = self
            .sink
            .lock()
            .unwrap()
            .clone()
            .expect("TempIndexScanTaskSource sink is required");
        let region_store = self.region_store.clone();
        let physical_id = self.physical_id;
        let (start_key, end_key) = (self.start_key.clone(), self.end_key.clone());
        let handle = std::thread::Builder::new()
            .name("temp-index-scan-task-source".to_owned())
            .spawn(tidb_cpuprofile::labels::inherit(move || {
                // Go `defer src.sink.Finish()`.
                let result = generate_temp_index_tasks(
                    &ctx,
                    &sink,
                    region_store.as_deref(),
                    physical_id,
                    &start_key,
                    &end_key,
                );
                sink.finish();
                result
            }))
            .map_err(|error| OperatorError::new(error.to_string()))?;
        *self.err_group.lock().unwrap() = Some(handle);
        Ok(())
    }

    /// Go `TempIndexScanTaskSource.Close`: the task generation's error.
    fn close(&self) -> Result<(), OperatorError> {
        match self.err_group.lock().unwrap().take() {
            Some(handle) => handle.join().unwrap_or_else(|_| Err(reorg_panic())),
            None => Ok(()),
        }
    }

    fn operator_string(&self) -> String {
        "TempIndexScanTaskSource".to_owned()
    }
}

/// What Go's `mergeTempIndexWorker` reaches through `store`, `ptbl` and
/// `idxInfo`: the transaction opener, the backfiller that merges a batch,
/// the reorganization and the index being merged.
pub struct MergeContext<S: StoreClient> {
    /// Go `store`.
    pub opener: Arc<RealOptimisticTransactionOpener<S>>,
    /// The merge transactions' RPC deadline.
    pub timeout: Duration,
    /// The table codecs that merge a batch.
    pub backfiller: Arc<dyn IndexBackfiller + Send>,
    /// Go `ptbl.Meta()` and `jobID`.
    pub reorg: Arc<AddIndexReorg>,
    /// Go `ptbl.GetPhysicalID()`.
    pub physical_id: i64,
    /// Go `idxInfo.ID`.
    pub index_id: i64,
}

/// Go `MergeTempIndexOperator`: merges the temporary index records into the
/// original index.
pub struct MergeTempIndexOperator {
    inner: AsyncOperator<TempIndexScanTask, TempIdxResult>,
    total_count: Arc<AtomicI64>,
}

impl MergeTempIndexOperator {
    /// Go `NewMergeTempIndexOperator`.
    #[must_use]
    pub fn new<S: StoreClient + 'static>(
        ctx: Arc<Context>,
        merge: Arc<MergeContext<S>>,
        concurrency: usize,
        batch_size: usize,
    ) -> Self {
        let total_count = Arc::new(AtomicI64::new(0));
        let pool = {
            let (ctx, total_count) = (Arc::clone(&ctx), Arc::clone(&total_count));
            WorkerPool::new(
                "MergeTempIndexOperator".to_owned(),
                tidb_resourcemanager_util::Component::Ddl,
                concurrency as isize,
                move || {
                    Some(Box::new(MergeTempIndexWorker {
                        ctx: Arc::clone(&ctx),
                        merge: Arc::clone(&merge),
                        batch_cnt: batch_size,
                        total_count: Arc::clone(&total_count),
                    })
                        as Box<
                            dyn Worker<TempIndexScanTask, TempIdxResult, OperatorError>,
                        >)
                },
                Vec::new(),
            )
        };
        Self {
            inner: AsyncOperator::new(ctx, pool),
            total_count,
        }
    }
}

impl WithSource<TempIndexScanTask> for MergeTempIndexOperator {
    fn set_source(&self, channel: SimpleDataChannel<TempIndexScanTask>) {
        self.inner.set_source(channel);
    }
}

impl WithSink<TempIdxResult> for MergeTempIndexOperator {
    fn set_sink(&self, channel: SimpleDataChannel<TempIdxResult>) {
        self.inner.set_sink(channel);
    }
}

impl Operator for MergeTempIndexOperator {
    fn open(&self) -> Result<(), OperatorError> {
        self.inner.open()
    }

    /// Go `MergeTempIndexOperator.Close`.
    fn close(&self) -> Result<(), OperatorError> {
        let result = self.inner.close();
        tidb_logutil::bg_logger().info(
            "merge temp index operator total count",
            &[tidb_log::Field::new(
                "count",
                tidb_log::Value::I64(self.total_count.load(Ordering::SeqCst)),
            )],
        );
        result
    }

    fn operator_string(&self) -> String {
        self.inner.operator_string()
    }

    fn tunable(&self) -> Option<&dyn TunableOperator> {
        Some(&self.inner)
    }
}

/// Go `mergeTempIndexWorker`.
struct MergeTempIndexWorker<S: StoreClient> {
    ctx: Arc<Context>,
    merge: Arc<MergeContext<S>>,
    batch_cnt: usize,
    total_count: Arc<AtomicI64>,
}

impl<S: StoreClient + 'static> Worker<TempIndexScanTask, TempIdxResult, OperatorError>
    for MergeTempIndexWorker<S>
{
    /// Go `mergeTempIndexWorker.HandleTask`.
    fn handle_task(
        &mut self,
        task: TempIndexScanTask,
        sender: &mut dyn FnMut(TempIdxResult),
    ) -> Result<(), OperatorError> {
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/ddl/injectPanicForTableScan",
            |_| {
                panic!("mock panic");
            },
        );
        let mut start = task.start.clone();
        loop {
            let result = self.handle_one_range(&start, &task.end)?;
            let done = result.done;
            start = result.next_key.clone();
            sender(result);
            if done {
                return Ok(());
            }
        }
    }

    fn close(&mut self) -> Result<(), OperatorError> {
        Ok(())
    }
}

impl<S: StoreClient + 'static> MergeTempIndexWorker<S> {
    /// Go `mergeTempIndexWorker.handleOneRange`: one batch, retried with
    /// the batch halved on a retryable transaction error
    /// (`merge_temp_index_batch`); a failure is the pipeline's
    /// (`w.ctx.OnError`).
    fn handle_one_range(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<TempIdxResult, OperatorError> {
        let merge = &self.merge;
        let check_owner = || {
            self.ctx
                .err()
                .map_or(Ok(()), |error| Err(error.to_string()))
        };
        let stopped = AtomicBool::new(false);
        let step = super::merge_temp_index_batch(
            &merge.opener,
            merge.timeout,
            merge.backfiller.as_ref(),
            &merge.reorg,
            merge.physical_id,
            merge.index_id,
            start,
            end,
            self.batch_cnt,
            &check_owner,
            &stopped,
        );
        let error = match step {
            Ok(BatchStep::Advanced {
                next_key,
                done,
                scanned,
                added,
                ..
            }) => {
                self.total_count.fetch_add(scanned as i64, Ordering::SeqCst);
                return Ok(TempIdxResult {
                    scan_count: scanned,
                    add_count: added,
                    next_key,
                    done,
                });
            }
            Ok(BatchStep::Interrupted) => PipelineError::Interrupted,
            Ok(BatchStep::Failed(error)) => PipelineError::Sql(error),
            Err(error) => PipelineError::Storage(error),
        };
        let error = operator_error(error);
        self.ctx.on_error(error.clone());
        Err(error)
    }
}

/// Go `tempIndexResultSink`: collects the merged batches' counts.
pub struct TempIndexResultSink {
    ctx: Arc<Context>,
    collector: Arc<dyn Collector>,
    source: Mutex<Option<SimpleDataChannel<TempIdxResult>>>,
    err_group: Mutex<Option<JoinHandle<Result<(), OperatorError>>>>,
}

impl TempIndexResultSink {
    /// Go `newTempIndexResultSink`.
    #[must_use]
    pub fn new(ctx: Arc<Context>, collector: Arc<dyn Collector>) -> Self {
        Self {
            ctx,
            collector,
            source: Mutex::new(None),
            err_group: Mutex::new(None),
        }
    }
}

/// Go `tempIndexResultSink.collectResult`.
fn collect_temp_index_result(
    ctx: &Context,
    collector: &dyn Collector,
    source: &SimpleDataChannel<TempIdxResult>,
) -> Result<(), OperatorError> {
    let receiver = source.receiver();
    let [own, parent] = ctx.done();
    loop {
        crossbeam_channel::select! {
            recv(own) -> _ => return Err(ctx.err().unwrap_or_else(OperatorError::canceled)),
            recv(parent) -> _ => return Err(ctx.err().unwrap_or_else(OperatorError::canceled)),
            recv(receiver) -> result => {
                let Ok(result) = result else {
                    return Ok(());
                };
                collector.processed(0, result.add_count as i64);
            }
        }
    }
}

impl WithSource<TempIdxResult> for TempIndexResultSink {
    fn set_source(&self, source: SimpleDataChannel<TempIdxResult>) {
        *self.source.lock().unwrap() = Some(source);
    }
}

impl Operator for TempIndexResultSink {
    /// Go `tempIndexResultSink.Open`.
    fn open(&self) -> Result<(), OperatorError> {
        let ctx = Arc::clone(&self.ctx);
        let collector = Arc::clone(&self.collector);
        let source = self
            .source
            .lock()
            .unwrap()
            .clone()
            .expect("tempIndexResultSink source is required");
        let handle = std::thread::Builder::new()
            .name("temp-index-result-sink".to_owned())
            .spawn(tidb_cpuprofile::labels::inherit(move || {
                collect_temp_index_result(&ctx, collector.as_ref(), &source)
            }))
            .map_err(|error| OperatorError::new(error.to_string()))?;
        *self.err_group.lock().unwrap() = Some(handle);
        Ok(())
    }

    /// Go `tempIndexResultSink.Close`.
    fn close(&self) -> Result<(), OperatorError> {
        match self.err_group.lock().unwrap().take() {
            Some(handle) => handle.join().unwrap_or_else(|_| Err(reorg_panic())),
            None => Ok(()),
        }
    }

    fn operator_string(&self) -> String {
        "tempIndexResultSink".to_owned()
    }
}

/// Go `mergeTempIndexExecutor.RunSubtask`'s pipeline: the source, merge and
/// sink operators over `[start_key, end_key)` of one temporary index.
#[must_use]
pub fn new_merge_temp_index_pipeline<S: StoreClient + 'static>(
    ctx: &Arc<Context>,
    region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    merge: Arc<MergeContext<S>>,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    concurrency: usize,
    batch_size: usize,
    collector: Arc<dyn Collector>,
) -> Arc<AsyncPipeline> {
    let physical_id = merge.physical_id;
    let src_op = Arc::new(TempIndexScanTaskSource::new(
        Arc::clone(ctx),
        region_store,
        physical_id,
        start_key,
        end_key,
    ));
    let merge_op = Arc::new(MergeTempIndexOperator::new(
        Arc::clone(ctx),
        merge,
        concurrency,
        batch_size,
    ));
    let sink_op = Arc::new(TempIndexResultSink::new(Arc::clone(ctx), collector));
    compose(src_op.as_ref(), merge_op.as_ref());
    compose(merge_op.as_ref(), sink_op.as_ref());
    Arc::new(AsyncPipeline::new(vec![src_op, merge_op, sink_op]))
}

/// Go `NewAddIndexIngestPipeline`: the source, scan, ingest and sink
/// operators of a local-ingest backfill over `[start_key, end_key)`.
#[allow(clippy::too_many_arguments)]
pub fn new_add_index_ingest_pipeline<S: StoreClient + 'static>(
    ctx: &Arc<Context>,
    scan: Arc<ScanContext<S>>,
    backend_ctx: Arc<dyn BackendCtx>,
    engines: Vec<Arc<dyn tidb_ddl_ingest::engine::IngestEngine>>,
    job_id: i64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    reorg_meta: Option<tidb_model::GoShared<tidb_model::DDLReorgMeta>>,
    avg_row_size: usize,
    concurrency: usize,
    collector: Arc<dyn Collector>,
) -> Arc<AsyncPipeline> {
    let use_cloud_storage = reorg_meta
        .as_ref()
        .is_some_and(|meta| meta.read().use_cloud_storage);
    let (reader_cnt, writer_cnt) =
        expected_ingest_worker_cnt(concurrency, avg_row_size, use_cloud_storage);
    tidb_failpoint::inject_call(
        "github.com/pingcap/tidb/pkg/ddl/beforeAddIndexScan",
        &mut (),
    );
    let hint_batch_size = scan.reorg.batch_size;
    let mem_cache_size = backend_ctx
        .get_local_backend()
        .map_or(0, |backend| backend.cfg.local_writer_mem_cache_size);
    let src_op = Arc::new(TableScanTaskSource::new(
        Arc::clone(ctx),
        scan.backfiller.region_store(),
        scan.physical_id,
        start_key,
        end_key,
        Some(Arc::clone(&backend_ctx)),
    ));
    let scan_op = Arc::new(TableScanOperator::new(
        Arc::clone(ctx),
        Arc::clone(&scan),
        reader_cnt,
        hint_batch_size,
        reorg_meta,
        Some(Arc::clone(&backend_ctx)),
        Arc::clone(&collector),
    ));
    let ingest_op = Arc::new(IndexIngestOperator::new(
        Arc::clone(ctx),
        scan,
        engines,
        writer_cnt,
        mem_cache_size,
        collector,
    ));
    let sink_op = Arc::new(IndexWriteResultSink::new(
        Arc::clone(ctx),
        Some(backend_ctx),
    ));
    compose(src_op.as_ref(), scan_op.as_ref());
    compose(scan_op.as_ref(), ingest_op.as_ref());
    compose(ingest_op.as_ref(), sink_op.as_ref());
    tidb_logutil::bg_logger().info(
        "build add index local storage operators",
        &[
            tidb_log::Field::new("jobID", tidb_log::Value::I64(job_id)),
            tidb_log::Field::new("avgRowSize", tidb_log::Value::I64(avg_row_size as i64)),
            tidb_log::Field::new("reader", tidb_log::Value::I64(reader_cnt as i64)),
            tidb_log::Field::new("writer", tidb_log::Value::I64(writer_cnt as i64)),
        ],
    );
    Arc::new(AsyncPipeline::new(vec![
        src_op, scan_op, ingest_op, sink_op,
    ]))
}

/// Go `NewWriteIndexToExternalStoragePipeline`: the source, scan, external
/// write and sink operators of a global-sort read over `[start_key,
/// end_key)`, writing under `<task ID>/<subtask ID>` of `ext_store` with
/// the store's `tikv_codec`.
#[allow(clippy::too_many_arguments)]
pub fn new_write_index_to_external_storage_pipeline<S: StoreClient + 'static>(
    ctx: &Arc<Context>,
    scan: Arc<ScanContext<S>>,
    ext_store: Arc<dyn tidb_objstore::storeapi::Storage>,
    task_id: i64,
    subtask_id: i64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    on_close: tidb_ingestor_simplesst::OnWriterCloseFunc,
    reorg_meta: Option<tidb_model::GoShared<tidb_model::DDLReorgMeta>>,
    avg_row_size: usize,
    concurrency: usize,
    resource: &tidb_dxf::StepResource,
    collector: Arc<dyn Collector>,
    tikv_codec: Option<tidb_ingestor_simplesst::KeyCodec>,
) -> Arc<AsyncPipeline> {
    let use_cloud_storage = reorg_meta
        .as_ref()
        .is_some_and(|meta| meta.read().use_cloud_storage);
    let (reader_cnt, writer_cnt) =
        expected_ingest_worker_cnt(concurrency, avg_row_size, use_cloud_storage);
    let mem_cap = resource.mem.capacity();
    let mut mem_size_per_index = (mem_cap
        / (writer_cnt.max(1) * 2 * scan.reorg.index_ids.len().max(1)) as i64)
        .max(0) as u64;
    if let Some(value) =
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockWriterMemSizeInKB")
    {
        mem_size_per_index = value.int() as u64 * 1024;
    }
    let hint_batch_size = scan.reorg.batch_size;
    let src_op = Arc::new(TableScanTaskSource::new(
        Arc::clone(ctx),
        scan.backfiller.region_store(),
        scan.physical_id,
        start_key,
        end_key,
        None,
    ));
    let scan_op = Arc::new(TableScanOperator::new(
        Arc::clone(ctx),
        Arc::clone(&scan),
        reader_cnt,
        hint_batch_size,
        reorg_meta,
        None,
        Arc::clone(&collector),
    ));
    let write_op = Arc::new(WriteExternalStoreOperator::new(
        Arc::clone(ctx),
        scan,
        task_id,
        subtask_id,
        ext_store,
        writer_cnt,
        on_close,
        mem_size_per_index,
        collector,
        tikv_codec,
    ));
    let sink_op = Arc::new(IndexWriteResultSink::new(Arc::clone(ctx), None));
    compose(src_op.as_ref(), scan_op.as_ref());
    compose(scan_op.as_ref(), write_op.as_ref());
    compose(write_op.as_ref(), sink_op.as_ref());
    tidb_logutil::bg_logger().info(
        "build add index cloud storage operators",
        &[
            tidb_log::Field::new("taskID", tidb_log::Value::I64(task_id)),
            tidb_log::Field::new("memCap", tidb_log::Value::I64(mem_cap)),
            tidb_log::Field::new(
                "memSizePerIdx",
                tidb_log::Value::I64(mem_size_per_index as i64),
            ),
            tidb_log::Field::new("avgRowSize", tidb_log::Value::I64(avg_row_size as i64)),
            tidb_log::Field::new("reader", tidb_log::Value::I64(reader_cnt as i64)),
            tidb_log::Field::new("writer", tidb_log::Value::I64(writer_cnt as i64)),
        ],
    );
    Arc::new(AsyncPipeline::new(vec![src_op, scan_op, write_op, sink_op]))
}
