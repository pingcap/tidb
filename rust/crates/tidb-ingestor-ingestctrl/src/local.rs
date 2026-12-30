// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ingestor/ingestctrl/local.go` and `engine_mgr.go`.
use crate::job_worker::RegionJobBaseWorker;
use crate::rate_limiter::IngestLimiter;
use crate::region_job::{
    Dispatcher, ImportClient, JobTracker, RegionInfo, RegionJob, RegionJobRetryer, StoreBalancer, recovered_error,
    send_region_jobs, short_error,
};
use tidb_proto::import_sstpb as sst;
use crate::{Error, Result, engine::Engine};
use std::path::PathBuf;
use std::sync::Arc;
use tidb_br::logutil;
use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
use tidb_goruntime::chan::{Receiver, Sender, bounded};
use tidb_goruntime::sync::Mutex;
use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_ingestor_engineapi::Range;
use tidb_log::{Field, Value};
use tidb_resourcemanager_pool_workerpool::WorkerPool;
use tidb_resourcemanager_poolmanager::Channel;

/// Go `BackendConfig`, local-sort settings used by DDL.
#[derive(Clone)]
pub struct BackendConfig {
    /// Go `LocalStoreDir`.
    pub local_store_dir: PathBuf,
    /// Go `ResourceGroupName`.
    pub resource_group_name: String,
    /// Go `TaskType`.
    pub task_type: String,
    /// Go `WorkerConcurrency`.
    pub worker_concurrency: WorkerConcurrency,
    /// Go `MemTableSize`.
    pub mem_table_size: usize,
    /// Go `LocalWriterMemCacheSize`.
    pub local_writer_mem_cache_size: usize,
    /// Go `DupeDetectEnabled`.
    pub dupe_detect_enabled: bool,
    /// Go `KVWriteBatchSize`.
    pub kv_write_batch_size: usize,
    /// Go `ShouldCheckWriteStall`.
    pub should_check_write_stall: bool,
    /// Go `CheckpointEnabled`.
    pub checkpoint_enabled: bool,
    /// Go `PausePDSchedulerScope` (`config.PausePDSchedulerScopeTable` or
    /// `PausePDSchedulerScopeGlobal`).
    pub pause_pd_scheduler_scope: String,
    /// Go `RaftKV2SwitchModeDuration`: when non-zero, the engine's key range
    /// is switched to import mode this often while it is ingested.
    pub raft_kv2_switch_mode_duration: std::time::Duration,
}
/// Go `MaxWriteAndIngestRetryTimes`: the max retry times for write and
/// ingest.
pub static MAX_WRITE_AND_INGEST_RETRY_TIMES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(30);


/// Go `config.PausePDSchedulerScopeTable`.
pub const PAUSE_PD_SCHEDULER_SCOPE_TABLE: &str = "table";
/// Go `config.PausePDSchedulerScopeGlobal`.
pub const PAUSE_PD_SCHEDULER_SCOPE_GLOBAL: &str = "global";
/// Go `ForcePartitionRegionThreshold`: force partition ranges only for tables
/// of at least this many regions.
pub const FORCE_PARTITION_REGION_THRESHOLD: usize = 100;
/// Go `BackendConfig.WorkerConcurrency` (`atomic.Int32`): the region-job
/// workers of the next import. A copy keeps its own value.
#[derive(Debug)]
pub struct WorkerConcurrency(std::sync::atomic::AtomicUsize);

impl WorkerConcurrency {
    /// Go `GetWorkerConcurrency`.
    #[must_use]
    pub fn get(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// Go `SetWorkerConcurrency`.
    pub fn set(&self, concurrency: usize) {
        self.0.store(concurrency, std::sync::atomic::Ordering::SeqCst);
    }
}

impl From<usize> for WorkerConcurrency {
    fn from(concurrency: usize) -> Self {
        Self(concurrency.into())
    }
}

impl Clone for WorkerConcurrency {
    fn clone(&self) -> Self {
        self.get().into()
    }
}

/// The import client as the engine manager's Go `StoreHelper`.
impl crate::engine_mgr::StoreHelper for Arc<dyn ImportClient> {
    fn get_ts(&self) -> Result<u64> {
        ImportClient::get_ts(&**self)
    }
    fn get_tikv_codec(&self) -> Option<tidb_ingestor_simplesst::KeyCodec> {
        let importer = Arc::clone(self);
        Some(Arc::new(move |key| importer.encode_key(key)))
    }
}

/// Go `Ingestor`: writes engines and ingests them into TiKV; it manages no
/// local engine. Its job workers share it, as they share Go's pointer.
pub struct Ingestor {
    /// Go backend configuration.
    pub cfg: BackendConfig,
    pub(crate) importer: Arc<dyn ImportClient>,
    pub(crate) write_limiter: crate::localhelper::StoreWriteLimiter,
    /// Go `ingestLimiter`, made anew for every imported engine.
    pub(crate) ingest_limiter: Mutex<Arc<IngestLimiter>>,
    pub(crate) collector: Mutex<Option<crate::region_job::Collector>>,
    /// Go `metrics`: the common metrics of the context it was created under.
    metrics: Option<Arc<tidb_lightning_metric::Common>>,
    /// Go `ShouldCheckTiKV`, which imports and ADD INDEX set, once
    /// `tikvSideCheckFreeSpace` has looked at the stores' versions.
    check_tikv_space: bool,
}

/// Go `Backend`: an ingestor with the local engines it manages.
pub struct Backend {
    ingestor: Arc<Ingestor>,
    engine_mgr: crate::engine_mgr::EngineManager,
}

impl std::ops::Deref for Backend {
    type Target = Arc<Ingestor>;
    fn deref(&self) -> &Arc<Ingestor> {
        &self.ingestor
    }
}

impl Backend {
    /// Go `NewBackend`.
    pub fn new(ctx: &Context, cfg: BackendConfig, importer: Arc<dyn ImportClient>) -> Result<Self> {
        Self::over(Ingestor::new(ctx, cfg, importer)?)
    }

    /// Go `NewBackendForTest`: a backend over `store_helper` (Go
    /// `StoreHelper`: the store's codec and timestamp), without PD or the
    /// multi-ingest probe.
    pub fn new_for_test(ctx: &Context, cfg: BackendConfig, store_helper: Arc<dyn ImportClient>) -> Result<Self> {
        Self::over(Ingestor::new_for_test(ctx, cfg, store_helper))
    }

    fn over(ingestor: Arc<Ingestor>) -> Result<Self> {
        let engine_mgr = crate::engine_mgr::EngineManager::new(
            ingestor.cfg.clone(),
            Arc::new(Arc::clone(&ingestor.importer)),
            tidb_lightning_log::wrap_logutil(tidb_logutil::bg_logger()),
        )?;
        Ok(Self { ingestor, engine_mgr })
    }

    /// Go `Backend.OpenEngine` and `engineManager.OpenEngine`.
    pub fn open_engine(&self, id: [u8; 16], ts: u64) -> Result<Arc<Engine>> {
        self.engine_mgr.open_engine(id, ts)
    }

    /// Go `Backend.ImportEngine`: the engine of `id` written and ingested into
    /// TiKV through SST write and ingest RPCs, never transactional key writes.
    pub fn import_engine(
        &self,
        ctx: &Context,
        id: [u8; 16],
        region_split_size: u64,
        region_split_keys: usize,
    ) -> Result<()> {
        let (region_split_size, region_split_keys) =
            self.adjust_region_split_size_keys(ctx, region_split_size, region_split_keys);
        // skip if engine not exist. See the comment of `CloseEngine` for more detail.
        let Ok(engine) = self.engine(id) else {
            return Ok(());
        };
        let _importing = engine.lock(crate::engine::ImportMutexState::Import);
        let mut local_engine = LocalEngine::new(Arc::clone(&engine), region_split_size, region_split_keys)?;
        self.ingest_engine(ctx, &mut local_engine, region_split_size, region_split_keys)
    }

    /// Go `Backend.SetTSBeforeImportEngine`: a zero `ts` allocates one from
    /// PD.
    pub fn set_ts_before_import_engine(&self, id: [u8; 16], mut ts: u64) -> Result<()> {
        let Ok(engine) = self.engine(id) else {
            return Err(Error::Other(format!(
                "engine {} not found in SetTSBeforeImportEngine",
                uuid::Uuid::from_bytes(id)
            )));
        };
        let _closing = engine.lock(crate::engine::ImportMutexState::Close);
        if ts == 0 {
            let allocated = self.importer.get_ts()?;
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/afterSetTSBeforeImportEngine").is_some() {
                return Err(Error::Other("mock err".into()));
            }
            ts = allocated;
        }
        engine.set_ts_before_import_engine(ts)
    }
    /// Go `Backend.ResetEngineSkipAllocTS`.
    pub fn reset_engine_skip_alloc_ts(&self, id: [u8; 16], generation: Option<u64>) -> Result<()> {
        self.engine_mgr.reset_imported(id, generation)
    }
    /// Go `Backend.UnsafeImportAndReset`: imports what an engine holds and
    /// empties it, leaving it open for more rows. The caller has flushed the
    /// engine and keeps its writers from writing.
    ///
    /// # Errors
    /// No timestamp could be allocated, or the import or the reset failed.
    pub fn unsafe_import_and_reset(
        &self,
        ctx: &Context,
        id: [u8; 16],
        region_split_size: i64,
        region_split_keys: i64,
    ) -> tidb_lightning_backend::Result<()> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockUnsafeImportAndResetError").is_some() {
            return Err(tidb_lightning_backend::Error::other("mock unsafe import and reset error"));
        }
        // Allocate before import so a failed allocation leaves data and import
        // counters unchanged.
        let next_ts = self.importer.get_ts().map_err(crate::local_backend::err)?;
        // The engine is not closed: it takes rows again after the reset.
        tidb_lightning_backend::ClosedEngine::new(self, "<import-and-reset>", uuid::Uuid::from_bytes(id), 0)
            .import(ctx, region_split_size, region_split_keys)?;
        self.engine_mgr.reset_engine(id, next_ts).map_err(crate::local_backend::err)
    }
    /// Go `Backend.CleanupEngine`.
    pub fn cleanup_engine(&self, id: [u8; 16]) -> Result<()> {
        self.engine_mgr.cleanup_engine(id)
    }
    /// Go `Backend.CleanupAllLocalEngines`.
    pub fn cleanup_all_local_engines(&self) {
        self.engine_mgr.cleanup_all_local_engines();
    }
    /// Go `Backend.Close`.
    pub fn close(&self) {
        self.engine_mgr.close();
    }
    /// Go `Backend.TotalMemoryConsume`.
    pub fn total_memory_consume(&self) -> u64 {
        self.engine_mgr.total_memory_consume()
    }
    /// Go `Backend.CloseEngine`.
    pub fn close_engine(&self, id: [u8; 16]) -> Result<()> {
        self.engine_mgr.close_engine(id)
    }
    /// Go `Backend.FlushEngine`.
    pub fn flush_engine(&self, id: [u8; 16]) -> Result<()> {
        self.engine_mgr.flush_engine(id)
    }
    /// Go `Backend.FlushAllEngines`.
    pub fn flush_all_engines(&self) -> Result<()> {
        self.engine_mgr.flush_all_engines()
    }
    /// Go `engineManager.rLockEngine`.
    pub(crate) fn engine(&self, id: [u8; 16]) -> Result<Arc<Engine>> {
        self.engine_mgr.engine(id)
    }
    /// Go `Backend.GetImportedKVCount`.
    pub fn get_imported_kv_count(&self, id: [u8; 16]) -> i64 {
        self.engine_mgr.get_imported_kv_count(id) as i64
    }
}

impl Ingestor {
    /// Go `NewIngestor`: its stores must support multi-ingest.
    ///
    /// # Errors
    /// A store does not support multi-ingest, or could not be asked.
    pub fn new(ctx: &Context, cfg: BackendConfig, importer: Arc<dyn ImportClient>) -> Result<Arc<Self>> {
        importer.check_multi_ingest_support(ctx)?;
        let check_tikv_space = !tikv_side_check_free_space(importer.as_ref());
        Ok(Self::over(ctx, cfg, importer, check_tikv_space))
    }

    /// Go `NewIngestorForTest`: an ingestor over `store_helper`, without PD or
    /// the multi-ingest probe.
    #[must_use]
    pub fn new_for_test(ctx: &Context, cfg: BackendConfig, store_helper: Arc<dyn ImportClient>) -> Arc<Self> {
        Self::over(ctx, cfg, store_helper, false)
    }

    pub(crate) fn over(ctx: &Context, cfg: BackendConfig, importer: Arc<dyn ImportClient>, check_tikv_space: bool) -> Arc<Self> {
        Arc::new(Self {
            cfg,
            importer,
            write_limiter: crate::localhelper::StoreWriteLimiter::new(0),
            ingest_limiter: Mutex::new(Arc::new(IngestLimiter::new(Context::background(), 0, 0.0))),
            collector: Mutex::new(None),
            metrics: tidb_lightning_metric::get_common_metric(ctx),
            check_tikv_space,
        })
    }

    /// Go `Backend.GetTiKVCodec`: the store's key codec, which the local
    /// engine's and the global-sort writers encode keys with.
    #[must_use]
    pub fn get_tikv_codec(&self) -> tidb_ingestor_simplesst::KeyCodec {
        let importer = Arc::clone(&self.importer);
        Arc::new(move |key| importer.encode_key(key))
    }

    /// Go `SetCollector`: told the bytes and pairs of every written job of
    /// an external engine.
    pub fn set_collector(&self, collector: Option<crate::region_job::Collector>) {
        *self.collector.lock().unwrap() = collector;
    }
    /// Go `IngestExternalEngine`: an external engine created by
    /// `globalsort.NewExternalEngine` written and ingested into TiKV.
    ///
    /// # Errors
    /// The engine's data failed to split, write or ingest.
    pub fn ingest_external_engine(
        self: &Arc<Self>,
        ctx: &Context,
        e: &mut tidb_ingestor_globalsort::Engine,
        region_split_size: u64,
        region_split_keys: usize,
    ) -> Result<()> {
        let (region_split_size, region_split_keys) =
            self.adjust_region_split_size_keys(ctx, region_split_size, region_split_keys);
        self.ingest_engine(ctx, e, region_split_size, region_split_keys)
    }

    /// Go `adjustRegionSplitSizeKeys`: the given region split size and keys,
    /// raised to TiKV's configured ones when those are larger.
    fn adjust_region_split_size_keys(
        &self,
        ctx: &Context,
        mut region_split_size: u64,
        mut region_split_keys: usize,
    ) -> (u64, usize) {
        match get_region_split_size_keys(ctx, &*self.importer) {
            Ok((kv_region_split_size, kv_region_split_keys)) => {
                region_split_size = region_split_size.max(kv_region_split_size.max(0) as u64);
                region_split_keys = region_split_keys.max(kv_region_split_keys.max(0) as usize);
            }
            Err(error) => tidb_log::warn(
                "fail to get region split keys and size",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
            ),
        }
        (region_split_size, region_split_keys)
    }

    /// Go `Ingestor.ingestEngine`.
    fn ingest_engine(
        self: &Arc<Self>,
        ctx: &Context,
        e: &mut dyn tidb_ingestor_engineapi::Engine,
        region_split_size: u64,
        region_split_keys: usize,
    ) -> Result<()> {
        let (lf_total_size, lf_length) = e.kv_statistics();
        if lf_total_size == 0 {
            // engine is empty, this is likes because it's a index engine but the table contains no index
            tidb_log::info("engine contains no kv, skip import", &[tidb_log::Field::string("engine", &e.id())]);
            return Ok(());
        }
        // split sorted file into range about regionSplitSize per file
        let split_keys = get_region_split_keys(e, region_split_size, region_split_keys)?;
        let (start_key, end_key) = (split_keys[0].clone(), split_keys[split_keys.len() - 1].clone());

        let mut force_split_threshold = FORCE_PARTITION_REGION_THRESHOLD;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/ForcePartitionRegionThreshold",
            &mut force_split_threshold,
        );
        let range_fields =
            [("startKey", &start_key), ("endKey", &end_key)].map(|(name, key)| tidb_log::Field::string(name, &*tidb_redact::key(key)));
        // We only force partition range when the table is large enough (>= 100 regions).
        // This is to avoid unnecessary RPC calls for small tables.
        let _remove_table_split_range = (tidb_config_kerneltype::is_classic()
            && !start_key.is_empty()
            && !end_key.is_empty()
            && split_keys.len() - 1 >= force_split_threshold)
            .then(|| -> Result<ForceTableSplitRange<'_>> {
                tidb_log::info("force partition range", &range_fields);
                let stores = self.importer.get_all_stores(ctx)?;
                Ok(self.force_table_split_range(&start_key, &end_key, &stores))
            })
            .transpose()?;

        let encode = |key: &[u8]| {
            if key.is_empty() {
                Vec::new()
            } else {
                let mut encoded = Vec::new();
                tidb_codec::encode_bytes(&mut encoded, key);
                encoded
            }
        };
        let _paused = if self.cfg.pause_pd_scheduler_scope == PAUSE_PD_SCHEDULER_SCOPE_TABLE {
            tidb_log::info("pause pd scheduler of table scope", &[]);
            let pd_http = self
                .importer
                .pd_http_client()
                .ok_or_else(|| Error::Other("pd http client is not available".into()))?;
            Some(
                tidb_br::pdutil::pause_schedulers_by_key_range(pd_http, &encode(&start_key), &encode(&end_key))
                    .map_err(Error::Other)?,
            )
        } else {
            None
        };

        // Go `switchModeBySplitKeys`: the range stays in import mode until
        // the import ends.
        let (switch_ctx, stop_switch) = Context::with_cancel(ctx);
        let switching = (!self.cfg.raft_kv2_switch_mode_duration.is_zero()).then(|| {
            tidb_log::info("switch import mode of ranges", &range_fields);
            crate::tikv_mode::switch_mode_periodically(
                &switch_ctx,
                Arc::clone(&self.importer),
                sst::Range { start: encode(&start_key), end: encode(&end_key) },
                self.cfg.raft_kv2_switch_mode_duration,
            )
        });

        let max_req_in_flight = crate::rate_limiter_param::get_max_ingest_concurrency();
        let max_req_per_sec = crate::rate_limiter_param::get_max_ingest_per_sec();
        *self.ingest_limiter.lock().unwrap() =
            Arc::new(IngestLimiter::new(ctx.clone(), max_req_in_flight as usize, max_req_per_sec));
        tidb_log::info(
            "start import engine",
            &[
                tidb_log::Field::string("engine", &e.id()),
                tidb_log::Field::new("region ranges", tidb_log::Value::I64(split_keys.len() as i64 - 1)),
                tidb_log::Field::new("count", tidb_log::Value::I64(lf_length)),
                tidb_log::Field::new("size", tidb_log::Value::I64(lf_total_size)),
                tidb_log::Field::new("maxReqInFlight", tidb_log::Value::I64(max_req_in_flight)),
                tidb_log::Field::new("maxReqPerSec", tidb_log::Value::F64(max_req_per_sec)),
            ],
        );
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/ReadyForImportEngine",
            &mut (),
        );
        let result = self.do_import(ctx, e, &split_keys, region_split_size, region_split_keys);
        stop_switch.cancel();
        if let Some(switching) = switching {
            let _ = switching.join();
        }
        result?;
        let (imported_size, imported_length) = e.imported_statistics();
        verify_imported_statistics(e, imported_length)?;
        tidb_log::info(
            "import engine success",
            &[
                tidb_log::Field::string("engine", &e.id()),
                tidb_log::Field::new("size", tidb_log::Value::I64(lf_total_size)),
                tidb_log::Field::new("kvs", tidb_log::Value::I64(lf_length)),
                tidb_log::Field::new("importedSize", tidb_log::Value::I64(imported_size)),
                tidb_log::Field::new("importedCount", tidb_log::Value::I64(imported_length)),
            ],
        );
        Ok(())
    }

    /// Go `Ingestor.prepareAndSendJob`: splits and scatters the regions at
    /// `split_keys` when the engine needs more than one, then sends the region
    /// jobs of all the engine's data to `jobs`.
    #[allow(clippy::too_many_arguments)]
    fn prepare_and_send_job(
        &self,
        ctx: &Context,
        engine: &mut dyn tidb_ingestor_engineapi::Engine,
        split_keys: &[Vec<u8>],
        region_split_size: u64,
        region_split_keys: usize,
        jobs: Sender<RegionJob>,
        job_wg: &JobTracker,
    ) -> Result<()> {
        let (lf_total_size, lf_length) = engine.kv_statistics();
        let split_ranges_batch = crate::rate_limiter_param::get_max_batch_split_ranges() as usize;
        let max_ranges_per_sec = crate::rate_limiter_param::get_max_split_range_per_sec();
        tidb_log::info(
            "import engine ranges",
            &[
                Field::new("len(regionSplitKeys)", Value::I64(split_keys.len() as i64)),
                Field::new("splitRangesBatch", Value::I64(split_ranges_batch as i64)),
                Field::new("splitRangePerSec", Value::F64(max_ranges_per_sec)),
            ],
        );
        // if all the kv can fit in one region, skip split regions. TiDB will split one region for
        // the table when table is created.
        let need_split = split_keys.len() > 2
            || lf_total_size > region_split_size as i64
            || lf_length > region_split_keys as i64
            || tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/forceSplitRegion")
                .is_some();
        if need_split {
            let task = tidb_lightning_log::wrap_logutil(tidb_logutil::bg_logger())
                .with(&[Field::string("uuid", engine.id())])
                .begin(tidb_log::Level::Info, "split and scatter ranges");
            let split = self.split_and_scatter_with_retry(ctx, &engine.id(), split_keys, split_ranges_batch, max_ranges_per_sec)?;
            task.end(tidb_log::Level::Error, split.as_ref().err().map(|error| error as _), &[]);
            split?;
        }
        self.generate_and_send_job(ctx, engine, region_split_size, region_split_keys as u64, jobs, job_wg)
    }

    /// The retry loop of Go `prepareAndSendJob`: the outcome of the split, or
    /// an error when `ctx` ended between two attempts.
    fn split_and_scatter_with_retry(
        &self,
        ctx: &Context,
        engine_id: &str,
        split_keys: &[Vec<u8>],
        batch_count: usize,
        max_per_sec: f64,
    ) -> Result<Result<()>> {
        let mut back_off_time = std::time::Duration::from_secs(10);
        let max_backoff_time = std::time::Duration::from_secs(120);
        let mut result = Ok(());
        for retry in 0..MAX_RETRY_TIMES {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipSplitAndScatter").is_some() {
                break;
            }
            result = self.split_and_scatter_region_in_batches(ctx, split_keys, batch_count, max_per_sec);
            let Some(error) = result.as_ref().err() else { break };
            if tidb_lightning_log::is_context_canceled_error(Some(error)) {
                break;
            }
            tidb_log::warn(
                "split and scatter failed in retry",
                &[Field::string("engine ID", engine_id), short_error(error), Field::new("retry", Value::I64(retry as i64))],
            );
            if ctx.sleep(back_off_time) {
                return Err(ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled).into());
            }
            back_off_time = (back_off_time * 2).min(max_backoff_time);
        }
        Ok(result)
    }

    /// Go `Ingestor.generateAndSendJob`: scans the regions of every batch of
    /// data the engine loads and sends their jobs to `jobs`.
    fn generate_and_send_job(
        &self,
        ctx: &Context,
        engine: &mut dyn tidb_ingestor_engineapi::Engine,
        region_split_size: u64,
        region_split_keys: u64,
        jobs: Sender<RegionJob>,
        job_wg: &JobTracker,
    ) -> Result<()> {
        let (error_group, eg_ctx) = ErrorGroupWithRecover::with_ctx(ctx, recovered_error);
        let (group, eg_ctx) = (&error_group, &eg_ctx);
        let (data_and_range_sender, data_and_ranges) = bounded(0);
        // currently external engine will generate a large IngestData, se we lower the
        // concurrency to pass backpressure to the LoadIngestData goroutine to avoid OOM
        let conn = if is_external(engine) { 1 } else { self.cfg.worker_concurrency.get() };
        tidb_goruntime::thread::scope(|scope| {
            for _ in 0..conn {
                let (data_and_ranges, jobs) = (data_and_ranges.clone(), jobs.clone());
                scope.spawn(move || {
                    group.run(|| self.generate_jobs(eg_ctx, &data_and_ranges, region_split_size, region_split_keys, &jobs, job_wg));
                });
            }
            scope.spawn(move || {
                // Closed after the group knows a failure, so the generators
                // see it before the end of the data.
                let sender = data_and_range_sender;
                group.run(|| {
                    engine
                        .load_ingest_data(eg_ctx, &mut |batch| {
                            tidb_goruntime::select! {
                                recv(eg_ctx.done()) -> _ => {
                                    Err(Box::new(eg_ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled)) as _)
                                },
                                send(sender, batch) -> _ => Ok(()),
                            }
                        })
                        .map_err(crate::region_job::engine_error)
                });
            });
        });
        error_group.wait()
    }

    /// One job generator of Go `generateAndSendJob`.
    fn generate_jobs(
        &self,
        ctx: &Context,
        data_and_ranges: &Receiver<tidb_ingestor_engineapi::DataAndRanges>,
        region_split_size: u64,
        region_split_keys: u64,
        jobs: &Sender<RegionJob>,
        job_wg: &JobTracker,
    ) -> Result<()> {
        loop {
            let batch = tidb_goruntime::select! {
                recv(ctx.done()) -> _ => return Ok(()),
                recv(data_and_ranges) -> batch => batch,
            };
            let Ok(batch) = batch else { return Ok(()) };
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeGenerateJob", |_| {});
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/sendDummyJob").is_some() {
                // this is used to trigger worker failure, used together
                // with WriteToTiKVNotEnoughDiskSpace
                let dummy = RegionJob::new(RegionInfo::default(), None, Range::default(), 0, 0, None);
                send_region_jobs(ctx, job_wg, vec![dummy], jobs);
                tidb_goruntime::proc::sleep(std::time::Duration::from_secs(5));
            }
            match self.generate_job_for_range(ctx, &batch.data, &batch.sorted_ranges, region_split_size, region_split_keys) {
                Ok(new_jobs) => {
                    if !send_region_jobs(ctx, job_wg, new_jobs, jobs) {
                        // if the context is canceled, it means worker has error.
                        return Ok(());
                    }
                }
                Err(error) if tidb_lightning_log::is_context_canceled_error(Some(&error)) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    }

    /// Go `Ingestor.generateJobForRange`: scans the regions the data of
    /// `sorted_job_ranges` is in, and makes a job of every part of a range in
    /// one region.
    pub(crate) fn generate_job_for_range(
        &self,
        ctx: &Context,
        data: &Arc<dyn tidb_ingestor_engineapi::IngestData>,
        sorted_job_ranges: &[Range],
        region_split_size: u64,
        region_split_keys: u64,
    ) -> Result<Vec<RegionJob>> {
        let start_of_all_ranges = &sorted_job_ranges[0].start;
        let end_of_all_ranges = &sorted_job_ranges[sorted_job_ranges.len() - 1].end;
        let pairs =
            data.get_first_and_last_key(start_of_all_ranges, end_of_all_ranges).map_err(crate::region_job::engine_error)?;
        let Some((start_key, pair_end)) = pairs else {
            let external = (&**data as &dyn std::any::Any).is::<tidb_ingestor_globalsort::MemoryIngestData>();
            let log = if external { tidb_log::warn } else { tidb_log::info };
            log(
                "There is no pairs in range",
                &[
                    logutil::key("startOfAllRanges", start_of_all_ranges),
                    logutil::key("endOfAllRanges", end_of_all_ranges),
                ],
            );
            return Ok(Vec::new());
        };
        let end_key = next_key(&pair_end);
        let scan: &dyn tidb_br::restore::split::ScanRegions = &*self.importer;
        let regions = tidb_br::restore::split::paginate_scan_region(ctx, scan, &start_key, &end_key, SCAN_REGION_LIMIT)
            .map_err(|error| {
                let error = Error::Source(error);
                tidb_log::error(
                    "scan region failed",
                    &[short_error(&error), logutil::key("startKey", &start_key), logutil::key("endKey", &end_key)],
                );
                error
            })?;
        let jobs = crate::region_job::new_region_jobs(
            &regions,
            Some(data),
            sorted_job_ranges,
            region_split_size,
            region_split_keys,
            self.metrics.as_ref(),
        );
        let hex_field = |name, key: &[u8]| Field::string(name, hex::encode(key));
        tidb_log::info(
            "generate region jobs",
            &[
                Field::new("len(jobs)", Value::I64(jobs.len() as i64)),
                hex_field("startOfAllRanges", start_of_all_ranges),
                hex_field("endOfAllRanges", end_of_all_ranges),
                hex_field("startKeyOfFirstRegion", &regions[0].region.start_key),
                hex_field("endKeyOfLastRegion", &regions[regions.len() - 1].region.end_key),
            ],
        );
        Ok(jobs)
    }

    /// Go `Ingestor.newRegionJobWorker` for a block-storage engine.
    fn new_region_job_worker(
        self: &Arc<Self>,
        ctx: &Context,
        after_run_job_fn: Option<Arc<dyn Fn(&[tidb_proto::metapb::Peer]) + Send + Sync>>,
    ) -> RegionJobBaseWorker {
        let ingestor = || Arc::clone(self);
        let (writer, ingester, checker, generator) = (ingestor(), ingestor(), ingestor(), ingestor());
        RegionJobBaseWorker {
            ctx: ctx.clone(),
            write_fn: Arc::new(move |ctx, job| writer.do_write(ctx, job)),
            ingest_fn: Arc::new(move |ctx, job| ingester.ingest(ctx, job)),
            pre_run_job_fn: Arc::new(move |ctx, job| {
                crate::job_worker::pre_run_job(&*checker.importer, checker.check_tikv_space, ctx, job)
            }),
            after_run_job_fn,
            regenerate_jobs_fn: Arc::new(move |ctx, job| {
                generator.generate_job_for_range(
                    ctx,
                    job.ingest_data.as_ref().expect("a region job has its ingest data"),
                    std::slice::from_ref(&job.key_range),
                    job.region_split_size,
                    job.region_split_keys,
                )
            }),
        }
    }

    /// Go `getRegionJobWorkerPool`: the pool whose workers take jobs from
    /// `source` and give them to `results`.
    fn get_region_job_worker_pool(
        self: &Arc<Self>,
        worker_ctx: &Context,
        balancer: Option<&Arc<StoreBalancer>>,
        source: Channel<RegionJob>,
        results: Channel<RegionJob>,
    ) -> Arc<WorkerPool<RegionJob, RegionJob, Error>> {
        let after_execute_job = balancer.map(|balancer| {
            let balancer = Arc::clone(balancer);
            Arc::new(move |peers: &[tidb_proto::metapb::Peer]| balancer.release_store_load(peers)) as Arc<_>
        });
        tidb_metrics::globalsort::GLOBAL_SORT_INGEST_WORKER_CNT.with_label_values(&["execute job"]).set(0.0);
        let worker = self.new_region_job_worker(worker_ctx, after_execute_job);
        let pool = WorkerPool::new(
            "regionJobWorkerPool".to_owned(),
            tidb_resourcemanager_util::Component::DistTask,
            self.cfg.worker_concurrency.get() as isize,
            move || Some(Box::new(worker.clone()) as _),
            Vec::new(),
        );
        pool.set_result_sender(results);
        pool.set_task_receiver(source);
        pool
    }

    /// Go `Ingestor.doImport`: writes and ingests all the engine's data.
    ///
    /// ```text
    ///  ┌─────────────────┐                   ┌─────────────┐   ┌────────────┐
    ///  │prepareAndSendJob├───jobToWorkerCh──→│storeBalancer├──→│ workerpool │
    ///  └─────────────────┘         ↑         └─────────────┘   └─────┬──────┘
    ///                              │            (optional)           ↓
    ///                              │                          jobFromWorkerCh
    ///                              │                                 │
    ///                              │                                 ↓
    ///                     ┌────────┴─────────┐                ┌──────┴────────┐
    ///                     │ regionJobRetryer │←───────────────┤  dispatcher   │──→done
    ///                     └──────────────────┘                └───────────────┘
    /// ```
    ///
    /// Every job holds a reference of `job_wg` until it is done, so that waits
    /// for all of them. In the happy path `prepare_and_send_job` ends first;
    /// when all jobs are done the worker pool is closed, and one by one each
    /// component sees its input closed and ends. An error of any component
    /// ends the group's context, which ends the others.
    pub(crate) fn do_import(
        self: &Arc<Self>,
        ctx: &Context,
        engine: &mut dyn tidb_ingestor_engineapi::Engine,
        split_keys: &[Vec<u8>],
        region_split_size: u64,
        region_split_keys: usize,
    ) -> Result<()> {
        let (group, worker_ctx) = ErrorGroupWithRecover::with_ctx(ctx, recovered_error);
        // Unbuffered, so jobs will not be owned by the channels.
        let (job_to_worker, worker_jobs) = bounded(0);
        let job_from_worker = Channel::bounded(0);
        let job_wg = JobTracker::default();
        // storeBalancer does not have backpressure, it should not be used with external
        // engine to avoid OOM.
        let balancer = (engine as &dyn std::any::Any).is::<LocalEngine>().then(|| Arc::new(StoreBalancer::default()));
        let source = if balancer.is_some() {
            Channel::bounded(0)
        } else {
            Channel::from_parts(job_to_worker.clone(), worker_jobs.clone())
        };
        let retryer = RegionJobRetryer::new(&worker_ctx, job_to_worker.clone());
        let dispatcher = Dispatcher::new(&worker_ctx, job_from_worker.receiver(), &retryer);
        // Workers must use the pool's context so an error cancels their
        // in-flight work before the release waits for them to exit.
        let wctx = tidb_resourcemanager_pool_workerpool::Context::with_parent_receiver(worker_ctx.done());
        let (job_ctx, cancel_jobs) = Context::with_cancel(&worker_ctx);
        let pool = self.get_region_job_worker_pool(&job_ctx, balancer.as_ref(), source.clone(), job_from_worker);
        if let Some(external) = (engine as &dyn std::any::Any).downcast_ref::<tidb_ingestor_globalsort::Engine>() {
            external.resource().set_worker_pool(Arc::clone(&pool) as _);
        }
        pool.start(Arc::clone(&wctx));

        tidb_goruntime::thread::scope(|scope| {
            if let Some(balancer) = &balancer {
                let output = source.sender().expect("the balancer's output is open");
                let (group, worker_ctx) = (&group, &worker_ctx);
                scope.spawn(move || group.run(|| balancer.run(worker_ctx, worker_jobs, output)));
            }
            scope.spawn(|| {
                group.run(|| {
                    retryer.run();
                    // the worker pool and the job generation report only business
                    // errors, and the dispatcher doesn't always notify the parent's.
                    ctx.err().map_or(Ok(()), |error| Err(error.into()))
                });
            });
            scope.spawn(|| group.run(|| dispatcher.run()));
            scope.spawn(|| {
                group.run(|| {
                    tidb_goruntime::select! {
                        recv(wctx.cancelled()) -> _ => {},
                        recv(worker_ctx.done()) -> _ => {},
                    }
                    cancel_jobs.cancel();
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeReleaseRegionJobWorkerPool",
                        &mut (),
                    );
                    pool.release();
                    let operator_err = wctx.operator_error();
                    if operator_err.is_none() && worker_ctx.err().is_none() {
                        dispatcher.mark_all_jobs_succeeded();
                    }
                    operator_err.map_or(Ok(()), Err)
                });
            });
            group.run(|| {
                self.prepare_and_send_job(
                    &worker_ctx,
                    engine,
                    split_keys,
                    region_split_size,
                    region_split_keys,
                    job_to_worker,
                    &job_wg,
                )?;
                job_wg.wait(&worker_ctx);
                if let Some(balancer) = balancer.as_ref().filter(|_| worker_ctx.err().is_none() && wctx.operator_error().is_none()) {
                    tidb_intest::assert_with_message(balancer.no_load(), "every store's load is released");
                }
                wctx.cancel();
                wctx.operator_error().map_or(Ok(()), Err)
            });
        });
        let result = group.wait();
        if let Some(error) = result.as_ref().err().filter(|error| !tidb_lightning_log::is_context_canceled_error(Some(*error))) {
            tidb_log::error("do import meets error", &[tidb_logutil::zap_error(error)]);
        }
        result
    }

    /// Go `Backend.forceTableSplitRange`: asks every TiKV to force-partition
    /// compactions at the table's range, refreshed every TTL/5, removed when
    /// the returned handle drops.
    fn force_table_split_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        stores: &[tidb_proto::metapb::Store],
    ) -> ForceTableSplitRange<'_> {
        const TTL_SECOND: u64 = 3600; // default 1 hour
        let range = sst::Range { start: start_key.to_vec(), end: end_key.to_vec() };
        let store_ids: Vec<(u64, String)> = stores
            .iter()
            .filter(|store| {
                !store.status_address.is_empty()
                    && !tidb_util_engine::is_tiflash(store)
            })
            .map(|store| (store.id, store.status_address.clone()))
            .collect();
        let add = sst::AddPartitionRangeRequest { range: Some(range.clone()), ttl_seconds: TTL_SECOND };
        let add_table_split_range = {
            let (importer, store_ids, add) = (self.importer.clone(), store_ids.clone(), add.clone());
            move || {
                call_on_stores(&store_ids, "call AddForcePartitionRange", |id| {
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/AddPartitionRangeForTable",
                        &mut (),
                    );
                    importer.add_force_partition_range(id, add.clone())
                });
            }
        };
        add_table_split_range();
        let (cancel, cancelled) = tidb_goruntime::chan::bounded::<()>(0);
        let refresher = tidb_goruntime::go::spawn_os_thread(move || loop {
            tidb_goruntime::select! {
                recv(cancelled) -> _ => return,
                recv(tidb_goruntime::chan::after(std::time::Duration::from_secs(TTL_SECOND) / 5)) -> _ => add_table_split_range(),
            }
        });
        ForceTableSplitRange {
            ingestor: self,
            store_ids,
            remove: sst::RemovePartitionRangeRequest { range: Some(range) },
            cancel: Some(cancel),
            refresher: Some(refresher),
        }
    }
    /// Go `Backend.UpdateWriteSpeedLimit`.
    pub fn update_write_speed_limit(&self, limit: i64) {
        self.write_limiter.update_limit(limit);
    }
    /// Go `Backend.GetWriteSpeedLimit`.
    pub fn get_write_speed_limit(&self) -> i64 {
        self.write_limiter.limit()
    }
    /// Go `Backend.splitAndScatterRegionInBatches`.
    pub fn split_and_scatter_region_in_batches(
        &self,
        ctx: &Context,
        keys: &[Vec<u8>],
        batch_count: usize,
        max_per_sec: f64,
    ) -> Result<()> {
        crate::localhelper::split_and_scatter_region_in_batches(
            ctx,
            self.importer.as_ref(),
            keys,
            batch_count,
            max_per_sec,
        )
    }

    /// Go `DupeController.CollectRemoteDuplicateRows` with `ErrorOnDup`:
    /// looks for conflicting versions of the index's keys (of every key when
    /// `index_id` is 0) that were committed since `min_commit_ts`.
    ///
    /// # Errors
    /// [`Error::Duplicate`] for a conflict, or a failed check.
    pub fn collect_remote_duplicate_rows(
        &self,
        ctx: &Context,
        table: &tidb_model::TableInfo,
        index_id: i64,
        min_commit_ts: u64,
    ) -> Result<()> {
        let task = tidb_lightning_log::begin_logutil_task(
            tidb_logutil::bg_logger().with_fields(&[Field::string("table", table.name.lowercase())]),
            "[detect-dupe] collect remote duplicate keys",
        );
        let detector = crate::duplicate::DupeDetector { table, index_id, codec: self.get_tikv_codec() };
        let result = detector.build_dup_tasks().and_then(|tasks| {
            crate::duplicate::collect_duplicate_rows_from_tikv(
                ctx,
                self.importer.as_ref(),
                &self.cfg,
                tasks,
                min_commit_ts,
            )
        });
        task.end(
            tidb_log::Level::Error,
            result.as_ref().err().map(|error| error as &(dyn std::error::Error + 'static)),
            &[],
        );
        result
    }
}
/// Go's local `Engine` as `engineapi.Engine`, with the region split size and
/// key count `ImportEngine` sets on it (`localEngine.regionSplitSize`,
/// `regionSplitKeyCnt`). Its ingest data is the engine itself.
pub(crate) struct LocalEngine {
    id: String,
    engine: Arc<Engine>,
    region_split_size: u64,
    region_split_keys: usize,
    /// Go `TotalSize` and `Length`, read from the closed engine's sorted
    /// runs once, so a read failure fails the import instead of reading as
    /// an empty engine.
    kv_statistics: (i64, i64),
}

impl LocalEngine {
    /// The engine under its UUID, with `ImportEngine`'s region split size
    /// and key count.
    pub(crate) fn new(engine: Arc<Engine>, region_split_size: u64, region_split_keys: usize) -> Result<Self> {
        let id = engine.path().file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_default();
        let (size, count) = engine.kv_statistics()?;
        Ok(Self { id, engine, region_split_size, region_split_keys, kv_statistics: (size as i64, count as i64) })
    }
}

fn engine_api_error(error: Error) -> tidb_ingestor_engineapi::Error {
    Box::new(error)
}

impl tidb_ingestor_engineapi::Engine for LocalEngine {
    fn id(&self) -> String {
        self.id.clone()
    }

    /// Go `Engine.LoadIngestData`: one range of the engine per batch.
    fn load_ingest_data(
        &mut self,
        ctx: &Context,
        out: &mut dyn FnMut(tidb_ingestor_engineapi::DataAndRanges) -> std::result::Result<(), tidb_ingestor_engineapi::Error>,
    ) -> std::result::Result<(), tidb_ingestor_engineapi::Error> {
        let data: Arc<dyn tidb_ingestor_engineapi::IngestData> = self.engine.clone();
        self.engine
            .load_ingest_data(ctx, |(start, end)| {
                out(tidb_ingestor_engineapi::DataAndRanges {
                    data: Arc::clone(&data),
                    sorted_ranges: vec![tidb_ingestor_engineapi::Range { start, end }],
                })
                .map_err(crate::region_job::engine_error)
            })
            .map_err(engine_api_error)
    }

    fn kv_statistics(&self) -> (i64, i64) {
        self.kv_statistics
    }

    fn imported_statistics(&self) -> (i64, i64) {
        let (size, count) = self.engine.imported_statistics();
        (size as i64, count as i64)
    }

    fn conflict_info(&self) -> tidb_ingestor_engineapi::ConflictInfo {
        tidb_ingestor_engineapi::ConflictInfo::default()
    }

    fn get_key_range(&self) -> std::result::Result<(Vec<u8>, Vec<u8>), tidb_ingestor_engineapi::Error> {
        Ok(self.engine.get_key_range().map_err(engine_api_error)?.unwrap_or_default())
    }

    fn get_region_split_keys(&self) -> std::result::Result<Vec<Vec<u8>>, tidb_ingestor_engineapi::Error> {
        self.engine
            .get_region_split_keys(self.region_split_size, self.region_split_keys as u64)
            .map_err(engine_api_error)
    }

    fn close(&mut self) -> std::result::Result<(), tidb_ingestor_engineapi::Error> {
        Ok(())
    }
}

/// Go `getRegionSplitKeys`: the engine's start and end keys when it fits in
/// one region, its region split keys otherwise.
fn get_region_split_keys(
    engine: &dyn tidb_ingestor_engineapi::Engine,
    size_limit: u64,
    keys_limit: usize,
) -> Result<Vec<Vec<u8>>> {
    let (start_key, end_key) = engine.get_key_range().map_err(crate::region_job::engine_error)?;
    if start_key.is_empty() {
        return Err(Error::Other("could not find first pair".into()));
    }
    let (engine_file_total_size, engine_file_length) = engine.kv_statistics();
    if engine_file_total_size <= size_limit as i64 && engine_file_length <= keys_limit as i64 {
        return Ok(vec![start_key, end_key]);
    }
    let keys = engine.get_region_split_keys().map_err(crate::region_job::engine_error);
    tidb_log::info(
        "split engine key ranges",
        &[
            tidb_log::Field::string("engine", &engine.id()),
            tidb_log::Field::new("totalSize", tidb_log::Value::I64(engine_file_total_size)),
            tidb_log::Field::new("totalCount", tidb_log::Value::I64(engine_file_length)),
            tidb_log::Field::new("len(keys)", tidb_log::Value::I64(keys.as_ref().map_or(0, |keys| keys.len() as i64))),
        ],
    );
    keys
}

/// Go `verifyImportedStatistics`: an external engine must have imported
/// every pair it loaded.
fn verify_imported_statistics(engine: &dyn tidb_ingestor_engineapi::Engine, imported_kv_count: i64) -> Result<()> {
    let any: &dyn std::any::Any = engine;
    if let Some(ext_engine) = any.downcast_ref::<tidb_ingestor_globalsort::Engine>() {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipOnDuplicateKeyCheck").is_some() {
            return Ok(());
        }
        // Verify the imported statistics after import.
        // For external engine, use the total number of KVs loaded in LoadIngestData
        // (i.e., len(e.memKVsAndBuffers.kvs) across all batches) as the expected count.
        let expected_kv_count = ext_engine.get_total_loaded_kvs_count();
        if imported_kv_count != expected_kv_count {
            return Err(Error::Other(format!(
                "imported length mismatch, expected {expected_kv_count}, got {imported_kv_count}"
            )));
        }
    }
    Ok(())
}

impl crate::disk_quota::DiskUsage for Backend {
    /// Go `Backend.EngineFileSizes`.
    fn engine_file_sizes(&self) -> Vec<crate::disk_quota::EngineFileSize> {
        self.engine_mgr.engine_file_sizes()
    }
}

/// Go `nextKey`: integer row handles advance to the next row; other keys
/// append zero. Empty is infinity and remains empty.
pub fn next_key(key: &[u8]) -> Vec<u8> {
    if key.is_empty() {
        return Vec::new();
    }
    if key.len() == 19 && key[0] == b't' && &key[9..11] == b"_r" {
        let handle = u64::from_be_bytes(key[11..19].try_into().unwrap());
        if handle == u64::MAX {
            let table = u64::from_be_bytes(key[1..9].try_into().unwrap());
            let mut next = vec![b't'];
            next.extend_from_slice(&table.wrapping_add(1).to_be_bytes());
            return next;
        }
        let mut next = key[..11].to_vec();
        next.extend_from_slice(&(handle + 1).to_be_bytes());
        return next;
    }
    let mut next = key.to_vec();
    next.push(0);
    next
}
/// Go `splitRangeBySizeProps`.
pub fn split_range_by_size_props(
    full_range: (Vec<u8>, Vec<u8>),
    props: &crate::engine::SizeProperties,
    size_limit: u64,
    keys_limit: u64,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let (mut key, end) = full_range;
    let (mut size, mut keys) = (0, 0);
    let mut ranges: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for prop in props.index_handles.values() {
        if prop.key <= key {
            continue;
        }
        if prop.key > end {
            break;
        }
        size += prop.size;
        keys += prop.keys;
        if size >= size_limit || keys >= keys_limit {
            ranges.push((key, prop.key.clone()));
            key = prop.key.clone();
            size = 0;
            keys = 0;
        }
    }
    if key < end {
        if !ranges.is_empty() && keys == 0 {
            ranges.last_mut().unwrap().1 = end;
        } else {
            ranges.push((key, end));
        }
    }
    ranges
}
#[cfg(test)]
mod key_tests {
    use super::*;
    /// Go `TestNextKey`.
    #[test]
    fn test_next_key() {
        assert!(next_key(&[]).is_empty());
        for key in [vec![0], vec![255], vec![1, 255], b"abc".to_vec()] {
            let mut expected = key.clone();
            expected.push(0);
            assert_eq!(next_key(&key), expected);
        }
        assert!(next_key(&[1, 255]) < vec![2]);
        assert!(next_key(&[1, 255]) < vec![1, 255, 0, 1, 2]);
        /// Go `TestNextKey row-key fixture`.
        fn row(table: i64, handle: i64) -> Vec<u8> {
            let mut key = vec![b't'];
            key.extend_from_slice(&((table as u64) ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r");
            key.extend_from_slice(&((handle as u64) ^ (1 << 63)).to_be_bytes());
            key
        }
        for handle in [i64::MIN, 1, 255, i32::MAX as i64 - 1] {
            assert_eq!(next_key(&row(1, handle)), row(1, handle + 1));
        }
        assert_eq!(next_key(&row(1, i64::MAX)), row(2, 0)[..9]);
        // Go's common-handle case must append zero even when a second call
        // produces the integer-handle length; the original prefix stays valid.
        let mut common = row(1, 0)[..11].to_vec();
        common.extend_from_slice(b"1234567");
        let once = next_key(&common);
        assert_eq!(&once[..common.len()], &common);
        let _ = next_key(&once);
    }
}

/// Go `Ingestor.tikvSideCheckFreeSpace`: whether every store checks its free
/// space itself, as TiKV does since 8.0.0 (`tikvSideFreeSpaceCheck`).
fn tikv_side_check_free_space(importer: &dyn ImportClient) -> bool {
    // Go `ForTiKVVersions`: the stores that are up or offline.
    let checked = importer.stores_info().and_then(|stores| {
        for store in stores.iter().filter(|store| store.store.state <= 1) {
            check_store_version(&store.store.address, &store.store.version)?;
        }
        Ok(())
    });
    match checked {
        Ok(()) => {
            tidb_log::info("TiKV server side free space check is enabled, so lightning will turn it off", &[]);
            true
        }
        Err(error) => {
            tidb_log::info("", &[tidb_log::Field::string("error", &error.to_string())]);
            false
        }
    }
}

/// Go `tikvSideCheckFreeSpace`'s action on one store, under `ForTiKVVersions`:
/// a store older than `tikvSideFreeSpaceCheck` (8.0.0) is refused.
fn check_store_version(address: &str, version: &str) -> Result<()> {
    let component = format!("TiKV (at {address})");
    let version = tidb_go_semver::new_version(version.strip_prefix('v').unwrap_or(version))
        .map_err(|error| Error::Other(format!("{component}: {error}")))?;
    if version.less_than(&tidb_go_semver::new("8.0.0")) {
        return Err(Error::Other(format!(
            "{component} has version {version}, it does not support server side free space check"
        )));
    }
    Ok(())
}

/// Go `checkDiskAvail`; unknown heartbeat sizes are best-effort skips.
pub fn check_disk_avail(store: &tikv_client::pd_http::StoreInfo) -> Result<()> {
    let parse = |message: &str, name: &'static str, text: &str| {
        tidb_config_configtypes::ram_in_bytes(text)
            .inspect_err(|error| {
                tidb_log::warn(message, &[Field::string(name, text), tidb_logutil::zap_error(error)]);
            })
            .ok()
    };
    // PD will return a zero value StoreInfo if heartbeat is not received after
    // startup, skip temporarily.
    let Some(capacity) = parse("failed to parse capacity", "capacity", &store.status.capacity).filter(|n| *n > 0) else {
        return Ok(());
    };
    let Some(available) = parse("failed to parse available", "available", &store.status.available) else {
        return Ok(());
    };
    if available.saturating_mul(100) / capacity < 10 {
        let kind = if tidb_util_engine::is_tiflash_http_resp(&store.store) {
            "TiFlash"
        } else {
            "TiKV"
        };
        return Err(Error::Ingest(tidb_ingestor_errdef::ERR_KV_DISK_FULL.gen_with_stack(format!("the remaining storage capacity of {kind}({}) is less than 10%; please increase the storage capacity of {kind} and try again",store.store.address))));
    }
    Ok(())
}
/// Go `GetRegionSplitSizeKeys`: TiKV's region split size and keys, from the
/// first store that answers.
///
/// # Errors
/// The stores could not be listed, or none answered.
pub fn get_region_split_size_keys(ctx: &Context, cli: &dyn ImportClient) -> Result<(i64, i64)> {
    for store in cli.get_all_stores(ctx)? {
        if store.status_address.is_empty() || tidb_util_engine::is_tiflash(&store) {
            continue;
        }
        let (mut address, mut status_address) = (store.address, store.status_address);
        tidb_infoschema::resolve_loop_back_addr(&mut address, &mut status_address);
        match cli.split_conf_from_store(ctx, &status_address) {
            Ok(conf) => return Ok(conf),
            Err(error) => tidb_log::warn(
                "get region split size and keys failed",
                &[tidb_log::Field::string("error", &error.to_string()), tidb_log::Field::string("store", &status_address)],
            ),
        }
    }
    Err(Error::Other("get region split size and keys failed".into()))
}
/// Go `checkTiFlashVersion`, checking only tables with data files. Metadata
/// and replica rows are supplied by targetInfoGetter's SQL boundary.
pub fn check_ti_flash_version(
    version: (u64, u64, u64),
    tables: &[(String, String, bool)],
    replicas: &[(String, String)],
) -> Result<()> {
    if version >= (4, 0, 5) {
        return Ok(());
    }
    let conflicts: Vec<_> = tables
        .iter()
        .filter(|(db, table, has_data)| {
            *has_data && replicas.contains(&(db.clone(), table.clone()))
        })
        .map(|(db, table, _)| tidb_lightning_common::unique_table(db, table))
        .collect();
    if !conflicts.is_empty() {
        return Err(Error::Other(format!(
            "lightning local backend doesn't support TiFlash in this TiDB version. conflict tables: [{}]. Please either upgrade TiDB to version >= 4.0.5 or add TiFlash replica after load data.",
            conflicts.join(", ")
        )));
    }
    Ok(())
}
#[cfg(test)]
mod check_tests {
    use super::*;
    /// Go `TestCheckDiskAvail`, all four heartbeat/store cases.
    #[test]
    fn test_check_disk_avail() {
        use tikv_client::pd_http::{MetaStore, StoreInfo, StoreLabel, StoreStatus};
        let mut store = StoreInfo {
            status: StoreStatus {
                capacity: "100 GB".into(),
                available: "50 GB".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        check_disk_avail(&store).unwrap();
        check_disk_avail(&StoreInfo::default()).unwrap();
        store.status.available = "5 GB".into();
        store.store.address = "127.0.0.1:20160".into();
        let err = check_disk_avail(&store).unwrap_err();
        assert!(tidb_ingestor_errdef::ERR_KV_DISK_FULL.equal(Some(&err)));
        assert!(err.to_string().contains("TiKV(127.0.0.1:20160)"));
        store.store = MetaStore {
            address: "127.0.0.1:3930".into(),
            labels: vec![StoreLabel {
                key: "engine".into(),
                value: "tiflash".into(),
            }],
            ..Default::default()
        };
        let err = check_disk_avail(&store).unwrap_err();
        assert!(tidb_ingestor_errdef::ERR_KV_DISK_FULL.equal(Some(&err)));
        assert!(err.to_string().contains("TiFlash(127.0.0.1:3930)"));
    }
    /// Go `tikvSideFreeSpaceCheck` (8.0.0): the versions of the stores that
    /// check their own free space.
    #[test]
    fn stores_since_8_check_their_own_space() {
        for (version, own) in [
            ("8.0.0", true),
            ("v8.5.1", true),
            ("9.0.0-beta.1", true),
            ("8.0.0-alpha", false),
            ("7.5.3", false),
            ("", false),
            ("8.0", false),
        ] {
            assert_eq!(check_store_version("s", version).is_ok(), own, "{version:?}");
        }
        for (version, text) in [
            ("v7.5.3", "TiKV (at s) has version 7.5.3, it does not support server side free space check"),
            ("8.0", "TiKV (at s): 8.0 is not in dotted-tri format"),
        ] {
            assert_eq!(check_store_version("s", version).unwrap_err().to_string(), text);
        }
    }
    /// Go `TestCheckRequirementsTiFlash`.
    #[test]
    fn test_check_requirements_ti_flash() {
        let tables: Vec<_> = [
            ("test", "t1"),
            ("test", "tbl"),
            ("test1", "t"),
            ("test1", "tbl"),
        ]
        .map(|(db, t)| (db.into(), t.into(), true))
        .into();
        let replicas: Vec<_> = [("db", "tbl"), ("test", "t1"), ("test1", "tbl")]
            .map(|(db, t)| (db.into(), t.into()))
            .into();
        assert_eq!(
            check_ti_flash_version((4, 0, 2), &tables, &replicas)
                .unwrap_err()
                .to_string(),
            "lightning local backend doesn't support TiFlash in this TiDB version. conflict tables: [`test`.`t1`, `test1`.`tbl`]. Please either upgrade TiDB to version >= 4.0.5 or add TiFlash replica after load data."
        );
        check_ti_flash_version((4, 0, 5), &tables, &replicas).unwrap();
    }
}

/// Go `checkMultiIngestSupport`: only online TiKV stores are probed. A TiFlash
/// cluster cannot hide exhausted transport retries by falling back to Ingest.
pub fn check_multi_ingest_support(
    ctx: &Context,
    stores: &[tidb_proto::metapb::Store],
    mut probe: impl FnMut(u64) -> Result<()>,
) -> Result<bool> {
    use tidb_util_engine::is_tiflash;
    let has_tiflash = stores
        .iter()
        .any(|store| store.state == 0 && is_tiflash(store));
    for store in stores
        .iter()
        .filter(|store| store.state == 0 && !is_tiflash(store))
    {
        let mut last_error = None;
        for attempt in 0..20 {
            if attempt > 0 && ctx.sleep(std::time::Duration::from_millis(100)) {
                return Err(Error::Source(Arc::new(ctx.err().unwrap())));
            }
            match probe(store.id) {
                Ok(()) => {
                    last_error = None;
                    break;
                }
                Err(error) => {
                    let mut cause: &(dyn std::error::Error + 'static) = &error;
                    while let Some(source) = cause.source() {
                        cause = source;
                    }
                    if cause
                        .downcast_ref::<tonic::Status>()
                        .is_some_and(|status| status.code() == tonic::Code::Unimplemented)
                    {
                        tidb_log::info(
                            "multi ingest not support",
                            &[Field::string("unsupported store", format!("{store:?}"))],
                        );
                        return Ok(false);
                    }
                    tidb_log::warn(
                        "check multi ingest support failed",
                        &[
                            tidb_logutil::zap_error(&error),
                            Field::string("store", &store.address),
                            Field::new("retry", tidb_log::Value::I64(attempt)),
                        ],
                    );
                    last_error = Some(error);
                }
            }
        }
        if let Some(error) = last_error {
            // Without a TiFlash store the import can do without multi-ingest.
            if has_tiflash {
                return Err(error);
            }
            tidb_log::warn("check multi failed all retry, fallback to false", &[tidb_logutil::zap_error(error)]);
            return Ok(false);
        }
    }
    tidb_log::info("multi ingest support", &[]);
    Ok(true)
}

#[cfg(test)]
mod multi_ingest_tests {
    use super::*;
    /// Go `TestMultiIngest`: all store-state, TiFlash, unsupported-RPC and retry cases.
    #[test]
    fn test_multi_ingest() {
        use tidb_proto::metapb::{Store, StoreLabel};
        let stores: Vec<_> = (0..3)
            .flat_map(|state| {
                [false, true].map(move |flash| Store {
                    id: (state * 2 + 1 + i32::from(flash)) as u64,
                    state,
                    labels: if flash {
                        vec![StoreLabel {
                            key: "engine".into(),
                            value: "tiflash".into(),
                        }]
                    } else {
                        vec![]
                    },
                    ..Default::default()
                })
            })
            .chain(std::iter::once(Store {
                id: 8,
                ..Default::default()
            }))
            .collect();
        for case in 0..12 {
            let selected: Vec<_> = stores
                .iter()
                .filter(|s| match case {
                    0..=3 => s.state == 0,
                    5 | 8 => s.labels.is_empty(),
                    9 => s.labels.is_empty() || s.state != 0,
                    _ => true,
                })
                .cloned()
                .collect();
            let mut calls = Vec::new();
            let result = check_multi_ingest_support(&Context::background(), &selected, |id| {
                calls.push(id);
                let s = selected.iter().find(|s| s.id == id).unwrap();
                let supported = match case {
                    1 | 5 => s.labels.is_empty(),
                    2 => !s.labels.is_empty(),
                    3 => s.id != 8,
                    6 => s.state == 0,
                    7 => s.state != 0,
                    _ => true,
                };
                if !supported {
                    return Err(Error::Source(Arc::new(tonic::Status::unimplemented(
                        "multi ingest not supported",
                    ))));
                }
                if (8..=10).contains(&case) || (case == 11 && calls.len() == 1) {
                    return Err(Error::Other("mock error".into()));
                }
                Ok(())
            });
            if case == 10 {
                assert_eq!(result.unwrap_err().to_string(), "mock error");
            } else {
                assert_eq!(
                    result.unwrap(),
                    ![2, 3, 7, 8, 9].contains(&case),
                    "case {case}"
                );
            }
            assert!(calls.iter().all(|id| {
                let s = selected.iter().find(|s| s.id == *id).unwrap();
                s.state == 0 && s.labels.is_empty()
            }));
        }
    }
}

/// Whether the engine is Go's external `*globalsort.Engine`.
fn is_external(engine: &dyn tidb_ingestor_engineapi::Engine) -> bool {
    (engine as &dyn std::any::Any).is::<tidb_ingestor_globalsort::Engine>()
}

/// Go `scanRegionLimit`.
const SCAN_REGION_LIMIT: usize = 128;

/// Go `maxRetryTimes`.
pub(crate) const MAX_RETRY_TIMES: u64 = 20;

/// Go `forceTableSplitRange`'s `resetter`: stops the refresh, then removes
/// the partition range from every store.
struct ForceTableSplitRange<'a> {
    ingestor: &'a Ingestor,
    store_ids: Vec<(u64, String)>,
    remove: sst::RemovePartitionRangeRequest,
    cancel: Option<tidb_goruntime::chan::Sender<()>>,
    refresher: Option<tidb_goruntime::proc::JoinHandle<()>>,
}

impl Drop for ForceTableSplitRange<'_> {
    fn drop(&mut self) {
        drop(self.cancel.take());
        if let Some(refresher) = self.refresher.take() {
            let _ = refresher.join();
        }
        call_on_stores(&self.store_ids, "call RemoveForcePartitionRange", |id| {
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/RemovePartitionRangeRequest",
                &mut (),
            );
            self.ingestor.importer.remove_force_partition_range(id, self.remove.clone())
        });
    }
}

/// The add/remove loops of Go `forceTableSplitRange`: one call per store,
/// logging which stores succeeded and the first error.
fn call_on_stores(stores: &[(u64, String)], message: &str, call: impl Fn(u64) -> Result<()> + Sync) {
    let results: Vec<(String, Result<()>)> = tidb_goruntime::thread::scope(|scope| {
        let handles: Vec<_> = stores
            .iter()
            .map(|(id, addr)| (addr.clone(), scope.spawn(|| call(*id))))
            .collect();
        handles
            .into_iter()
            .map(|(addr, handle)| (addr, handle.join().unwrap_or_else(|_| Err(Error::Other("panic".into())))))
            .collect()
    });
    let mut success_stores = Vec::new();
    let mut failed_stores = Vec::new();
    let mut first_err = None;
    for (addr, result) in results {
        match result {
            Ok(()) => success_stores.push(addr),
            Err(error) => {
                failed_stores.push(addr);
                first_err.get_or_insert(error.to_string());
            }
        }
    }
    let mut fields = vec![
        tidb_log::Field::new("success stores", tidb_log::Value::Str(format!("{success_stores:?}"))),
        tidb_log::Field::new("failed stores", tidb_log::Value::Str(format!("{failed_stores:?}"))),
    ];
    if let Some(error) = first_err {
        fields.push(tidb_log::Field::new("error", tidb_log::Value::Str(error)));
    }
    tidb_log::info(message, &fields);
}
#[cfg(test)]
mod external_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tidb_goruntime::sync::Mutex as StdMutex;
    use tidb_ingestor_engineapi::OnDuplicateKey;
    use tidb_proto::{import_sstpb as sst, metapb};

    /// A write's region and pairs.
    type Write = (u64, Vec<(String, String)>);

    /// Two regions split at `key-00060`; records each write's region and
    /// pairs.
    #[derive(Default)]
    struct TwoRegions {
        writes: StdMutex<Vec<Write>>,
        stores: Vec<metapb::Store>,
        asked: StdMutex<Vec<String>>,
        /// The bounds of each region scan.
        scans: StdMutex<Vec<(Vec<u8>, Vec<u8>)>>,
        /// How long a write takes at least.
        write_time: std::time::Duration,
        /// Writes wait while it is set.
        hold: AtomicBool,
        /// The writes running now, and the most there were at once.
        running: AtomicUsize,
        most_running: AtomicUsize,
        /// The region and range of each duplicate detection.
        detects: StdMutex<Vec<(u64, Vec<u8>, Vec<u8>)>>,
        /// What the next detections of a region receive.
        detect_answers: StdMutex<Vec<(u64, sst::DuplicateDetectResponse)>>,
    }

    /// A running write.
    struct Running<'a>(&'a TwoRegions);

    impl<'a> Running<'a> {
        fn start(regions: &'a TwoRegions) -> Self {
            let now = regions.running.fetch_add(1, Ordering::SeqCst) + 1;
            regions.most_running.fetch_max(now, Ordering::SeqCst);
            Self(regions)
        }
    }

    impl Drop for Running<'_> {
        fn drop(&mut self) {
            self.0.running.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Go `TestGetRegionSplitSizeKeys`, with a next-gen TiFlash compute node
    /// first: it has a status port but no TiKV configuration.
    #[test]
    fn test_get_region_split_size_keys() {
        let store = |n: u64, engine: &str| metapb::Store {
            address: format!("172.16.102.{n}:20160"),
            status_address: "0.0.0.0:20180".into(),
            labels: vec![metapb::StoreLabel { key: "engine".into(), value: engine.into() }],
            ..Default::default()
        };
        let cli = TwoRegions {
            stores: vec![store(9, "tiflash_compute"), store(8, "tiflash"), store(1, "tikv"), store(2, ""), store(3, "")],
            ..Default::default()
        };
        assert_eq!(get_region_split_size_keys(&Context::background(), &cli).unwrap(), (1, 2));
        assert_eq!(*cli.asked.lock().unwrap(), ["172.16.102.1:20180", "172.16.102.2:20180", "172.16.102.3:20180"]);
    }

    impl tidb_br::restore::split::ScanRegions for TwoRegions {
        fn scan_regions(&self, _: &Context, key: &[u8], end_key: &[u8], _: usize) -> tidb_br::errors::Result<Vec<RegionInfo>> {
            self.scans.lock().unwrap().push((key.to_vec(), end_key.to_vec()));
            let peer = metapb::Peer { id: 1, store_id: 1, ..Default::default() };
            let split = b"key-00060";
            Ok([(1, vec![], split.to_vec()), (2, split.to_vec(), vec![])]
                .into_iter()
                .filter(|(_, start, end)| (end.is_empty() || key < end.as_slice()) && (end_key.is_empty() || start.as_slice() < end_key))
                .map(|(id, start_key, end_key)| RegionInfo {
                    leader: Some(peer),
                    region: metapb::Region { id, start_key, end_key, peers: vec![peer], ..Default::default() },
                    ..Default::default()
                })
                .collect())
        }
    }

    impl ImportClient for TwoRegions {
        fn get_all_stores(&self, _: &Context) -> Result<Vec<metapb::Store>> {
            Ok(self.stores.clone())
        }
        fn split_conf_from_store(&self, _: &Context, host: &str) -> Result<(i64, i64)> {
            self.asked.lock().unwrap().push(host.to_owned());
            if host == "172.16.102.3:20180" {
                Ok((1, 2))
            } else {
                Err(Error::Other("invalid connection".into()))
            }
        }
        fn write(&self, _: u64, requests: Vec<sst::WriteRequest>) -> Result<sst::WriteResponse> {
            let _running = Running::start(self);
            tidb_goruntime::proc::sleep(self.write_time);
            while self.hold.load(Ordering::SeqCst) {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
            }
            let mut metas = Vec::new();
            let mut pairs = Vec::new();
            for r in requests {
                match r.chunk {
                    Some(sst::write_request::Chunk::Meta(m)) => metas.push(m),
                    Some(sst::write_request::Chunk::Batch(b)) => {
                        assert_eq!(b.commit_ts, 42);
                        pairs.extend(b.pairs.into_iter().map(|p| {
                            (String::from_utf8(p.key).unwrap(), String::from_utf8(p.value).unwrap())
                        }));
                    }
                    None => {}
                }
            }
            self.writes.lock().unwrap().push((metas[0].region_id, pairs));
            Ok(sst::WriteResponse { metas, ..Default::default() })
        }
        fn multi_ingest(&self, _: &Context, _: u64, _: sst::MultiIngestRequest) -> Result<sst::IngestResponse> {
            Ok(sst::IngestResponse::default())
        }
        fn ingest(&self, _: &Context, _: u64, _: sst::IngestRequest) -> Result<sst::IngestResponse> {
            unreachable!()
        }
        fn duplicate_detect(
            &self,
            _: u64,
            request: sst::DuplicateDetectRequest,
            consume: &mut (dyn FnMut(sst::DuplicateDetectResponse) -> Result<()> + Send),
        ) -> Result<()> {
            let region = request.context.unwrap().region_id;
            let _running = Running::start(self);
            tidb_goruntime::proc::sleep(self.write_time);
            self.detects.lock().unwrap().push((region, request.start_key, request.end_key));
            let answer = {
                let mut answers = self.detect_answers.lock().unwrap();
                answers.iter().position(|(id, _)| *id == region).map(|i| answers.remove(i).1)
            };
            answer.map_or(Ok(()), consume)
        }
        fn api_version(&self) -> i32 {
            0
        }
        fn encode_key(&self, key: &[u8]) -> Vec<u8> {
            key.to_vec()
        }
    }

    impl tidb_br::restore::split::SplitAndScatter for TwoRegions {
        fn split_keys_and_scatter(&self, _: &Context, _: &[Vec<u8>]) -> tidb_br::errors::Result<Vec<crate::region_job::RegionInfo>> {
            Ok(Vec::new())
        }
        fn wait_regions_scattered(&self, _: &Context, _: &[crate::region_job::RegionInfo]) -> (usize, tidb_br::errors::Result<()>) {
            (0, Ok(()))
        }
    }

    fn key(n: usize) -> Vec<u8> {
        format!("key-{n:05}").into_bytes()
    }

    fn config(dir: &std::path::Path, worker_concurrency: usize) -> BackendConfig {
        BackendConfig {
            local_store_dir: dir.join("sort"),
            resource_group_name: String::new(),
            task_type: String::new(),
            worker_concurrency: worker_concurrency.into(),
            mem_table_size: 1024,
            local_writer_mem_cache_size: 1024,
            dupe_detect_enabled: false,
            kv_write_batch_size: 16 * 1024,
            should_check_write_stall: false,
            checkpoint_enabled: false,
            pause_pd_scheduler_scope: String::new(),
            raft_kv2_switch_mode_duration: std::time::Duration::ZERO,
        }
    }

    /// An external engine of `writers`' pairs, one sorted file each, with the
    /// job keys `job_keys`, or those a splitter chooses.
    fn external_engine(
        dir: &std::path::Path,
        writers: &[Vec<(Vec<u8>, String)>],
        job_keys: Option<Vec<Vec<u8>>>,
        concurrency: usize,
    ) -> tidb_ingestor_globalsort::Engine {
        let ctx = Context::background();
        let store: Arc<dyn tidb_objstore::storeapi::Storage> =
            Arc::new(tidb_objstore::LocalStorage::new(dir.to_str().unwrap()).unwrap());
        let meta = Arc::new(StdMutex::new(tidb_ingestor_globalsort::SortedKVMeta::default()));
        for (w, pairs) in writers.iter().enumerate() {
            let sink = Arc::clone(&meta);
            let mut writer = tidb_ingestor_simplesst::WriterBuilder::new()
                .set_prop_size_distance(64)
                .set_prop_keys_distance(3)
                .set_memory_size_limit(512)
                .set_block_size(256)
                .set_on_close_func(Arc::new(move |s: &tidb_ingestor_simplesst::WriterSummary| {
                    sink.lock().unwrap().merge_summary(s)
                }))
                .build(Arc::clone(&store), "1/2", &format!("w{w}"));
            for (k, v) in pairs {
                writer.write_row(&ctx, k, v.as_bytes()).unwrap();
            }
            writer.close(&ctx).unwrap();
        }
        let meta = meta.lock().unwrap().clone();
        let mut splitter = tidb_ingestor_globalsort::RangeSplitter::new(
            &ctx,
            meta.stats().to_vec(),
            Arc::clone(&store),
            i64::MAX,
            i64::MAX,
            100,
            9,
            i64::MAX,
            i64::MAX,
        )
        .unwrap();
        let group = splitter.split_one_ranges_group().unwrap();
        splitter.close().unwrap();
        assert!(group.end_key_of_group.is_empty());
        let job_keys = job_keys.unwrap_or_else(|| {
            let mut job_keys = vec![meta.start_key.clone()];
            job_keys.extend(group.interior_range_job_keys);
            job_keys.push(meta.end_key.clone());
            job_keys
        });
        tidb_ingestor_globalsort::Engine::new(
            tidb_ingestor_globalsort::EngineConfig {
                ext_store: store,
                data_files: group.data_files,
                stat_files: group.stat_files,
                start_key: meta.start_key,
                end_key: meta.end_key,
                job_keys: job_keys.clone(),
                split_keys: job_keys,
                total_file_size: 100,
                total_kv_count: 0,
                check_hotspot: false,
                mem_capacity: 1 << 30,
                on_dup: OnDuplicateKey::Remove,
                file_prefix: "1/3".into(),
            },
            concurrency,
            42,
        )
    }

    /// One writer of the keys `0..count`.
    fn sorted_rows(count: usize) -> [Vec<(Vec<u8>, String)>; 1] {
        [(0..count).map(|n| (key(n), format!("value{n:06}"))).collect()]
    }

    /// Go `IngestExternalEngine`: sorted files from 3 overlapping writers, split into
    /// range jobs, are written region by region with duplicates removed, and
    /// the imported count is verified against the loaded one.
    #[test]
    fn ingest_external_engine_writes_region_by_region() {
        let ctx = Context::background();
        let dir = tempfile::tempdir().unwrap();
        let writers: Vec<Vec<_>> = (0..3)
            .map(|w| (0..90).map(|i| (key((i * 11 + w * 5) % 120), format!("v-{w}-{i}"))).collect())
            .collect();
        let mut want = std::collections::BTreeMap::<String, Vec<String>>::new();
        for (k, v) in writers.iter().flatten() {
            want.entry(String::from_utf8(k.clone()).unwrap()).or_default().push(v.clone());
        }
        let client = Arc::new(TwoRegions::default());
        let ingestor = Ingestor::new(&ctx, config(dir.path(), 3), client.clone()).unwrap();
        let mut engine = external_engine(dir.path(), &writers, None, 3);
        ingestor.ingest_external_engine(&ctx, &mut engine, 96 << 20, 7).unwrap();
        let unique: Vec<(String, String)> =
            want.into_iter().filter(|(_, v)| v.len() == 1).map(|(k, mut v)| (k, v.remove(0))).collect();
        let writes = client.writes.lock().unwrap();
        let mut written = Vec::new();
        for (region, pairs) in writes.iter() {
            assert!(pairs.len() <= 7, "split keys limit");
            for (k, _) in pairs {
                assert_eq!(*region, if k.as_str() < "key-00060" { 1 } else { 2 }, "{k} in region {region}");
            }
            written.extend(pairs.iter().cloned());
        }
        written.sort();
        assert_eq!(written, unique);
        assert_eq!(tidb_ingestor_engineapi::Engine::imported_statistics(&engine).1, unique.len() as i64);
        tidb_ingestor_engineapi::Engine::close(&mut engine).unwrap();
    }

    fn dup_task(start: usize, end: usize) -> crate::duplicate::DupTask {
        crate::duplicate::DupTask { start_key: key(start), end_key: key(end), table_id: 1, index_info: None }
    }

    /// Go `collectDuplicateRowsFromTiKV`: tasks run side by side, but all
    /// their regions share one pool; the first error ends the other tasks.
    #[test]
    fn duplicate_detection_tasks_share_a_region_pool() {
        let detect = |concurrency, answers| {
            let cli = TwoRegions {
                write_time: std::time::Duration::from_millis(50),
                detect_answers: StdMutex::new(answers),
                ..Default::default()
            };
            let cfg = config(std::path::Path::new("unused"), concurrency);
            // Six tasks over both regions.
            let tasks = (0..6).map(|i| dup_task(i, 100 - i)).collect();
            let result =
                crate::duplicate::collect_duplicate_rows_from_tikv(&Context::background(), &cli, &cfg, tasks, 0);
            (result, cli.most_running.into_inner(), cli.detects.into_inner().unwrap().len())
        };
        let (result, most_running, detects) = detect(4, vec![]);
        result.unwrap();
        assert_eq!((most_running, detects), (4, 12));

        let pair = |value: &[u8]| sst::KvPair { key: key(10), value: value.to_vec(), ..Default::default() };
        let conflict = sst::DuplicateDetectResponse { pairs: vec![pair(b"a"), pair(b"b")], ..Default::default() };
        let (result, _, detects) = detect(1, vec![(1, conflict)]);
        assert!(matches!(result, Err(Error::Duplicate { .. })));
        assert!(detects <= 2, "{detects}");
    }

    /// Go `processRemoteDupTask`: only the regions that failed are asked
    /// again, a region error does not use up an attempt, a store that keeps
    /// failing ends the task at the fifth attempt without progress, and a
    /// conflict is final.
    #[test]
    fn a_duplicate_detection_asks_the_failed_regions_again() {
        let detect = |answers: Vec<(u64, sst::DuplicateDetectResponse)>| {
            let cli = TwoRegions { detect_answers: StdMutex::new(answers), ..Default::default() };
            let cfg = config(std::path::Path::new("unused"), 2);
            let ctx = Context::background();
            let result = crate::duplicate::collect_duplicate_rows_from_tikv(&ctx, &cli, &cfg, vec![dup_task(0, 100)], 0);
            let mut detects = cli.detects.into_inner().unwrap();
            detects[..2].sort();
            (result, detects)
        };
        let region_error = || sst::DuplicateDetectResponse {
            region_error: Some(Box::new(tidb_proto::errorpb::Error {
                message: "epoch not match".to_owned(),
                epoch_not_match: Some(Default::default()),
                ..Default::default()
            })),
            ..Default::default()
        };
        let key_error = || sst::DuplicateDetectResponse {
            key_error: Some(sst::Error { message: "locked".to_owned(), ..Default::default() }),
            ..Default::default()
        };
        let first = (1, key(0), key(60));
        let second = (2, key(60), key(100));

        let (result, detects) = detect(vec![(2, region_error()); 9]);
        result.unwrap();
        assert_eq!(detects.len(), 11);
        assert_eq!(detects[0], first);
        assert!(detects[1..].iter().all(|d| *d == second), "{detects:?}");

        // The first attempt finishes the first region; five more do not
        // finish the second.
        let (result, detects) = detect(vec![(2, key_error()); 9]);
        assert!(result.unwrap_err().to_string().contains("locked"));
        assert_eq!(detects.len(), 2 + 5);

        let pair = |value: &[u8]| sst::KvPair { key: key(70), value: value.to_vec(), ..Default::default() };
        let conflict = sst::DuplicateDetectResponse { pairs: vec![pair(b"a"), pair(b"b")], ..Default::default() };
        let (result, detects) = detect(vec![(2, conflict)]);
        assert!(matches!(result, Err(Error::Duplicate { .. })));
        assert_eq!(detects, [first, second]);
    }

    /// Go `TestExternalEngine`: the engine loads two job ranges at a time;
    /// the regions of each batch are scanned once, and each range is a job.
    #[test]
    fn test_external_engine() {
        let _batch = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ingestor/globalsort/LoadIngestDataBatchSize",
            "return(2)",
        );
        let ctx = Context::background();
        let dir = tempfile::tempdir().unwrap();
        let job_keys: Vec<_> = [0, 20, 30, 50, 60, 80, 90].into_iter().map(key).chain([next_key(&key(99))]).collect();
        let mut engine = external_engine(dir.path(), &sorted_rows(100), Some(job_keys), 2);
        let client = Arc::new(TwoRegions::default());
        let ingestor = Ingestor::new(&ctx, config(dir.path(), 2), client.clone()).unwrap();
        ingestor.ingest_external_engine(&ctx, &mut engine, 96 << 20, 960_000).unwrap();
        assert!(!dir.path().join("sort").exists());

        let writes = std::mem::take(&mut *client.writes.lock().unwrap());
        let mut jobs: Vec<Vec<_>> = writes.into_iter().map(|(_, pairs)| pairs).collect();
        jobs.sort();
        assert_eq!(jobs.iter().map(Vec::len).collect::<Vec<_>>(), [20, 10, 20, 10, 20, 10, 10]);
        let want: Vec<_> =
            (0..100).map(|n| (String::from_utf8(key(n)).unwrap(), format!("value{n:06}"))).collect();
        assert_eq!(jobs.concat(), want);
        let scans = [(0, 29), (30, 59), (60, 89), (90, 99)].map(|(first, last)| (key(first), next_key(&key(last))));
        assert_eq!(*client.scans.lock().unwrap(), scans);
    }

    /// Go `doImport`: "storeBalancer does not have backpressure, it should not
    /// be used with external engine to avoid OOM". While the only worker is
    /// busy, one batch waits to be sent and no more are turned into jobs.
    #[test]
    fn a_busy_worker_holds_back_an_external_engine() {
        let _batch = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ingestor/globalsort/LoadIngestDataBatchSize",
            "return(1)",
        );
        let ctx = Context::background();
        let dir = tempfile::tempdir().unwrap();
        let mut engine = external_engine(dir.path(), &sorted_rows(80), Some((0..=8).map(|n| key(n * 10)).collect()), 1);
        let client = Arc::new(TwoRegions { hold: true.into(), ..Default::default() });
        let ingestor = Ingestor::new(&ctx, config(dir.path(), 1), client.clone()).unwrap();
        let scans = || client.scans.lock().unwrap().len();
        let waiting = tidb_goruntime::thread::scope(|scope| {
            let import = scope.spawn(|| ingestor.ingest_external_engine(&ctx, &mut engine, 96 << 20, 960_000));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while scans() < 2 && std::time::Instant::now() < deadline {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
            }
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
            let waiting = scans();
            client.hold.store(false, Ordering::SeqCst);
            import.join().unwrap().unwrap();
            waiting
        });
        assert_eq!((waiting, scans()), (2, 8));
    }

    /// Go `EngineResource.UpdateResource`: the workers of a running import
    /// follow a changed concurrency.
    #[test]
    fn a_running_external_import_takes_a_new_concurrency() {
        let _tick = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ingestor/globalsort/fastHandleConcurrencyChangeTicker",
            "return",
        );
        let ctx = Context::background();
        let dir = tempfile::tempdir().unwrap();
        let mut engine = external_engine(dir.path(), &sorted_rows(80), Some((0..=40).map(|n| key(n * 2)).collect()), 1);
        let resource = Arc::clone(engine.resource());
        let client = Arc::new(TwoRegions { write_time: std::time::Duration::from_millis(30), ..Default::default() });
        let ingestor = Ingestor::new(&ctx, config(dir.path(), 1), client.clone()).unwrap();
        tidb_goruntime::thread::scope(|scope| {
            let import = scope.spawn(|| ingestor.ingest_external_engine(&ctx, &mut engine, 96 << 20, 960_000));
            while client.writes.lock().unwrap().len() < 3 {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
            }
            assert_eq!(client.most_running.load(Ordering::SeqCst), 1);
            resource.update_resource(&ctx, 3, 1 << 30).unwrap();
            import.join().unwrap().unwrap();
        });
        assert_eq!(client.most_running.load(Ordering::SeqCst), 3);
        assert_eq!(resource.worker_concurrency(), 3);
    }
}
