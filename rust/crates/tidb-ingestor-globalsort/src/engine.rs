// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `engine.go`: the external engine. It loads a write-and-ingest
//! subtask's range jobs from the sorted files, a batch of jobs at a time,
//! sorts and deduplicates them in memory, and hands them to the ingest
//! backend as [`MemoryIngestData`].

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_ingestor_engineapi::{
    ConflictInfo, DataAndRanges, Error as EngineError, ForwardIter, IngestData, OnDuplicateKey, Range,
};
use tidb_ingestor_simplesst::{KVPair, KeyValueStore, MIN_UPLOAD_PART_SIZE};
use tidb_lightning_membuf::{ErrCannotAcquireMemory, Limiter, Reservation};
use tidb_objstore::objectio::Writer as ObjWriter;
use tidb_objstore::storeapi::{Storage, WriterOption};
use tidb_resourcemanager_pool_workerpool::Tuner;

use crate::reader::read_all_data;
use crate::split::WRITE_STEP_MEM_SHARE_COUNT;
use crate::Result;

/// Go `smallBlockSize`.
pub(crate) const SMALL_BLOCK_SIZE: usize = 1024 * 1024;

/// Go `getEngineMemoryLimit`.
fn get_engine_memory_limit(mem_capacity: i64) -> i64 {
    (mem_capacity as f64 / WRITE_STEP_MEM_SHARE_COUNT * 3.0) as i64
}

/// Go `memKVsAndBuffers`: the pairs read for a batch of range jobs.
#[derive(Default)]
pub(crate) struct MemKVsAndBuffers {
    pub(crate) kvs: Vec<KVPair>,
    /// Go `memKVBuffers`: what the pairs hold of the engine's memory limit.
    pub(crate) reserved: Vec<Reservation>,
    pub(crate) size: usize,
    pub(crate) dropped_size: usize,
    pub(crate) kvs_per_file: Vec<Vec<KVPair>>,
    pub(crate) dropped_size_per_file: Vec<usize>,
}

impl MemKVsAndBuffers {
    /// Go `build`: concatenates the pairs of every file.
    pub(crate) fn build(&mut self) {
        let sum_kv_cnt: usize = self.kvs_per_file.iter().map(Vec::len).sum();
        self.dropped_size = self.dropped_size_per_file.drain(..).sum();
        tidb_log::info(
            "building memKVsAndBuffers",
            &[tidb_log::Field::int("sumKVCnt", sum_kv_cnt as i64), tidb_log::Field::int("droppedSize", self.dropped_size as i64)],
        );
        let mut kvs = Vec::with_capacity(sum_kv_cnt);
        for file in self.kvs_per_file.drain(..) {
            kvs.extend(file);
        }
        self.kvs = kvs;
    }
}

/// Go `EngineConfig`.
#[derive(Clone)]
pub struct EngineConfig {
    /// Go `ExtStore`.
    pub ext_store: Arc<dyn Storage>,
    /// Go `DataFiles`.
    pub data_files: Vec<String>,
    /// Go `StatFiles`.
    pub stat_files: Vec<String>,
    /// Go `StartKey`.
    pub start_key: Vec<u8>,
    /// Go `EndKey`.
    pub end_key: Vec<u8>,
    /// Go `JobKeys`: the range job boundaries, start and end included.
    pub job_keys: Vec<Vec<u8>>,
    /// Go `SplitKeys`: the region split keys, start and end included.
    pub split_keys: Vec<Vec<u8>>,
    /// Go `TotalFileSize`.
    pub total_file_size: i64,
    /// Go `TotalKVCount`.
    pub total_kv_count: i64,
    /// Go `CheckHotspot`.
    pub check_hotspot: bool,
    /// Go `MemCapacity`.
    pub mem_capacity: i64,
    /// Go `OnDup`.
    pub on_dup: OnDuplicateKey,
    /// Go `FilePrefix`: where the dup file goes.
    pub file_prefix: String,
}

/// What Go's `Engine` shares with others while it loads: the worker pool and
/// the resource manager change it, and the ingested data reports its release.
pub struct EngineResource {
    worker_concurrency: AtomicI32,
    mem_limit: AtomicI64,
    worker_pool: Mutex<Option<Arc<dyn Tuner + Send + Sync>>>,
    /// Go `readyCh`: receives once a change is in effect, and is closed once
    /// everything is loaded.
    ready: Receiver<()>,
    in_flight_data_count: AtomicI64,
    /// Go `dataReleaseCh`.
    data_release: (Sender<()>, Receiver<()>),
}

impl EngineResource {
    fn new(worker_concurrency: i32, mem_limit: i64) -> (Arc<Self>, Sender<()>) {
        let (ready_tx, ready) = bounded(0);
        let resource = Self {
            worker_concurrency: AtomicI32::new(worker_concurrency),
            mem_limit: AtomicI64::new(mem_limit),
            worker_pool: Mutex::new(None),
            ready,
            in_flight_data_count: AtomicI64::new(0),
            data_release: bounded(1),
        };
        (Arc::new(resource), ready_tx)
    }

    /// Go `workerConcurrency.Load()`.
    #[must_use]
    pub fn worker_concurrency(&self) -> i32 {
        self.worker_concurrency.load(Ordering::SeqCst)
    }

    /// Go `SetWorkerPool`: the region job workers that ingest this engine.
    pub fn set_worker_pool(&self, worker: Arc<dyn Tuner + Send + Sync>) {
        *self.worker_pool.lock().unwrap_or_else(PoisonError::into_inner) = Some(worker);
    }

    /// Go `UpdateResource`: changes the concurrency and the memory limit, and
    /// returns once the engine loads with them.
    ///
    /// # Errors
    /// No worker pool runs yet, or `ctx` ended.
    pub fn update_resource(&self, ctx: &Context, concurrency: i32, mem_capacity: i64) -> Result<()> {
        let worker = self.worker_pool.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let Some(worker) = worker else {
            return Err(crate::other("region job worker is not initialized, retry later"));
        };
        if self.worker_concurrency() == concurrency {
            return Ok(());
        }
        // Update the memory limit first, then update concurrency and wait.
        let mem_limit = get_engine_memory_limit(mem_capacity);
        self.mem_limit.store(mem_limit, Ordering::SeqCst);
        self.worker_concurrency.store(concurrency, Ordering::SeqCst);
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ingestor/globalsort/afterUpdateWorkerConcurrency",
            &mut (),
        );
        // Wait for the current data being consumed and the new limit in use.
        let ready = tidb_goruntime::select! {
            recv(ctx.done()) -> _ => {
                tidb_log::info("context done when updating resource, skip update resource", &[]);
                return ctx.err().map_or(Ok(()), |e| Err(Box::new(e) as crate::Error));
            },
            recv(self.ready) -> ready => ready.is_ok(),
        };
        if ready {
            tidb_log::info(
                "update resource for external engine",
                &[
                    tidb_log::Field::int("concurrency", i64::from(concurrency)),
                    tidb_log::Field::string("memLimit", &tidb_config_configtypes::bytes_size(mem_limit as f64)),
                ],
            );
            worker.tune(concurrency, true);
        } else {
            tidb_log::info("load data finished, skip update resource", &[]);
        }
        Ok(())
    }

    /// Go `onIngestDataReleased`. The signal comes before the count, so one
    /// who sees no data in flight can also see the signal.
    fn on_ingest_data_released(&self) {
        let _ = self.data_release.0.try_send(());
        self.in_flight_data_count.fetch_sub(1, Ordering::SeqCst);
    }

    /// Go `waitIngestDataReleased`: returns once reading may be retried.
    fn wait_ingest_data_released(&self, ctx: &Context) -> Result<()> {
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ingestor/globalsort/waitIngestDataReleasedBeforeCountCheck",
            &mut (),
        );
        let in_flight = self.in_flight_data_count.load(Ordering::SeqCst);
        if in_flight == 0 {
            // Any useful signal was sent before the count reached zero.
            return self.data_release.1.try_recv().map_err(|_| Box::new(ErrCannotAcquireMemory) as crate::Error);
        }
        tidb_log::info(
            "wait for downstream to release loaded data before retrying read",
            &[tidb_log::Field::int("inFlightDataCount", in_flight)],
        );
        tidb_goruntime::select! {
            recv(ctx.done()) -> _ => ctx.err().map_or(Ok(()), |e| Err(Box::new(e) as crate::Error)),
            recv(self.data_release.1) -> _ => Ok(()),
        }
    }
}

/// Sorts `kvs` by key with up to `threads` threads: Go `sorty.SortMG`.
fn sort_kvs(kvs: &mut [KVPair], threads: usize) {
    if threads > 1 && kvs.len() > 4096 {
        let (left, right) = kvs.split_at_mut(kvs.len() / 2);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| sort_kvs(left, threads / 2));
            sort_kvs(right, threads - threads / 2);
        });
    }
    // Two sorted halves are merged in one pass.
    kvs.sort_by(|a, b| a.key.cmp(&b.key));
}

/// Whether `error` is Go's `errors.Cause(err) == membuf.ErrCannotAcquireMemory`.
fn is_cannot_acquire_memory(error: &(dyn std::error::Error + 'static)) -> bool {
    tidb_terror::root_cause(error).is::<ErrCannotAcquireMemory>()
}

/// Go `Engine` (the external engine).
pub struct Engine {
    storage: Arc<dyn Storage>,
    data_files: Vec<String>,
    stats_files: Vec<String>,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    job_keys: Vec<Vec<u8>>,
    split_keys: Vec<Vec<u8>>,
    mem_kvs_and_buffers: MemKVsAndBuffers,
    total_loaded_kvs_count: i64,
    resource: Arc<EngineResource>,
    /// The sending half of Go's `readyCh`, dropped when everything is loaded.
    ready_tx: Option<Sender<()>>,
    /// Go's buffer pools: the limit the loaded pairs are charged to.
    limiter: Arc<Limiter>,
    /// Go `activeIngestDataFlags`: one per loaded batch, set at its release.
    active_ingest_data_flags: Vec<Arc<AtomicBool>>,
    ts: u64,
    total_kv_size: i64,
    total_kv_count: i64,
    imported_kv_size: Arc<AtomicI64>,
    imported_kv_count: Arc<AtomicI64>,
    on_dup: OnDuplicateKey,
    file_prefix: String,
    recorded_dup_cnt: usize,
    recorded_dup_size: i64,
    dup_file: String,
    dup_writer: Option<Box<dyn ObjWriter>>,
    dup_offset: u64,
}

impl Engine {
    /// Go `NewExternalEngine`.
    #[must_use]
    pub fn new(cfg: EngineConfig, worker_concurrency: usize, ts: u64) -> Self {
        let mem_limit = get_engine_memory_limit(cfg.mem_capacity);
        tidb_log::info(
            "create external engine",
            &[
                tidb_log::Field::string("memLimitForLoadRange", &tidb_config_configtypes::bytes_size(mem_limit as f64)),
                tidb_log::Field::int("dataFileCount", cfg.data_files.len() as i64),
                tidb_log::Field::int("jobKeysCount", cfg.job_keys.len() as i64),
                tidb_log::Field::int("splitKeysCount", cfg.split_keys.len() as i64),
            ],
        );
        let (resource, ready_tx) = EngineResource::new(worker_concurrency.max(1) as i32, mem_limit);
        Self {
            storage: cfg.ext_store,
            data_files: cfg.data_files,
            stats_files: cfg.stat_files,
            start_key: cfg.start_key,
            end_key: cfg.end_key,
            job_keys: cfg.job_keys,
            split_keys: cfg.split_keys,
            mem_kvs_and_buffers: MemKVsAndBuffers::default(),
            total_loaded_kvs_count: 0,
            resource,
            ready_tx: Some(ready_tx),
            limiter: Arc::new(Limiter::new(mem_limit as isize)),
            active_ingest_data_flags: Vec::new(),
            ts,
            total_kv_size: cfg.total_file_size,
            total_kv_count: cfg.total_kv_count,
            imported_kv_size: Arc::new(AtomicI64::new(0)),
            imported_kv_count: Arc::new(AtomicI64::new(0)),
            on_dup: cfg.on_dup,
            file_prefix: cfg.file_prefix,
            recorded_dup_cnt: 0,
            recorded_dup_size: 0,
            dup_file: String::new(),
            dup_writer: None,
            dup_offset: 0,
        }
    }

    /// Go `GetTotalLoadedKVsCount`: the pairs handed to the backend after
    /// deduplication.
    #[must_use]
    pub fn get_total_loaded_kvs_count(&self) -> i64 {
        self.total_loaded_kvs_count
    }

    /// Go `GetOnDup`.
    #[must_use]
    pub fn get_on_dup(&self) -> OnDuplicateKey {
        self.on_dup
    }

    /// The part of the engine that others use while it loads.
    #[must_use]
    pub fn resource(&self) -> &Arc<EngineResource> {
        &self.resource
    }

    /// Go `Reset`: the memory limit in effect from now on.
    fn reset(&mut self) {
        self.limiter = Arc::new(Limiter::new(self.resource.mem_limit.load(Ordering::SeqCst) as isize));
    }

    /// Go `buildIngestData`.
    fn build_ingest_data(&self, kvs: Vec<KVPair>, reserved: Vec<Reservation>) -> MemoryIngestData {
        self.resource.in_flight_data_count.fetch_add(1, Ordering::SeqCst);
        MemoryIngestData {
            kvs,
            reserved,
            ts: self.ts,
            imported_kv_size: Arc::clone(&self.imported_kv_size),
            imported_kv_count: Arc::clone(&self.imported_kv_count),
            released: Arc::new(AtomicBool::new(false)),
            resource: Arc::clone(&self.resource),
        }
    }

    /// Hands a batch over. One that is not taken is released here.
    fn send(
        &mut self,
        data: MemoryIngestData,
        sorted_ranges: Vec<Range>,
        out: &mut dyn FnMut(DataAndRanges) -> std::result::Result<(), EngineError>,
    ) -> Result<()> {
        let released = Arc::clone(&data.released);
        out(DataAndRanges { data: Arc::new(data), sorted_ranges })?;
        self.active_ingest_data_flags.push(released);
        Ok(())
    }

    /// Go `updateActiveIngestDataFlags`: forgets the released data.
    fn update_active_ingest_data_flags(&mut self) {
        self.active_ingest_data_flags.retain(|released| !released.load(Ordering::SeqCst));
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ingestor/globalsort/afterUpdateActiveIngestDataFlags",
            &mut (),
        );
    }

    /// Go `handleConcurrencyChange`: after a change, waits until all loaded
    /// data is consumed and takes the new memory limit. Returns the size of
    /// the next batch.
    fn handle_concurrency_change(&mut self, ctx: &Context, mut curr_batch_size: usize) -> usize {
        let mut new_batch_size = self.resource.worker_concurrency().max(1) as usize;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/globalsort/LoadIngestDataBatchSize", |val| {
            curr_batch_size = val.int() as usize;
            new_batch_size = curr_batch_size;
        });
        if new_batch_size == curr_batch_size {
            self.update_active_ingest_data_flags();
            return curr_batch_size;
        }
        let sizes = [
            tidb_log::Field::int("prev batch size", curr_batch_size as i64),
            tidb_log::Field::int("new batch size", new_batch_size as i64),
        ];
        let start_time = Instant::now();
        tidb_log::info("waiting ingest data batch size change", &sizes);
        let mut tick_interval = Duration::from_secs(1);
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/ingestor/globalsort/fastHandleConcurrencyChangeTicker",
            |_| tick_interval = Duration::from_millis(10),
        );
        loop {
            if ctx.sleep(tick_interval) {
                return curr_batch_size;
            }
            self.update_active_ingest_data_flags();
            if self.active_ingest_data_flags.is_empty() {
                break;
            }
        }
        // Now we can safely reset the memory limit.
        self.reset();
        let [prev, new] = sizes;
        let used = tidb_log::Value::Duration(start_time.elapsed().as_nanos() as i64);
        tidb_log::info(
            "load ingest data batch size changed",
            &[prev, new, tidb_log::Field::new("used time", used)],
        );
        // Notify that we have changed the resource usage.
        if let Some(ready_tx) = &self.ready_tx {
            let sent = tidb_goruntime::select! {
                recv(ctx.done()) -> _ => false,
                send(ready_tx, ()) -> sent => sent.is_ok(),
            };
            if !sent {
                return curr_batch_size;
            }
        }
        new_batch_size
    }

    /// Go `loadRangeBatchData`: loads `job_keys[0]..job_keys[last]` and
    /// hands it, with one range per job, to `out`.
    fn load_range_batch_data(
        &mut self,
        ctx: &Context,
        job_keys: &[Vec<u8>],
        start_offsets: &[u64],
        estimated_end_offsets: &[u64],
        out: &mut dyn FnMut(DataAndRanges) -> std::result::Result<(), EngineError>,
    ) -> Result<()> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/globalsort/mockLoadBatchRegionData").is_some() {
            let data = self.build_ingest_data(vec![KVPair::default()], Vec::new());
            return self.send(data, Vec::new(), out);
        }
        let start_key = &job_keys[0];
        let end_key = &job_keys[job_keys.len() - 1];
        let read_start = Instant::now();
        // The failed read closed its readers and released what it had read:
        // readers kept open while waiting would hold memory that the region
        // job workers may need to finish.
        while let Err(e) = read_all_data(
            ctx,
            &self.storage,
            &self.data_files,
            &self.stats_files,
            start_key,
            end_key,
            start_offsets,
            estimated_end_offsets,
            &self.limiter,
            &mut self.mem_kvs_and_buffers,
        ) {
            if !is_cannot_acquire_memory(e.as_ref()) {
                return Err(e);
            }
            self.resource.wait_ingest_data_released(ctx)?;
        }
        self.mem_kvs_and_buffers.build();
        let read_dur = read_start.elapsed();
        let hist = |name: &str| tidb_metrics::globalsort::READ_FROM_CLOUD_STORAGE_DURATION.with_label_values(&[name]);
        let rate = |name: &str| tidb_metrics::globalsort::READ_FROM_CLOUD_STORAGE_RATE.with_label_values(&[name]);
        hist("read").observe(read_dur.as_secs_f64());

        let sort_start = Instant::now();
        let kvs = &mut self.mem_kvs_and_buffers.kvs;
        sort_kvs(kvs, self.resource.worker_concurrency().max(1) as usize * 2);
        let dup = kvs.windows(2).find(|w| w[0].key == w[1].key).map(|w| (w[1].key.clone(), w[1].value.clone()));
        let sort_dur = sort_start.elapsed();
        hist("sort").observe(sort_dur.as_secs_f64());
        if let Some((k, v)) = &dup {
            match self.on_dup {
                OnDuplicateKey::Ignore => {
                    return Err(crate::other(format!("duplicate key found: {}", hex::encode(k))));
                }
                OnDuplicateKey::Error => {
                    return Err(Box::new(tidb_ingestor_simplesst::found_duplicate_keys(k, v)));
                }
                OnDuplicateKey::Record | OnDuplicateKey::Remove => {}
            }
        }
        let read_and_sort = read_start.elapsed().as_secs_f64();
        hist("read_and_sort").observe(read_and_sort);
        let size = self.mem_kvs_and_buffers.size as f64 / 1024.0 / 1024.0;
        rate("read_and_sort").observe(size / read_and_sort);
        rate("read").observe(size / read_dur.as_secs_f64());
        rate("sort").observe(size / sort_dur.as_secs_f64());

        let mut deduplicated = std::mem::take(&mut self.mem_kvs_and_buffers.kvs);
        let loaded_kvs = deduplicated.len();
        let (mut dup_count, mut recorded) = (0, 0);
        let mut deduplicate_dur = Duration::ZERO;
        if dup.is_some() {
            let dedup_start = Instant::now();
            match self.on_dup {
                OnDuplicateKey::Record => {
                    self.lazy_init_dup_writer(ctx)?;
                    let (kept, dups, total) =
                        tidb_ingestor_simplesst::remove_duplicates(deduplicated, |p: &KVPair| p.key.clone(), true);
                    deduplicated = kept;
                    dup_count = total;
                    recorded = dups.len();
                    self.recorded_dup_cnt += dups.len();
                    let writer = self.dup_writer.as_mut().expect("initialized");
                    let mut store = KeyValueStore::resume(ctx, writer.as_mut(), None, self.dup_offset);
                    let mut result = Ok(());
                    for p in &dups {
                        self.recorded_dup_size += (p.key.len() + p.value.len()) as i64;
                        if let Err(e) = store.add_raw_kv(&p.key, &p.value) {
                            result = Err(crate::sst(e));
                            break;
                        }
                    }
                    self.dup_offset = store.offset();
                    result?;
                }
                OnDuplicateKey::Remove => {
                    let (kept, _, total) =
                        tidb_ingestor_simplesst::remove_duplicates(deduplicated, |p: &KVPair| p.key.clone(), false);
                    deduplicated = kept;
                    dup_count = total;
                }
                OnDuplicateKey::Ignore | OnDuplicateKey::Error => {}
            }
            deduplicate_dur = dedup_start.elapsed();
        }
        let duration = |name, d: Duration| tidb_log::Field::duration(name, d);
        tidb_log::info(
            "load range batch done",
            &[
                duration("readDur", read_dur),
                duration("sortDur", sort_dur),
                tidb_log::Field::int("droppedSize", self.mem_kvs_and_buffers.dropped_size as i64),
                tidb_log::Field::int("loadedKVs", loaded_kvs as i64),
                tidb_log::Field::string(
                    "loadedSize",
                    &tidb_config_configtypes::human_size(self.mem_kvs_and_buffers.size as f64),
                ),
                tidb_log::Field::string("onDup", &self.on_dup.to_string()),
                tidb_log::Field::int("dupCount", dup_count as i64),
                tidb_log::Field::int("recordedDupCount", recorded as i64),
                tidb_log::Field::int("totalRecordedDupCount", self.recorded_dup_cnt as i64),
                tidb_log::Field::string(
                    "totalRecordedDupSize",
                    &tidb_config_configtypes::bytes_size(self.recorded_dup_size as f64),
                ),
                duration("deduplicateDur", deduplicate_dur),
            ],
        );
        self.total_loaded_kvs_count += deduplicated.len() as i64;
        let reserved = std::mem::take(&mut self.mem_kvs_and_buffers.reserved);
        let data = self.build_ingest_data(deduplicated, reserved);
        self.mem_kvs_and_buffers.size = 0;

        let mut ranges = Vec::with_capacity(job_keys.len() - 1);
        let mut prev = job_keys[0].clone();
        for key in &job_keys[1..job_keys.len() - 1] {
            ranges.push(Range { start: prev, end: key.clone() });
            prev = key.clone();
        }
        ranges.push(Range { start: prev, end: job_keys[job_keys.len() - 1].clone() });
        self.send(data, ranges, out)
    }

    /// Go `lazyInitDupWriter`.
    fn lazy_init_dup_writer(&mut self, ctx: &Context) -> Result<()> {
        if self.dup_writer.is_some() {
            return Ok(());
        }
        let dup_file = tidb_objstore::gopath::join(&[&self.file_prefix, "dup"]);
        let writer = self
            .storage
            .create(ctx, &dup_file, Some(&WriterOption { concurrency: 1, part_size: 3 * MIN_UPLOAD_PART_SIZE }))
            .map_err(|e| {
                tidb_log::error("create dup writer failed", &[tidb_log::Field::string("error", &e.to_string())]);
                crate::sst(e.into())
            })?;
        self.dup_file = dup_file;
        self.dup_writer = Some(writer);
        self.dup_offset = 0;
        Ok(())
    }

    /// Go `closeDupWriterAsNeeded`.
    fn close_dup_writer_as_needed(&mut self, ctx: &Context) -> Result<()> {
        let Some(mut writer) = self.dup_writer.take() else {
            return Ok(());
        };
        writer.close(ctx).map_err(|e| {
            tidb_log::error("close dup writer failed", &[tidb_log::Field::string("error", &e.to_string())]);
            crate::sst(e.into())
        })
    }

    fn load(
        &mut self,
        ctx: &Context,
        out: &mut dyn FnMut(DataAndRanges) -> std::result::Result<(), EngineError>,
    ) -> Result<()> {
        // Try to make every worker busy for each batch.
        let mut batch_size = self.resource.worker_concurrency().max(1) as usize;
        tidb_log::info("load ingest data", &[tidb_log::Field::int("current batchSize", batch_size as i64)]);
        let read_ranges_per_key = tidb_ingestor_simplesst::get_read_range_from_props(
            ctx,
            &self.job_keys,
            &self.stats_files,
            self.storage.as_ref(),
        )
        .map_err(crate::sst)?;
        let job_keys = self.job_keys.clone();
        let mut start = 0;
        while start + 1 < job_keys.len() {
            batch_size = self.handle_concurrency_change(ctx, batch_size);
            // N ranges need N+1 keys.
            let end = (1 + start + batch_size).min(job_keys.len());
            self.load_range_batch_data(
                ctx,
                &job_keys[start..end],
                &read_ranges_per_key[start],
                &read_ranges_per_key[end - 1],
                out,
            )?;
            start += batch_size;
        }
        // All data has been generated, no need to change the concurrency.
        self.ready_tx = None;
        Ok(())
    }
}

impl tidb_ingestor_engineapi::Engine for Engine {
    fn id(&self) -> String {
        "external".to_owned()
    }

    /// Go `LoadIngestData`: batches of `worker_concurrency` range jobs. With
    /// `Record`, the dup file is closed at the end.
    fn load_ingest_data(
        &mut self,
        ctx: &Context,
        out: &mut dyn FnMut(DataAndRanges) -> std::result::Result<(), EngineError>,
    ) -> std::result::Result<(), EngineError> {
        let result = self.load(ctx, out);
        if self.on_dup == OnDuplicateKey::Record {
            let closed = self.close_dup_writer_as_needed(ctx);
            return result.and(closed);
        }
        result
    }

    fn kv_statistics(&self) -> (i64, i64) {
        (self.total_kv_size, self.total_kv_count)
    }

    fn imported_statistics(&self) -> (i64, i64) {
        (self.imported_kv_size.load(Ordering::SeqCst), self.imported_kv_count.load(Ordering::SeqCst))
    }

    fn conflict_info(&self) -> ConflictInfo {
        if self.recorded_dup_cnt == 0 {
            return ConflictInfo::default();
        }
        ConflictInfo { count: self.recorded_dup_cnt as u64, files: vec![self.dup_file.clone()] }
    }

    fn get_key_range(&self) -> std::result::Result<(Vec<u8>, Vec<u8>), EngineError> {
        Ok((self.start_key.clone(), self.end_key.clone()))
    }

    fn get_region_split_keys(&self) -> std::result::Result<Vec<Vec<u8>>, EngineError> {
        Ok(self.split_keys.clone())
    }

    fn close(&mut self) -> std::result::Result<(), EngineError> {
        self.mem_kvs_and_buffers = MemKVsAndBuffers::default();
        Ok(())
    }
}

/// Go `MemoryIngestData`: sorted pairs in memory. Dropping the last reference
/// is Go's `release`.
pub struct MemoryIngestData {
    kvs: Vec<KVPair>,
    /// Go `memBuf`.
    reserved: Vec<Reservation>,
    ts: u64,
    imported_kv_size: Arc<AtomicI64>,
    imported_kv_count: Arc<AtomicI64>,
    /// Set after all release work is done.
    released: Arc<AtomicBool>,
    resource: Arc<EngineResource>,
}

impl Drop for MemoryIngestData {
    fn drop(&mut self) {
        self.kvs = Vec::new();
        self.reserved = Vec::new();
        self.resource.on_ingest_data_released();
        self.released.store(true, Ordering::SeqCst);
    }
}

impl MemoryIngestData {
    /// Go `firstAndLastKeyIndex`: the indexes of the first and last pairs in
    /// `[lower, upper)`, or `None`.
    fn first_and_last_key_index(&self, lower: &[u8], upper: &[u8]) -> Option<(usize, usize)> {
        let n = self.kvs.len();
        let mut first = 0;
        if !lower.is_empty() {
            first = self.kvs.partition_point(|p| p.key.as_slice() < lower);
            if first == n {
                return None;
            }
        }
        let mut last = n.checked_sub(1)?;
        if !upper.is_empty() {
            let below = self.kvs.partition_point(|p| p.key.as_slice() < upper);
            last = below.checked_sub(1)?;
        }
        Some((first, last))
    }

    /// The pairs.
    #[must_use]
    pub fn kvs(&self) -> &[KVPair] {
        &self.kvs
    }
}

struct MemoryDataIter<'a> {
    kvs: &'a [KVPair],
    cur: usize,
    last: Option<usize>,
}

impl ForwardIter for MemoryDataIter<'_> {
    fn next_pair(&mut self) -> std::result::Result<Option<(Vec<u8>, Vec<u8>)>, EngineError> {
        match self.last {
            Some(last) if self.cur <= last => {
                let p = &self.kvs[self.cur];
                self.cur += 1;
                Ok(Some((p.key.clone(), p.value.clone())))
            }
            _ => Ok(None),
        }
    }
}

impl IngestData for MemoryIngestData {
    fn get_first_and_last_key(
        &self,
        lower: &[u8],
        upper: &[u8],
    ) -> std::result::Result<Option<(Vec<u8>, Vec<u8>)>, EngineError> {
        Ok(self
            .first_and_last_key_index(lower, upper)
            .filter(|(f, l)| f <= l)
            .map(|(f, l)| (self.kvs[f].key.clone(), self.kvs[l].key.clone())))
    }

    fn new_iter<'a>(&'a self, lower: &[u8], upper: &[u8]) -> std::result::Result<Box<dyn ForwardIter + 'a>, EngineError> {
        let (cur, last) = match self.first_and_last_key_index(lower, upper) {
            Some((f, l)) => (f, Some(l)),
            None => (0, None),
        };
        Ok(Box::new(MemoryDataIter { kvs: &self.kvs, cur, last }))
    }

    fn get_ts(&self) -> u64 {
        self.ts
    }

    fn finish(&self, total_bytes: i64, total_count: i64) {
        self.imported_kv_size.fetch_add(total_bytes, Ordering::SeqCst);
        self.imported_kv_count.fetch_add(total_count, Ordering::SeqCst);
    }
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
