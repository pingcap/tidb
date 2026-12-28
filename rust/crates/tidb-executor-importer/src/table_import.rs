//! Go `pkg/executor/importer/table_import.go`'s `TableImporter`: the
//! engines, encoders and parsers one import of one table runs on, over the
//! local backend.

use std::os::unix::fs::DirBuilderExt as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tidb_datatype::DatumRow as _;
use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
use tidb_gocontext::{CancelFunc, Context};
use tidb_goruntime::chan::Receiver;
use tidb_goruntime::goroutine::GoHandle;
use tidb_goruntime::sync::{Mutex, RwLock};
use tidb_ingestor_ingestctrl::local::{Backend, Ingestor};
use tidb_lightning_backend::{ClosedEngine, EngineConfig, EngineManager, OpenedEngine, TableInfo};
use tidb_lightning_backend_encode::{EncodingConfig, SessionOptions};
use tidb_lightning_backend_kv::PanickingAllocators;
use tidb_lightning_mydump::{Compression, Parser, SourceFileMeta, SourceType};

use tidb_lightning_verification::KvGroupChecksum;
use tidb_log::{Field, Logger, Value};

use super::chunk_process::{Chunk, ChunkError, QueryChunk};
use super::kv_encode::TableKVEncoder;
use super::LoadDataController;

/// Go `common.IndexEngineID`.
pub const INDEX_ENGINE_ID: i32 = -1;

/// Go `TableImporter`.
pub struct TableImporter {
    /// Go's embedded `LoadDataController`.
    pub controller: LoadDataController,
    /// Go `id`.
    pub id: String,
    /// Go `backend` and `ingestor`, one of which is set.
    ingest: Ingest,
    /// Go `tableInfo`.
    pub table_info: TableInfo,
    /// Go `keyspace`.
    pub keyspace: Vec<u8>,
    /// Go `encTable`'s allocators.
    pub allocators: PanickingAllocators,
    /// Go `regionSplitSize`.
    pub region_split_size: i64,
    /// Go `regionSplitKeys`.
    pub region_split_keys: i64,
    /// Go `diskQuota`.
    pub disk_quota: i64,
    /// Go `logger`.
    logger: Logger,
    /// Go `diskQuotaLock`: writers hold it for reading, so that the disk
    /// quota check can stop them.
    pub(crate) disk_quota_lock: RwLock<()>,
    /// Go `chunkCh`.
    chunk_ch: Mutex<Option<Receiver<QueryChunk>>>,
}

/// How an import reaches TiKV.
enum Ingest {
    /// Go `backend`: local sort, over local engines.
    Backend(Backend),
    /// Go `ingestor`: global sort, over external engines.
    Ingestor(Arc<Ingestor>),
}

/// What [`TableImporter::import_selected_rows`] leaves for `PostProcess`.
pub struct SelectedRowsImported {
    /// The data engine's imported KV count: the imported rows.
    pub data_kv_count: i64,
    /// The local checksum of every imported KV.
    pub checksum: tidb_lightning_verification::KvGroupChecksum,
    /// The allocators' bases, for `RebaseAllocatorBases`.
    pub max_ids: std::collections::BTreeMap<tidb_lightning_backend_kv::AllocatorType, i64>,
}

/// Go `CheckDiskQuotaInterval`, in milliseconds: the time between two disk
/// quota checks. Tests shorten it.
pub static CHECK_DISK_QUOTA_INTERVAL_MS: AtomicU64 = AtomicU64::new(10_000);

/// Go `config.MaxSplitRegionSizeRatio`.
const MAX_SPLIT_REGION_SIZE_RATIO: i64 = 10;

/// Go `StartDiskQuotaCheck`'s `stop`: [`DiskQuotaCheck::stop`], or a drop,
/// stops the checker and waits for it to finish.
pub struct DiskQuotaCheck {
    cancel: CancelFunc,
    checker: Option<GoHandle<()>>,
}

impl DiskQuotaCheck {
    /// Stops the checker and waits for it to finish.
    pub fn stop(self) {}
}

impl Drop for DiskQuotaCheck {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(checker) = self.checker.take() {
            let _ = checker.join();
        }
    }
}

/// An engine that Go's deferred `closeAndCleanupEngine` closes and cleans up
/// when the import ends.
struct EngineCleanup<'a> {
    ti: &'a TableImporter,
    engine: OpenedEngine<'a>,
}

impl Drop for EngineCleanup<'_> {
    fn drop(&mut self) {
        self.ti.close_and_cleanup_engine(&self.engine);
    }
}

/// Go `config.SplitRegionSize`.
pub const SPLIT_REGION_SIZE: i64 = tidb_ingestor_ingestctrl::region_job::SPLIT_REGION_SIZE as i64;
/// Go `config.SplitRegionKeys`.
pub const SPLIT_REGION_KEYS: i64 = tidb_ingestor_ingestctrl::region_job::SPLIT_REGION_KEYS;
/// Go `DefaultDiskQuota`.
pub const DEFAULT_DISK_QUOTA: i64 = 50 << 30;

/// Go `GetImportRootDir`: `<temp-dir>/import-<port>`.
#[must_use]
pub fn get_import_root_dir(cfg: &tidb_config::config_tree::config::Config) -> std::path::PathBuf {
    std::path::Path::new(&cfg.temp_dir).join(format!("import-{}", cfg.port))
}

/// Go `prepareSortDir`: creates the import root, and removes a stale sort
/// directory of the same import.
pub fn prepare_sort_dir(
    e: &LoadDataController,
    id: &str,
    cfg: &tidb_config::config_tree::config::Config,
) -> Result<std::path::PathBuf, String> {
    let import_dir = get_import_root_dir(cfg);
    let sort_dir = import_dir.join(id);
    let import_dir_field = Field::string("import_dir", import_dir.display().to_string());
    let sort_dir_field = Field::string("sort_dir", sort_dir.display().to_string());
    let info = match std::fs::metadata(&import_dir) {
        Ok(info) => Some(info),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            e.logger.error("stat import dir failed", &[import_dir_field, tidb_logutil::zap_error(&err)]);
            return Err(err.to_string());
        }
    };
    if !info.as_ref().is_some_and(std::fs::Metadata::is_dir) {
        if info.is_some() {
            e.logger.warn("import dir is not a dir, remove it", &[import_dir_field.clone()]);
            std::fs::remove_file(&import_dir).map_err(|err| err.to_string())?;
        }
        e.logger.info("import dir not exists, create it", &[import_dir_field.clone()]);
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&import_dir).map_err(|err| {
            e.logger.error("failed to make dir", &[import_dir_field, tidb_logutil::zap_error(&err)]);
            err.to_string()
        })?;
    }
    match std::fs::metadata(&sort_dir) {
        Ok(_) => {
            e.logger.warn("sort dir already exists, remove it", &[sort_dir_field]);
            std::fs::remove_dir_all(&sort_dir).map_err(|err| err.to_string())?;
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            e.logger.error("stat sort dir failed", &[sort_dir_field, tidb_logutil::zap_error(&err)]);
            return Err(err.to_string());
        }
    }
    Ok(sort_dir)
}

/// Go `adjustDiskQuota`: at most 80% of the sort directory's disk; 0 means
/// that 80%.
#[must_use]
pub fn adjust_disk_quota(disk_quota: i64, sort_dir: &std::path::Path, logger: &Logger) -> i64 {
    let size = match tidb_lightning_common::get_storage_size(sort_dir) {
        Ok(size) => size,
        Err(err) => {
            logger.warn("failed to get storage size", &[tidb_logutil::zap_error(&err)]);
            if disk_quota != 0 {
                return disk_quota;
            }
            logger.info("use default quota instead", &[Field::new("quota", Value::I64(DEFAULT_DISK_QUOTA))]);
            return DEFAULT_DISK_QUOTA;
        }
    };
    let max_disk_quota = (size.capacity as f64 * 0.8) as i64;
    let quota = || [Field::string("quota", tidb_config_configtypes::human_size(max_disk_quota as f64))];
    if disk_quota == 0 {
        logger.info("use 0.8 of the storage size as default disk quota", &quota());
        max_disk_quota
    } else if disk_quota > max_disk_quota {
        logger.warn("disk quota is larger than 0.8 of the storage size, use 0.8 of the storage size instead", &quota());
        max_disk_quota
    } else {
        disk_quota
    }
}

impl LoadDataController {
    /// The sort directory of a local sort, prepared; `None` with global sort.
    fn local_sort_dir(&self, id: &str) -> Result<Option<std::path::PathBuf>, String> {
        // Classic FROM SELECT writes local engines even with an inherited cloud URI.
        let plan = &self.plan;
        if !(plan.is_local_sort() || plan.data_source_type == "query" && plan.query_source.is_none()) {
            return Ok(None);
        }
        prepare_sort_dir(self, id, &tidb_config::config_tree::config::get_global_config()).map(Some)
    }

    /// Go `getLocalBackendCfg`.
    #[must_use]
    pub fn get_local_backend_cfg(&self, data_dir: std::path::PathBuf) -> tidb_ingestor_ingestctrl::local::BackendConfig {
        tidb_ingestor_ingestctrl::local::BackendConfig {
            local_store_dir: data_dir,
            resource_group_name: String::new(),
            task_type: "ImportInto".to_owned(),
            worker_concurrency: self.plan.thread_cnt.into(),
            mem_table_size: 512 << 20,
            local_writer_mem_cache_size: 128 << 20,
            dupe_detect_enabled: false,
            kv_write_batch_size: 16 << 10,
            should_check_write_stall: true,
            pause_pd_scheduler_scope: tidb_ingestor_ingestctrl::local::PAUSE_PD_SCHEDULER_SCOPE_TABLE.into(),
            // Go `config.DefaultSwitchTiKVModeInterval` under Raft-KV2.
            raft_kv2_switch_mode_duration: if self.plan.is_raft_kv2 {
                tidb_ingestor_ingestctrl::tikv_mode::DEFAULT_SWITCH_TIKV_MODE_INTERVAL
            } else {
                std::time::Duration::ZERO
            },
            checkpoint_enabled: false,
        }
    }
}

/// Go `storeHelper`: the store's codec (`GetTiKVCodec`) and a zero
/// timestamp (`GetTS`), which a test backend reads instead of PD's. It has no
/// TiKV import service.
pub struct StoreHelper {
    /// Go `kvStore.GetCodec().GetKeyspace()`: the codec's keyspace prefix.
    keyspace: Vec<u8>,
}

fn no_import_service<T>() -> tidb_ingestor_ingestctrl::Result<T> {
    Err(tidb_ingestor_ingestctrl::Error::Other("the store helper has no TiKV import service".into()))
}

impl tidb_br::restore::split::SplitAndScatter for StoreHelper {
    fn split_keys_and_scatter(
        &self,
        _: &Context,
        _: &[Vec<u8>],
    ) -> tidb_br::errors::Result<Vec<tidb_br::restore::split::RegionInfo>> {
        no_import_service().map_err(|error| Arc::new(error) as _)
    }
    fn wait_regions_scattered(
        &self,
        _: &Context,
        regions: &[tidb_br::restore::split::RegionInfo],
    ) -> (usize, tidb_br::errors::Result<()>) {
        (regions.len(), no_import_service().map_err(|error| Arc::new(error) as _))
    }
}

impl tidb_br::restore::split::ScanRegions for StoreHelper {
    fn scan_regions(
        &self,
        _: &Context,
        _: &[u8],
        _: &[u8],
        _: usize,
    ) -> tidb_br::errors::Result<Vec<tidb_br::restore::split::RegionInfo>> {
        no_import_service().map_err(|error| Arc::new(error) as _)
    }
}

impl tidb_ingestor_ingestctrl::region_job::ImportClient for StoreHelper {
    fn write(
        &self,
        _: u64,
        _: Vec<tidb_proto::import_sstpb::WriteRequest>,
    ) -> tidb_ingestor_ingestctrl::Result<tidb_proto::import_sstpb::WriteResponse> {
        no_import_service()
    }
    fn multi_ingest(
        &self,
        _: &Context,
        _: u64,
        _: tidb_proto::import_sstpb::MultiIngestRequest,
    ) -> tidb_ingestor_ingestctrl::Result<tidb_proto::import_sstpb::IngestResponse> {
        no_import_service()
    }
    fn ingest(
        &self,
        _: &Context,
        _: u64,
        _: tidb_proto::import_sstpb::IngestRequest,
    ) -> tidb_ingestor_ingestctrl::Result<tidb_proto::import_sstpb::IngestResponse> {
        no_import_service()
    }
    fn duplicate_detect(
        &self,
        _: u64,
        _: tidb_proto::import_sstpb::DuplicateDetectRequest,
        _: &mut (dyn FnMut(tidb_proto::import_sstpb::DuplicateDetectResponse) -> tidb_ingestor_ingestctrl::Result<()> + Send),
    ) -> tidb_ingestor_ingestctrl::Result<()> {
        no_import_service()
    }
    /// Go `GetTS`: zero.
    fn get_ts(&self) -> tidb_ingestor_ingestctrl::Result<u64> {
        Ok(0)
    }
    /// Go `tikv.Codec.GetAPIVersion`: V2 under a keyspace, else V1.
    fn api_version(&self) -> i32 {
        if self.keyspace.is_empty() { 0 } else { 2 }
    }
    /// Go `tikv.Codec.EncodeKey`: the keyspace prefix, then the key.
    fn encode_key(&self, key: &[u8]) -> Vec<u8> {
        [self.keyspace.as_slice(), key].concat()
    }
}

impl TableImporter {
    /// Go `NewTableImporterForTest`: a table importer over a test backend or
    /// ingestor of the store helper of `keyspace`.
    ///
    /// # Errors
    /// The sort directory could not be prepared.
    pub fn new_for_test(ctx: &Context, controller: LoadDataController, id: &str, keyspace: Vec<u8>) -> Result<Self, String> {
        let helper = Arc::new(StoreHelper { keyspace: keyspace.clone() });
        let ingest = match controller.local_sort_dir(id)? {
            Some(dir) => Ingest::Backend(
                Backend::new_for_test(ctx, controller.get_local_backend_cfg(dir), helper).map_err(|e| e.to_string())?,
            ),
            None => Ingest::Ingestor(Ingestor::new_for_test(ctx, controller.get_local_backend_cfg(Default::default()), helper)),
        };
        Ok(Self::over(controller, id, ingest, keyspace, 0))
    }

    /// Go `NewTableImporter` over the store's import client. `keyspace` is
    /// the store codec's keyspace prefix.
    ///
    /// # Errors
    /// The sort directory could not be prepared, or the stores refuse the
    /// import.
    pub fn new(
        ctx: &Context,
        controller: LoadDataController,
        id: &str,
        import_client: Arc<dyn tidb_ingestor_ingestctrl::region_job::ImportClient>,
        keyspace: Vec<u8>,
    ) -> Result<Self, String> {
        let (ingest, disk_quota) = match controller.local_sort_dir(id)? {
            Some(dir) => {
                let cfg = controller.get_local_backend_cfg(dir.clone());
                let backend = Backend::new(ctx, cfg, import_client).map_err(|e| e.to_string())?;
                (Ingest::Backend(backend), adjust_disk_quota(controller.plan.disk_quota, &dir, &controller.logger))
            }
            None => {
                let cfg = controller.get_local_backend_cfg(Default::default());
                (Ingest::Ingestor(Ingestor::new(ctx, cfg, import_client).map_err(|e| e.to_string())?), 0)
            }
        };
        Ok(Self::over(controller, id, ingest, keyspace, disk_quota))
    }

    fn over(controller: LoadDataController, id: &str, ingest: Ingest, keyspace: Vec<u8>, disk_quota: i64) -> Self {
        let (table_info, allocators) = {
            let meta = controller.table.read_meta();
            let table_info = TableInfo { id: meta.id, name: meta.name.original().to_owned() };
            (table_info, PanickingAllocators::new(meta.sep_auto_inc()))
        };
        let ti = Self {
            logger: controller.logger.with_fields(&[Field::string("import-id", id)]),
            table_info,
            controller,
            id: id.to_owned(),
            ingest,
            keyspace,
            allocators,
            region_split_size: 2 * SPLIT_REGION_SIZE,
            region_split_keys: 2 * SPLIT_REGION_KEYS,
            disk_quota,
            disk_quota_lock: RwLock::new(()),
            chunk_ch: Mutex::new(None),
        };
        // Go `StoreWriteBWLimit`.
        ti.ingestor().update_write_speed_limit(ti.controller.plan.max_write_speed);
        ti
    }

    /// Go `Backend`: the backend, when the importer uses local engines.
    #[must_use]
    pub fn backend(&self) -> Option<&Backend> {
        match &self.ingest {
            Ingest::Backend(backend) => Some(backend),
            Ingest::Ingestor(_) => None,
        }
    }

    /// Go `ti.backend` where only a local sort goes.
    fn local_backend(&self) -> &Backend {
        self.backend().expect("only a local sort has local engines")
    }

    /// Go `Ingestor`: the ingest controller shared by local and global sort.
    #[must_use]
    pub fn ingestor(&self) -> &Arc<Ingestor> {
        match &self.ingest {
            Ingest::Backend(backend) => backend,
            Ingest::Ingestor(ingestor) => ingestor,
        }
    }

    /// The importer's logger, which names the table and the import.
    #[must_use]
    pub fn logger(&self) -> &Logger {
        &self.logger
    }

    /// Go `SetSelectedChunkCh`: sets the channel the selected rows come from.
    pub fn set_selected_chunk_ch(&self, ch: Receiver<QueryChunk>) {
        *self.chunk_ch.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(ch);
    }

    /// Go `ti.chunkCh`.
    pub(crate) fn selected_chunk_ch(&self) -> Option<Receiver<QueryChunk>> {
        self.chunk_ch.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// Go `Allocators().Get(tp).Base()` of the row ID, auto-increment and
    /// auto-random allocators, as `PostProcess` rebases them.
    #[must_use]
    pub fn max_ids(&self) -> std::collections::BTreeMap<tidb_lightning_backend_kv::AllocatorType, i64> {
        use tidb_lightning_backend_kv::AllocatorType;
        [AllocatorType::RowId, AllocatorType::AutoIncrement, AllocatorType::AutoRandom]
            .into_iter()
            .map(|tp| (tp, self.allocators.get(tp).base()))
            .collect()
    }
}

/// A backend's error as Go's caller sees it.
#[must_use]
pub fn backend_error(error: tidb_lightning_backend::Error) -> ChunkError {
    match error.cause.as_ref().and_then(|cause| cause.downcast_ref::<tidb_ingestor_ingestctrl::Error>()) {
        Some(tidb_ingestor_ingestctrl::Error::Ingest(e) | tidb_ingestor_ingestctrl::Error::IngestRegion { error: e, .. }) => {
            ChunkError(Arc::new(e.clone()))
        }
        Some(tidb_ingestor_ingestctrl::Error::Source(e)) => ChunkError(Arc::clone(e)),
        _ => ChunkError(Arc::new(error)),
    }
}

/// Go `GetBackoffWeight`: the plan's `tidb_backoff_weight` when larger than
/// the checksum's default.
#[must_use]
pub fn get_backoff_weight(plan: &super::Plan) -> i64 {
    let default = tidb_ingestor_ingestctrl::checksum::DEFAULT_BACKOFF_WEIGHT;
    plan.important_sys_vars
        .get("tidb_backoff_weight")
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|w| *w > default)
        .unwrap_or(default)
}

/// A failed Go `VerifyChecksum`.
#[derive(Debug)]
pub enum VerifyChecksumError {
    /// The remote checksum could not be read, or the allocators could not be
    /// rebased before it.
    Driver(crate::DriverError),
    /// Go `common.ErrChecksumMismatch`, kept as the normalized error so the
    /// DXF retry check sees its ID like Go's `*errors.Error`.
    Mismatch(tidb_terror::TerrorError),
}

impl VerifyChecksumError {
    /// The error itself.
    #[must_use]
    pub fn as_std(&self) -> &(dyn std::error::Error + 'static) {
        match self {
            Self::Driver(error) => error,
            Self::Mismatch(error) => error,
        }
    }
}

impl From<crate::DriverError> for VerifyChecksumError {
    fn from(error: crate::DriverError) -> Self {
        Self::Driver(error)
    }
}

impl From<VerifyChecksumError> for crate::DriverError {
    fn from(error: VerifyChecksumError) -> Self {
        match error {
            VerifyChecksumError::Driver(error) => error,
            // Go's lightning errors have no MySQL code: the client sees 1105
            // with the `[RFC code]` text.
            VerifyChecksumError::Mismatch(error) => super::import::plain(error.to_string()),
        }
    }
}

/// Go `VerifyChecksum`: compares the local checksum with the remote one
/// under the plan's `checksum_table` level.
pub fn verify_checksum(
    ctx: &Context,
    plan: &super::Plan,
    local: &tidb_lightning_verification::KvChecksum,
    logger: &Logger,
    get_remote: impl FnOnce() -> Result<tidb_ingestor_ingestctrl::checksum::RemoteChecksum, crate::DriverError>,
) -> Result<(), VerifyChecksumError> {
    use super::PostOpLevel;
    let checksum = |key| [Field::new(key, local.marshal_log_object())];
    if plan.checksum == PostOpLevel::Off {
        logger.info("checksum turned off, skip", &checksum("checksum"));
        return Ok(());
    }
    logger.info("local checksum", &checksum("checksum"));
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/importer/waitCtxDone").is_some() {
        let _ = ctx.done().recv();
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/importer/retryableError").is_some() {
        return Err(super::import::plain(tidb_lightning_common::WriteTooSlow.to_string()).into());
    }
    let remote = match get_remote() {
        Ok(remote) => remote,
        Err(e) if plan.checksum != PostOpLevel::Optional => return Err(e.into()),
        Err(e) => {
            logger.warn("get remote checksum failed, will skip this error and go on", &[tidb_logutil::zap_error(&e)]);
            return Ok(());
        }
    };
    if remote.is_equal(local) {
        logger.info("checksum pass", &checksum("local"));
        return Ok(());
    }
    let mismatch = tidb_lightning_common::errors::ERR_CHECKSUM_MISMATCH.gen_with_stack_by_args(&[
        remote.checksum.into(),
        local.sum().into(),
        remote.total_kvs.into(),
        local.sum_kvs().into(),
        remote.total_bytes.into(),
        local.sum_size().into(),
    ]);
    if plan.checksum == PostOpLevel::Optional {
        logger.warn(
            "verify checksum failed, but checksum is optional, will skip it",
            &[tidb_logutil::zap_error(&mismatch)],
        );
        return Ok(());
    }
    Err(VerifyChecksumError::Mismatch(mismatch))
}

/// The session `RemoteChecksumTableBySQL` runs `ADMIN CHECKSUM TABLE` in.
pub trait ChecksumSession {
    /// Go `sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), sql)`.
    fn exec_sql(&self, sql: &str) -> Result<Vec<Vec<tidb_datatype::Datum>>, crate::DriverError>;
    /// Go `GetSessionVars().SetSystemVar(name, value)`.
    fn set_system_var(&self, name: &str, value: &str) -> Result<(), crate::DriverError>;
    /// Go `GetSessionVars().DistSQLScanConcurrency()`.
    fn distsql_scan_concurrency(&self) -> usize;
    /// Go `GetSessionVars().SetDistSQLScanConcurrency(n)`.
    fn set_distsql_scan_concurrency(&self, n: usize);
    /// Go `GetSessionVars().SQLKiller`.
    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller>;
}

/// Go `RemoteChecksumTableBySQL`: `ADMIN CHECKSUM TABLE`, retried up to 3
/// times on a retryable error with the scan concurrency halved each time.
/// The statement is interrupted when `ctx` ends.
pub fn remote_checksum_table_by_sql(
    ctx: &Context,
    se: &dyn ChecksumSession,
    plan: &super::Plan,
    logger: &Logger,
) -> Result<tidb_ingestor_ingestctrl::checksum::RemoteChecksum, crate::DriverError> {
    use tidb_ingestor_ingestctrl::checksum::{RemoteChecksum, MIN_DISTSQL_SCAN_CONCURRENCY};
    let table_name = plan.table_info.as_ref().map(|t| t.name.lowercase().to_owned()).unwrap_or_default();
    let sql = format!("ADMIN CHECKSUM TABLE {}", tidb_lightning_common::unique_table(&plan.db_name, &table_name));
    let killer = se.sql_killer();
    let backup = se.distsql_scan_concurrency();
    let mut factor = 1;
    let mut result = Err(super::import::plain("checksum not run"));
    for i in 0..3 {
        result = (|| {
            // Increase the backoff weight.
            let backoff_weight = get_backoff_weight(plan);
            logger.info("set backoff weight", &[Field::new("weight", Value::I64(backoff_weight))]);
            if let Err(e) = se.set_system_var("tidb_backoff_weight", &backoff_weight.to_string()) {
                logger.warn("set tidb_backoff_weight failed", &[tidb_logutil::zap_error(&e)]);
            }
            let new_concurrency = (plan.distsql_scan_concurrency / factor).max(MIN_DISTSQL_SCAN_CONCURRENCY);
            logger.info(
                "checksum with adjusted distsql scan concurrency",
                &[Field::new("concurrency", Value::I64(new_concurrency as i64))],
            );
            se.set_distsql_scan_concurrency(new_concurrency);
            let rows = killer.interrupt_when(ctx.done(), || se.exec_sql(&sql))?;
            let row = rows.first().ok_or_else(|| super::import::plain("empty checksum result"))?;
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/importer/errWhenChecksum").is_some() {
                return Err(super::import::plain(
                    "occur an error when checksum, coprocessor task terminated due to exceeding the deadline",
                ));
            }
            let text = |i: usize| row.get(i).and_then(|d| d.sql_string().ok()).unwrap_or_default();
            Ok(RemoteChecksum {
                schema: text(0),
                table: text(1),
                checksum: row.get_uint64(2),
                total_kvs: row.get_uint64(3),
                total_bytes: row.get_uint64(4),
            })
        })();
        match &result {
            Err(e) if tidb_lightning_common::is_retryable_error(&e.clone().to_mysql_error()) => {
                factor *= 2;
                logger.warn("retry checksum table", &[Field::new("retry count", Value::I64(i + 1)), tidb_logutil::zap_error(e)]);
            }
            _ => break,
        }
    }
    se.set_distsql_scan_concurrency(backup);
    result
}

/// What Go's `RebaseTableAllocators` reaches through the store: rebasing
/// one global allocator of the table.
pub trait AllocatorRebaser {
    /// Go `autoid.NewAllocator(...).Rebase(ctx, base, false)` for the
    /// allocator `tp` of the table, unsigned as `unsigned`, with Go's
    /// `CustomAutoIncCacheOption(cache)`.
    fn rebase(
        &self,
        db_id: i64,
        table: &tidb_model::TableInfo,
        tp: tidb_lightning_backend_kv::AllocatorType,
        unsigned: bool,
        cache: i64,
        base: i64,
    ) -> Result<(), crate::DriverError>;
}

/// Go `GetGlobalAutoIDAlloc`'s allocator choice: `(type, unsigned, cache)`
/// of each global allocator of the table.
pub fn get_global_auto_id_alloc_types(
    db_id: i64,
    table: &tidb_model::TableInfo,
) -> Result<Vec<(tidb_lightning_backend_kv::AllocatorType, bool, i64)>, String> {
    use tidb_lightning_backend_kv::AllocatorType;
    if db_id == 0 {
        return Err("internal error: dbID should not be 0".to_owned());
    }
    let has_row_id = tidb_lightning_common::table_has_auto_row_id(table);
    let has_auto_inc = table.get_auto_increment_col_info().is_some();
    let unsigned_inc = table.is_auto_inc_col_unsigned();
    if has_row_id || has_auto_inc {
        let mut allocators = Vec::with_capacity(2);
        if table.sep_auto_inc() && has_auto_inc {
            allocators.push((AllocatorType::AutoIncrement, unsigned_inc, 1));
        }
        allocators.push((AllocatorType::RowId, unsigned_inc, 2));
        return Ok(allocators);
    }
    if table.contains_auto_random_bits() {
        return Ok(vec![(AllocatorType::AutoRandom, table.is_auto_random_bit_col_unsigned(), 2)]);
    }
    Err(format!("internal error: table {} has no auto ID", table.name.original()))
}

/// Go `RebaseAllocatorBases`: each global allocator rebased to the
/// imported rows' maximum IDs.
pub fn rebase_allocator_bases(
    rebaser: &dyn AllocatorRebaser,
    max_ids: &std::collections::BTreeMap<tidb_lightning_backend_kv::AllocatorType, i64>,
    plan: &super::Plan,
    logger: &Logger,
) -> Result<(), crate::DriverError> {
    use tidb_lightning_backend_kv::AllocatorType;
    let ids: Vec<String> = max_ids
        .iter()
        .map(|(tp, id)| {
            // Go `autoid.AllocatorType`'s values.
            let code = match tp {
                AllocatorType::RowId => 0,
                AllocatorType::AutoIncrement => 1,
                AllocatorType::AutoRandom => 2,
            };
            format!("\"{code}\":{id}")
        })
        .collect();
    let logger = logger.with_fields(&[Field::new("maxIDs", Value::Reflect(format!("{{{}}}", ids.join(","))))]);
    let task = tidb_lightning_log::begin_logutil_task(logger, "rebase allocators");
    let result = rebase_table_allocators(rebaser, max_ids, plan);
    task.end(tidb_log::Level::Error, result.as_ref().err().map(|e| e as &(dyn std::error::Error + 'static)), &[]);
    result
}

/// Go `common.RebaseTableAllocators` over the plan's table, which may have no
/// auto ID.
fn rebase_table_allocators(
    rebaser: &dyn AllocatorRebaser,
    max_ids: &std::collections::BTreeMap<tidb_lightning_backend_kv::AllocatorType, i64>,
    plan: &super::Plan,
) -> Result<(), crate::DriverError> {
    let Some(table) = plan.desired_table_info.as_ref() else { return Ok(()) };
    if !tidb_lightning_common::table_has_auto_id(table) {
        return Ok(());
    }
    for (tp, unsigned, cache) in get_global_auto_id_alloc_types(plan.db_id, table).map_err(super::import::plain)? {
        if let Some(base) = max_ids.get(&tp) {
            rebaser.rebase(plan.db_id, table, tp, unsigned, cache, *base)?;
        }
    }
    Ok(())
}

/// Go `PostProcess`: rebases the allocators, then verifies the checksum.
pub fn post_process(
    ctx: &Context,
    se: &dyn ChecksumSession,
    rebaser: &dyn AllocatorRebaser,
    max_ids: &std::collections::BTreeMap<tidb_lightning_backend_kv::AllocatorType, i64>,
    plan: &super::Plan,
    local_checksum: &KvGroupChecksum,
    logger: &Logger,
) -> Result<(), VerifyChecksumError> {
    let task = tidb_lightning_log::begin_logutil_task(
        logger.with_fields(&[Field::new("checksum", local_checksum.marshal_log_object())]),
        "post process",
    );
    let result = rebase_allocator_bases(rebaser, max_ids, plan, logger).map_err(VerifyChecksumError::from).and_then(|()| {
        verify_checksum(ctx, plan, &local_checksum.merged_checksum(), logger, || remote_checksum_table_by_sql(ctx, se, plan, logger))
    });
    task.end(tidb_log::Level::Error, result.as_ref().err().map(VerifyChecksumError::as_std), &[]);
    result
}

fn source_type_of(t: i32) -> SourceType {
    match t {
        x if x == SourceType::SQL as i32 => SourceType::SQL,
        x if x == SourceType::CSV as i32 => SourceType::CSV,
        x if x == SourceType::Parquet as i32 => SourceType::Parquet,
        _ => SourceType::Ignore,
    }
}

fn compression_of(c: i32) -> Compression {
    match c {
        1 => Compression::GZ,
        2 => Compression::LZ4,
        3 => Compression::ZStd,
        4 => Compression::XZ,
        5 => Compression::LZO,
        6 => Compression::Snappy,
        _ => Compression::None,
    }
}

impl Chunk {
    /// Go `toSourceFileMeta`.
    #[must_use]
    pub fn to_source_file_meta(&self) -> SourceFileMeta {
        SourceFileMeta {
            path: self.path.clone(),
            r#type: source_type_of(self.r#type),
            compression: compression_of(self.compression),
            file_size: self.file_size,
            parquet_meta: self.parquet_meta.clone(),
            ..SourceFileMeta::default()
        }
    }
}

impl LoadDataController {
    /// Go `calculateSubtaskCnt`.
    #[must_use]
    pub fn calculate_subtask_cnt(&self) -> usize {
        let max_engine_size = self.plan.max_engine_size;
        let total_size = self.total_real_size;
        let mut subtask_count = if total_size <= max_engine_size {
            1.0
        } else {
            (total_size as f64 / max_engine_size as f64).round()
        };
        if self.plan.is_global_sort() && self.execute_nodes_cnt > 0 {
            let nodes = self.execute_nodes_cnt as f64;
            subtask_count = (subtask_count / nodes).ceil() * nodes;
        }
        subtask_count as usize
    }

    /// Go `getAdjustedMaxEngineSize`.
    #[must_use]
    pub fn get_adjusted_max_engine_size(&self) -> i64 {
        let subtask_count = self.calculate_subtask_cnt();
        (self.total_real_size as f64 / subtask_count as f64).ceil() as i64
    }

    /// Go `SetExecuteNodeCnt`.
    pub fn set_execute_node_cnt(&mut self, cnt: usize) {
        self.execute_nodes_cnt = cnt;
    }

    /// Go `toMyDumpFiles`.
    fn to_mydump_files(&self) -> Vec<tidb_lightning_mydump::FileInfo> {
        let table_name = tidb_lightning_mydump::FilterTable {
            schema: self.plan.db_name.clone(),
            name: self.table.read_meta().name.original().to_owned(),
        };
        self.data_files
            .iter()
            .map(|f| tidb_lightning_mydump::FileInfo { table_name: table_name.clone(), file_meta: f.clone() })
            .collect()
    }

    /// Go `PopulateChunks`: the data files split into regions, grouped by
    /// engine; the index engine has no chunk.
    pub fn populate_chunks(
        &self,
        ctx: &Context,
    ) -> Result<std::collections::BTreeMap<i32, Vec<Chunk>>, String> {
        let logger = self.logger.with_fields(&[
            Field::new("executeNodesCnt", Value::I64(self.execute_nodes_cnt as i64)),
            Field::new("totalFileSize", Value::I64(self.plan.total_file_size)),
        ]);
        let task = tidb_lightning_log::begin_logutil_task(logger, "populate chunks");
        let result = self.make_engine_chunks(ctx);
        let err = result.as_ref().err().map(|e| ChunkError::from(e.clone()));
        let subtask_cnt = result.as_ref().map_or(0, std::collections::BTreeMap::len);
        task.end(
            tidb_log::Level::Error,
            err.as_ref().map(|e| e.0.as_ref() as &(dyn std::error::Error + 'static)),
            &[Field::new("subtaskCnt", Value::I64(subtask_cnt as i64))],
        );
        result
    }

    /// The body of Go `PopulateChunks`.
    fn make_engine_chunks(&self, ctx: &Context) -> Result<std::collections::BTreeMap<i32, Vec<Chunk>>, String> {
        let meta = self.table.read_meta().clone();
        let table_meta = tidb_lightning_mydump::MDTableMeta {
            db: self.plan.db_name.clone(),
            name: meta.name.original().to_owned(),
            data_files: self.to_mydump_files(),
            ..Default::default()
        };
        let store = self.data_store.clone().ok_or_else(|| "the import has no data store".to_owned())?;
        let adjusted_max_engine_size = self.get_adjusted_max_engine_size();
        self.logger.info(
            "adjust max engine size",
            &[
                Field::new("before", Value::I64(self.plan.max_engine_size)),
                Field::new("after", Value::I64(adjusted_max_engine_size)),
            ],
        );
        let cfg = tidb_lightning_mydump::DataDivideConfig {
            column_cnt: meta.columns.len(),
            engine_data_size: adjusted_max_engine_size,
            max_chunk_size: tidb_lightning_mydump::region::MAX_REGION_SIZE,
            concurrency: self.plan.thread_cnt,
            engine_concurrency: 0,
            batch_import_ratio: 0.0,
            store,
            table_meta,
            skip_parquet_row_count: tidb_lightning_common::skip_read_row_count(&meta),
            strict_format: self.plan.split_file,
            data_character_set: self.plan.charset.clone().unwrap_or_default(),
            data_invalid_char_replace: "\u{FFFD}".to_owned(),
            read_block_size: tidb_lightning_mydump::READ_BLOCK_SIZE as i64,
            csv: self.generate_csv_config(),
        };
        let regions = tidb_lightning_mydump::make_table_regions(ctx, &cfg)
            .inspect_err(|err| self.logger.error("populate chunks failed", &[tidb_logutil::zap_error(err)]))?;
        let timestamp = tidb_goruntime::time::unix_now();
        let mut engine_chunks: std::collections::BTreeMap<i32, Vec<Chunk>> = std::collections::BTreeMap::new();
        for region in regions {
            engine_chunks.entry(region.engine_id).or_default().push(Chunk {
                path: region.file_meta.path.clone(),
                file_size: region.file_meta.file_size,
                offset: region.chunk.offset,
                end_offset: region.chunk.end_offset,
                prev_row_id_max: region.chunk.prev_row_id_max,
                row_id_max: region.chunk.row_id_max,
                r#type: region.file_meta.r#type as i32,
                compression: region.file_meta.compression as i32,
                timestamp,
                parquet_meta: region.file_meta.parquet_meta.clone(),
            });
        }
        engine_chunks.insert(INDEX_ENGINE_ID, Vec::new());
        Ok(engine_chunks)
    }
}

impl LoadDataController {
    /// Go `FullTableName`: `` `db`.`table` ``.
    #[must_use]
    pub fn full_table_name(&self) -> String {
        tidb_lightning_common::unique_table(&self.plan.db_name, self.table.read_meta().name.original())
    }

    /// Go `getParser`: the chunk's parser, past the ignored lines of a
    /// chunk at the start of its file, else at the chunk's offset.
    pub fn get_parser(&self, ctx: &Context, chunk: &Chunk) -> Result<Box<dyn Parser + Send>, String> {
        let store = self.data_store.clone().ok_or_else(|| "the import has no data store".to_owned())?;
        let file_meta = chunk.to_source_file_meta();
        let info = super::LoadDataReaderInfo {
            opener: Box::new(|ctx| {
                let cfg = tidb_objstore::compressedio::DecompressConfig { zstd_decode_concurrency: 1 };
                tidb_lightning_mydump::open_reader(ctx, &file_meta, &store, cfg).map_err(super::plain_error)
            }),
            remote: Some(&file_meta),
        };
        let mut parser =
            super::new_load_data_parser(ctx, &self.plan, &self.generate_csv_config(), Some(&store), info)
                .map_err(|e| e.error_string())?;
        if chunk.offset == 0 {
            super::handle_skip_n_rows(parser.as_mut(), self.plan.ignore_lines).map_err(|e| e.to_string())?;
            parser.set_row_id(chunk.prev_row_id_max);
        } else {
            parser.set_pos(chunk.offset, chunk.prev_row_id_max).map_err(|e| e.to_string())?;
        }
        Ok(parser)
    }

    /// Go `getKVEncoder`.
    pub fn get_kv_encoder(&self, chunk: &Chunk, allocators: PanickingAllocators) -> Result<TableKVEncoder, String> {
        let cfg = EncodingConfig {
            session_options: SessionOptions {
                sql_mode: self.plan.sql_mode,
                timestamp: chunk.timestamp,
                sys_vars: self.plan.important_sys_vars.clone(),
                auto_random_seed: chunk.prev_row_id_max,
                ..SessionOptions::default()
            },
            path: chunk.path.clone(),
            table: self.table.read_meta().clone(),
            use_identity_auto_row_id: false,
        };
        TableKVEncoder::new(&cfg, self, allocators).map_err(|e| e.to_string())
    }
}

impl TableImporter {
    /// Go `getKVEncoder`.
    pub fn get_kv_encoder(&self, chunk: &Chunk) -> Result<TableKVEncoder, String> {
        self.controller.get_kv_encoder(chunk, self.allocators.clone())
    }

    /// Go `GetKVEncoderForDupResolve`.
    pub fn get_kv_encoder_for_dup_resolve(&self) -> Result<TableKVEncoder, String> {
        let cfg = EncodingConfig {
            session_options: SessionOptions {
                sql_mode: self.controller.plan.sql_mode,
                sys_vars: self.controller.plan.important_sys_vars.clone(),
                ..SessionOptions::default()
            },
            path: String::new(),
            table: self.controller.table.read_meta().clone(),
            use_identity_auto_row_id: true,
        };
        TableKVEncoder::new_for_dup_resolve(&cfg, &self.controller, self.allocators.clone()).map_err(|e| e.to_string())
    }

    /// Go `EstimateParquetReaderMemory`: the memory of parsing the Parquet
    /// file at `path`.
    pub fn estimate_parquet_reader_memory(&self, ctx: &Context, path: &str, file_size: i64) -> Result<i64, String> {
        let store = self.controller.data_store.clone().ok_or("the data store is not open")?;
        tidb_dumpformat_parquetfile::estimate_parquet_reader_memory(ctx, store, path, file_size)
    }

    /// Go `GetKeySpace`.
    #[must_use]
    pub fn key_space(&self) -> &[u8] {
        &self.keyspace
    }

    fn engine_manager(&self) -> EngineManager<'_> {
        EngineManager::new(self.local_backend())
    }

    /// Go `OpenIndexEngine`. The Rust local engine has no compaction, so
    /// Go's compaction threshold is not computed.
    pub fn open_index_engine(&self, ctx: &Context, engine_id: i32) -> Result<OpenedEngine<'_>, String> {
        let cfg = EngineConfig { table_info: self.table_info.clone(), ..EngineConfig::default() };
        self.engine_manager()
            .open_engine(ctx, &cfg, &self.controller.full_table_name(), engine_id)
            .map_err(|e| e.to_string())
    }

    /// Go `OpenDataEngine`.
    pub fn open_data_engine(&self, ctx: &Context, engine_id: i32) -> Result<OpenedEngine<'_>, String> {
        let cfg = EngineConfig { table_info: self.table_info.clone(), ..EngineConfig::default() };
        self.engine_manager()
            .open_engine(ctx, &cfg, &self.controller.full_table_name(), engine_id)
            .map_err(|e| e.to_string())
    }

    /// Go `ImportAndCleanup`: imports and cleans the engine; returns the
    /// data engine's imported KV count.
    ///
    /// # Errors
    /// The import failed, a duplicate key as [`Self::import_error`] says, or
    /// the cleanup failed.
    pub fn import_and_cleanup(&self, ctx: &Context, closed: &ClosedEngine<'_>) -> Result<i64, ChunkError> {
        let mut import_err = closed.import(ctx, self.region_split_size, self.region_split_keys).err();
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/importer/mockDataEngineImportErr", &mut import_err);
        let kv_count = if closed.id() == INDEX_ENGINE_ID {
            0
        } else {
            self.local_backend().get_imported_kv_count(*closed.uuid().as_bytes())
        };
        let cleanup_err = closed.cleanup(ctx).err().map(backend_error);
        match (import_err.map(|e| self.import_error(e)), cleanup_err) {
            (None, None) => Ok(kv_count),
            (Some(error), None) | (None, Some(error)) => Err(error),
            // Go `multierr.Combine`.
            (Some(a), Some(b)) => Err(format!("{a}; {b}").into()),
        }
    }

    /// An engine import's error: a duplicate key becomes the conflicting
    /// row's error (`ingestctrl.ConvertToErrFoundConflictRecords`). Like Go,
    /// any other error is the one the backend raised, so its class and cause
    /// stay readable.
    fn import_error(&self, error: tidb_lightning_backend::Error) -> ChunkError {
        match tidb_ingestor_ingestctrl::duplicate::convert_to_err_found_conflict_records(&error, &self.controller.table) {
            Some(converted) => backend_error(tidb_lightning_backend::Error::from_cause(converted)),
            None => backend_error(error),
        }
    }

    /// Go `StartDiskQuotaCheck`: checks the disk quota in the background until
    /// the result is stopped or dropped.
    #[must_use]
    pub fn start_disk_quota_check(self: &Arc<Self>, ctx: &Context) -> DiskQuotaCheck {
        let (ctx, cancel) = Context::with_cancel(ctx);
        let ti = Arc::clone(self);
        let checker = tidb_goruntime::goroutine::spawn(move || {
            let (group, ctx) = ErrorGroupWithRecover::with_ctx(&ctx, ChunkError::from);
            group.run(|| {
                ti.check_disk_quota(&ctx);
                Ok(())
            });
        });
        DiskQuotaCheck { cancel, checker: Some(checker) }
    }

    /// Go `CheckDiskQuota`: while the local engines exceed the disk quota,
    /// blocks all writes and imports the largest engines.
    pub fn check_disk_quota(&self, ctx: &Context) {
        let backend = self.local_backend();
        // Kept over the rounds while every large engine is importing.
        let mut write_lock = None;
        self.logger.info(
            "start checking disk quota",
            &[Field::string("disk-quota", tidb_config_configtypes::bytes_size(self.disk_quota as f64))],
        );
        while !ctx.sleep(Duration::from_millis(CHECK_DISK_QUOTA_INTERVAL_MS.load(Ordering::Relaxed))) {
            let (large_engines, in_progress_large_engines, total_disk_size, total_mem_size) =
                tidb_ingestor_ingestctrl::disk_quota::check_disk_quota(backend, self.disk_quota);
            if large_engines.is_empty() && in_progress_large_engines == 0 {
                write_lock = None;
                continue;
            }
            self.logger.warn(
                "disk quota exceeded",
                &[
                    Field::new("diskSize", Value::I64(total_disk_size)),
                    Field::new("memSize", Value::I64(total_mem_size)),
                    Field::new("quota", Value::I64(self.disk_quota)),
                    Field::new("largeEnginesCount", Value::I64(large_engines.len() as i64)),
                    Field::new("inProgressLargeEnginesCount", Value::I64(in_progress_large_engines as i64)),
                ],
            );
            if write_lock.is_none() {
                write_lock = Some(self.disk_quota_lock.write().unwrap_or_else(std::sync::PoisonError::into_inner));
            }
            if large_engines.is_empty() {
                self.logger.warn("all large engines are already importing, keep blocking all writes", &[]);
                continue;
            }
            if let Err(err) = backend.flush_all_engines() {
                self.logger.error(
                    "flush engine for disk quota failed, check again later",
                    tidb_lightning_log::short_error(Some(&err)).as_slice(),
                );
                write_lock = None;
                continue;
            }
            // At this point, all engines are synchronized on disk. Every large
            // engine is imported one by one; one that fails keeps its data
            // and is tried again next time.
            let mut import_errs = Vec::new();
            for engine in large_engines {
                // Use a larger split region size to avoid split the same region by many times.
                match backend.unsafe_import_and_reset(
                    ctx,
                    engine,
                    SPLIT_REGION_SIZE * MAX_SPLIT_REGION_SIZE_RATIO,
                    SPLIT_REGION_KEYS * MAX_SPLIT_REGION_SIZE_RATIO,
                ) {
                    Ok(()) => tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/executor/importer/afterDiskQuotaImport",
                        &mut (),
                    ),
                    Err(err) => import_errs.push(self.import_error(err).to_string()),
                }
            }
            if !import_errs.is_empty() {
                self.logger.error(
                    "import large engines failed, check again later",
                    &[Field::string("error", import_errs.join("; "))],
                );
            }
            write_lock = None;
        }
    }

    /// Go `closeAndCleanupEngine`.
    fn close_and_cleanup_engine(&self, engine: &OpenedEngine<'_>) {
        // The outer context might be done, so a new one is made here.
        let (ctx, _cancel) = Context::with_timeout(&Context::background(), Duration::from_secs(5 * 60));
        let closed_engine = match engine.close(&ctx) {
            Ok(closed_engine) => closed_engine,
            Err(err) => {
                self.logger.error("close engine failed", &[tidb_logutil::zap_error(&err)]);
                return;
            }
        };
        if let Err(err) = closed_engine.cleanup(&ctx) {
            self.logger.error("cleanup engine failed", &[tidb_logutil::zap_error(&err)]);
        }
    }

    /// Go `ImportSelectedRows` up to its `PostProcess`: `thread_cnt`
    /// workers encode the rows of the selected chunk channel into one data
    /// and one index engine, which are then imported. Returns the data
    /// engine's imported KV count, the local checksum and the allocators'
    /// bases for [`post_process`], which the caller runs with its session.
    ///
    /// # Errors
    /// A row failed to encode, or an engine failed to import.
    pub fn import_selected_rows(self: &Arc<Self>, ctx: &Context) -> Result<SelectedRowsImported, ChunkError> {
        let labels = std::collections::HashMap::from([(tidb_dxf::TASK_ID_LABEL_NAME.to_owned(), self.id.clone())]);
        let metrics = tidb_metrics::import::RegisteredImportMetrics::new(tidb_promutil::new_default_factory().as_ref(), labels);
        let ctx = &tidb_lightning_metric::with_common_metric(ctx, metrics.common());

        let data_engine = EngineCleanup { ti: self, engine: self.open_data_engine(ctx, 1)? };
        let index_engine = EngineCleanup { ti: self, engine: self.open_index_engine(ctx, INDEX_ENGINE_ID)? };

        let checksum = Mutex::new(KvGroupChecksum::with_keyspace(&self.keyspace));
        let disk_quota_check = self.start_disk_quota_check(ctx);
        let (group, group_ctx) = ErrorGroupWithRecover::with_ctx(ctx, ChunkError::from);
        tidb_goruntime::thread::scope(|scope| {
            for _ in 0..self.controller.plan.thread_cnt {
                scope.spawn(|| {
                    group.run(|| {
                        let mut chunk_checksum = KvGroupChecksum::with_keyspace(&self.keyspace);
                        let result = super::engine_process::process_chunk(
                            &group_ctx,
                            &Chunk::default(),
                            self,
                            &data_engine.engine,
                            &index_engine.engine,
                            &self.logger,
                            &mut chunk_checksum,
                            None,
                        );
                        checksum.lock().unwrap_or_else(std::sync::PoisonError::into_inner).add(&chunk_checksum);
                        result
                    });
                });
            }
        });
        let result = group.wait();
        // The disk quota check must not race with the engines' final close and
        // import.
        disk_quota_check.stop();
        result?;

        let closed_data_engine = data_engine.engine.close(ctx).map_err(backend_error)?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/importer/mockImportFromSelectErr").is_some() {
            return Err("mock import from select error".to_owned().into());
        }
        let import = |engine: &ClosedEngine<'_>| {
            engine.import(ctx, self.region_split_size, self.region_split_keys).map_err(|e| self.import_error(e))
        };
        import(&closed_data_engine)?;
        let data_kv_count = self.local_backend().get_imported_kv_count(*closed_data_engine.uuid().as_bytes());
        import(&index_engine.engine.close(ctx).map_err(backend_error)?)?;
        Ok(SelectedRowsImported {
            data_kv_count,
            checksum: checksum.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner),
            max_ids: self.max_ids(),
        })
    }

    /// Go `Close`.
    pub fn close(&self) {
        self.controller.close();
        // An ingestor holds nothing that needs closing.
        if let Some(backend) = self.backend() {
            backend.close();
        }
    }

    /// Go `Allocators`.
    #[must_use]
    pub fn allocators(&self) -> &PanickingAllocators {
        &self.allocators
    }
}
