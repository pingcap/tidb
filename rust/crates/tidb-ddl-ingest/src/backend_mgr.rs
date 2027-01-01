// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/ingest/backend_mgr.go`.
use crate::{
    Error, Result,
    backend::{DistributedLock, LitBackendCtx},
    checkpoint::{
        CheckpointManager, CheckpointStorage, DistTaskCheckpointStorage, NormalCheckpointStorage,
        TimestampOracle,
    },
    env,
};
use std::sync::Arc;
use tidb_gocontext::Context;
use tidb_ingestor_ingestctrl::{local::{Backend, Ingestor}, region_job::RemoteImportClient};
use tidb_log::{Field, Value};
use tidb_logutil::{bg_logger, zap_error};
use tidb_model::Job;

/// Go `ResignOwnerForTest`: the DDL scheduler resigns its ownership once
/// (`ownerResignAfterDispatchLoopCheck`).
pub static RESIGN_OWNER_FOR_TEST: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Go `BackendCtxBuilder`.
pub struct BackendCtxBuilder<S: tikv_client::PdClient> {
    ctx: Context,
    store: tidb_kv::driver::tikv_store::TikvStore<S>,
    job: Job,
    import_ts: u64,
    physical_id: i64,
    /// The storage, and the subtask of a distributed task (Go `useDistTask`).
    checkpoint_storage: Option<(Arc<dyn CheckpointStorage>, Option<i64>)>,
    distributed_lock: Option<DistributedLock>,
    check_dup: bool,
}
impl<S: tikv_client::PdClient> BackendCtxBuilder<S> {
    /// Go `NewBackendCtxBuilder`.
    pub fn new(
        ctx: Context,
        store: tidb_kv::driver::tikv_store::TikvStore<S>,
        job: Job,
    ) -> Self {
        Self {
            ctx,
            store,
            job,
            import_ts: 0,
            physical_id: 0,
            checkpoint_storage: None,
            distributed_lock: None,
            check_dup: false,
        }
    }
    /// Go `BackendCtxBuilder.WithImportDistributedLock`.
    pub fn with_import_distributed_lock(mut self, lock: DistributedLock, import_ts: u64) -> Self {
        self.distributed_lock = Some(lock);
        self.import_ts = import_ts;
        self
    }
    /// Go `BackendCtxBuilder.WithCheckpointManagerParam`.
    pub fn with_checkpoint_manager_param(
        mut self,
        sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
        physical_id: i64,
    ) -> Self {
        self.physical_id = physical_id;
        let storage = NormalCheckpointStorage { sess_pool, job_id: self.job.id, physical_id };
        self.checkpoint_storage = Some((Arc::new(storage), None));
        self
    }
    /// Go `BackendCtxBuilder.WithDistTaskCheckpointManagerParam`.
    pub fn with_dist_task_checkpoint_manager_param(
        mut self,
        storage: DistTaskCheckpointStorage,
        physical_id: i64,
    ) -> Self {
        self.physical_id = physical_id;
        let subtask_id = storage.subtask_id;
        self.checkpoint_storage = Some((Arc::new(storage), Some(subtask_id)));
        self
    }
    /// Go `BackendCtxBuilder.ForDuplicateCheck`.
    pub fn for_duplicate_check(mut self) -> Self {
        self.check_dup = true;
        self
    }
    /// Go `BackendCtxBuilder.Build`.
    pub fn build(
        self,
        backend: Option<Arc<Backend>>,
    ) -> Result<Arc<dyn crate::backend::BackendCtx>> {
        if let Some(error) = self.ctx.err() {
            return Err(Error::Other(error.to_string()));
        }
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/ingest/beforeCreateLocalBackend", |_| {
            RESIGN_OWNER_FOR_TEST.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let path = gen_job_sort_path(self.job.id, self.check_dup)?;
        let mock_store: Arc<dyn std::any::Any + Send + Sync> = Arc::new(self.store.clone());
        let store = self.store;
        let oracle: Arc<dyn TimestampOracle> = Arc::new(move || {
            store
                .get_timestamp_async()
                .wait()
                .map_err(|e| Error::Other(e.to_string()))
        });
        let checkpoint = self
            .checkpoint_storage
            .map(|(storage, subtask_id)| {
                CheckpointManager::new(&self.ctx, storage, self.physical_id, &path, env::instance_addr(), oracle)
                    .map(Arc::new)
                    .inspect_err(|error| {
                        let job_id = Field::new("jobID", Value::I64(self.job.id));
                        match subtask_id {
                            Some(subtask_id) => bg_logger().warn(
                                "create distributed task checkpoint manager failed",
                                &[job_id, Field::new("subtaskID", Value::I64(subtask_id)), zap_error(error)],
                            ),
                            None => bg_logger().warn("create checkpoint manager failed", &[job_id, zap_error(error)]),
                        }
                    })
            })
            .transpose()?;
        let mut injected = MockNewBackendContext {
            store: mock_store,
            job: self.job.clone(),
            checkpoint: checkpoint.clone(),
            backend: None,
        };
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/ingest/mockNewBackendContext",
            &mut injected,
        );
        if let Some(backend) = injected.backend {
            return Ok(backend);
        }
        let resources = initialized_env()?;
        let backend = backend.ok_or_else(|| Error::Other("missing local ingest backend".into()))?;
        Ok(LitBackendCtx::new(
            self.ctx,
            self.job.id,
            backend,
            resources.mem_root.clone(),
            resources.disk_root.clone(),
            checkpoint,
            self.import_ts,
            self.job.real_start_ts,
            self.distributed_lock,
        ))
    }
}
/// Go `genJobSortPath`.
pub fn gen_job_sort_path(job_id: i64, check_dup: bool) -> Result<std::path::PathBuf> {
    Ok(env::gen_ingest_temp_data_dir()?.join(env::encode_backend_tag(job_id, check_dup)))
}

fn initialized_env() -> Result<&'static env::LightningEnv> {
    env::lightning_env().ok_or_else(|| Error::Other("ingest environment is not initialized".into()))
}

fn job_reorg_meta(job: &Job) -> Result<&tidb_model::GoShared<tidb_model::DDLReorgMeta>> {
    Ok(job
        .reorg_meta
        .as_ref()
        .ok_or_else(|| Error::Other("missing DDL reorganization metadata".into()))?)
}

/// Go `genConfig` with the worker concurrency the caller adjusted, if any.
fn config_of(
    meta: &tidb_model::DDLReorgMeta,
    job_sort_path: std::path::PathBuf,
    check_dup: bool,
    concurrency: usize,
    global_sort: bool,
    adjusted_worker_concurrency: usize,
) -> Result<tidb_ingestor_ingestctrl::local::BackendConfig> {
    let cfg = crate::config::gen_config(
        job_sort_path,
        &initialized_env()?.mem_root,
        check_dup,
        meta.resource_group_name.to_utf8_lossy_go(),
        concurrency,
        global_sort,
    );
    if adjusted_worker_concurrency > 0 {
        cfg.worker_concurrency.set(adjusted_worker_concurrency);
    }
    Ok(cfg)
}

/// Go `CreateLocalBackend`. The caller supplies `ReorgMeta.GetConcurrency`
/// resolved against the process defaults, as the owner already does.
pub fn create_local_backend<S: tikv_client::PdClient>(
    ctx: &tidb_gocontext::Context,
    store: tidb_kv::driver::tikv_store::TikvStore<S>,
    job: &Job,
    has_unique: bool,
    check_dup: bool,
    concurrency: usize,
    adjusted_worker_concurrency: usize,
) -> Result<Arc<Backend>> {
    let resources = initialized_env()?;
    let meta = job_reorg_meta(job)?.read();
    let cfg = config_of(
        &meta,
        gen_job_sort_path(job.id, check_dup)?,
        has_unique,
        concurrency,
        meta.use_cloud_storage,
        adjusted_worker_concurrency,
    )?;
    tidb_ddl_logutil::ddl_ingest_logger().info(
        "create local backend for adding index",
        &[
            Field::string("sortDir", cfg.local_store_dir.display().to_string()),
            keyspace_name_field(&store),
            Field::new("job ID", Value::I64(job.id)),
            Field::new("current memory usage", Value::I64(resources.mem_root.current_usage())),
            Field::new("max memory quota", Value::I64(resources.mem_root.max_memory_quota())),
            Field::new("has unique index", Value::Bool(has_unique)),
            Field::new("checking duplicate", Value::Bool(check_dup)),
        ],
    );
    let security = tidb_store_driver_txn::cluster_http::global_cluster_security();
    let backend = Arc::new(Backend::new(
        ctx,
        cfg,
        Arc::new(RemoteImportClient::new(store, security)),
    )?);
    backend.update_write_speed_limit(meta.get_max_write_speed());
    Ok(backend)
}

/// Go `CreateIngestor`: an ingestor for globally sorted index data, without
/// local sort directories (Go tests that a failure leaves none behind, in
/// `TestCreateIngestorTLSFailureDoesNotCreateSortDirectory`; here none is ever
/// named). `concurrency` is as for [`create_local_backend`].
///
/// # Errors
/// The ingest environment is not initialized, or the stores refuse the
/// ingest.
pub fn create_ingestor<S: tikv_client::PdClient>(
    ctx: &tidb_gocontext::Context,
    store: tidb_kv::driver::tikv_store::TikvStore<S>,
    job: &Job,
    concurrency: usize,
    adjusted_worker_concurrency: usize,
) -> Result<Arc<Ingestor>> {
    let meta = job_reorg_meta(job)?.read();
    let cfg = config_of(&meta, std::path::PathBuf::new(), false, concurrency, true, adjusted_worker_concurrency)?;
    tidb_ddl_logutil::ddl_ingest_logger().info(
        "create ingestor for globally sorted index data",
        &[keyspace_name_field(&store), Field::new("job ID", Value::I64(job.id))],
    );
    let security = tidb_store_driver_txn::cluster_http::global_cluster_security();
    let ingestor = Ingestor::new(ctx, cfg, Arc::new(RemoteImportClient::new(store, security)))?;
    ingestor.update_write_speed_limit(meta.get_max_write_speed());
    Ok(ingestor)
}

/// Go `zap.String("keyspaceName", cfg.KeyspaceName)`, of the keyspace whose
/// job it is.
fn keyspace_name_field<S: tikv_client::PdClient>(store: &tidb_kv::driver::tikv_store::TikvStore<S>) -> Field {
    Field::string("keyspaceName", store.get_keyspace())
}

/// Go `mockNewBackendContext` InjectCall arguments.
pub struct MockNewBackendContext {
    /// Go test injection's store, typed as the node's native client.
    pub store: Arc<dyn std::any::Any + Send + Sync>,
    /// Go `b.job`.
    pub job: Job,
    /// Go `cpOp`.
    pub checkpoint: Option<Arc<CheckpointManager>>,
    /// Go `mockBackend` output.
    pub backend: Option<Arc<dyn crate::backend::BackendCtx>>,
}
