//! Go `pkg/lightning/backend` (`backend.go`): the `Backend` interface an
//! importer writes engines through, and `EngineManager`, `OpenedEngine`
//! and `ClosedEngine`, which name engines by table and engine ID.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::time::Duration;

use tidb_gocontext::Context;
use tidb_lightning_log::Logger;
use tidb_lightning_verification::KvPair;
use tidb_log::{Field, Level, Value};
use uuid::Uuid;

/// Go `importMaxRetryTimes`.
const IMPORT_MAX_RETRY_TIMES: usize = 3;

/// Go `engineNamespace`.
const ENGINE_NAMESPACE: Uuid = Uuid::from_u128(0xd68d_6abe_c59e_45d6_ade8_e2b0_ceb7_bedf);

/// A backend error: Go's error text, whether `common.IsRetryableError`
/// holds for it, and the error it was raised from, which Go's `errors.Cause`
/// reaches (a `*errors.Error` keeps its identity through the backend).
#[derive(Clone, Debug)]
pub struct Error {
    /// The error text.
    pub message: String,
    /// Go `common.IsRetryableError`.
    pub retryable: bool,
    /// The error it was raised from (Go `errors.Cause`).
    pub cause: Option<std::sync::Arc<dyn std::error::Error + Send + Sync>>,
}

impl Error {
    /// A non-retryable error.
    pub fn other(message: impl Into<String>) -> Self {
        Self { message: message.into(), retryable: false, cause: None }
    }

    /// A non-retryable error raised from `cause`, with its text.
    pub fn from_cause(cause: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self { message: cause.to_string(), retryable: false, cause: Some(std::sync::Arc::new(cause)) }
    }
}

impl PartialEq for Error {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message && self.retryable == other.retryable
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_deref().map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

/// Backend results.
pub type Result<T> = std::result::Result<T, Error>;

/// Go `makeTag`.
#[must_use]
pub fn make_tag(table_name: &str, engine_id: i64) -> String {
    format!("{table_name}:{engine_id}")
}

/// Go `MakeUUID`: the engine's tag and its name-based (SHA-1) UUID.
#[must_use]
pub fn make_uuid(table_name: &str, engine_id: i64) -> (String, Uuid) {
    let tag = make_tag(table_name, engine_id);
    let id = Uuid::new_v5(&ENGINE_NAMESPACE, tag.as_bytes());
    (tag, id)
}

/// Go `importdef.TableInfo`: the target table an engine belongs to.
#[derive(Clone, Debug, Default)]
pub struct TableInfo {
    /// Go `ID`.
    pub id: i64,
    /// Go `Name`.
    pub name: String,
}

/// Go `LocalEngineConfig`.
#[derive(Clone, Debug, Default)]
pub struct LocalEngineConfig {
    /// Go `Compact`: compact small SSTs before ingest into pebble
    pub compact: bool,
    /// Go `CompactThreshold`: raw kvs size threshold to trigger compact
    pub compact_threshold: i64,
    /// Go `CompactConcurrency`: compact routine concurrency
    pub compact_concurrency: usize,
    /// Go `BlockSize`: blocksize
    pub block_size: usize,
}

/// Go `EngineConfig`.
#[derive(Clone, Debug, Default)]
pub struct EngineConfig {
    /// Go `TableInfo`: the corresponding tidb table info
    pub table_info: TableInfo,
    /// Go `Local`: local backend specified configuration
    pub local: LocalEngineConfig,
    /// Go `KeepSortDir`: indicates whether to keep the temporary sort directory when opening the
    /// engine, instead of removing it.
    pub keep_sort_dir: bool,
    /// Go `TS`: the commit TS of the ingested data, allocated at close when 0.
    pub ts: u64,
}

/// Go `LocalWriterConfig`.
#[derive(Clone, Debug, Default)]
pub struct LocalWriterConfig {
    /// Go `Local.IsKVSorted`.
    pub is_kv_sorted: bool,
    /// Go `Local.MemCacheSize`.
    pub mem_cache_size: i64,
    /// Go `TiDB.TableName`.
    pub table_name: String,
}

/// Go `common.ChunkFlushStatus`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChunkFlushStatus {
    /// Go `Flushed`.
    pub flushed: bool,
}

/// Go `EngineWriter`.
pub trait EngineWriter: Send {
    /// Go `AppendRows`.
    fn append_rows(&mut self, ctx: &Context, column_names: &[String], rows: Rows) -> Result<()>;
    /// Go `IsSynced`.
    fn is_synced(&self) -> bool;
    /// Go `Close`.
    fn close(&mut self, ctx: &Context) -> Result<ChunkFlushStatus>;
}

/// Go `encode.Rows` as the import writers receive it: `kv.Pairs`, or an
/// index writer's `kv.GroupedPairs` (each index ID's pairs).
#[derive(Clone, Debug)]
pub enum Rows {
    /// Go `*kv.Pairs`.
    Pairs(Vec<KvPair>),
    /// Go `kv.GroupedPairs`.
    Grouped(std::collections::BTreeMap<i64, Vec<KvPair>>),
}

impl Rows {
    /// Go `kv.Rows2KvPairs`: every pair, the groups' one after another.
    #[must_use]
    pub fn into_kv_pairs(self) -> Vec<KvPair> {
        match self {
            Rows::Pairs(pairs) => pairs,
            Rows::Grouped(groups) => groups.into_values().flatten().collect(),
        }
    }
}

/// Go `Backend`.
pub trait Backend: Send + Sync {
    /// Go `Close`.
    fn close(&self);
    /// Go `RetryImportDelay`.
    fn retry_import_delay(&self) -> Duration;
    /// Go `ShouldPostProcess`.
    fn should_post_process(&self) -> bool;
    /// Go `OpenEngine`.
    fn open_engine(&self, ctx: &Context, config: &EngineConfig, engine_uuid: Uuid) -> Result<()>;
    /// Go `CloseEngine`.
    fn close_engine(&self, ctx: &Context, config: &EngineConfig, engine_uuid: Uuid) -> Result<()>;
    /// Go `ImportEngine`.
    fn import_engine(&self, ctx: &Context, engine_uuid: Uuid, region_split_size: i64, region_split_keys: i64) -> Result<()>;
    /// Go `CleanupEngine`.
    fn cleanup_engine(&self, ctx: &Context, engine_uuid: Uuid) -> Result<()>;
    /// Go `FlushEngine`.
    fn flush_engine(&self, ctx: &Context, engine_uuid: Uuid) -> Result<()>;
    /// Go `FlushAllEngines`.
    fn flush_all_engines(&self, ctx: &Context) -> Result<()>;
    /// Go `LocalWriter`.
    fn local_writer(&self, ctx: &Context, cfg: &LocalWriterConfig, engine_uuid: Uuid) -> Result<Box<dyn EngineWriter>>;
}

/// Go `EngineManager`.
#[derive(Clone)]
pub struct EngineManager<'a> {
    backend: &'a dyn Backend,
}

/// Go `engine`.
#[derive(Clone)]
struct EngineBase<'a> {
    backend: &'a dyn Backend,
    logger: Logger,
    uuid: Uuid,
    id: i32,
}

/// Go `makeLogger` over `log.Wrap(logutil.Logger(ctx))`.
fn make_logger(tag: &str, engine_uuid: Uuid) -> Logger {
    tidb_lightning_log::wrap_logutil(tidb_logutil::bg_logger())
        .with(&[Field::string("engineTag", tag), Field::string("engineUUID", &engine_uuid.to_string())])
}

/// Go `m.ImporterEngineCounter.WithLabelValues(state).Inc()` under Lightning's
/// own metrics.
fn count_engine(ctx: &Context, state: &str) {
    if let Some(metrics) = tidb_lightning_metric::from_context(ctx) {
        metrics.importer_engine_counter.with_label_values(&[state]).inc();
    }
}

/// Go `OpenedEngine`.
pub struct OpenedEngine<'a> {
    engine: EngineBase<'a>,
    table_name: String,
    config: EngineConfig,
}

/// Go `ClosedEngine`.
pub struct ClosedEngine<'a> {
    engine: EngineBase<'a>,
}

impl<'a> EngineManager<'a> {
    /// Go `MakeEngineManager`.
    #[must_use]
    pub fn new(backend: &'a dyn Backend) -> Self {
        Self { backend }
    }

    /// Go `EngineManager.OpenEngine`.
    pub fn open_engine(&self, ctx: &Context, config: &EngineConfig, table_name: &str, engine_id: i32) -> Result<OpenedEngine<'a>> {
        let (tag, engine_uuid) = make_uuid(table_name, i64::from(engine_id));
        let logger = make_logger(&tag, engine_uuid);
        self.backend.open_engine(ctx, config, engine_uuid)?;
        count_engine(ctx, "open");
        logger.info("open engine", &[]);
        Ok(OpenedEngine {
            engine: EngineBase { backend: self.backend, logger, uuid: engine_uuid, id: engine_id },
            table_name: table_name.to_owned(),
            config: config.clone(),
        })
    }

    /// Go `UnsafeCloseEngine`.
    pub fn unsafe_close_engine(&self, ctx: &Context, cfg: &EngineConfig, table_name: &str, engine_id: i32) -> Result<ClosedEngine<'a>> {
        let (tag, engine_uuid) = make_uuid(table_name, i64::from(engine_id));
        self.unsafe_close_engine_with_uuid(ctx, cfg, &tag, engine_uuid, engine_id)
    }

    /// Go `UnsafeCloseEngineWithUUID`.
    pub fn unsafe_close_engine_with_uuid(
        &self,
        ctx: &Context,
        cfg: &EngineConfig,
        tag: &str,
        engine_uuid: Uuid,
        id: i32,
    ) -> Result<ClosedEngine<'a>> {
        EngineBase { backend: self.backend, logger: make_logger(tag, engine_uuid), uuid: engine_uuid, id }.unsafe_close(ctx, cfg)
    }
}

impl<'a> EngineBase<'a> {
    /// Go `engine.unsafeClose`.
    fn unsafe_close(&self, ctx: &Context, cfg: &EngineConfig) -> Result<ClosedEngine<'a>> {
        let task = self.logger.begin(Level::Info, "engine close");
        let result = self.backend.close_engine(ctx, cfg, self.uuid);
        task.end(Level::Error, result.as_ref().err().map(as_std), &[]);
        result.map(|()| ClosedEngine { engine: self.clone() })
    }
}

fn as_std(error: &Error) -> &(dyn std::error::Error + 'static) {
    error
}

impl<'a> OpenedEngine<'a> {
    /// Go `OpenedEngine.Close`.
    pub fn close(&self, ctx: &Context) -> Result<ClosedEngine<'a>> {
        let closed = self.engine.unsafe_close(ctx, &self.config)?;
        count_engine(ctx, "closed");
        Ok(closed)
    }

    /// Go `OpenedEngine.Flush`.
    pub fn flush(&self, ctx: &Context) -> Result<()> {
        self.engine.backend.flush_engine(ctx, self.engine.uuid)
    }

    /// Go `OpenedEngine.LocalWriter`.
    pub fn local_writer(&self, ctx: &Context, cfg: &LocalWriterConfig) -> Result<Box<dyn EngineWriter>> {
        self.engine.backend.local_writer(ctx, cfg, self.engine.uuid)
    }

    /// Go `GetEngineUUID`.
    #[must_use]
    pub fn get_engine_uuid(&self) -> Uuid {
        self.engine.uuid
    }

    /// Go `GetID`.
    #[must_use]
    pub fn id(&self) -> i32 {
        self.engine.id
    }

    /// The table name the engine was opened for.
    #[must_use]
    pub fn table_name(&self) -> &str {
        &self.table_name
    }
}

impl<'a> ClosedEngine<'a> {
    /// Go `NewClosedEngine`, whose logger names the engine by `tag`.
    #[must_use]
    pub fn new(backend: &'a dyn Backend, tag: &str, uuid: Uuid, id: i32) -> Self {
        Self { engine: EngineBase { backend, logger: make_logger(tag, uuid), uuid, id } }
    }

    /// Go `ClosedEngine.Import`: retries a retryable failure up to three
    /// times.
    pub fn import(&self, ctx: &Context, region_split_size: i64, region_split_keys: i64) -> Result<()> {
        let mut last = None;
        for i in 0..IMPORT_MAX_RETRY_TIMES {
            let task = self.engine.logger.with(&[Field::new("retryCnt", Value::I64(i as i64))]).begin(Level::Info, "import");
            match self.engine.backend.import_engine(ctx, self.engine.uuid, region_split_size, region_split_keys) {
                Ok(()) => {
                    task.end(Level::Error, None, &[]);
                    return Ok(());
                }
                Err(e) if !e.retryable => {
                    let level = if tidb_lightning_common::errors::is_found_duplicate_keys(&e) { Level::Warn } else { Level::Error };
                    task.end(level, Some(&e), &[]);
                    return Err(e);
                }
                Err(e) => {
                    task.warn(
                        "import spuriously failed, going to retry again",
                        tidb_lightning_log::short_error(Some(&e)).as_slice(),
                    );
                    last = Some(e);
                    tidb_goruntime::proc::sleep(self.engine.backend.retry_import_delay());
                }
            }
        }
        let e = last.expect("a failed attempt");
        Err(Error {
            message: format!(
                "[{}] import reach max retry {IMPORT_MAX_RETRY_TIMES} and still failed: {e}",
                self.engine.uuid
            ),
            retryable: false,
            cause: Some(std::sync::Arc::new(e)),
        })
    }

    /// Go `ClosedEngine.Cleanup`.
    pub fn cleanup(&self, ctx: &Context) -> Result<()> {
        let task = self.engine.logger.begin(Level::Info, "cleanup");
        let result = self.engine.backend.cleanup_engine(ctx, self.engine.uuid);
        task.end(Level::Warn, result.as_ref().err().map(as_std), &[]);
        result
    }

    /// Go `GetUUID`.
    #[must_use]
    pub fn uuid(&self) -> Uuid {
        self.engine.uuid
    }

    /// Go `GetID`.
    #[must_use]
    pub fn id(&self) -> i32 {
        self.engine.id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `MakeUUID`: `uuid.NewSHA1(engineNamespace, tag)` (RFC 4122
    /// name-based SHA-1, the values Python's `uuid.uuid5` gives too).
    #[test]
    fn test_make_uuid() {
        let (tag, id) = make_uuid("`db`.`table`", -1);
        assert_eq!(tag, "`db`.`table`:-1");
        assert_eq!(id.to_string(), "7e3f3a3c-67ce-506d-af34-417ec138fbcb");
        assert_eq!(make_uuid("`test`.`t`", 0).1.to_string(), "c32475d3-88af-5442-b950-a0e82e40d337");
    }
}
