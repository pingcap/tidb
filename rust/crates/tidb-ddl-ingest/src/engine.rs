// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/ingest/engine.go`.
use crate::{Error, Result, mem_root::MemRootImpl};
use std::collections::HashSet;
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, RwLock};
use tidb_ingestor_ingestctrl::{engine::Engine, local::Backend};
use tidb_log::{Field, Value};
use tidb_logutil::{bg_logger, zap_error};

/// Go `engineInfo`.
pub struct EngineInfo {
    job_id: i64,
    /// Go `indexID`.
    pub index_id: i64,
    /// Go `unique`.
    pub unique: bool,
    /// Go `uuid`.
    pub uuid: [u8; 16],
    engine: Arc<Engine>,
    backend: Arc<Backend>,
    mem_root: Arc<MemRootImpl>,
    flush_lock: RwLock<()>,
    opened: Mutex<bool>,
    writer_cache: Mutex<HashSet<usize>>,
}
impl EngineInfo {
    /// Go `newEngineInfo`.
    pub fn new(
        job_id: i64,
        index_id: i64,
        unique: bool,
        uuid: [u8; 16],
        engine: Arc<Engine>,
        backend: Arc<Backend>,
        mem_root: Arc<MemRootImpl>,
    ) -> Self {
        Self {
            job_id,
            index_id,
            unique,
            uuid,
            engine,
            backend,
            mem_root,
            flush_lock: RwLock::new(()),
            opened: Mutex::new(true),
            writer_cache: Mutex::new(HashSet::new()),
        }
    }
    /// The fields that name this engine in the log.
    fn log_fields(&self) -> [Field; 2] {
        [Field::new("job ID", Value::I64(self.job_id)), Field::new("index ID", Value::I64(self.index_id))]
    }
    /// Go `engineInfo.Flush` and the caller's `flushLock`.
    pub fn flush(&self) -> Result<()> {
        let _guard = self.flush_lock.write().unwrap();
        let [job_id, index_id] = self.log_fields();
        if !*self.opened.lock().unwrap() {
            bg_logger().warn("engine is not open, skipping flush", &[job_id, index_id]);
            return Ok(());
        }
        self.engine.flush().map_err(|error| {
            bg_logger().error("flush engine data err", &[zap_error(&error), job_id, index_id]);
            error.into()
        })
    }
    /// Go `engineInfo.Close`.
    pub fn close(&self, cleanup: bool) -> Result<()> {
        let _guard = self.flush_lock.write().unwrap();
        let mut opened = self.opened.lock().unwrap();
        if !*opened {
            return Ok(());
        }
        self.writer_cache.lock().unwrap().clear();
        match self.engine.close() {
            Ok(()) => *opened = false,
            Err(error) => {
                let [job_id, index_id] = self.log_fields();
                bg_logger().warn("close engine error", &[zap_error(error), job_id, index_id]);
            }
        }
        // Go defers cleanup even when closing writers or the engine fails.
        if cleanup {
            if let Err(error) = self.backend.cleanup_engine(self.uuid) {
                let [job_id, index_id] = self.log_fields();
                bg_logger().warn("clean engine error", &[zap_error(error), job_id, index_id]);
            }
        }
        Ok(())
    }
    /// Go `engineInfo.CreateWriter`.
    pub fn create_writer(
        self: &Arc<Self>,
        id: usize,
        mem_cache_size: usize,
    ) -> Result<WriterContext> {
        const STRUCT_SIZE_WRITER_CTX: i64 = std::mem::size_of::<WriterContext>() as i64;
        self.mem_root.refresh_consumption();
        if !self.mem_root.check_consume(STRUCT_SIZE_WRITER_CTX) {
            return Err(self.gen_writer_alloc_mem_failed_err());
        }
        let worker_id = Field::new("worker ID", Value::I64(id as i64));
        let [job_id, index_id] = self.log_fields();
        let writer = match self.new_writer_context(id, mem_cache_size) {
            Ok(writer) => writer,
            Err(error) => {
                bg_logger().error("build ingest writer context failed", &[zap_error(&error), job_id, index_id, worker_id]);
                return Err(error);
            }
        };
        bg_logger().info(
            "create one local writer for index reorg task",
            &[
                job_id,
                index_id,
                worker_id,
                Field::new("allocate memory", Value::I64(STRUCT_SIZE_WRITER_CTX + mem_cache_size as i64)),
                Field::new("current memory usage", Value::I64(self.mem_root.current_usage())),
                Field::new("max memory quota", Value::I64(self.mem_root.max_memory_quota())),
            ],
        );
        Ok(writer)
    }
    /// Go `engineInfo.newWriterContext`.
    fn new_writer_context(self: &Arc<Self>, id: usize, mem_cache_size: usize) -> Result<WriterContext> {
        let mut writer_cache = self.writer_cache.lock().unwrap();
        if !writer_cache.contains(&id) {
            if !self.mem_root.check_consume(mem_cache_size as i64) {
                return Err(self.gen_writer_alloc_mem_failed_err());
            }
            writer_cache.insert(id);
        }
        Ok(WriterContext { engine: self.clone(), id, written_bytes: 0 })
    }
    /// Go `genWriterAllocMemFailedErr`.
    fn gen_writer_alloc_mem_failed_err(&self) -> Error {
        let [job_id, index_id] = self.log_fields();
        alloc_mem_failed_err(&self.mem_root, job_id, index_id)
    }
    /// Go engine generation included in the current flush.
    pub fn flushed_generation(&self) -> Option<u64> {
        self.engine.flushed_generation()
    }
}
/// Logs and answers that the ingest memory quota has no room for an engine
/// or a writer.
pub(crate) fn alloc_mem_failed_err(mem_root: &MemRootImpl, job_id: Field, index: Field) -> Error {
    bg_logger().warn(
        "allocate memory failed",
        &[
            job_id,
            index,
            Field::new("current memory usage", Value::I64(mem_root.current_usage())),
            Field::new("max memory quota", Value::I64(mem_root.max_memory_quota())),
        ],
    );
    Error::Database(tidb_dbterror::ERR_INGEST_FAILED.fast_gen_by_args(&["memory used up".into()]))
}
/// Go `writerContext`.
pub struct WriterContext {
    engine: Arc<EngineInfo>,
    id: usize,
    written_bytes: i64,
}
impl WriterContext {
    /// Go `writerContext.WriteRow` and `LockForWrite` around the append.
    pub fn write_row(&mut self, key: &[u8], value: &[u8], handle: &[u8]) -> Result<()> {
        let _guard = self.engine.flush_lock.read().unwrap();
        self.written_bytes += (key.len() + value.len()) as i64;
        self.engine
            .engine
            .append_rows(self.id, &[(key.to_vec(), value.to_vec(), handle.to_vec())])?;
        Ok(())
    }
    /// Go `writerContext.WrittenBytes`.
    pub fn written_bytes(&self) -> i64 {
        self.written_bytes
    }
}

/// Go `Engine`, implemented by the native local engine and Go's test backend.
pub trait IngestEngine: Send + Sync {
    /// Go `Engine.Flush`.
    fn flush(&self) -> Result<()>;
    /// Go `Engine.Close`.
    fn close(&self, cleanup: bool) -> Result<()>;
    /// Go `Engine.CreateWriter`.
    fn create_writer(
        self: Arc<Self>,
        id: usize,
        mem_cache_size: usize,
    ) -> Result<Box<dyn IngestWriter>>;
}
/// Go `Writer`.
pub trait IngestWriter: Send {
    /// Go `Writer.WriteRow`.
    fn write_row(&mut self, key: &[u8], value: &[u8], handle: &[u8]) -> Result<()>;
    /// Go `Writer.WrittenBytes`.
    fn written_bytes(&self) -> i64;
    /// Go `(*simplesst.Writer).Close`: only an external writer flushes and
    /// reports its files when it closes.
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}
impl IngestEngine for EngineInfo {
    fn flush(&self) -> Result<()> {
        EngineInfo::flush(self)
    }
    fn close(&self, cleanup: bool) -> Result<()> {
        EngineInfo::close(self, cleanup)
    }
    fn create_writer(
        self: Arc<Self>,
        id: usize,
        mem_cache_size: usize,
    ) -> Result<Box<dyn IngestWriter>> {
        Ok(Box::new(EngineInfo::create_writer(
            &self,
            id,
            mem_cache_size,
        )?))
    }
}
impl IngestWriter for WriterContext {
    fn write_row(&mut self, key: &[u8], value: &[u8], handle: &[u8]) -> Result<()> {
        WriterContext::write_row(self, key, value, handle)
    }
    fn written_bytes(&self) -> i64 {
        WriterContext::written_bytes(self)
    }
}
