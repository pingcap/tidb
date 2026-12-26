// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ingestor/ingestctrl/engine_mgr.go`. Engine storage uses extsort
//! generations in place of Pebble; management preserves Go's lifecycle.
use crate::{Error, Result, engine::{Engine, ImportMutexState}, local::BackendConfig};
use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_lightning_log::Logger;
use tidb_log::{Field, Level, Value};
use tidb_logutil::zap_error;

/// Go `StoreHelper`: what the engine manager needs of the store.
pub trait StoreHelper: Send + Sync {
    /// Go `GetTS`: a timestamp from PD.
    ///
    /// # Errors
    /// PD did not answer.
    fn get_ts(&self) -> Result<u64>;
    /// Go `GetTiKVCodec`, which `openLocalWriter` hands every writer; `None`
    /// stores keys as given.
    fn get_tikv_codec(&self) -> Option<tidb_ingestor_simplesst::KeyCodec>;
}

/// Go `engineManager`.
pub struct EngineManager {
    cfg: BackendConfig,
    store_helper: Arc<dyn StoreHelper>,
    engines: Mutex<HashMap<[u8; 16], Arc<Engine>>>,
    logger: Logger,
}
impl EngineManager {
    /// Go `newEngineManager`.
    pub fn new(cfg: BackendConfig, store_helper: Arc<dyn StoreHelper>, logger: Logger) -> Result<Self> {
        prepare_sort_dir(&cfg)?;
        Ok(Self { cfg, store_helper, engines: Mutex::new(HashMap::new()), logger })
    }
    /// Go `engineManager.openEngine`: the engine's data is committed at the
    /// timestamp it was saved with, else `ts`, else one allocated now.
    pub fn open_engine(&self, id: [u8; 16], ts: u64) -> Result<Arc<Engine>> {
        if let Ok(engine) = self.engine(id) {
            return Ok(engine);
        }
        let engine = Arc::new(Engine::open(
            self.cfg
                .local_store_dir
                .join(uuid::Uuid::from_bytes(id).to_string()),
            ts,
            self.cfg.dupe_detect_enabled,
            self.cfg.local_writer_mem_cache_size,
        )?
        .with_tikv_codec(self.store_helper.get_tikv_codec()));
        if engine.get_ts() == 0 {
            engine.set_ts(if ts > 0 { ts } else { self.store_helper.get_ts()? })?;
        }
        self.engines.lock().unwrap().insert(id, engine.clone());
        Ok(engine)
    }
    /// Go `engineManager.rLockEngine`, represented by an Arc plus Engine's mutex.
    pub fn engine(&self, id: [u8; 16]) -> Result<Arc<Engine>> {
        self.engines
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| {
                Error::Other(format!("engine '{}' not found", uuid::Uuid::from_bytes(id)))
            })
    }
    /// Go `engineManager.flushEngine`.
    pub fn flush_engine(&self, id: [u8; 16]) -> Result<()> {
        let engine = self.engine(id)?;
        let _reading = engine.r_lock();
        engine.flush()
    }
    /// Go `engineManager.flushAllEngines`: every engine that is not being
    /// imported or closed, in parallel.
    pub fn flush_all_engines(&self) -> Result<()> {
        let engines: Vec<_> = self.engines.lock().unwrap().values().cloned().collect();
        // Go `tryRLockAllEngines`.
        let locked: Vec<_> = engines
            .iter()
            .filter_map(|engine| Some((engine, engine.try_r_lock()?)))
            .filter(|(engine, _)| !engine.is_closed())
            .collect();
        tidb_goruntime::thread::scope(|scope| {
            let flushes: Vec<_> = locked.iter().map(|(engine, _)| scope.spawn(|| engine.flush())).collect();
            flushes
                .into_iter()
                .map(|flush| flush.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
                .fold(Ok(()), Result::and)
        })
    }
    /// Go `engineManager.closeEngine`: readable recovery and stopped writers.
    pub fn close_engine(&self, id: [u8; 16]) -> Result<()> {
        if let Ok(engine) = self.engine(id) {
            return engine.finish_write();
        }
        let path = self
            .cfg
            .local_store_dir
            .join(uuid::Uuid::from_bytes(id).to_string());
        if !path.is_dir() {
            return Err(Error::Other(format!(
                "engine '{}' does not exist",
                uuid::Uuid::from_bytes(id)
            )));
        }
        self.open_engine(id, 0)?.finish_write()
    }
    /// Go `engineManager.getImportedKVCount`.
    pub fn get_imported_kv_count(&self, id: [u8; 16]) -> u64 {
        self.engine(id)
            .map_or(0, |engine| engine.imported_statistics().1)
    }
    /// Go `engineManager.resetEngine`: the engine emptied, its data committed
    /// at `ts` from now on.
    pub fn reset_engine(&self, id: [u8; 16], ts: u64) -> Result<()> {
        let Some(engine) = self.engine_to_clean(id) else { return Ok(()) };
        let _closing = engine.lock(ImportMutexState::Close);
        engine.reset(ts)
    }
    /// Go `Backend.ResetEngineSkipAllocTS`, preserving in-flight writer generations.
    pub fn reset_imported(&self, id: [u8; 16], generation: Option<u64>) -> Result<()> {
        let Some(engine) = self.engine_to_clean(id) else { return Ok(()) };
        let _closing = engine.lock(ImportMutexState::Close);
        engine.reset_imported(generation)
    }
    /// The engine `resetEngine` and `cleanupEngine` lock; a missing one is
    /// only logged.
    fn engine_to_clean(&self, id: [u8; 16]) -> Option<Arc<Engine>> {
        let engine = self.engine(id).ok();
        if engine.is_none() {
            tidb_logutil::bg_logger()
                .warn("could not find engine in cleanupEngine", &[Field::string("uuid", &uuid::Uuid::from_bytes(id).to_string())]);
        }
        engine
    }
    /// Go `engineManager.cleanupEngine`: remove the map entry even on close failure.
    pub fn cleanup_engine(&self, id: [u8; 16]) -> Result<()> {
        let Some(engine) = self.engine_to_clean(id) else { return Ok(()) };
        let _closing = engine.lock(ImportMutexState::Close);
        self.engines.lock().unwrap().remove(&id);
        engine.cleanup()
    }
    /// Go `engineManager.cleanupAllLocalEngines`: best effort; the failures
    /// are only logged.
    pub fn cleanup_all_local_engines(&self) {
        let engines: Vec<_> = self.engines.lock().unwrap().keys().copied().collect();
        let task = self
            .logger
            .with(&[Field::new("engineCount", Value::I64(engines.len() as i64))])
            .begin(Level::Info, "cleanup all local engines");
        let mut errors = Vec::new();
        for id in engines {
            let Ok(engine) = self.engine(id) else { continue };
            let uuid = uuid::Uuid::from_bytes(id);
            if let Err(error) = engine.finish_write() {
                errors.push(format!("finish write failed, engine id={uuid}, uuid={uuid}: {error}"));
            }
            if let Err(error) = self.cleanup_engine(id) {
                errors.push(format!("cleanup failed, engine id={uuid}, uuid={uuid}: {error}"));
            }
        }
        let error = (!errors.is_empty()).then(|| Error::Other(errors.join("; ")));
        task.end(Level::Error, error.as_ref().map(|error| error as &(dyn std::error::Error + 'static)), &[]);
    }
    /// Go `engineManager.engineFileSizes`.
    pub fn engine_file_sizes(&self) -> Vec<crate::disk_quota::EngineFileSize> {
        self.engines
            .lock()
            .unwrap()
            .iter()
            .map(|(id, e)| e.file_size(*id))
            .collect()
    }
    /// Go `engineManager.totalMemoryConsume`.
    pub fn total_memory_consume(&self) -> u64 {
        self.engines
            .lock()
            .unwrap()
            .values()
            .map(|e| e.total_memory_size())
            .sum()
    }
    /// Go `engineManager.close`: retain checkpoint data, otherwise remove
    /// engines. The failures are only logged.
    pub fn close(&self) {
        let engines = std::mem::take(&mut *self.engines.lock().unwrap());
        for (id, engine) in &engines {
            let _closing = engine.lock(ImportMutexState::Close);
            if let Err(error) = engine.close() {
                self.logger.warn(
                    "close local engine failed",
                    &[Field::string("id", &uuid::Uuid::from_bytes(*id).to_string()), zap_error(&error)],
                );
            }
        }
        let empty = std::fs::read_dir(&self.cfg.local_store_dir)
            .is_ok_and(|mut entries| entries.next().is_none());
        if !self.cfg.checkpoint_enabled || empty {
            if let Err(error) = std::fs::remove_dir_all(&self.cfg.local_store_dir) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    self.logger.warn("remove local db file failed", &[zap_error(&error)]);
                }
            }
        }
    }
}
/// Go `prepareSortDir`: checkpoint recovery may reuse an existing directory.
pub fn prepare_sort_dir(cfg: &BackendConfig) -> Result<()> {
    if cfg.checkpoint_enabled && cfg.local_store_dir.is_dir() {
        return Ok(());
    }
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&cfg.local_store_dir)?;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    /// Go `mocklocal.MockStoreHelper`: allocates 7, 8, 9, ….
    struct Helper(std::sync::atomic::AtomicU64);
    impl StoreHelper for Helper {
        fn get_ts(&self) -> Result<u64> {
            Ok(self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
        }
        fn get_tikv_codec(&self) -> Option<tidb_ingestor_simplesst::KeyCodec> {
            None
        }
    }
    fn helper() -> Arc<dyn StoreHelper> {
        Arc::new(Helper(7.into()))
    }
    /// Go `TestEngineManager BackendConfig fixture`.
    fn config(path: std::path::PathBuf) -> BackendConfig {
        BackendConfig {
            local_store_dir: path,
            resource_group_name: String::new(),
            task_type: String::new(),
            worker_concurrency: 8.into(),
            mem_table_size: 1024,
            local_writer_mem_cache_size: 1024,
            dupe_detect_enabled: false,
            kv_write_batch_size: 1024,
            should_check_write_stall: false,
            checkpoint_enabled: false,
            pause_pd_scheduler_scope: crate::local::PAUSE_PD_SCHEDULER_SCOPE_GLOBAL.into(),
            raft_kv2_switch_mode_duration: std::time::Duration::ZERO,
        }
    }
    /// Go `TestEngineManager`.
    #[test]
    fn test_engine_manager() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path().join("sorted-kv"));
        let manager = EngineManager::new(cfg.clone(), helper(), tidb_lightning_log::l()).unwrap();
        let id = *uuid::Uuid::new_v4().as_bytes();
        let engine = manager.open_engine(id, 123).unwrap();
        assert_eq!(manager.engine_file_sizes().len(), 1);
        engine
            .append_rows(0, &[(b"key".to_vec(), b"value".to_vec(), vec![])])
            .unwrap();
        manager.close_engine(id).unwrap();
        assert!(
            engine
                .new_iter(&[], &[])
                .unwrap()
                .next_pair()
                .unwrap()
                .is_some()
        );
        assert!(engine.append_rows(0, &[]).is_err());
        assert_eq!(manager.get_imported_kv_count(id), 0);
        assert!(
            manager
                .close_engine([0; 16])
                .unwrap_err()
                .to_string()
                .contains("does not exist")
        );
        // An import that ran before the reset stays counted.
        engine.finish(8, 1);
        manager.reset_engine([0; 16], 0).unwrap();
        manager.reset_engine(id, 456).unwrap();
        assert_eq!(engine.get_ts(), 456);
        assert_eq!(engine.kv_statistics().unwrap(), (0, 0));
        assert_eq!(manager.get_imported_kv_count(id), 1);
        assert_eq!(manager.engine_file_sizes().len(), 1);
        manager.cleanup_engine([0; 16]).unwrap();
        manager.cleanup_engine(id).unwrap();
        assert!(manager.engine_file_sizes().is_empty());
        assert_eq!(std::fs::read_dir(&cfg.local_store_dir).unwrap().count(), 0);
        // An engine without a preset timestamp gets one when it is opened.
        assert_eq!(manager.open_engine([1; 16], 0).unwrap().get_ts(), 7);
        manager.close();
        assert!(!cfg.local_store_dir.exists());
    }
    /// Go `TestCleanupAllLocalEnginesLogsErrorOnly`, pinning continuation and diagnostics.
    #[test]
    fn test_cleanup_all_local_engines_logs_error_only() {
        let dir = tempfile::tempdir().unwrap();
        let (logger, logs) = tidb_lightning_log::make_test_logger();
        let manager = EngineManager::new(config(dir.path().join("sorted-kv")), helper(), logger).unwrap();
        let engine = manager.open_engine([1; 16], 1).unwrap();
        engine.set_error("injected finishWrite error".into());
        manager.cleanup_all_local_engines();
        assert!(manager.engine_file_sizes().is_empty());
        let logs = logs.stripped();
        assert!(logs.contains(r#""$msg":"cleanup all local engines failed""#), "{logs}");
        assert!(logs.contains("injected finishWrite error"), "{logs}");
        manager.close();
    }
    /// Go `flushAllEngines` over `tryRLockAllEngines`, and
    /// `getEngineFileSize`: an engine being imported is neither flushed nor
    /// idle, and importing it twice waits.
    #[test]
    fn flush_all_engines_skips_an_engine_being_imported() {
        let dir = tempfile::tempdir().unwrap();
        let manager = EngineManager::new(config(dir.path().join("sorted-kv")), helper(), tidb_lightning_log::l()).unwrap();
        let engines = [[1; 16], [2; 16]].map(|id| manager.open_engine(id, 1).unwrap());
        for engine in &engines {
            engine.append_rows(0, &[(b"key".to_vec(), b"value".to_vec(), vec![])]).unwrap();
        }
        let importing = engines[0].lock(ImportMutexState::Import);
        manager.flush_all_engines().unwrap();
        assert_eq!(engines.each_ref().map(|engine| engine.kv_statistics().unwrap().1), [0, 1]);
        let mut sizes = manager.engine_file_sizes();
        sizes.sort_by_key(|size| size.uuid);
        assert_eq!([sizes[0].is_importing, sizes[1].is_importing], [true, false]);
        drop(importing);
        manager.flush_all_engines().unwrap();
        assert_eq!(engines[0].kv_statistics().unwrap().1, 1);
        manager.close();
    }
}
