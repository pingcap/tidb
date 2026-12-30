// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/ingest/checkpoint.go`: local and imported low watermarks.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tidb_gocontext::GoContext as _;
use tidb_gocontext::{CancelFunc, Context};
use tidb_goruntime::chan::{bounded, tick, Receiver, Sender};
use tidb_goruntime::goroutine::GoHandle;
use tidb_goruntime::sync::Mutex;
use tidb_log::{Field, Value};
use tidb_logutil::{zap_error, Logger};

/// Go `CheckpointStorage`.
pub trait CheckpointStorage: Send + Sync {
    /// Go `CheckpointStorage.LoadCheckpoint`.
    fn load_checkpoint(&self) -> Result<Option<ReorgCheckpoint>>;
    /// Go `CheckpointStorage.SaveCheckpoint`.
    fn save_checkpoint(&self, checkpoint: &ReorgCheckpoint) -> Result<()>;
    /// Go `CheckpointManager.allowLocalResume`, which each constructor sets
    /// with its storage: whether a run may continue from the flushed key when
    /// this node still has the local files.
    fn allow_local_resume(&self) -> bool;
}
/// Go `pd.Client.GetTS`, composed by `oracle.ComposeTS`.
pub trait TimestampOracle: Send + Sync {
    /// Go `GetTS`; returns the composed timestamp.
    fn get_ts(&self) -> Result<u64>;
}
impl<F: Fn() -> Result<u64> + Send + Sync> TimestampOracle for F {
    fn get_ts(&self) -> Result<u64> {
        self()
    }
}
/// Go `JobReorgMeta`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobReorgMeta {
    /// Go `Checkpoint`.
    pub reorg_checkpoint: Option<ReorgCheckpoint>,
}
/// Go `ReorgCheckpoint`. Go encodes `kv.Key` byte slices as base64.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReorgCheckpoint {
    /// Go `LocalSyncKey`.
    #[serde(with = "tidb_goruntime::go_json::bytes")]
    pub local_sync_key: Vec<u8>,
    /// Go `LocalKeyCount`.
    pub local_key_count: i64,
    /// Go `GlobalSyncKey`.
    #[serde(with = "tidb_goruntime::go_json::bytes")]
    pub global_sync_key: Vec<u8>,
    /// Go `GlobalKeyCount`.
    pub global_key_count: i64,
    /// Go `InstanceAddr`.
    pub instance_addr: String,
    /// Go `PhysicalID`.
    pub physical_id: i64,
    /// Go `TS`, for the next engine import.
    pub ts: u64,
    /// Go `Version`.
    pub version: i64,
}
/// Go `JobCheckpointVersionCurrent`.
pub const JOB_CHECKPOINT_VERSION_CURRENT: i64 = 1;
#[derive(Default)]
struct TaskCheckpoint {
    total_keys: i64,
    written_keys: i64,
    end_key: Vec<u8>,
    last_batch_read: bool,
    chunks_total: usize,
    chunks_finished: usize,
}
#[derive(Default)]
struct State {
    checkpoints: BTreeMap<usize, TaskCheckpoint>,
    min_task_id_finished: usize,
    dirty: bool,
    local_data_is_valid: bool,
    persisted: ReorgCheckpoint,
}
struct Inner {
    /// Go `CheckpointManager.ctx`: the updater ends with it.
    ctx: Context,
    logger: Logger,
    state: Mutex<State>,
    storage: Arc<dyn CheckpointStorage>,
    oracle: Arc<dyn TimestampOracle>,
}
/// Go `CheckpointManager`. The updater serializes checkpoint writes; writers
/// may complete chunks out of order, but only a contiguous prefix advances.
pub struct CheckpointManager {
    inner: Arc<Inner>,
    cancel: CancelFunc,
    /// Go `updaterCh`.
    updater_ch: Sender<Sender<()>>,
    /// Go `updaterWg`.
    updater_wg: Mutex<Option<GoHandle<()>>>,
}
impl CheckpointManager {
    /// Go `newCheckpointManagerWithStorage`.
    ///
    /// # Errors
    /// The stored checkpoint cannot be read, or a first one not be written.
    pub fn new(
        ctx: &Context,
        storage: Arc<dyn CheckpointStorage>,
        physical_id: i64,
        local_store_dir: &Path,
        instance_addr: String,
        oracle: Arc<dyn TimestampOracle>,
    ) -> Result<Self> {
        let logger = tidb_ddl_logutil::ddl_ingest_logger()
            .with_fields(&[Field::new("physicalID", Value::I64(physical_id))]);
        let (ctx, cancel) = Context::with_cancel(ctx);
        let inner = Arc::new(Inner {
            ctx,
            logger,
            state: Mutex::new(State {
                persisted: ReorgCheckpoint {
                    physical_id,
                    instance_addr,
                    version: JOB_CHECKPOINT_VERSION_CURRENT,
                    ..ReorgCheckpoint::default()
                },
                ..State::default()
            }),
            storage,
            oracle,
        });
        if let Err(error) = inner.resume_or_init_checkpoint(local_store_dir) {
            cancel.cancel();
            return Err(error);
        }
        let (updater_ch, requests) = bounded(0);
        let updater = Arc::clone(&inner);
        let updater_wg = tidb_goruntime::goroutine::spawn(move || updater.update_checkpoint_loop(&requests));
        inner.logger.info("create checkpoint manager", &[]);
        Ok(Self { inner, cancel, updater_ch, updater_wg: Mutex::new(Some(updater_wg)) })
    }
    /// Go `CheckpointManager.IsKeyProcessed`.
    pub fn is_key_processed(&self, end: &[u8]) -> bool {
        let s = self.inner.state.lock().unwrap();
        (!s.persisted.global_sync_key.is_empty() && end <= s.persisted.global_sync_key.as_slice())
            || (s.local_data_is_valid
                && !s.persisted.local_sync_key.is_empty()
                && end <= s.persisted.local_sync_key.as_slice())
    }
    /// Go `CheckpointManager.NextStartKey`.
    pub fn next_start_key(&self) -> Vec<u8> {
        let s = self.inner.state.lock().unwrap();
        if s.local_data_is_valid && !s.persisted.local_sync_key.is_empty() {
            s.persisted.local_sync_key.clone()
        } else {
            s.persisted.global_sync_key.clone()
        }
    }
    /// Go `CheckpointManager.TotalKeyCount`.
    pub fn total_key_count(&self) -> i64 {
        let s = self.inner.state.lock().unwrap();
        s.persisted.local_key_count
            + s.checkpoints
                .values()
                .map(|cp| cp.written_keys)
                .sum::<i64>()
    }
    /// Go `CheckpointManager.AddChunk`.
    pub fn add_chunk(&self, task_id: usize, end: Vec<u8>) {
        self.inner.state.lock().unwrap().checkpoints.insert(
            task_id,
            TaskCheckpoint {
                end_key: end,
                ..Default::default()
            },
        );
    }
    /// Go `CheckpointManager.UpdateChunk`.
    pub fn update_chunk(&self, task_id: usize, delta: i64, last: bool) {
        let mut s = self.inner.state.lock().unwrap();
        let cp = s
            .checkpoints
            .get_mut(&task_id)
            .expect("unregistered ingest task");
        cp.total_keys += delta;
        cp.last_batch_read = last;
        cp.chunks_total += 1;
    }
    /// Go `CheckpointManager.FinishChunk`.
    pub fn finish_chunk(&self, task_id: usize, delta: i64) {
        let mut s = self.inner.state.lock().unwrap();
        let Some(cp) = s.checkpoints.get_mut(&task_id) else {
            drop(s);
            self.inner.logger.warn("finish chunk for unknown task", &[Field::new("taskID", Value::I64(task_id as i64))]);
            return;
        };
        cp.written_keys += delta;
        cp.chunks_finished += 1;
        let finished = (cp.chunks_finished == cp.chunks_total).then_some((cp.total_keys, cp.written_keys));
        drop(s);
        if let Some((total_keys, written_keys)) = finished {
            self.inner.logger.info(
                "finish a index ingest task",
                &[
                    Field::new("id", Value::I64(task_id as i64)),
                    Field::new("totalKeys", Value::I64(total_keys)),
                    Field::new("writtenKeys", Value::I64(written_keys)),
                ],
            );
        }
    }
    /// Go `CheckpointManager.AdvanceWatermark`.
    pub fn advance_watermark(&self, imported: bool) -> Result<()> {
        {
            let s = self.inner.state.lock().unwrap();
            if s.checkpoints.is_empty() && s.min_task_id_finished == 0 {
                return Ok(());
            }
        }
        self.after_flush();
        if imported {
            self.after_import()?;
            self.update_checkpoint()?;
        }
        Ok(())
    }
    /// Go `CheckpointManager.afterFlush`.
    fn after_flush(&self) {
        let mut s = self.inner.state.lock().unwrap();
        loop {
            let id = s.min_task_id_finished;
            let Some(cp) = s.checkpoints.get(&id) else {
                break;
            };
            if !cp.last_batch_read
                || cp.written_keys < cp.total_keys
                || cp.chunks_finished < cp.chunks_total
            {
                break;
            }
            let cp = s.checkpoints.remove(&id).unwrap();
            s.min_task_id_finished += 1;
            s.persisted.local_sync_key = cp.end_key;
            s.persisted.local_key_count += cp.total_keys;
            s.dirty = true;
        }
    }
    /// Go `CheckpointManager.afterImport`.
    fn after_import(&self) -> Result<()> {
        let mut new_ts = self.inner.oracle.get_ts();
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/ingest/mockAfterImportAllocTSFailed", |_| {
            new_ts = Err(Error::Other("mock err".into()));
        });
        let new_ts = new_ts.inspect_err(|error| {
            self.inner.logger.warn("advance watermark get ts failed", &[zap_error(error)]);
        })?;
        let mut s = self.inner.state.lock().unwrap();
        if s.persisted.global_sync_key > s.persisted.local_sync_key {
            let flushed = Field::string("flushed", hex::encode(&s.persisted.local_sync_key));
            let imported = Field::string("imported", hex::encode(&s.persisted.global_sync_key));
            drop(s);
            self.inner
                .logger
                .warn("lower watermark of flushed key is less than imported key", &[flushed, imported]);
            return Err(Error::Other("flushed key is less than imported key".into()));
        }
        s.persisted.global_sync_key = s.persisted.local_sync_key.clone();
        s.persisted.global_key_count = s.persisted.local_key_count;
        tidb_intest::assert_with_message(s.persisted.ts < new_ts, "the import timestamp did not advance");
        if s.persisted.ts < new_ts {
            s.persisted.ts = new_ts;
        }
        s.dirty = true;
        Ok(())
    }
    /// Go `CheckpointManager.GetImportTS`.
    pub fn get_import_ts(&self) -> u64 {
        self.inner.state.lock().unwrap().persisted.ts
    }
    /// Go `CheckpointManager.updateCheckpoint`: waits for the updater, which
    /// logs a persistence error; the caller gets only the context's.
    pub fn update_checkpoint(&self) -> Result<()> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/ingest/checkpointLoopExit")
            .is_some()
        {
            return Err(Error::Other(
                "failpoint triggered so can't update checkpoint".into(),
            ));
        }
        let (finish_ch, finished) = bounded::<()>(0);
        let done = self.inner.ctx.done();
        let ctx_err = || Error::Other(self.inner.ctx.err().expect("the context is done").to_string());
        tidb_goruntime::select! {
            send(self.updater_ch, finish_ch) -> _ => {}
            recv(done) -> _ => return Err(ctx_err()),
        }
        // wait updateCheckpointLoop to finish checkpoint update.
        tidb_goruntime::select! {
            recv(finished) -> _ => {}
            recv(done) -> _ => return Err(ctx_err()),
        }
        Ok(())
    }
    /// Go `CheckpointManager.Close`.
    pub fn close(&self) {
        let Some(updater) = self.updater_wg.lock().unwrap().take() else {
            return;
        };
        if let Err(error) = self.update_checkpoint() {
            self.inner.logger.error("update checkpoint failed", &[zap_error(error)]);
        }
        self.cancel.cancel();
        let _ = updater.join();
        self.inner.logger.info("checkpoint manager closed", &[]);
    }
}
impl Drop for CheckpointManager {
    fn drop(&mut self) {
        self.close();
    }
}
impl Inner {
    /// Go `CheckpointManager.resumeOrInitCheckpoint`.
    fn resume_or_init_checkpoint(&self, local_store_dir: &Path) -> Result<()> {
        let Some(cp) = self.storage.load_checkpoint()? else {
            self.logger.info("checkpoint not found", &[]);
            // The timestamp of the next import is allocated and saved before
            // the job goes on.
            self.state.lock().unwrap().persisted.ts = self.oracle.get_ts()?;
            return self.update_checkpoint_impl();
        };
        let mut s = self.state.lock().unwrap();
        if cp.physical_id != s.persisted.physical_id {
            let current = s.persisted.physical_id;
            drop(s);
            self.logger.info(
                "checkpoint physical table ID mismatch",
                &[Field::new("current", Value::I64(current)), Field::new("get", Value::I64(cp.physical_id))],
            );
            return Ok(());
        }
        s.persisted.global_sync_key = cp.global_sync_key;
        s.persisted.global_key_count = cp.global_key_count;
        s.persisted.local_sync_key = s.persisted.global_sync_key.clone();
        s.persisted.local_key_count = cp.global_key_count;
        s.persisted.ts = cp.ts;
        let allow_local_resume = self.storage.allow_local_resume();
        let mut folder_not_empty = false;
        if allow_local_resume {
            folder_not_empty =
                std::fs::read_dir(local_store_dir).ok().and_then(|mut entries| entries.next()).is_some();
            // An empty address is the initial state.
            if folder_not_empty && (cp.instance_addr.is_empty() || cp.instance_addr == s.persisted.instance_addr) {
                s.local_data_is_valid = true;
                s.persisted.local_sync_key = cp.local_sync_key;
                s.persisted.local_key_count = cp.local_key_count;
            }
        }
        let current = s.persisted.clone();
        drop(s);
        self.logger.info(
            "resume checkpoint",
            &[
                Field::string("flushed key low watermark", hex::encode(&current.local_sync_key)),
                Field::string("imported key low watermark", hex::encode(&current.global_sync_key)),
                Field::new("physical table ID", Value::I64(cp.physical_id)),
                Field::string("previous instance", cp.instance_addr),
                Field::string("current instance", current.instance_addr),
                Field::new("allow local resume", Value::Bool(allow_local_resume)),
                Field::new("folder is empty", Value::Bool(!folder_not_empty)),
            ],
        );
        Ok(())
    }
    /// Go `CheckpointManager.updateCheckpointImpl`: only for the updater and
    /// the constructor; others use `update_checkpoint`.
    fn update_checkpoint_impl(&self) -> Result<()> {
        let checkpoint = self.state.lock().unwrap().persisted.clone();
        let saved = self.storage.save_checkpoint(&checkpoint);
        let mut fields = vec![
            Field::string("local checkpoint", hex::encode(&checkpoint.local_sync_key)),
            Field::string("global checkpoint", hex::encode(&checkpoint.global_sync_key)),
            Field::new("flushed keys", Value::I64(checkpoint.local_key_count)),
            Field::new("imported keys", Value::I64(checkpoint.global_key_count)),
            Field::new("global physical ID", Value::I64(checkpoint.physical_id)),
            Field::new("ts", Value::U64(checkpoint.ts)),
        ];
        match &saved {
            Ok(()) => {
                self.logger.info("update checkpoint", &fields);
                self.state.lock().unwrap().dirty = false;
            }
            Err(error) => {
                fields.insert(0, zap_error(error));
                self.logger.error("update checkpoint", &fields);
            }
        }
        saved
    }
    /// Go `CheckpointManager.updateCheckpointLoop`.
    fn update_checkpoint_loop(&self, updater_ch: &Receiver<Sender<()>>) {
        // used in a manual test
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/ingest/checkpointLoopExit").is_some() {
            return;
        }
        let ticker = tick(Duration::from_secs(10));
        let done = self.ctx.done();
        loop {
            tidb_goruntime::select! {
                recv(updater_ch) -> finish_ch => {
                    if let Err(error) = self.update_checkpoint_impl() {
                        self.logger.error("update checkpoint failed", &[zap_error(error)]);
                    }
                    drop(finish_ch);
                }
                recv(ticker) -> _ => {
                    if !self.state.lock().unwrap().dirty {
                        continue;
                    }
                    if let Err(error) = self.update_checkpoint_impl() {
                        self.logger.error("periodically update checkpoint failed", &[zap_error(error)]);
                    }
                }
                recv(done) -> _ => return,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Default)]
    struct Storage(Mutex<Option<ReorgCheckpoint>>);
    impl CheckpointStorage for Storage {
        fn load_checkpoint(&self) -> Result<Option<ReorgCheckpoint>> {
            Ok(self.0.lock().unwrap().clone())
        }
        fn allow_local_resume(&self) -> bool {
            true
        }
        fn save_checkpoint(&self, cp: &ReorgCheckpoint) -> Result<()> {
            *self.0.lock().unwrap() = Some(cp.clone());
            Ok(())
        }
    }
    fn oracle() -> Arc<dyn TimestampOracle> {
        let counter = std::sync::atomic::AtomicU64::new(0);
        Arc::new(move || {
            let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(((12 + n) << 18) | (34 + n))
        })
    }
    fn manager() -> (tempfile::TempDir, Arc<Storage>, CheckpointManager) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("test-file"), "").unwrap();
        let storage = Arc::new(Storage::default());
        let mgr = CheckpointManager::new(&Context::background(), storage.clone(), 1, dir.path(), "node".into(), oracle())
            .unwrap();
        (dir, storage, mgr)
    }
    /// Go `updateCheckpoint` selects on the manager's context: a save that
    /// hangs does not keep the job from ending.
    #[test]
    fn a_canceled_job_does_not_wait_for_its_checkpoint() {
        struct SlowStorage {
            hang: std::sync::atomic::AtomicBool,
            saving: Sender<()>,
            release: Receiver<()>,
        }
        impl CheckpointStorage for SlowStorage {
            fn load_checkpoint(&self) -> Result<Option<ReorgCheckpoint>> {
                Ok(None)
            }
            fn allow_local_resume(&self) -> bool {
                true
            }
            fn save_checkpoint(&self, _: &ReorgCheckpoint) -> Result<()> {
                if self.hang.load(std::sync::atomic::Ordering::SeqCst) {
                    let _ = self.saving.send(());
                    let _ = self.release.recv();
                }
                Ok(())
            }
        }
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let (saving, is_saving) = bounded(1);
        let (release, wait_release) = bounded::<()>(0);
        let storage = Arc::new(SlowStorage { hang: false.into(), saving, release: wait_release });
        let dir = tempfile::tempdir().unwrap();
        let mgr =
            Arc::new(CheckpointManager::new(&ctx, storage.clone(), 1, dir.path(), "node".into(), oracle()).unwrap());
        storage.hang.store(true, std::sync::atomic::Ordering::SeqCst);
        let (answer, answered) = bounded(1);
        let updating = Arc::clone(&mgr);
        let updater = tidb_goruntime::goroutine::spawn(move || {
            let _ = answer.send(updating.update_checkpoint());
        });
        is_saving.recv().unwrap();
        cancel.cancel();
        let result = answered.recv_timeout(Duration::from_secs(30));
        drop(release);
        assert_eq!(result.expect("the update still waits").unwrap_err().to_string(), "context canceled");
        updater.join().unwrap();
        // A later update fails at once: the updater is gone.
        assert_eq!(mgr.update_checkpoint().unwrap_err().to_string(), "context canceled");
    }
    /// Go `checkpoint_test.go:TestCheckpointManager`, including all batch and
    /// out-of-order completion checks. Persistence is exercised by the updater.
    #[test]
    fn test_checkpoint_manager() {
        let (_dir, _storage, m) = manager();
        m.add_chunk(0, b"09".to_vec());
        m.add_chunk(1, b"19".to_vec());
        m.update_chunk(0, 100, false);
        assert!(!m.is_key_processed(b"09"));
        m.finish_chunk(0, 100);
        m.advance_watermark(false).unwrap();
        assert!(!m.is_key_processed(b"09"));
        m.update_chunk(0, 100, true);
        m.finish_chunk(0, 100);
        m.advance_watermark(false).unwrap();
        assert!(!m.is_key_processed(b"09"));
        m.finish_chunk(1, 0);
        m.advance_watermark(true).unwrap();
        assert!(m.is_key_processed(b"09"));
        m.update_chunk(1, 50, false);
        m.update_chunk(1, 50, true);
        m.finish_chunk(1, 50);
        m.advance_watermark(true).unwrap();
        assert!(m.is_key_processed(b"09"));
        assert!(!m.is_key_processed(b"19"));
        m.finish_chunk(1, 50);
        m.advance_watermark(true).unwrap();
        assert!(m.is_key_processed(b"09"));
        assert!(m.is_key_processed(b"19"));
        for i in 2..=4 {
            m.add_chunk(i, format!("{i}9").into_bytes());
            m.update_chunk(i, 100, true);
        }
        m.finish_chunk(4, 100);
        m.advance_watermark(true).unwrap();
        m.finish_chunk(3, 100);
        m.advance_watermark(true).unwrap();
        assert!(!m.is_key_processed(b"29"));
        assert!(!m.is_key_processed(b"39"));
        m.finish_chunk(2, 100);
        m.advance_watermark(true).unwrap();
        for key in [b"29", b"39", b"49"] {
            assert!(m.is_key_processed(key));
        }
        m.add_chunk(5, b"59".to_vec());
        m.update_chunk(5, 100, false);
        m.update_chunk(5, 0, true);
        m.finish_chunk(5, 100);
        m.advance_watermark(true).unwrap();
        m.finish_chunk(5, 0);
        m.advance_watermark(true).unwrap();
        assert!(m.is_key_processed(b"59"));
    }
    /// Go `checkpoint_test.go:TestCheckpointManagerUpdateReorg`. The storage
    /// boundary receives the same JSON and composed PD timestamp as Go's table.
    #[test]
    fn test_checkpoint_manager_update_reorg() {
        let (_dir, storage, m) = manager();
        m.add_chunk(0, b"19".to_vec());
        m.update_chunk(0, 100, true);
        m.finish_chunk(0, 100);
        m.advance_watermark(true).unwrap();
        m.close();
        let cp = storage.load_checkpoint().unwrap().unwrap();
        assert_eq!(cp.global_key_count, 100);
        assert_eq!(cp.local_key_count, 100);
        assert_eq!(cp.global_sync_key, b"19");
        assert_eq!(cp.local_sync_key, b"19");
        assert_eq!(cp.ts, (13 << 18) | 35);
        let raw = serde_json::to_value(JobReorgMeta {
            reorg_checkpoint: Some(cp),
        })
        .unwrap();
        assert_eq!(raw["reorg_checkpoint"]["global_sync_key"], "MTk=");
    }
    /// Go `checkpoint_test.go:TestCheckpointManagerResumeReorg`.
    #[test]
    fn test_checkpoint_manager_resume_reorg() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(Storage(Mutex::new(Some(ReorgCheckpoint {
            local_sync_key: b"29".to_vec(),
            local_key_count: 100,
            global_sync_key: b"19".to_vec(),
            global_key_count: 200,
            physical_id: 1,
            instance_addr: "node".into(),
            version: 1,
            ts: 123456,
        }))));
        let m = CheckpointManager::new(&Context::background(), storage.clone(), 1, dir.path(), "node".into(), oracle())
            .unwrap();
        assert!(m.is_key_processed(b"19"));
        assert!(!m.is_key_processed(b"29"));
        assert_eq!(m.total_key_count(), 200);
        assert_eq!(m.next_start_key(), b"19");
        assert_eq!(m.get_import_ts(), 123456);
        std::fs::write(dir.path().join("test-file"), "").unwrap();
        let m2 = CheckpointManager::new(&Context::background(), storage, 1, dir.path(), "node".into(), oracle()).unwrap();
        assert!(m2.is_key_processed(b"19"));
        assert!(m2.is_key_processed(b"29"));
        assert_eq!(m2.total_key_count(), 100);
        assert_eq!(m2.next_start_key(), b"29");
        assert_eq!(m2.get_import_ts(), 123456);
    }

    /// Go `resumeOrInitCheckpoint`: without local files the local key and
    /// count start from the imported ones, so an update before the first
    /// flush keeps the stored progress.
    #[test]
    fn local_progress_starts_from_the_imported_one() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(Storage(Mutex::new(Some(ReorgCheckpoint {
            local_sync_key: b"29".to_vec(),
            local_key_count: 300,
            global_sync_key: b"19".to_vec(),
            global_key_count: 200,
            physical_id: 1,
            instance_addr: "node".into(),
            version: 1,
            ts: 123456,
        }))));
        let m = CheckpointManager::new(&Context::background(), storage.clone(), 1, dir.path(), "node".into(), oracle()).unwrap();
        m.close();
        let cp = storage.load_checkpoint().unwrap().unwrap();
        assert_eq!((cp.local_sync_key, cp.local_key_count), (b"19".to_vec(), 200));
        assert_eq!((cp.global_sync_key, cp.global_key_count), (b"19".to_vec(), 200));
    }

    /// Go `NewCheckpointManagerForDistTask`: a subtask restarts from the
    /// imported key even when its directory still has files.
    #[test]
    fn a_distributed_subtask_does_not_resume_from_local_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("test-file"), "").unwrap();
        let checkpoint = ReorgCheckpoint {
            local_sync_key: b"29".to_vec(),
            local_key_count: 100,
            global_sync_key: b"19".to_vec(),
            global_key_count: 200,
            physical_id: 1,
            instance_addr: "node".into(),
            version: 1,
            ts: 123456,
        };
        let storage = Arc::new(DistTaskCheckpointStorage {
            subtask_id: 1,
            get_func: Some(Arc::new(move |_| Ok(serde_json::to_string(&checkpoint)?))),
            update_func: None,
        });
        let m = CheckpointManager::new(&Context::background(), storage, 1, dir.path(), "node".into(), oracle()).unwrap();
        assert!(m.is_key_processed(b"19"));
        assert!(!m.is_key_processed(b"29"));
        assert_eq!(m.next_start_key(), b"19");
    }
}

/// Go `NormalCheckpointStorage`, persisted in `mysql.tidb_ddl_reorg`.
pub struct NormalCheckpointStorage {
    /// Go `sessPool`.
    pub sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    /// Go `jobID`.
    pub job_id: i64,
    /// Go `physicalID`.
    pub physical_id: i64,
}
impl CheckpointStorage for NormalCheckpointStorage {
    fn load_checkpoint(&self) -> Result<Option<ReorgCheckpoint>> {
        use tidb_ddl_build::session_pool::{execute, txn_error};
        let ddl_sess = self
            .sess_pool
            .open_sql_session()
            .map_err(|e| Error::Other(e.to_string()))?;
        let mut checkpoint = None;
        ddl_sess
            .run_in_txn(|se| {
                let sql = format!(
                    "select reorg_meta from mysql.tidb_ddl_reorg where job_id = {} and ele_type = x'5f6964785f';",
                    self.job_id
                );
                let rows = execute(se, &sql, "get_checkpoint", &[]).map_err(txn_error)?;
                if rows.is_empty() || rows[0][0].is_null() {
                    return Ok(());
                }
                let meta: JobReorgMeta = serde_json::from_slice(rows[0][0].go_bytes())
                    .map_err(|e| tidb_ddl_session::Error::from_source(Box::new(e)))?;
                // Skip a mismatched physical ID.
                checkpoint = meta.reorg_checkpoint.filter(|cp| cp.physical_id == self.physical_id);
                Ok(())
            })
            .map_err(|e| Error::Other(e.to_string()))?;
        Ok(checkpoint)
    }
    fn save_checkpoint(&self, checkpoint: &ReorgCheckpoint) -> Result<()> {
        use tidb_ddl_build::session_pool::{execute, txn_error};
        let ddl_sess = self
            .sess_pool
            .open_sql_session()
            .map_err(|e| Error::Other(e.to_string()))?;
        ddl_sess
            .run_in_txn(|se| {
                let raw = serde_json::to_vec(&JobReorgMeta {
                    reorg_checkpoint: Some(checkpoint.clone()),
                })
                .map_err(|e| tidb_ddl_session::Error::from_source(Box::new(e)))?;
                let sql = format!(
                    "update mysql.tidb_ddl_reorg set reorg_meta = x'{}' where job_id = {} and ele_type = x'5f6964785f';",
                    hex::encode(raw),
                    self.job_id
                );
                execute(se, &sql, "update_checkpoint", &[]).map_err(txn_error)?;
                Ok(())
            })
            .map_err(|e| Error::Other(e.to_string()))
    }
    /// Go `NewCheckpointManager`.
    fn allow_local_resume(&self) -> bool {
        true
    }
}
/// Go `DistTaskCheckpointStorage`, persisted in DXF subtask checkpoints.
pub struct DistTaskCheckpointStorage {
    /// Go `subtaskID`.
    pub subtask_id: i64,
    /// Go `getFunc`; absent before the storage owner is supplied.
    pub get_func: Option<Arc<dyn Fn(i64) -> Result<String> + Send + Sync>>,
    /// Go `updateFunc`.
    pub update_func: Option<Arc<dyn Fn(i64, &ReorgCheckpoint) -> Result<()> + Send + Sync>>,
}
impl CheckpointStorage for DistTaskCheckpointStorage {
    fn load_checkpoint(&self) -> Result<Option<ReorgCheckpoint>> {
        let Some(get) = &self.get_func else {
            return Ok(None);
        };
        let json = get(self.subtask_id)?;
        if json.is_empty() || json == "{}" {
            return Ok(None);
        }
        Ok(Some(serde_json::from_str(&json)?))
    }
    fn save_checkpoint(&self, checkpoint: &ReorgCheckpoint) -> Result<()> {
        self.update_func
            .as_ref()
            .map_or(Ok(()), |update| update(self.subtask_id, checkpoint))
    }
    /// Go `NewCheckpointManagerForDistTask`: a failed subtask may have
    /// deleted some of its engines, so it restarts from the imported key.
    fn allow_local_resume(&self) -> bool {
        false
    }
}
