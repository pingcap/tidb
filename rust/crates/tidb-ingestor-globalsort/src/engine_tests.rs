// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `engine_test.go`.

use std::io::{Read, Seek, SeekFrom};
use std::sync::atomic::AtomicUsize;

use tidb_gocontext::Context;
use tidb_goruntime::chan::RecvTimeoutError;
use tidb_ingestor_engineapi::Engine as _;
use tidb_ingestor_simplesst::{WriterBuilder, WriterSummary};
use tidb_objstore::objectio::Reader;
use tidb_objstore::storeapi::{ReaderOption, WalkOption};
use tidb_objstore::MemStorage;

use super::*;

type StoreResult<T> = std::result::Result<T, tidb_objstore::Error>;

const MIB: i64 = 1024 * 1024;

fn kv(key: impl AsRef<[u8]>, value: &str) -> KVPair {
    KVPair { key: key.as_ref().to_vec(), value: value.as_bytes().to_vec() }
}

/// Go `prepareKVFiles`: one file per content.
fn prepare_kv_files(store: &Arc<dyn Storage>, contents: &[Vec<KVPair>]) -> (Vec<String>, Vec<String>) {
    let ctx = Context::background();
    let files = Arc::new(Mutex::new((Vec::new(), Vec::new())));
    for (i, content) in contents.iter().enumerate() {
        let sink = Arc::clone(&files);
        let mut writer = WriterBuilder::new()
            .set_prop_keys_distance(4)
            .set_memory_size_limit(8 * MIB as u64)
            .set_block_size(8 * MIB as usize)
            .set_on_close_func(Arc::new(move |s: &WriterSummary| {
                let [data, stat] = &s.multiple_files_stats[0].filenames[0];
                let mut files = sink.lock().unwrap();
                files.0.push(data.clone());
                files.1.push(stat.clone());
            }))
            .build(Arc::clone(store), "/test", &i.to_string());
        for p in content {
            writer.write_row(&ctx, &p.key, &p.value).unwrap();
        }
        writer.close(&ctx).unwrap();
    }
    let files = files.lock().unwrap().clone();
    files
}

fn new_engine(
    store: &Arc<dyn Storage>,
    contents: &[Vec<KVPair>],
    job_keys: &[u8],
    mem_capacity: i64,
    on_dup: OnDuplicateKey,
    concurrency: usize,
) -> Engine {
    let (data_files, stat_files) = prepare_kv_files(store, contents);
    let job_keys: Vec<Vec<u8>> = job_keys.iter().map(|k| vec![*k]).collect();
    let cfg = EngineConfig {
        ext_store: Arc::clone(store),
        data_files,
        stat_files,
        start_key: job_keys.first().cloned().unwrap_or_default(),
        end_key: job_keys.last().cloned().unwrap_or_default(),
        split_keys: job_keys.clone(),
        job_keys,
        total_file_size: 456,
        total_kv_count: 789,
        check_hotspot: true,
        mem_capacity,
        on_dup,
        file_prefix: "/".into(),
    };
    Engine::new(cfg, concurrency, 123)
}

fn mem_store() -> Arc<dyn Storage> {
    Arc::new(MemStorage::new())
}

fn read_iter(data: &dyn IngestData, lower: &[u8], upper: &[u8]) -> Vec<KVPair> {
    let mut iter = data.new_iter(lower, upper).unwrap();
    let mut kvs = Vec::new();
    while let Some((key, value)) = iter.next_pair().unwrap() {
        kvs.push(KVPair { key, value });
    }
    kvs
}

#[test]
fn test_memory_ingest_data() {
    let kvs: Vec<KVPair> = (1..=5).map(|i| kv(format!("key{i}"), &format!("value{i}"))).collect();
    let engine = new_engine(&mem_store(), &[], &[], MIB, OnDuplicateKey::Error, 1);
    let data = engine.build_ingest_data(kvs.clone(), Vec::new());
    assert_eq!(data.get_ts(), 123);
    // The bounds, and the pairs between them.
    for (lower, upper, want) in [
        ("", "", 0..5),
        ("key1", "key6", 0..5),
        ("key2", "key5", 1..4),
        ("key25", "key35", 2..3),
        ("key25", "key26", 0..0),
        ("key0", "key1", 0..0),
        ("key6", "key9", 0..0),
    ] {
        let want = &kvs[want];
        let ends = want.first().map(|first| (first.key.clone(), want.last().unwrap().key.clone()));
        assert_eq!(data.get_first_and_last_key(lower.as_bytes(), upper.as_bytes()).unwrap(), ends);
        assert_eq!(read_iter(&data, lower.as_bytes(), upper.as_bytes()), want, "{lower}..{upper}");
    }
}

/// Go `testutils.TrackOpenMemStorage`: counts the opened files.
#[derive(Default)]
struct TrackOpenMemStorage {
    inner: MemStorage,
    opened: Arc<AtomicUsize>,
    total_opened: AtomicUsize,
}

struct TrackOpenFileReader {
    inner: Box<dyn Reader>,
    opened: Arc<AtomicUsize>,
}

impl Read for TrackOpenFileReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf)
    }
}

impl Seek for TrackOpenFileReader {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(pos)
    }
}

impl Reader for TrackOpenFileReader {
    fn get_file_size(&self) -> StoreResult<i64> {
        self.inner.get_file_size()
    }
    fn close(&mut self) -> StoreResult<()> {
        self.inner.close()?;
        self.opened.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

impl Storage for TrackOpenMemStorage {
    fn open(&self, ctx: &Context, path: &str, option: Option<&ReaderOption>) -> StoreResult<Box<dyn Reader>> {
        self.total_opened.fetch_add(1, Ordering::SeqCst);
        let inner = self.inner.open(ctx, path, option)?;
        self.opened.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(TrackOpenFileReader { inner, opened: Arc::clone(&self.opened) }))
    }
    fn write_file(&self, ctx: &Context, name: &str, data: &[u8]) -> StoreResult<()> {
        self.inner.write_file(ctx, name, data)
    }
    fn read_file(&self, ctx: &Context, name: &str) -> StoreResult<Vec<u8>> {
        self.inner.read_file(ctx, name)
    }
    fn file_exists(&self, ctx: &Context, name: &str) -> StoreResult<bool> {
        self.inner.file_exists(ctx, name)
    }
    fn delete_file(&self, ctx: &Context, name: &str) -> StoreResult<()> {
        self.inner.delete_file(ctx, name)
    }
    fn delete_files(&self, ctx: &Context, names: &[String]) -> StoreResult<()> {
        self.inner.delete_files(ctx, names)
    }
    fn walk_dir(
        &self,
        ctx: &Context,
        opt: Option<&WalkOption>,
        f: &mut dyn FnMut(&str, i64) -> StoreResult<()>,
    ) -> StoreResult<()> {
        self.inner.walk_dir(ctx, opt, f)
    }
    fn uri(&self) -> String {
        self.inner.uri()
    }
    fn create(&self, ctx: &Context, path: &str, option: Option<&WriterOption>) -> StoreResult<Box<dyn ObjWriter>> {
        self.inner.create(ctx, path, option)
    }
    fn rename(&self, ctx: &Context, old: &str, new: &str) -> StoreResult<()> {
        self.inner.rename(ctx, old, new)
    }
    fn presign_file(&self, ctx: &Context, name: &str, expire: Duration) -> StoreResult<String> {
        self.inner.presign_file(ctx, name, expire)
    }
}

/// Runs Go's `go func() { err <- e.LoadIngestData(ctx, ch) }()`.
fn load_in_background(mut engine: Engine, capacity: usize) -> (Receiver<DataAndRanges>, Receiver<Result<()>>) {
    let (data_tx, data_rx) = bounded(capacity);
    let (err_tx, err_rx) = bounded(1);
    tidb_goruntime::go::spawn_os_thread(move || {
        let result = engine.load_ingest_data(&Context::background(), &mut |data| {
            data_tx.send(data).map_err(|_| crate::other("the receiver is gone"))
        });
        drop(data_tx);
        let _ = err_tx.send(result);
    });
    (data_rx, err_rx)
}

/// Go `TestLoadRangeBatchDataReleasesReadersWhileWaitingForDownstream`.
#[test]
fn loading_releases_readers_while_waiting_for_downstream() {
    let ctx = Context::background();
    // Already released data still allows a retry; without any there is none.
    let (resource, _ready) = EngineResource::new(1, 0);
    resource.data_release.0.send(()).unwrap();
    resource.wait_ingest_data_released(&ctx).unwrap();
    let error = resource.wait_ingest_data_released(&ctx).unwrap_err();
    assert!(is_cannot_acquire_memory(error.as_ref()));

    // A release between the read's failure and the count check does, too.
    resource.in_flight_data_count.store(1, Ordering::SeqCst);
    let released = Arc::clone(&resource);
    let hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ingestor/globalsort/waitIngestDataReleasedBeforeCountCheck",
        move |_| {
            if released.in_flight_data_count.load(Ordering::SeqCst) == 1 {
                released.on_ingest_data_released();
            }
        },
    );
    resource.wait_ingest_data_released(&ctx).unwrap();
    drop(hook);

    let store = Arc::new(TrackOpenMemStorage::default());
    let ext_store: Arc<dyn Storage> = Arc::clone(&store) as _;
    let contents = [vec![kv([1], "first"), kv([2], "second")]];
    let engine = new_engine(&ext_store, &contents, &[1, 2, 3], 4 * MIB, OnDuplicateKey::Ignore, 1);
    let opened_before = store.total_opened.load(Ordering::SeqCst);
    let (data_rx, err_rx) = load_in_background(engine, 0);
    let first = data_rx.recv().unwrap();
    // The stats file, the first range's data file, and the failed read's.
    tidb_goruntime::testify::eventuallyf(|| store.total_opened.load(Ordering::SeqCst) >= opened_before + 3, Duration::from_secs(30), Duration::from_millis(5), "the second range is read");
    tidb_goruntime::testify::eventuallyf(|| store.opened.load(Ordering::SeqCst) == 0, Duration::from_secs(30), Duration::from_millis(5), "the failed read closes its readers");
    assert!(matches!(data_rx.recv_timeout(Duration::from_millis(100)), Err(RecvTimeoutError::Timeout)));
    drop(first);
    let second = data_rx.recv().unwrap();
    assert_eq!(read_iter(second.data.as_ref(), &[], &[]), [kv([2], "second")]);
    err_rx.recv().unwrap().unwrap();
}

/// A range that never fits is an error, not a wait.
#[test]
fn a_batch_over_the_memory_limit_fails() {
    let contents = [vec![kv([1], "first")]];
    let mut engine = new_engine(&mem_store(), &contents, &[1, 3], 2 * MIB, OnDuplicateKey::Error, 1);
    let error = engine.load_ingest_data(&Context::background(), &mut |_| Ok(())).unwrap_err();
    assert_eq!(error.to_string(), ErrCannotAcquireMemory.to_string());
}

#[test]
fn test_load_ingest_data_multi_batch() {
    let contents = [
        [1_u8, 3, 5, 7].map(|k| kv([k], &format!("v{k}"))).to_vec(),
        [2_u8, 4, 6, 8].map(|k| kv([k], &format!("v{k}"))).to_vec(),
    ];
    // With a concurrency of 2, 4 ranges are 2 batches.
    let mut engine = new_engine(&mem_store(), &contents, &[1, 3, 5, 7, 9], 16 << 30, OnDuplicateKey::Error, 2);
    let mut batches = Vec::new();
    engine
        .load_ingest_data(&Context::background(), &mut |batch| {
            batches.push(batch);
            Ok(())
        })
        .unwrap();
    assert_eq!(batches.len(), 2);
    let all: Vec<KVPair> = batches.iter().flat_map(|b| read_iter(b.data.as_ref(), &[], &[])).collect();
    let want: Vec<KVPair> = (1..=8_u8).map(|k| kv([k], &format!("v{k}"))).collect();
    assert_eq!(all, want);
}

/// Go names the second pair of a duplicated key.
#[test]
fn a_duplicate_error_names_the_later_pair() {
    let contents = [vec![kv([1], "a"), kv([1], "b"), kv([2], "c")]];
    let mut engine = new_engine(&mem_store(), &contents, &[1, 3], 1 << 30, OnDuplicateKey::Error, 1);
    let error = engine.load_ingest_data(&Context::background(), &mut |_| Ok(())).unwrap_err();
    let pair = tidb_ingestor_simplesst::duplicate_key_and_value(error.as_ref()).unwrap();
    assert_eq!(pair, (&[1_u8][..], &b"b"[..]));
}

#[test]
fn sort_kvs_sorts_with_any_number_of_threads() {
    let kvs: Vec<KVPair> = (0..50_000_u32).map(|i| kv((i.wrapping_mul(2_654_435_761) % 9_973).to_be_bytes(), &i.to_string())).collect();
    let mut want = kvs.clone();
    want.sort_by(|a, b| a.key.cmp(&b.key));
    for threads in [1, 2, 3, 16] {
        let mut got = kvs.clone();
        sort_kvs(&mut got, threads);
        assert!(got == want, "{threads} threads");
    }
}

#[derive(Default)]
struct DummyWorker(AtomicI32);

impl Tuner for DummyWorker {
    fn tune(&self, workers: i32, wait: bool) {
        assert!(wait);
        self.0.store(workers, Ordering::SeqCst);
    }
}

#[test]
fn test_change_engine_concurrency() {
    let _mock = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ingestor/globalsort/mockLoadBatchRegionData",
        "return(true)",
    );
    let _tick = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ingestor/globalsort/fastHandleConcurrencyChangeTicker",
        "return(true)",
    );
    let ctx = Context::background();
    let job_keys: Vec<u8> = (0..64).collect();
    // The new concurrency, and the batches it makes of 63 ranges after the
    // 5 of 4 that are loaded, or being handed over, before the change.
    for (concurrency, batches) in [(1, 5 + 43), (8, 5 + 6)] {
        let engine = new_engine(&mem_store(), &[], &job_keys, MIB, OnDuplicateKey::Error, 4);
        let resource = Arc::clone(engine.resource());
        let error = resource.update_resource(&ctx, concurrency, MIB).unwrap_err();
        assert_eq!(error.to_string(), "region job worker is not initialized, retry later");
        let worker = Arc::new(DummyWorker::default());
        resource.set_worker_pool(Arc::clone(&worker) as _);
        // The same concurrency changes nothing.
        resource.update_resource(&ctx, 4, 2 * MIB).unwrap();
        assert_eq!(resource.mem_limit.load(Ordering::SeqCst), get_engine_memory_limit(MIB));

        let (data_rx, err_rx) = load_in_background(engine, 4);
        tidb_goruntime::testify::eventuallyf(|| resource.in_flight_data_count.load(Ordering::SeqCst) == 5, Duration::from_secs(30), Duration::from_millis(5), "4 batches wait and a fifth is built");
        let (updated_tx, updated_rx) = bounded(1);
        let updating = Arc::clone(&resource);
        tidb_goruntime::go::spawn_os_thread(move || {
            let result = updating.update_resource(&Context::background(), concurrency, 1024);
            let _ = updated_tx.send(result);
        });
        tidb_goruntime::testify::eventuallyf(|| resource.worker_concurrency() == concurrency, Duration::from_secs(30), Duration::from_millis(5), "the change is seen");
        // It takes effect once everything loaded before it is consumed.
        assert!(matches!(updated_rx.recv_timeout(Duration::from_millis(100)), Err(RecvTimeoutError::Timeout)));
        assert_eq!(worker.0.load(Ordering::SeqCst), 0);
        let mut consumed = 0;
        while let Ok(batch) = data_rx.recv() {
            drop(batch);
            consumed += 1;
        }
        updated_rx.recv().unwrap().unwrap();
        err_rx.recv().unwrap().unwrap();
        assert_eq!(consumed, batches, "concurrency {concurrency}");
        assert_eq!(worker.0.load(Ordering::SeqCst), concurrency);
        assert_eq!(resource.mem_limit.load(Ordering::SeqCst), get_engine_memory_limit(1024));

        // Everything is loaded: a later change has nothing to wait for.
        resource.update_resource(&ctx, 16, 1024).unwrap();
        assert_eq!(worker.0.load(Ordering::SeqCst), concurrency);
    }

    // The memory limit is replaced only when all loaded data is released.
    let mut engine = new_engine(&mem_store(), &[], &[], 0, OnDuplicateKey::Error, 1);
    let limiter = Arc::new(Limiter::new(2 * MIB as isize));
    let mut reserved = Reservation::new(Arc::clone(&limiter), MIB as usize);
    reserved.try_add(1).unwrap();
    let data = engine.build_ingest_data(Vec::new(), vec![reserved]);
    engine.active_ingest_data_flags.push(Arc::clone(&data.released));
    engine.resource.worker_concurrency.store(2, Ordering::SeqCst);
    let checked = Arc::new(AtomicUsize::new(0));
    let held = Mutex::new(Some(data));
    let (checks, limit) = (Arc::clone(&checked), Arc::clone(&limiter));
    let hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ingestor/globalsort/afterUpdateActiveIngestDataFlags",
        move |_| {
            if checks.fetch_add(1, Ordering::SeqCst) == 1 {
                assert!(!limit.try_acquire(2 * MIB as isize));
                drop(held.lock().unwrap().take());
            }
        },
    );
    let (ready, resource) = (engine.resource.ready.clone(), Arc::clone(&engine.resource));
    tidb_goruntime::go::spawn_os_thread(move || ready.recv());
    assert_eq!(engine.handle_concurrency_change(&ctx, 1), 2);
    drop(hook);
    assert_eq!(checked.load(Ordering::SeqCst), 3);
    assert!(limiter.try_acquire(2 * MIB as isize));
    assert_eq!(resource.in_flight_data_count.load(Ordering::SeqCst), 0);
}
