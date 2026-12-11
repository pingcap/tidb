// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `scan_test.go` and `cleaner_test.go`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tidb_gocontext::Context;
use tidb_log::{AtomicLevel, Core, Entry, Field, Level, Logger, Value};
use tidb_objstore::objectio::{Reader, Writer};
use tidb_objstore::storeapi::{ReaderOption, Storage, WalkOption, WriterOption};
use tidb_objstore::MemStorage;

use super::*;

/// Go `conflictpath.StoragePrefix`.
const CONFLICT_PREFIX: &str = "conflicted-rows/";

/// Go `walkEntry` / `cleanerWalkEntry`.
#[derive(Clone)]
struct WalkEntry {
    path: String,
    size: i64,
}

type WalkFn = Box<dyn Fn(&Context) -> tidb_objstore::error::Result<()> + Send + Sync>;
type DeleteFn = Box<dyn Fn(&Context, &[String]) -> tidb_objstore::error::Result<()> + Send + Sync>;

/// Go `walkStorage` / `cleanerStorage`: a memory store whose listing,
/// deletion and close the tests script and count.
#[derive(Default)]
struct CleanerStorage {
    inner: MemStorage,
    entries: Option<Vec<WalkEntry>>,
    walk_err: Option<String>,
    walk_fn: Option<WalkFn>,
    walk_count: AtomicUsize,
    close_count: AtomicUsize,
    delete_calls: AtomicUsize,
    delete_fn: Mutex<Option<DeleteFn>>,
}

impl CleanerStorage {
    fn with_entries(entries: Vec<WalkEntry>) -> Self {
        Self {
            entries: Some(entries),
            ..Self::default()
        }
    }
}

impl Storage for CleanerStorage {
    fn write_file(
        &self,
        ctx: &Context,
        name: &str,
        data: &[u8],
    ) -> tidb_objstore::error::Result<()> {
        self.inner.write_file(ctx, name, data)
    }
    fn read_file(&self, ctx: &Context, name: &str) -> tidb_objstore::error::Result<Vec<u8>> {
        self.inner.read_file(ctx, name)
    }
    fn file_exists(&self, ctx: &Context, name: &str) -> tidb_objstore::error::Result<bool> {
        self.inner.file_exists(ctx, name)
    }
    fn delete_file(&self, ctx: &Context, name: &str) -> tidb_objstore::error::Result<()> {
        self.inner.delete_file(ctx, name)
    }
    fn open(
        &self,
        ctx: &Context,
        path: &str,
        option: Option<&ReaderOption>,
    ) -> tidb_objstore::error::Result<Box<dyn Reader>> {
        self.inner.open(ctx, path, option)
    }
    fn delete_files(&self, ctx: &Context, names: &[String]) -> tidb_objstore::error::Result<()> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(delete_fn) = self.delete_fn.lock().unwrap().as_ref() {
            return delete_fn(ctx, names);
        }
        // Synthetic listing entries are used by the statistics tests.
        if self.entries.is_some() {
            return Ok(());
        }
        self.inner.delete_files(ctx, names)
    }
    fn walk_dir(
        &self,
        ctx: &Context,
        opt: Option<&WalkOption>,
        f: &mut dyn FnMut(&str, i64) -> tidb_objstore::error::Result<()>,
    ) -> tidb_objstore::error::Result<()> {
        self.walk_count.fetch_add(1, Ordering::SeqCst);
        if let Some(walk_fn) = &self.walk_fn {
            walk_fn(ctx)?;
        }
        match &self.entries {
            None => self.inner.walk_dir(ctx, opt, f)?,
            Some(entries) => {
                for entry in entries {
                    f(&entry.path, entry.size)?;
                }
            }
        }
        match &self.walk_err {
            Some(err) => Err(tidb_objstore::Error::other(err.clone())),
            None => Ok(()),
        }
    }
    fn uri(&self) -> String {
        self.inner.uri()
    }
    fn create(
        &self,
        ctx: &Context,
        path: &str,
        option: Option<&WriterOption>,
    ) -> tidb_objstore::error::Result<Box<dyn Writer>> {
        self.inner.create(ctx, path, option)
    }
    fn rename(&self, ctx: &Context, old: &str, new: &str) -> tidb_objstore::error::Result<()> {
        self.inner.rename(ctx, old, new)
    }
    fn presign_file(
        &self,
        ctx: &Context,
        file_name: &str,
        expire: Duration,
    ) -> tidb_objstore::error::Result<String> {
        self.inner.presign_file(ctx, file_name, expire)
    }
    fn close(&self) {
        self.close_count.fetch_add(1, Ordering::SeqCst);
    }
}

/// Go `observer.ObservedLogs`: every entry a logger wrote, with its fields.
#[derive(Clone, Default)]
struct ObservedLogs(Arc<Mutex<Vec<(Level, String, Vec<Field>)>>>);

struct ObserverCore {
    logs: ObservedLogs,
    context: Vec<Field>,
}

impl Core for ObserverCore {
    fn enabled(&self, _: Level) -> bool {
        true
    }
    fn with(&self, fields: &[Field]) -> Arc<dyn Core> {
        let mut context = self.context.clone();
        context.extend_from_slice(fields);
        Arc::new(ObserverCore {
            logs: self.logs.clone(),
            context,
        })
    }
    fn write(&self, entry: &Entry, fields: &[Field]) -> Result<(), String> {
        let mut all = self.context.clone();
        all.extend_from_slice(fields);
        self.logs
            .0
            .lock()
            .unwrap()
            .push((entry.level, entry.message.clone(), all));
        Ok(())
    }
    fn level(&self) -> AtomicLevel {
        AtomicLevel::new(Level::Debug)
    }
}

impl ObservedLogs {
    fn all(&self) -> Vec<(Level, String, Vec<Field>)> {
        self.0.lock().unwrap().clone()
    }
    fn with_message(&self, message: &str) -> Vec<Vec<Field>> {
        self.all()
            .into_iter()
            .filter(|(_, m, _)| m == message)
            .map(|(_, _, fields)| fields)
            .collect()
    }
    fn at_level(&self, level: Level) -> Vec<Vec<Field>> {
        self.all()
            .into_iter()
            .filter(|(l, _, _)| *l == level)
            .map(|(_, _, fields)| fields)
            .collect()
    }
}

fn field<'a>(fields: &'a [Field], key: &str) -> Option<&'a Value> {
    fields
        .iter()
        .find(|field| field.key == key)
        .map(|field| &field.value)
}

/// `Value` has no `PartialEq`: fields compare by their debug form.
fn field_debug(fields: &[Field], key: &str) -> String {
    format!("{:?}", field(fields, key))
}

const FINISHED: &str = "global sort orphan data cleaner finished";

/// Go `activeProducerCheckerFunc`.
struct CheckerFn<F>(F);

impl<F: Fn(&Context) -> Result<bool, String> + Send + Sync> ActiveProducerChecker for CheckerFn<F> {
    fn has_active_producers(&self, ctx: &Context) -> Result<bool, String> {
        (self.0)(ctx)
    }
}

fn checker(
    f: impl Fn(&Context) -> Result<bool, String> + Send + Sync + 'static,
) -> Option<Arc<dyn ActiveProducerChecker>> {
    Some(Arc::new(CheckerFn(f)))
}

fn no_producers() -> Option<Arc<dyn ActiveProducerChecker>> {
    checker(|_| Ok(false))
}

/// Go `staticURI`.
fn static_uri(uri: &str) -> Option<Box<dyn Fn() -> String + Send + Sync>> {
    let uri = uri.to_owned();
    Some(Box::new(move || uri.clone()))
}

/// Go `newTestCleaner`: a cleaner whose logs are observed.
fn new_test_cleaner(mut cfg: Config) -> (Cleaner, ObservedLogs) {
    let logs = ObservedLogs::default();
    cfg.logger = Some(Logger::new(Arc::new(ObserverCore {
        logs: logs.clone(),
        context: Vec::new(),
    })));
    (Cleaner::new(cfg), logs)
}

fn factory_of(store: &Arc<CleanerStorage>) -> StoreFactory {
    let store = Arc::clone(store);
    Box::new(move |_, _| Ok(Arc::clone(&store) as Arc<dyn Storage>))
}

/// Go `requireGauge`.
#[track_caller]
fn require_gauge(expected: f64) {
    assert_eq!(
        tidb_metrics::globalsort::GLOBAL_SORT_ORPHAN_DATA_SIZE
            .with_label_values::<&str>(&[])
            .get(),
        expected
    );
}

fn set_gauge(value: f64) {
    tidb_metrics::globalsort::GLOBAL_SORT_ORPHAN_DATA_SIZE
        .with_label_values::<&str>(&[])
        .set(value);
}

/// Go `requireGaugeAbsent`: the series was reset rather than set.
#[track_caller]
fn require_gauge_absent() {
    use prometheus::core::Collector;
    let families = tidb_metrics::globalsort::GLOBAL_SORT_ORPHAN_DATA_SIZE.collect();
    assert!(families.iter().all(|family| family.get_metric().is_empty()));
}

/// Go `requireNoCredentials` / `requireNoCandidate`.
#[track_caller]
fn require_not_logged(logs: &ObservedLogs, values: &[&str]) {
    for (_, message, fields) in logs.all() {
        assert!(field(&fields, "storage-uri").is_none());
        let logged = format!("{message} {fields:?}");
        for value in values {
            assert!(!logged.contains(value), "{logged} contains {value}");
        }
    }
}

fn mem_store() -> Arc<CleanerStorage> {
    Arc::new(CleanerStorage::default())
}

fn bg() -> Context {
    Context::background()
}

/// Go `TestScan`.
#[test]
fn test_scan() {
    // count objects and sum bytes
    let ctx = bg();
    let store = MemStorage::new();
    store.write_file(&ctx, "123/meta.json", b"123").unwrap();
    store
        .write_file(&ctx, "p00000001/456/data", b"45678")
        .unwrap();
    store.write_file(&ctx, "unknown/file", b"").unwrap();
    let objects = vec![
        "123/meta.json".to_owned(),
        "p00000001/456/data".to_owned(),
        "unknown/file".to_owned(),
    ];
    assert_eq!(
        scan_orphan_data(&ctx, &store, &[]).unwrap(),
        ScanStats {
            size_bytes: 8,
            object_count: 3,
            sample_objects: objects.clone(),
            truncated: false,
            deletion_candidates: objects
        }
    );

    // ignore negative object size
    let store = CleanerStorage::with_entries(vec![WalkEntry {
        path: "unknown/file".to_owned(),
        size: -1,
    }]);
    assert_eq!(
        scan_orphan_data(&ctx, &store, &[]).unwrap(),
        ScanStats {
            object_count: 1,
            sample_objects: vec!["unknown/file".to_owned()],
            deletion_candidates: vec!["unknown/file".to_owned()],
            ..ScanStats::default()
        }
    );
    assert_eq!(store.walk_count.load(Ordering::SeqCst), 1);

    // skip retained conflict-row namespace
    let store = MemStorage::new();
    store.write_file(&ctx, "123/meta.json", b"123").unwrap();
    store
        .write_file(&ctx, "conflicted-rows/9/3-uuid/0_1", b"conflict")
        .unwrap();
    assert_eq!(
        scan_orphan_data(&ctx, &store, &[CONFLICT_PREFIX.to_owned()]).unwrap(),
        ScanStats {
            size_bytes: 3,
            object_count: 1,
            sample_objects: vec!["123/meta.json".to_owned()],
            deletion_candidates: vec!["123/meta.json".to_owned()],
            ..ScanStats::default()
        }
    );

    // sampling and cleanup candidates are independently bounded
    let entries: Vec<WalkEntry> = (0..=CLEANUP_OBJECT_LIMIT)
        .map(|i| WalkEntry {
            path: format!("object-{i:02}/file"),
            size: 1,
        })
        .collect();
    let store = CleanerStorage::with_entries(entries.clone());
    let stats = scan_orphan_data(&ctx, &store, &[]).unwrap();
    assert_eq!(stats.object_count, entries.len() as i64);
    assert_eq!(stats.sample_objects.len(), SAMPLE_OBJECT_LIMIT);
    assert_eq!(stats.deletion_candidates.len(), CLEANUP_OBJECT_LIMIT);
    assert_eq!(stats.deletion_candidates[0], entries[0].path);
    assert_eq!(
        stats.deletion_candidates[CLEANUP_OBJECT_LIMIT - 1],
        entries[CLEANUP_OBJECT_LIMIT - 1].path
    );
    assert!(stats.truncated);
    assert_eq!(stats.sample_objects[0], entries[0].path);
}

/// Go `TestCleaner`'s "cleanup deletes only scanned keys and retains
/// conflict data".
#[test]
fn test_cleaner_deletes_only_scanned_keys() {
    let ctx = bg();
    let store = mem_store();
    let (old_key, new_key) = ("123/old-file", "123/new-file");
    let retained_key = format!("{CONFLICT_PREFIX}9/3-uuid/0_1");
    store.write_file(&ctx, old_key, b"old").unwrap();
    store.write_file(&ctx, &retained_key, b"retained").unwrap();
    let checks = Arc::new(AtomicUsize::new(0));
    let (writer, counted) = (Arc::clone(&store), Arc::clone(&checks));
    let (cleaner, _) = new_test_cleaner(Config {
        active_producer_checker: checker(move |_| {
            if counted.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                writer
                    .write_file(&Context::background(), new_key, b"new")
                    .unwrap();
            }
            Ok(false)
        }),
        get_storage_uri: static_uri("memstore:///orphandata"),
        retained_prefixes: vec![CONFLICT_PREFIX.to_owned()],
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(factory_of(&store));

    cleaner.trigger(&ctx);

    assert!(!store.file_exists(&ctx, old_key).unwrap());
    for key in [new_key, retained_key.as_str()] {
        assert!(!store.read_file(&ctx, key).unwrap().is_empty());
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    require_gauge(3.0);
    cleaner.trigger(&ctx);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    cleaner.trigger(&ctx);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    require_gauge(0.0);
    assert_eq!(store.read_file(&ctx, &retained_key).unwrap(), b"retained");
}

/// Go "cleanup fails closed without a producer checker".
#[test]
fn test_cleaner_fails_closed_without_checker() {
    set_gauge(37.0);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&factory_calls);
    let (cleaner, _) = new_test_cleaner(Config {
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(Box::new(move |_, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Ok(mem_store() as Arc<dyn Storage>)
    }));
    cleaner.trigger(&bg());
    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    require_gauge(37.0);
}

/// Go "cleanup bounds each sweep and measures the full scan".
#[test]
fn test_cleaner_bounds_each_sweep() {
    let ctx = bg();
    let store = mem_store();
    for i in 0..1001 {
        store
            .write_file(&ctx, &format!("123/file-{i:04}"), b"x")
            .unwrap();
    }
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(factory_of(&store));

    cleaner.trigger(&ctx);

    let mut remaining = 0;
    store
        .inner
        .walk_dir(&ctx, None, &mut |_, _| {
            remaining += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(remaining, 1);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    require_gauge(1001.0);
    let summary = logs.with_message(FINISHED);
    assert_eq!(summary.len(), 1);
    assert_eq!(
        field_debug(&summary[0], "object-count"),
        format!("{:?}", Some(&Value::I64(1001)))
    );
    assert_eq!(
        field_debug(&summary[0], "deletion-candidate-count"),
        format!("{:?}", Some(&Value::I64(1000)))
    );
    cleaner.trigger(&ctx);
    require_gauge(1.0);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
}

/// Go "cleanup retries remaining objects after a partial deletion failure".
#[test]
fn test_cleaner_retries_after_partial_deletion_failure() {
    let ctx = bg();
    let store = mem_store();
    for key in ["123/a", "123/b"] {
        store.write_file(&ctx, key, b"data").unwrap();
    }
    const SECRET: &str = "delete-secret-fragment";
    let uri = format!("s3://bucket/prefix?secret-access-key={SECRET}");
    {
        let (inner, uri) = (Arc::clone(&store), uri.clone());
        *store.delete_fn.lock().unwrap() = Some(Box::new(move |ctx, keys| {
            require_gauge(8.0);
            assert_eq!(keys.len(), 2);
            inner.inner.delete_file(ctx, &keys[0]).unwrap();
            Err(tidb_objstore::Error::other(uri.clone()))
        }));
    }
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri(&uri),
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(factory_of(&store));

    cleaner.trigger(&ctx);

    require_gauge(8.0);
    let warnings = logs.at_level(Level::Warn);
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        field_debug(&warnings[0], "deletion-candidate-count"),
        format!("{:?}", Some(&Value::I64(2)))
    );
    let summary = logs.with_message(FINISHED);
    assert_eq!(summary.len(), 1);
    assert_eq!(
        field_debug(&summary[0], "size-bytes"),
        format!("{:?}", Some(&Value::I64(8)))
    );
    assert_eq!(
        field_debug(&summary[0], "object-count"),
        format!("{:?}", Some(&Value::I64(2)))
    );
    let all = logs.all();
    assert_eq!((all[0].0, all[1].0), (Level::Warn, Level::Info));
    require_not_logged(&logs, &[&uri, SECRET]);
    *store.delete_fn.lock().unwrap() = None;
    cleaner.trigger(&ctx);
    require_gauge(4.0);
    for key in ["123/a", "123/b"] {
        assert!(!store.file_exists(&ctx, key).unwrap());
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
}

/// Go "cleanup preserves objects when a gate or scan fails".
#[test]
fn test_cleaner_preserves_objects_when_a_gate_or_scan_fails() {
    for scenario in [
        "first active",
        "first error",
        "second active",
        "second error",
        "walk error",
        "walk canceled",
        "first canceled without error",
    ] {
        set_gauge(37.0);
        let (ctx, cancel) = Context::with_cancel(&bg());
        let cancel = Arc::new(cancel);
        let mut store = CleanerStorage::default();
        if scenario == "walk error" {
            store.walk_err = Some("scan failed".to_owned());
        }
        if scenario == "walk canceled" {
            let cancel = Arc::clone(&cancel);
            store.walk_fn = Some(Box::new(move |_| {
                cancel.cancel();
                Err(tidb_objstore::Error::other("context canceled"))
            }));
        }
        let store = Arc::new(store);
        store.write_file(&ctx, "123/file", b"data").unwrap();
        let checks = Arc::new(AtomicUsize::new(0));
        let factory_calls = Arc::new(AtomicUsize::new(0));
        let (counted, canceller) = (Arc::clone(&checks), Arc::clone(&cancel));
        let (cleaner, _) = new_test_cleaner(Config {
            active_producer_checker: checker(move |_| {
                let checks = counted.fetch_add(1, Ordering::SeqCst) + 1;
                if (checks == 1 && scenario == "first active")
                    || (checks == 2 && scenario == "second active")
                {
                    return Ok(true);
                }
                if (checks == 1 && scenario == "first error")
                    || (checks == 2 && scenario == "second error")
                {
                    return Err("query failed".to_owned());
                }
                if checks == 1 && scenario == "first canceled without error" {
                    canceller.cancel();
                }
                Ok(false)
            }),
            get_storage_uri: static_uri("memstore:///orphandata"),
            ..Config::default()
        });
        let (factory_store, counted) = (Arc::clone(&store), Arc::clone(&factory_calls));
        let cleaner = cleaner.with_store_factory(Box::new(move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::clone(&factory_store) as Arc<dyn Storage>)
        }));

        cleaner.trigger(&ctx);

        assert!(store.file_exists(&bg(), "123/file").unwrap(), "{scenario}");
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0, "{scenario}");
        require_gauge(37.0);
        if scenario == "first canceled without error" {
            assert_eq!(factory_calls.load(Ordering::SeqCst), 1, "{scenario}");
        }
    }
}

/// Go "config dependencies" and "reads the latest storage URI on every
/// trigger".
#[test]
fn test_cleaner_config_dependencies() {
    let checks = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&checks);
    let (cleaner, _) = new_test_cleaner(Config {
        active_producer_checker: checker(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(false)
        }),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(Box::new(|_, uri| {
        assert_eq!(uri, "memstore:///orphandata");
        Ok(mem_store() as Arc<dyn Storage>)
    }));
    cleaner.trigger(&bg());
    assert_eq!(checks.load(Ordering::SeqCst), 2);

    let index = Arc::new(AtomicUsize::new(0));
    let uris = ["memstore:///first", "memstore:///second"];
    let reader = Arc::clone(&index);
    let (cleaner, _) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: Some(Box::new(move || {
            uris[reader.load(Ordering::SeqCst)].to_owned()
        })),
        ..Config::default()
    });
    let scanned = Arc::new(Mutex::new(Vec::new()));
    let (recorder, advance) = (Arc::clone(&scanned), Arc::clone(&index));
    let cleaner = cleaner.with_store_factory(Box::new(move |_, uri| {
        recorder.lock().unwrap().push(uri.to_owned());
        advance.fetch_add(1, Ordering::SeqCst);
        Ok(mem_store() as Arc<dyn Storage>)
    }));
    cleaner.trigger(&bg());
    cleaner.trigger(&bg());
    assert_eq!(
        *scanned.lock().unwrap(),
        ["memstore:///first", "memstore:///second"]
    );
}

fn failing_factory(calls: &Arc<AtomicUsize>, message: String) -> StoreFactory {
    let calls = Arc::clone(calls);
    Box::new(move |_, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        Err(message.clone())
    })
}

/// Go "first gate has tasks", "first gate query error" and "empty URI does
/// nothing".
#[test]
fn test_cleaner_first_gate() {
    // first gate has tasks
    set_gauge(37.0);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(|_| Ok(true)),
        get_storage_uri: static_uri("s3://bucket/prefix"),
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(failing_factory(
        &factory_calls,
        "unexpected factory call".to_owned(),
    ));
    cleaner.trigger(&bg());
    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    // the previous value is kept while producers are active.
    require_gauge(37.0);
    assert!(logs.all().is_empty());

    // first gate query error
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(|_| Err("first gate failed".to_owned())),
        get_storage_uri: static_uri("s3://bucket/prefix"),
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(failing_factory(
        &factory_calls,
        "unexpected factory call".to_owned(),
    ));
    cleaner.trigger(&bg());
    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    require_gauge(37.0);
    assert_eq!(logs.at_level(Level::Warn).len(), 1);
    assert!(
        matches!(field(&logs.all()[0].2, "error"), Some(Value::Str(error)) if error.contains("first gate failed"))
    );

    // empty URI does nothing
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(false)
        }),
        get_storage_uri: static_uri(""),
        ..Config::default()
    });
    let cleaner = cleaner.with_store_factory(failing_factory(
        &factory_calls,
        "unexpected factory call".to_owned(),
    ));
    cleaner.trigger(&bg());
    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    require_gauge(37.0);
    assert!(logs.all().is_empty());
}

/// Go "invalid URI uses the default factory", "injected store creation
/// error" and "malformed storage URI logs the error".
#[test]
fn test_cleaner_store_creation_errors() {
    set_gauge(37.0);
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri(
            "s3:///missing-bucket?access-key=invalid-ak&secret-access-key=invalid-sk&session-token=invalid-token",
        ),
        ..Config::default()
    });
    cleaner.trigger(&bg());
    require_gauge(37.0);
    let warnings = logs.at_level(Level::Warn);
    assert_eq!(warnings.len(), 1);
    assert!(field(&warnings[0], "error").is_some());

    let calls = Arc::new(AtomicUsize::new(0));
    for (uri, error) in [
        (
            "s3://bucket/prefix?AcCeSs_KeY=create-ak-fragment&SeCrEt_AcCeSs_KeY=create%2Bsk-fragment&SeSsIoN_ToKeN=create-token-fragment",
            "injected creation leaked fragments create-ak-fragment create+sk-fragment create-token-fragment",
        ),
        ("s3://bucket/%zz?secret-access-key=malformed-secret", "malformed factory failure"),
    ] {
        let (cleaner, logs) = new_test_cleaner(Config {
            active_producer_checker: no_producers(),
            get_storage_uri: static_uri(uri),
            ..Config::default()
        });
        let cleaner = cleaner.with_store_factory(failing_factory(&calls, error.to_owned()));
        cleaner.trigger(&bg());
        require_gauge(37.0);
        let warnings = logs.at_level(Level::Warn);
        assert_eq!(warnings.len(), 1);
        assert!(field(&warnings[0], "storage-uri").is_none());
        assert!(field(&warnings[0], "error").is_some());
    }
}

/// Go "configured empty store", "configured nonempty store", "retained
/// prefixes are not orphan data" and "configured Azure URI is omitted".
#[test]
fn test_cleaner_configured_stores() {
    // configured empty store
    set_gauge(37.0);
    let store = mem_store();
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    cleaner
        .with_store_factory(factory_of(&store))
        .trigger(&bg());
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(0.0);
    assert_eq!(logs.with_message(FINISHED).len(), 1);

    // configured nonempty store
    let uri = "s3://bucket/prefix?AcCeSs_KeY=success-ak&SeCrEt_AcCeSs_KeY=success%2Bsk&SeSsIoN_ToKeN=success-token";
    let entries = (0..=10)
        .rev()
        .map(|i| WalkEntry {
            path: format!("prefix-{i:02}/file"),
            size: i + 1,
        })
        .collect();
    let store = Arc::new(CleanerStorage::with_entries(entries));
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri(uri),
        ..Config::default()
    });
    cleaner
        .with_store_factory(factory_of(&store))
        .trigger(&bg());
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(66.0);
    let summary = logs.with_message(FINISHED);
    assert_eq!(summary.len(), 1);
    assert!(field(&summary[0], "storage-uri").is_none());
    assert_eq!(
        field_debug(&summary[0], "size-bytes"),
        format!("{:?}", Some(&Value::I64(66)))
    );
    assert_eq!(
        field_debug(&summary[0], "object-count"),
        format!("{:?}", Some(&Value::I64(11)))
    );
    let samples: Vec<Value> = (1..=10)
        .rev()
        .map(|i| Value::Str(format!("prefix-{i:02}/file")))
        .collect();
    assert_eq!(
        field_debug(&summary[0], "sample-objects"),
        format!("{:?}", Some(&Value::Array(samples)))
    );
    assert_eq!(
        field_debug(&summary[0], "sample-truncated"),
        format!("{:?}", Some(&Value::Bool(true)))
    );
    require_not_logged(
        &logs,
        &["success-ak", "success+sk", "success-token", "success%2Bsk"],
    );

    // retained prefixes are not orphan data
    set_gauge(37.0);
    let store = Arc::new(CleanerStorage::with_entries(vec![
        WalkEntry {
            path: "123/meta.json".to_owned(),
            size: 5,
        },
        WalkEntry {
            path: format!("{CONFLICT_PREFIX}9/3-uuid/0_1"),
            size: 41,
        },
    ]));
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri("memstore:///orphandata"),
        retained_prefixes: vec![CONFLICT_PREFIX.to_owned()],
        ..Config::default()
    });
    cleaner
        .with_store_factory(factory_of(&store))
        .trigger(&bg());
    require_gauge(5.0);
    let summary = logs.with_message(FINISHED);
    assert_eq!(summary.len(), 1);
    assert_eq!(
        field_debug(&summary[0], "object-count"),
        format!("{:?}", Some(&Value::I64(1)))
    );

    // configured Azure URI is omitted
    let uri = "azure://container/prefix?AcCoUnT_KeY=azure-account&SaS-ToKeN=azure%2Bsas&EnCrYpTiOn-KeY=azure-encryption";
    let store = mem_store();
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri(uri),
        ..Config::default()
    });
    cleaner
        .with_store_factory(factory_of(&store))
        .trigger(&bg());
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(0.0);
    let summary = logs.with_message(FINISHED);
    assert_eq!(summary.len(), 1);
    assert!(field(&summary[0], "storage-uri").is_none());
    require_not_logged(
        &logs,
        &[
            "azure-account",
            "azure+sas",
            "azure-encryption",
            "azure%2Bsas",
        ],
    );
}

/// Go "task appears at the second gate", "second gate query error" and
/// "walk error".
#[test]
fn test_cleaner_second_gate_and_walk_error() {
    // task appears at the second gate
    set_gauge(37.0);
    let candidate = "candidate-prefix/";
    let store = Arc::new(CleanerStorage::with_entries(vec![WalkEntry {
        path: format!("{candidate}file"),
        size: 41,
    }]));
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(move |_| Ok(counted.fetch_add(1, Ordering::SeqCst) > 0)),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    cleaner
        .with_store_factory(factory_of(&store))
        .trigger(&bg());
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    // the previous value is kept while producers are active.
    require_gauge(37.0);
    assert!(logs.with_message(FINISHED).is_empty());
    let discarded =
        logs.with_message("global sort orphan data cleaner discarded scan because tasks appeared");
    assert_eq!(discarded.len(), 1);
    assert_eq!(logs.at_level(Level::Info).len(), 1);
    for key in [
        "storage-uri",
        "task-count",
        "size-bytes",
        "object-count",
        "sample-objects",
        "sample-truncated",
    ] {
        assert!(field(&discarded[0], key).is_none(), "{key}");
    }
    require_not_logged(&logs, &[candidate]);

    // second gate query error
    set_gauge(37.0);
    let store = Arc::new(CleanerStorage::with_entries(vec![WalkEntry {
        path: "candidate-prefix/file".to_owned(),
        size: 41,
    }]));
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(move |_| {
            if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(false)
            } else {
                Err("second gate failed".to_owned())
            }
        }),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    cleaner
        .with_store_factory(factory_of(&store))
        .trigger(&bg());
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(37.0);
    assert_eq!(logs.at_level(Level::Warn).len(), 1);
    require_not_logged(&logs, &["candidate-prefix/"]);

    // walk error
    set_gauge(37.0);
    let store = Arc::new(CleanerStorage {
        walk_err: Some("walk leaked fragments walk-account walk+sas walk-encryption".to_owned()),
        ..CleanerStorage::default()
    });
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri(
            "azure://container/prefix?account-key=walk-account&sas-token=walk%2Bsas&encryption-key=walk-encryption",
        ),
        ..Config::default()
    });
    cleaner
        .with_store_factory(factory_of(&store))
        .trigger(&bg());
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(37.0);
    let warnings = logs.at_level(Level::Warn);
    assert_eq!(warnings.len(), 1);
    assert!(field(&warnings[0], "error").is_some());
    require_not_logged(&logs, &["candidate-"]);
}

/// Go "canceled before first read", "walk returns cancellation",
/// "cancellation during second read" and "cancellation after the final
/// gate is handled by storage".
#[test]
fn test_cleaner_cancellation() {
    // canceled before first read
    set_gauge(37.0);
    let (ctx, cancel) = Context::with_cancel(&bg());
    cancel.cancel();
    let checks = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&checks);
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(move |ctx| {
            counted.fetch_add(1, Ordering::SeqCst);
            match ctx.err() {
                Some(err) => Err(err.to_string()),
                None => Ok(false),
            }
        }),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    cleaner.trigger(&ctx);
    assert_eq!(checks.load(Ordering::SeqCst), 1);
    require_gauge(37.0);
    assert!(logs.all().is_empty());

    // walk returns cancellation
    set_gauge(37.0);
    let (ctx, cancel) = Context::with_cancel(&bg());
    let cancel = Arc::new(cancel);
    let canceller = Arc::clone(&cancel);
    let store = Arc::new(CleanerStorage {
        walk_fn: Some(Box::new(move |_| {
            canceller.cancel();
            Err(tidb_objstore::Error::other("context canceled"))
        })),
        ..CleanerStorage::default()
    });
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: no_producers(),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    cleaner.with_store_factory(factory_of(&store)).trigger(&ctx);
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(37.0);
    assert!(logs.at_level(Level::Warn).is_empty());

    // cancellation during second read
    set_gauge(37.0);
    let (ctx, cancel) = Context::with_cancel(&bg());
    let cancel = Arc::new(cancel);
    let store = Arc::new(CleanerStorage::with_entries(vec![WalkEntry {
        path: "candidate-prefix/file".to_owned(),
        size: 41,
    }]));
    let calls = Arc::new(AtomicUsize::new(0));
    let (counted, canceller) = (Arc::clone(&calls), Arc::clone(&cancel));
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(move |_| {
            if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(false);
            }
            canceller.cancel();
            Err("context canceled".to_owned())
        }),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    cleaner.with_store_factory(factory_of(&store)).trigger(&ctx);
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(37.0);
    assert!(logs.at_level(Level::Warn).is_empty());
    require_not_logged(&logs, &["candidate-prefix/"]);

    // cancellation after the final gate is handled by storage
    set_gauge(37.0);
    let (ctx, cancel) = Context::with_cancel(&bg());
    let cancel = Arc::new(cancel);
    let store = mem_store();
    store
        .write_file(&ctx, "candidate-prefix/file", b"data")
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let (counted, canceller) = (Arc::clone(&calls), Arc::clone(&cancel));
    let (cleaner, logs) = new_test_cleaner(Config {
        active_producer_checker: checker(move |_| {
            if counted.fetch_add(1, Ordering::SeqCst) > 0 {
                canceller.cancel();
            }
            Ok(false)
        }),
        get_storage_uri: static_uri("memstore:///orphandata"),
        ..Config::default()
    });
    cleaner.with_store_factory(factory_of(&store)).trigger(&ctx);
    assert_eq!(store.close_count.load(Ordering::SeqCst), 1);
    require_gauge(4.0);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert!(store.file_exists(&bg(), "candidate-prefix/file").unwrap());
    assert_eq!(logs.with_message(FINISHED).len(), 1);
    assert!(logs.at_level(Level::Warn).is_empty());
}

/// Go `TestCleanerResetDeletesPublishedSize`.
#[test]
fn test_cleaner_reset_deletes_published_size() {
    let (cleaner, _) = new_test_cleaner(Config::default());
    set_gauge(37.0);
    require_gauge(37.0);
    cleaner.reset();
    require_gauge_absent();
}
