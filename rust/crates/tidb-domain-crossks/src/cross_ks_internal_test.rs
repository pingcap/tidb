// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/domain/crossks/cross_ks_internal_test.go`.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tidb_syssession::{AdvancedSessionPool, SessionContext};

type C = dyn SessionContext;
type TestManager = Manager<C>;

struct TestSessionManager {
    ks: String,
    pool: Arc<dyn tidb_syssession::Pool<C>>,
    pool_close_count: AtomicUsize,
    store_close_count: AtomicUsize,
    on_close: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}
impl TestSessionManager {
    fn new(ks: &str) -> Arc<Self> {
        Arc::new(Self {
            ks: ks.into(),
            pool: Arc::new(AdvancedSessionPool::<C>::new(5, || {
                panic!("unused factory")
            })),
            pool_close_count: AtomicUsize::new(0),
            store_close_count: AtomicUsize::new(0),
            on_close: Mutex::new(None),
        })
    }
}
impl Runtime<C> for TestSessionManager {
    fn store(&self) -> std::sync::Arc<dyn tidb_kv::kv_storage::Storage> {
        panic!("unexpected Go mock Store call")
    }
    fn alter_table_mode(
        &self,
        _ctx: &tidb_gocontext::Context,
        _target: &tidb_model::AlterTableModeTarget,
    ) -> Result<(), String> {
        panic!("unexpected Go mock AlterTableMode call")
    }
    fn store_keyspace(&self) -> String {
        self.ks.clone()
    }
    fn sys_session_pool(&self) -> Arc<dyn tidb_syssession::Pool<C>> {
        Arc::clone(&self.pool)
    }
}
impl SessionManager<C> for TestSessionManager {
    fn info_cache(&self) -> Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache> {
        panic!("unexpected Go mock InfoCache call")
    }
    fn close(&self, after_workers_stopped: Option<&dyn Fn()>) {
        self.pool.close();
        self.pool_close_count.fetch_add(1, Ordering::SeqCst);
        if let Some(after_workers_stopped) = after_workers_stopped {
            after_workers_stopped();
        }
        if let Some(on_close) = self.on_close.lock().unwrap().as_ref() {
            on_close();
        }
        self.store_close_count.fetch_add(1, Ordering::SeqCst);
    }
}
fn unused(_: &Context, _: &str) -> Result<Arc<dyn SessionManager<C>>, String> {
    panic!("test should use the pre-seeded runtime entry")
}
/// Seeds a ready runtime for `ks`, as Go's tests seed `m.runtimes`.
fn seed(manager: &TestManager, ks: &str, session: Arc<TestSessionManager>) {
    let mut state = manager.state.lock().unwrap();
    state.next_id += 1;
    let id = state.next_id;
    state.runtimes.insert(
        ks.into(),
        RuntimeEntry {
            id,
            sess_mgr: Some(session),
            state: RuntimeState::Ready,
            done: None,
            active_holders: HashSet::new(),
            last_release_at: None,
        },
    );
}
fn new_runtime_handle_test_manager(ks: &str) -> (Arc<TestManager>, Arc<TestSessionManager>) {
    let manager = Arc::new(Manager::new("SYSTEM".into()));
    let session = TestSessionManager::new(ks);
    seed(&manager, ks, session.clone());
    (manager, session)
}
fn expire(manager: &TestManager, ks: &str) {
    manager
        .state
        .lock()
        .unwrap()
        .runtimes
        .get_mut(ks)
        .unwrap()
        .last_release_at =
        Some(Instant::now() - CROSS_KS_RUNTIME_IDLE_TIMEOUT - Duration::from_secs(1));
}

/// Go `TestAcquireRuntimeHandle`, including all four subtests.
#[test]
fn test_acquire_runtime_handle() {
    let (manager, session) = new_runtime_handle_test_manager("target");
    assert!(manager
        .acquire("target", "", unused)
        .err()
        .unwrap()
        .contains("holderID"));
    if tidb_config_kerneltype::is_classic() {
        assert!(manager
            .acquire("target", "holder", unused)
            .err()
            .unwrap()
            .contains("classic kernel or current keyspace"));
        return;
    }
    let first = manager.acquire("target", "holder-1", unused).unwrap();
    assert_eq!(first.store_keyspace(), "target");
    assert!(Arc::ptr_eq(&session.pool, &first.sys_session_pool()));
    assert!(manager.state.lock().unwrap().runtimes["target"]
        .active_holders
        .contains("holder-1"));
    assert!(manager
        .acquire("target", "holder-1", unused)
        .err()
        .unwrap()
        .contains("already acquired"));
    let second = manager.acquire("target", "holder-2", unused).unwrap();
    first.release(false);
    first.release(false);
    {
        let state = manager.state.lock().unwrap();
        let entries = &state.runtimes;
        assert_eq!(
            entries["target"].active_holders,
            HashSet::from(["holder-2".into()])
        );
        assert!(entries["target"].last_release_at.is_none());
    }
    second.release(false);
    second.release(false);
    {
        let state = manager.state.lock().unwrap();
        let entries = &state.runtimes;
        assert!(entries["target"].active_holders.is_empty());
        assert!(entries["target"].last_release_at.is_some());
    }
    let reacquired = manager.acquire("target", "holder-1", unused).unwrap();
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 0);
    reacquired.release(false);

    let manager = Arc::new(TestManager::new("SYSTEM".into()));
    let session = TestSessionManager::new("concurrent");
    let creates = AtomicUsize::new(0);
    let barrier = std::sync::Barrier::new(23);
    let results = std::thread::scope(|scope| {
        let attempts: Vec<_> = (0..23)
            .map(|i| {
                let manager = &manager;
                let session = &session;
                let barrier = &barrier;
                let creates = &creates;
                scope.spawn(move || {
                    let holder = if i < 15 {
                        format!("holderID-{i}")
                    } else {
                        "holder-duplicate".into()
                    };
                    barrier.wait();
                    manager.acquire("concurrent", &holder, |_, _| {
                        creates.fetch_add(1, Ordering::SeqCst);
                        Ok(session.clone())
                    })
                })
            })
            .collect();
        attempts
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(creates.load(Ordering::SeqCst), 1);
    assert_eq!(manager.get_all_keyspace(), ["concurrent"]);
    assert_eq!(results.iter().filter(|r| r.is_err()).count(), 7);
    for error in results.iter().filter_map(|r| r.as_ref().err()) {
        assert!(error.contains("already acquired"));
    }
    {
        let state = manager.state.lock().unwrap();
        let entries = &state.runtimes;
        let holders = &entries["concurrent"].active_holders;
        assert_eq!(holders.len(), 16);
        assert!(holders.contains("holder-duplicate"));
        for i in 0..15 {
            assert!(holders.contains(&format!("holderID-{i}")));
        }
        assert!(Arc::ptr_eq(
            &entries["concurrent"]
                .sess_mgr
                .as_ref()
                .unwrap()
                .sys_session_pool(),
            &session.pool
        ));
    }
    std::thread::scope(|scope| {
        for handle in results.into_iter().filter_map(Result::ok) {
            scope.spawn(move || {
                handle.release(false);
                handle.release(false);
            });
        }
    });
    let state = manager.state.lock().unwrap();
    let entries = &state.runtimes;
    assert!(entries["concurrent"].active_holders.is_empty());
    assert!(entries["concurrent"].last_release_at.is_some());
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 0);
}

/// Go `TestEvictRuntime`, including all three subtests.
#[test]
fn test_evict_runtime() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    let (manager, session) = new_runtime_handle_test_manager("active");
    let first = manager.acquire("active", "holder-1", unused).unwrap();
    let second = manager.acquire("active", "holder-2", unused).unwrap();
    first.release(false);
    expire(&manager, "active");
    manager.sweep_idle_runtimes(CROSS_KS_RUNTIME_IDLE_TIMEOUT);
    assert!(manager.get("active").is_some());
    assert!(manager.state.lock().unwrap().runtimes["active"]
        .active_holders
        .contains("holder-2"));
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 0);
    second.release(false);

    let (manager, session) = new_runtime_handle_test_manager("idle");
    let weak = Arc::downgrade(&manager);
    *session.on_close.lock().unwrap() = Some(Box::new(move || {
        let mgr = weak.upgrade().unwrap();
        assert!(mgr.state.try_lock().is_ok());
    }));
    let handle = manager.acquire("idle", "holder-1", unused).unwrap();
    handle.release(false);
    expire(&manager, "idle");
    manager.sweep_idle_runtimes(CROSS_KS_RUNTIME_IDLE_TIMEOUT);
    assert!(manager.get("idle").is_none());
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 1);
    assert_eq!(session.store_close_count.load(Ordering::SeqCst), 1);

    let (manager, old) = new_runtime_handle_test_manager("reacquire");
    let handle = manager.acquire("reacquire", "holder-1", unused).unwrap();
    handle.release(false);
    expire(&manager, "reacquire");
    manager.sweep_idle_runtimes(CROSS_KS_RUNTIME_IDLE_TIMEOUT);
    assert_eq!(old.pool_close_count.load(Ordering::SeqCst), 1);
    assert_eq!(old.store_close_count.load(Ordering::SeqCst), 1);
    let creates = AtomicUsize::new(0);
    let reacquired = manager
        .acquire("reacquire", "holder-2", |_, ks| {
            creates.fetch_add(1, Ordering::SeqCst);
            Ok(TestSessionManager::new(ks))
        })
        .unwrap();
    assert!(!Arc::ptr_eq(&old.pool, &reacquired.sys_session_pool()));
    assert_eq!(creates.load(Ordering::SeqCst), 1);
    reacquired.release(false);
}

/// Go `TestRuntimeHandleManagerCloseClosesAllEntriesRegardlessOfIdleTimeout`.
#[test]
fn test_runtime_handle_manager_close_closes_all_entries_regardless_of_idle_timeout() {
    let (manager, first) = new_runtime_handle_test_manager("first");
    let second = TestSessionManager::new("second");
    seed(&manager, "second", second.clone());
    manager
        .state
        .lock()
        .unwrap()
        .runtimes
        .get_mut("first")
        .unwrap()
        .last_release_at = Some(Instant::now());
    manager.close();
    assert!(manager.get_all_keyspace().is_empty());
    for session in [first, second] {
        assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 1);
        assert_eq!(session.store_close_count.load(Ordering::SeqCst), 1);
    }
}

/// Go `TestGCLoopExitsWhenContextCancelled`.
#[test]
fn test_gc_loop_exits_when_context_cancelled() {
    let manager = Arc::new(TestManager::new("SYSTEM".into()));
    let (ctx, cancel) = Context::with_cancel(&Context::default());
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        manager.run_system_ks_gc_loop(&ctx);
        tx.send(()).unwrap();
    });
    cancel.cancel();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    worker.join().unwrap();
}

/// Go `TestManagerInClassical` and `TestManager/same keyspace access`.
#[test]
fn test_manager_in_classical() {
    let manager = TestManager::new("SYSTEM".into());
    if tidb_config_kerneltype::is_classic() {
        assert!(manager
            .get_or_create("aaa", unused)
            .err()
            .unwrap()
            .contains("classic kernel or current keyspace"));
    }
    assert!(manager
        .get_or_create("SYSTEM", unused)
        .err()
        .unwrap()
        .contains("classic kernel or current keyspace"));
}

/// Go `TestEagerRuntimeRelease` (3dcda00bafb): `Release(true)` by the last
/// holder closes the runtime at once and once; a stale handle cannot remove a
/// replacement's holder; eager release and repeated shutdown close once,
/// outside the manager lock.
#[test]
fn test_eager_runtime_release() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    // final release closes immediately and once
    let (manager, session) = new_runtime_handle_test_manager("ks-release-release");
    let handle = manager
        .acquire("ks-release-release", "job-check", unused)
        .unwrap();
    handle.release(true);
    assert!(manager.get_all_keyspace().is_empty());
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 1);
    assert_eq!(session.store_close_count.load(Ordering::SeqCst), 1);
    handle.release(false);
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 1);

    // eager release leaves a shared runtime available for reuse
    let (manager, session) = new_runtime_handle_test_manager("ks-release-mixed");
    let ordinary = manager
        .acquire("ks-release-mixed", "ordinary", unused)
        .unwrap();
    let check = manager
        .acquire("ks-release-mixed", "job-check", unused)
        .unwrap();
    check.release(true);
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 0);
    ordinary.release(false);
    assert!(manager
        .get_all_keyspace()
        .contains(&"ks-release-mixed".to_owned()));
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 0);

    // stale release cannot remove a replacement holder
    let ks = "ks-release-stale-release";
    let (manager, _) = new_runtime_handle_test_manager(ks);
    let old_handle = manager.acquire(ks, "same-holder", unused).unwrap();
    manager.close_runtime(ks);
    let replacement = TestSessionManager::new(ks);
    let new_handle = manager
        .acquire(ks, "same-holder", |_, _| Ok(replacement.clone()))
        .unwrap();
    old_handle.release(true);
    assert!(manager.state.lock().unwrap().runtimes[ks]
        .active_holders
        .contains("same-holder"));
    assert_eq!(replacement.pool_close_count.load(Ordering::SeqCst), 0);
    new_handle.release(false);

    // eager release and repeated shutdown close once without holding the lock
    let ks = "ks-release-shutdown";
    let (manager, session) = new_runtime_handle_test_manager(ks);
    let handle = manager.acquire(ks, "job-check", unused).unwrap();
    let (closing_tx, closing_rx) = crossbeam_channel::unbounded::<()>();
    let (finish_tx, finish_rx) = crossbeam_channel::unbounded::<()>();
    let finish_rx = Mutex::new(finish_rx);
    let weak = Arc::downgrade(&manager);
    let closing_tx = Mutex::new(closing_tx);
    *session.on_close.lock().unwrap() = Some(Box::new(move || {
        let mgr = weak.upgrade().unwrap();
        assert!(
            mgr.state.try_lock().is_ok(),
            "eager release must close the runtime outside the manager lock"
        );
        closing_tx.lock().unwrap().send(()).unwrap();
        let _ = finish_rx.lock().unwrap().recv();
    }));
    let (waits_tx, waits_rx) = crossbeam_channel::unbounded::<()>();
    let waits_tx = Mutex::new(waits_tx);
    let _wait_hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeCloseWait",
        move |_: &mut dyn std::any::Any| {
            let _ = waits_tx.lock().unwrap().send(());
        },
    );
    std::thread::scope(|scope| {
        // Go `defer unblock()`: a failed assertion unwinds this drop and frees the workers.
        let finish_tx = finish_tx;
        let releasing = scope.spawn(|| handle.release(true));
        closing_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let first_close = scope.spawn(|| manager.close());
        let second_close = scope.spawn(|| manager.close());
        for _ in 0..2 {
            waits_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("shutdown waits for the eager teardown");
        }
        drop(finish_tx);
        releasing.join().unwrap();
        first_close.join().unwrap();
        second_close.join().unwrap();
    });
    assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 1);
    assert_eq!(session.store_close_count.load(Ordering::SeqCst), 1);
    assert!(manager.get_all_keyspace().is_empty());
    let after = manager.acquire(ks, "after-close", unused).err().unwrap();
    assert!(after.contains("closed"), "{after}");
}

/// Go `TestRuntimeShutdownDuringInitialization`: shutdown waits for an
/// initializing runtime, which is then closed, never published, and the
/// initializer answers the manager-closed error.
#[test]
fn test_runtime_shutdown_during_initialization() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    for acquire in [true, false] {
        let ks = "ks-shutdown-initializing";
        let manager = Arc::new(TestManager::new("SYSTEM".into()));
        let runtime = TestSessionManager::new(ks);
        let (initializing_tx, initializing_rx) = crossbeam_channel::unbounded::<()>();
        let (finish_tx, finish_rx) = crossbeam_channel::unbounded::<()>();
        let (waits_tx, waits_rx) = crossbeam_channel::unbounded::<()>();
        let waits_tx = Mutex::new(waits_tx);
        let _wait_hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeCloseWait",
            move |_: &mut dyn std::any::Any| {
                let _ = waits_tx.lock().unwrap().send(());
            },
        );
        let published_during_cleanup = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let weak = Arc::downgrade(&manager);
            let published = Arc::clone(&published_during_cleanup);
            *runtime.on_close.lock().unwrap() = Some(Box::new(move || {
                published.store(weak.upgrade().unwrap().get(ks).is_some(), Ordering::SeqCst);
            }));
        }
        let create = |_: &Context, _: &str| -> Result<Arc<dyn SessionManager<C>>, String> {
            initializing_tx.send(()).unwrap();
            let _ = finish_rx.recv();
            Ok(runtime.clone())
        };
        std::thread::scope(|scope| {
            // Go `defer unblock()`: a failed assertion unwinds this drop and frees the workers.
            let finish_tx = finish_tx;
            let initialized = scope.spawn(|| {
                if acquire {
                    manager.acquire(ks, "holder", &create).map(drop)
                } else {
                    manager.get_or_create(ks, &create).map(drop)
                }
            });
            initializing_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            let closed = scope.spawn(|| manager.close());
            waits_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("shutdown waits for the initializer");
            assert!(
                !closed.is_finished(),
                "shutdown returned while a runtime was initializing"
            );
            drop(finish_tx);
            let error = initialized.join().unwrap().unwrap_err();
            assert_eq!(error, ERR_MANAGER_CLOSED);
            closed.join().unwrap();
        });
        assert!(
            !published_during_cleanup.load(Ordering::SeqCst),
            "an abandoned initializer must never publish its runtime"
        );
        assert_eq!(runtime.pool_close_count.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.store_close_count.load(Ordering::SeqCst), 1);
        assert!(manager.get_all_keyspace().is_empty());
    }
}

/// Go `TestRuntimeKeyspacesProgressIndependently`: one keyspace's blocked
/// initialization does not block another keyspace.
#[test]
fn test_runtime_keyspaces_progress_independently() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    let manager = Arc::new(TestManager::new("SYSTEM".into()));
    let (initializing_tx, initializing_rx) = crossbeam_channel::unbounded::<()>();
    let (finish_tx, finish_rx) = crossbeam_channel::unbounded::<()>();
    std::thread::scope(|scope| {
        // Go `defer unblock()`: a failed assertion unwinds this drop and frees the workers.
        let finish_tx = finish_tx;
        let blocked = scope.spawn(|| {
            manager.acquire("ks-blocked", "holder", |_, ks| {
                initializing_tx.send(()).unwrap();
                let _ = finish_rx.recv();
                Ok(TestSessionManager::new(ks) as Arc<dyn SessionManager<C>>)
            })
        });
        initializing_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let other = manager
            .acquire("ks-other", "holder", |_, ks| {
                Ok(TestSessionManager::new(ks))
            })
            .unwrap();
        assert_eq!(other.store_keyspace(), "ks-other");
        // The blocked keyspace is not visible until it is published.
        assert_eq!(manager.get_all_keyspace(), ["ks-other"]);
        other.release(false);
        drop(finish_tx);
        blocked.join().unwrap().unwrap().release(false);
    });
    manager.close();
}

/// Go `TestRuntimeInitializationFailureWakesWaiters`: a failed
/// initialization removes its placeholder and wakes waiters, which retry.
#[test]
fn test_runtime_initialization_failure_wakes_waiters() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    let ks = "ks-init-failure";
    let manager = Arc::new(TestManager::new("SYSTEM".into()));
    let (initializing_tx, initializing_rx) = crossbeam_channel::unbounded::<()>();
    let (finish_tx, finish_rx) = crossbeam_channel::unbounded::<()>();
    let (waits_tx, waits_rx) = crossbeam_channel::unbounded::<()>();
    let waits_tx = Mutex::new(waits_tx);
    let _wait_hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeEntryWait",
        move |_: &mut dyn std::any::Any| {
            let _ = waits_tx.lock().unwrap().send(());
        },
    );
    let creates = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        // Go `defer unblock()`: a failed assertion unwinds this drop and frees the workers.
        let finish_tx = finish_tx;
        let failing = scope.spawn(|| {
            manager.acquire(ks, "first", |_, _| {
                creates.fetch_add(1, Ordering::SeqCst);
                initializing_tx.send(()).unwrap();
                let _ = finish_rx.recv();
                Err("injected initialization failure".to_owned())
            })
        });
        initializing_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let waiter = scope.spawn(|| {
            manager.acquire(ks, "second", |_, ks| {
                creates.fetch_add(1, Ordering::SeqCst);
                Ok(TestSessionManager::new(ks) as Arc<dyn SessionManager<C>>)
            })
        });
        waits_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the second acquirer waits for initialization");
        drop(finish_tx);
        assert_eq!(
            failing.join().unwrap().err().unwrap(),
            "injected initialization failure"
        );
        waiter.join().unwrap().unwrap().release(false);
    });
    assert_eq!(creates.load(Ordering::SeqCst), 2);
    manager.close();
}

/// Go `TestRuntimeRetiresBeforeStoreClose`, all three teardown paths.
#[test]
fn test_runtime_retires_before_store_close() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    for operation in ["eager release", "idle sweep", "keyspace close"] {
        let ks = "ks-retiring";
        let (manager, session) = new_runtime_handle_test_manager(ks);
        let handle = manager.acquire(ks, "holder", unused).unwrap();
        let (closing_tx, closing_rx) = crossbeam_channel::unbounded::<()>();
        let (finish_tx, finish_rx) = crossbeam_channel::unbounded::<()>();
        let store_closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let store_closed = Arc::clone(&store_closed);
            *session.on_close.lock().unwrap() = Some(Box::new(move || {
                closing_tx.send(()).unwrap();
                let _ = finish_rx.recv();
                store_closed.store(true, Ordering::SeqCst);
            }));
        }
        let (lookup_tx, lookup_rx) = crossbeam_channel::unbounded::<()>();
        let _wait_hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeEntryWait",
            move |_: &mut dyn std::any::Any| {
                let _ = lookup_tx.send(());
            },
        );
        if operation == "idle sweep" {
            handle.release(false);
        }
        let new_runtime = TestSessionManager::new(ks);
        let created_before_close = std::sync::atomic::AtomicBool::new(false);
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        std::thread::scope(|scope| {
            // Go `defer unblock()`: a failed assertion unwinds this drop and frees the workers.
            let finish_tx = finish_tx;
            let closed = scope.spawn(|| match operation {
                "eager release" => handle.release(true),
                "idle sweep" => manager.sweep_idle_runtimes(Duration::ZERO),
                _ => manager.close_runtime(ks),
            });
            closing_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("store close after workers have drained");
            let canceled = scope.spawn(|| {
                manager
                    .acquire_with_context(&ctx, ks, "canceled", unused)
                    .err()
            });
            lookup_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("the cancelable acquire to wait for cleanup");
            cancel.cancel();
            assert_eq!(
                canceled.join().unwrap().as_deref(),
                Some("context canceled")
            );
            let visible = manager.get(ks);
            let looked_up = scope.spawn(|| {
                let found = manager.get_or_create(ks, |_, _| {
                    created_before_close
                        .store(!store_closed.load(Ordering::SeqCst), Ordering::SeqCst);
                    Ok(new_runtime.clone() as Arc<dyn SessionManager<C>>)
                });
                (found, !store_closed.load(Ordering::SeqCst))
            });
            lookup_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("lookup to wait for blocked store cleanup");
            drop(finish_tx);
            closed.join().unwrap();
            let (found, returned_before_close) = looked_up.join().unwrap();
            assert!(
                visible.is_none(),
                "a drained runtime must be hidden while its store closes"
            );
            let found = found.unwrap();
            assert_eq!(
                Arc::as_ptr(&found) as *const (),
                Arc::as_ptr(&new_runtime) as *const ()
            );
            assert!(
                !created_before_close.load(Ordering::SeqCst),
                "replacement initialization must wait for store cleanup"
            );
            assert!(
                !returned_before_close,
                "GetOrCreate must wait for store cleanup"
            );
        });
        assert_eq!(session.pool_close_count.load(Ordering::SeqCst), 1);
        assert_eq!(session.store_close_count.load(Ordering::SeqCst), 1);
    }
}

/// Go `lookupOrReserveEntry`'s closed check: once `Close` has started, a
/// holder is refused even for a runtime that is still ready, while a raw
/// lookup may still use it.
#[test]
fn test_closed_manager_refuses_new_holders() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    let (manager, _session) = new_runtime_handle_test_manager("target");
    manager.state.lock().unwrap().closed = true;
    assert_eq!(
        manager.acquire("target", "holder", unused).err().unwrap(),
        ERR_MANAGER_CLOSED
    );
    assert!(manager.get_or_create("target", unused).is_ok());
}

/// Go `TestAcquireRuntimeHandle`'s "cancellation during startup leaves an
/// evictable runtime": the runtime is published without a holder, with an
/// idle deadline for the sweep.
#[test]
fn test_cancellation_during_startup_leaves_an_evictable_runtime() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    let ks = "ks-cancel-startup";
    let manager = Arc::new(TestManager::new("SYSTEM".into()));
    let runtime = TestSessionManager::new(ks);
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let error = manager
        .acquire_with_context(&ctx, ks, "holder", |_, _| {
            cancel.cancel();
            Ok(runtime.clone() as Arc<dyn SessionManager<C>>)
        })
        .err();
    assert_eq!(error.as_deref(), Some("context canceled"));
    {
        let state = manager.state.lock().unwrap();
        let entry = &state.runtimes[ks];
        assert_eq!(entry.state, RuntimeState::Ready);
        assert!(entry.active_holders.is_empty());
        assert!(entry.last_release_at.is_some());
        assert!(entry.done.is_none());
    }
    manager.sweep_idle_runtimes(Duration::ZERO);
    assert!(manager.get_all_keyspace().is_empty());
    assert_eq!(runtime.store_close_count.load(Ordering::SeqCst), 1);
}

/// Go `TestAcquireRuntimeHandle`'s "canceled acquisition leaves existing and
/// missing runtimes unchanged".
#[test]
fn test_canceled_acquisition_leaves_runtimes_unchanged() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    let ready = "ks-cancel-ready";
    let (manager, _session) = new_runtime_handle_test_manager(ready);
    let last_release_at = Instant::now() - Duration::from_secs(60);
    manager
        .state
        .lock()
        .unwrap()
        .runtimes
        .get_mut(ready)
        .unwrap()
        .last_release_at = Some(last_release_at);
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    for ks in [ready, "ks-cancel-missing"] {
        let error = manager
            .acquire_with_context(&ctx, ks, "canceled", unused)
            .err();
        assert_eq!(error.as_deref(), Some("context canceled"));
    }
    assert_eq!(manager.get_all_keyspace(), vec![ready.to_owned()]);
    let state = manager.state.lock().unwrap();
    assert!(state.runtimes[ready].active_holders.is_empty());
    assert_eq!(state.runtimes[ready].last_release_at, Some(last_release_at));
}

/// Go `TestRuntimeInitializationIsolation`: a cold keyspace's initialization
/// blocks neither other keyspaces nor a canceled waiter, and a failed
/// initialization is retried by the next waiter.
#[test]
fn test_runtime_initialization_isolation() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    const ERR_NOT_EXIST: &str = "[kv:8021]Error: key not exist";
    for creator_canceled in [true, false] {
        let (manager, _session) = new_runtime_handle_test_manager("ready");
        let (creator_ctx, cancel_creator) = Context::with_cancel(&Context::background());
        let (started_tx, started_rx) = crossbeam_channel::unbounded::<()>();
        let (finish_tx, finish_rx) = crossbeam_channel::unbounded::<()>();
        let (waits_tx, waits_rx) = crossbeam_channel::unbounded::<()>();
        let _wait_hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeEntryWait",
            move |_: &mut dyn std::any::Any| {
                let _ = waits_tx.send(());
            },
        );
        let create_count = AtomicUsize::new(0);
        let create = |_: &Context, ks: &str| -> Result<Arc<dyn SessionManager<C>>, String> {
            create_count.fetch_add(1, Ordering::SeqCst);
            Ok(TestSessionManager::new(ks))
        };
        let (ctx, cancel_waiter) = Context::with_cancel(&Context::background());
        std::thread::scope(|scope| {
            // Go `defer finishCreate()`.
            let finish_tx = finish_tx;
            let creator = scope.spawn(|| {
                manager
                    .acquire_with_context(&creator_ctx, "cold", "creator", |ctx, _| {
                        create_count.fetch_add(1, Ordering::SeqCst);
                        started_tx.send(()).unwrap();
                        let _ = finish_rx.recv();
                        if let Some(error) = ctx.err() {
                            return Err(error.to_string());
                        }
                        Err(ERR_NOT_EXIST.to_owned())
                    })
                    .map(|handle| handle.release(false))
            });
            started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let other = scope.spawn(|| {
                manager
                    .acquire("ready", "other", unused)
                    .map(|handle| handle.release(false))
            });
            for _ in 0..500 {
                if other.is_finished() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(
                other.is_finished(),
                "unrelated keyspace acquire and release waited for cold initialization"
            );
            other.join().unwrap().unwrap();

            let canceled = scope.spawn(|| {
                manager
                    .acquire_with_context(&ctx, "cold", "canceled", &create)
                    .err()
            });
            waits_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("same-keyspace waiter did not enter a cancelable wait");
            cancel_waiter.cancel();
            assert_eq!(
                canceled.join().unwrap().as_deref(),
                Some("context canceled")
            );

            let waiter = scope.spawn(|| {
                manager
                    .acquire("cold", "waiting", &create)
                    .map(|handle| handle.release(false))
            });
            waits_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("same-keyspace waiter did not enter a cancelable wait");
            if creator_canceled {
                cancel_creator.cancel();
            }
            drop(finish_tx);
            let expected = if creator_canceled {
                "context canceled"
            } else {
                ERR_NOT_EXIST
            };
            assert_eq!(creator.join().unwrap().err().as_deref(), Some(expected));
            // A failed initialization is not shared, the next waiter retries it.
            waiter.join().unwrap().unwrap();
        });
        assert_eq!(create_count.load(Ordering::SeqCst), 2);
        manager.close();
    }
}
