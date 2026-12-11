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

//! Go `gc_barrier_daemon_test.go`.

use std::collections::HashMap;
use std::sync::atomic::AtomicI32;
use std::time::Instant;

use tidb_dxf::{Task, TaskState, TaskType};
use tidb_dxf_planner::LogicalPlan as _;
use tidb_dxf_scheduler::mock::MockTaskManager;
use tidb_dxf_scheduler::{DaemonPdClient, DaemonStore, TaskManager};
use tidb_dxf_storage::StorageError;

use super::*;

/// Go `expiringBarrierEntry`.
#[derive(Clone, Copy)]
struct ExpiringBarrierEntry {
    ts: u64,
    expires_at: Instant,
}

/// Go `expiringGCStatesClient` and `expiringBarrierPDClient`: PD's GC
/// states with expiring barriers, refusing a barrier behind the txn safe
/// point, and keyspace lookups.
#[derive(Default)]
struct ExpiringPd {
    delay: Duration,
    state: Mutex<(u64, HashMap<String, ExpiringBarrierEntry>)>,
    renewed: AtomicI32,
    rejected: AtomicI32,
    ks_ids: HashMap<String, u32>,
    load_calls: AtomicI32,
}

impl ExpiringPd {
    fn with(txn_safe_point: u64, barriers: &[(u64, Duration)]) -> Self {
        let now = Instant::now();
        let barriers = barriers
            .iter()
            .map(|(ts, ttl)| {
                (
                    gc_barrier_id(*ts),
                    ExpiringBarrierEntry {
                        ts: *ts,
                        expires_at: now + *ttl,
                    },
                )
            })
            .collect();
        Self {
            state: Mutex::new((txn_safe_point, barriers)),
            ..Self::default()
        }
    }

    /// Go `advanceGC`.
    fn advance_gc(&self, target: u64) -> u64 {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        state.1.retain(|_, barrier| barrier.expires_at > now);
        let new_safe_point = state
            .1
            .values()
            .map(|barrier| barrier.ts)
            .fold(target, u64::min);
        if new_safe_point > state.0 {
            state.0 = new_safe_point;
        }
        state.0
    }

    fn has_barrier(&self, read_ts: u64) -> bool {
        self.state
            .lock()
            .unwrap()
            .1
            .contains_key(&gc_barrier_id(read_ts))
    }
}

impl DaemonPdClient for ExpiringPd {
    fn load_keyspace_id(&self, _: &Context, name: &str) -> Result<u32, String> {
        self.load_calls.fetch_add(1, Ordering::SeqCst);
        self.ks_ids
            .get(name)
            .copied()
            .ok_or_else(|| format!("unknown keyspace {name}"))
    }

    fn set_gc_barrier(
        &self,
        ctx: &Context,
        _: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: Duration,
    ) -> Result<(), String> {
        if !self.delay.is_zero() {
            crossbeam_channel::select! {
                recv(ctx.done()) -> _ => return Err("context canceled".to_owned()),
                default(self.delay) => {}
            }
        }
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        if barrier_ts < state.0 {
            self.rejected.fetch_add(1, Ordering::SeqCst);
            return Err(format!(
                "barrier ts {barrier_ts} is behind txn safe point {}",
                state.0
            ));
        }
        state.1.insert(
            barrier_id.to_owned(),
            ExpiringBarrierEntry {
                ts: barrier_ts,
                expires_at: now + ttl,
            },
        );
        self.renewed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Go `expiringBarrierStorage` (and `nonPDStorage` without a client).
struct TestStore {
    keyspace: String,
    pd: Option<Arc<ExpiringPd>>,
}

impl DaemonStore for TestStore {
    fn get_keyspace(&self) -> String {
        self.keyspace.clone()
    }
    fn keyspace_id(&self) -> u32 {
        0
    }
    fn pd_client(&self) -> Option<Arc<dyn DaemonPdClient>> {
        self.pd.clone().map(|pd| pd as Arc<dyn DaemonPdClient>)
    }
}

const STORE_KEYSPACE: &str = "";

fn daemon(task_mgr: &Arc<MockTaskManager>, pd: Option<Arc<ExpiringPd>>) -> GcBarrierDaemon {
    GcBarrierDaemon::new(DaemonParam {
        store: Some(Arc::new(TestStore {
            keyspace: STORE_KEYSPACE.to_owned(),
            pd,
        })),
        task_manager: Some(Arc::clone(task_mgr) as Arc<dyn TaskManager>),
        logger: tidb_logutil::bg_logger(),
    })
}

fn base(id: i64, tp: TaskType, state: TaskState, step: tidb_dxf::Step, keyspace: &str) -> TaskBase {
    TaskBase {
        id,
        tp,
        state,
        step,
        keyspace: keyspace.to_owned(),
        ..TaskBase::default()
    }
}

/// Go `makeQueryTask`.
fn make_query_task(id: i64, keyspace: &str, state: TaskState, read_ts: u64) -> (TaskBase, Task) {
    let mut plan = crate::planner::LogicalPlan::default();
    plan.plan.query_source = Some(tidb_executor_importer::query_source::QuerySource {
        read_ts,
        ..Default::default()
    });
    let meta = plan.to_task_meta().unwrap();
    let basic = base(
        id,
        tidb_dxf::IMPORT_INTO,
        state,
        tidb_dxf::IMPORT_STEP_QUERY,
        keyspace,
    );
    (
        basic.clone(),
        Task {
            base: basic,
            meta,
            ..Task::default()
        },
    )
}

type TaskAnswer = Box<dyn FnOnce() -> tidb_dxf_storage::Result<Task> + Send>;

fn expect_task(task_mgr: &MockTaskManager, task: Task) {
    task_mgr.expect(
        format!("GetTaskByID:{}", task.base.id),
        Ok::<Task, StorageError>(task),
    );
}

/// A `GetTaskByID` that stalls past the task timeout (Go `<-ctx.Done()`).
fn expect_stalled_task(task_mgr: &MockTaskManager, id: i64, stall: Duration) {
    task_mgr.expect(
        format!("GetTaskByID:{id}"),
        Box::new(move || {
            std::thread::sleep(stall);
            Err(StorageError::Other("context deadline exceeded".to_owned()))
        }) as TaskAnswer,
    );
}

/// Go `overrideTiming`: restores the timing on drop.
struct Timing(Duration, Duration, Duration);

fn override_timing(
    interval: Option<Duration>,
    ttl: Option<Duration>,
    timeout: Option<Duration>,
) -> Timing {
    let original = Timing(
        read(&GC_BARRIER_INTERVAL),
        read(&GC_BARRIER_TTL),
        read(&GC_BARRIER_TASK_TIMEOUT),
    );
    for (value, lock) in [
        (interval, &GC_BARRIER_INTERVAL),
        (ttl, &GC_BARRIER_TTL),
        (timeout, &GC_BARRIER_TASK_TIMEOUT),
    ] {
        if let Some(value) = value {
            *lock.write().unwrap() = value;
        }
    }
    original
}

impl Drop for Timing {
    fn drop(&mut self) {
        *GC_BARRIER_INTERVAL.write().unwrap() = self.0;
        *GC_BARRIER_TTL.write().unwrap() = self.1;
        *GC_BARRIER_TASK_TIMEOUT.write().unwrap() = self.2;
    }
}

/// Go `startAdvancingGC`: advances GC every `interval` until dropped.
struct AdvancingGc(
    Option<crossbeam_channel::Sender<()>>,
    Option<std::thread::JoinHandle<()>>,
);

fn start_advancing_gc(pd: &Arc<ExpiringPd>, interval: Duration, target: u64) -> AdvancingGc {
    let (stop_tx, stop) = crossbeam_channel::bounded::<()>(0);
    let pd = Arc::clone(pd);
    let handle = std::thread::spawn(move || {
        let ticker = crossbeam_channel::tick(interval);
        loop {
            crossbeam_channel::select! {
                recv(stop) -> _ => return,
                recv(ticker) -> _ => { pd.advance_gc(target); }
            }
        }
    });
    AdvancingGc(Some(stop_tx), Some(handle))
}

impl Drop for AdvancingGc {
    fn drop(&mut self) {
        drop(self.0.take());
        if let Some(handle) = self.1.take() {
            handle.join().unwrap();
        }
    }
}

/// Go `TestGCBarrierDaemonFilter`: only an unfinished IMPORT INTO task at
/// its init, prepared or query step is looked up, and one that disappears,
/// finishes or advances before the lookup sets no barrier.
#[test]
fn test_gc_barrier_daemon_filter() {
    let param = DaemonParam {
        store: None,
        task_manager: None,
        logger: tidb_logutil::bg_logger(),
    };
    assert_eq!(
        new_gc_barrier_daemon(param).is_some(),
        tidb_config_kerneltype::is_next_gen()
    );
    use tidb_dxf::{
        IMPORT_INTO, IMPORT_STEP_MERGE_SORT, IMPORT_STEP_QUERY, STEP_INIT, STEP_PREPARED,
        TASK_TYPE_EXAMPLE,
    };
    for (name, tp, state, step, fresh_state, fresh_step, fetch, missing) in [
        (
            "queued",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_INIT,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_INIT,
            true,
            false,
        ),
        (
            "prepared",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_PREPARED,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_PREPARED,
            true,
            false,
        ),
        (
            "paused",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_PAUSED,
            IMPORT_STEP_QUERY,
            tidb_dxf::TASK_STATE_PAUSED,
            IMPORT_STEP_QUERY,
            true,
            false,
        ),
        (
            "finished",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_SUCCEED,
            IMPORT_STEP_QUERY,
            tidb_dxf::TASK_STATE_SUCCEED,
            IMPORT_STEP_QUERY,
            false,
            false,
        ),
        (
            "later step",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_RUNNING,
            IMPORT_STEP_MERGE_SORT,
            tidb_dxf::TASK_STATE_RUNNING,
            IMPORT_STEP_MERGE_SORT,
            false,
            false,
        ),
        (
            "other type",
            TASK_TYPE_EXAMPLE,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_INIT,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_INIT,
            false,
            false,
        ),
        (
            "disappeared",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_INIT,
            tidb_dxf::TASK_STATE_PENDING,
            STEP_INIT,
            true,
            true,
        ),
        (
            "finished before refetch",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_RUNNING,
            IMPORT_STEP_QUERY,
            tidb_dxf::TASK_STATE_SUCCEED,
            IMPORT_STEP_QUERY,
            true,
            false,
        ),
        (
            "advanced before refetch",
            IMPORT_INTO,
            tidb_dxf::TASK_STATE_RUNNING,
            IMPORT_STEP_QUERY,
            tidb_dxf::TASK_STATE_RUNNING,
            IMPORT_STEP_MERGE_SORT,
            true,
            false,
        ),
    ] {
        let task_mgr = Arc::new(MockTaskManager::default());
        let basic = base(1, tp, state, step, "");
        task_mgr.expect(
            "GetAllTasks",
            Ok::<Vec<TaskBase>, StorageError>(vec![basic.clone()]),
        );
        if fetch {
            if missing {
                task_mgr.expect(
                    "GetTaskByID:1",
                    Err::<Task, StorageError>(StorageError::TaskNotFound),
                );
            } else {
                let mut fresh = basic.clone();
                fresh.state = fresh_state;
                fresh.step = fresh_step;
                expect_task(
                    &task_mgr,
                    Task {
                        base: fresh,
                        meta: b"{}".to_vec(),
                        ..Task::default()
                    },
                );
            }
        }
        let mut d = daemon(&task_mgr, Some(Arc::new(ExpiringPd::default())));
        d.run_once(&Context::background());
        task_mgr.assert_satisfied();
        assert!(
            d.task_snapshots
                .lock()
                .unwrap()
                .values()
                .all(|target| target.read_ts == 0),
            "{name}"
        );
    }
}

/// Go `TestGCBarrierDaemonSetsBarrier`: a task without a query snapshot
/// sets no barrier; one with a ReadTS holds GC at it; a store without PD
/// refuses.
#[test]
fn test_gc_barrier_daemon_sets_barrier() {
    let pd = Arc::new(ExpiringPd::default());
    let run_for_query = |read_ts: Option<u64>, step: tidb_dxf::Step| {
        let task_mgr = Arc::new(MockTaskManager::default());
        let mut plan = crate::planner::LogicalPlan::default();
        plan.plan.query_source =
            read_ts.map(
                |read_ts| tidb_executor_importer::query_source::QuerySource {
                    read_ts,
                    ..Default::default()
                },
            );
        let basic = base(
            1,
            tidb_dxf::IMPORT_INTO,
            tidb_dxf::TASK_STATE_RUNNING,
            step,
            STORE_KEYSPACE,
        );
        task_mgr.expect(
            "GetAllTasks",
            Ok::<Vec<TaskBase>, StorageError>(vec![basic.clone()]),
        );
        expect_task(
            &task_mgr,
            Task {
                base: basic,
                meta: plan.to_task_meta().unwrap(),
                ..Task::default()
            },
        );
        daemon(&task_mgr, Some(Arc::clone(&pd))).run_once(&Context::background());
        task_mgr.assert_satisfied();
    };
    let ver = 1000;
    run_for_query(None, tidb_dxf::STEP_INIT);
    run_for_query(Some(0), tidb_dxf::IMPORT_STEP_QUERY);
    assert!(pd.state.lock().unwrap().1.is_empty());

    run_for_query(Some(ver), tidb_dxf::IMPORT_STEP_QUERY);
    assert_eq!(
        pd.state
            .lock()
            .unwrap()
            .1
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        [gc_barrier_id(ver)]
    );
    assert_eq!(pd.advance_gc(ver + 100), ver);

    let task_mgr = Arc::new(MockTaskManager::default());
    let d = daemon(&task_mgr, None);
    assert_eq!(
        d.set_gc_barrier(&Context::background(), "", ver)
            .unwrap_err(),
        "GC barrier requires a storage with PD"
    );
}

/// Go "deduplicates tasks in same keyspace to min ReadTS".
#[test]
fn test_gc_barrier_daemon_min_read_ts() {
    let pd = Arc::new(ExpiringPd::default());
    let task_mgr = Arc::new(MockTaskManager::default());
    let mut basics = Vec::new();
    for (i, ts) in [300, 100, 200].into_iter().enumerate() {
        let (basic, full) = make_query_task(
            i as i64 + 1,
            STORE_KEYSPACE,
            tidb_dxf::TASK_STATE_PENDING,
            ts,
        );
        basics.push(basic);
        expect_task(&task_mgr, full);
    }
    task_mgr.expect("GetAllTasks", Ok::<Vec<TaskBase>, StorageError>(basics));
    daemon(&task_mgr, Some(Arc::clone(&pd))).run_once(&Context::background());
    task_mgr.assert_satisfied();
    assert_eq!(pd.renewed.load(Ordering::SeqCst), 1);
    assert!(pd.has_barrier(100));
}

/// Go "expired minimum does not starve newer valid snapshot".
#[test]
fn test_gc_barrier_daemon_expired_minimum() {
    let pd = Arc::new(ExpiringPd::with(150, &[]));
    let task_mgr = Arc::new(MockTaskManager::default());
    let mut basics = Vec::new();
    for (id, state, ts) in [
        (1, tidb_dxf::TASK_STATE_PAUSED, 100),
        (2, tidb_dxf::TASK_STATE_PENDING, 200),
        (3, tidb_dxf::TASK_STATE_PENDING, 300),
    ] {
        let (basic, full) = make_query_task(id, STORE_KEYSPACE, state, ts);
        basics.push(basic);
        expect_task(&task_mgr, full);
    }
    task_mgr.expect("GetAllTasks", Ok::<Vec<TaskBase>, StorageError>(basics));
    daemon(&task_mgr, Some(Arc::clone(&pd))).run_once(&Context::background());
    assert_eq!(pd.rejected.load(Ordering::SeqCst), 1);
    assert_eq!(pd.renewed.load(Ordering::SeqCst), 1);
    assert!(pd.has_barrier(200));
    assert!(!pd.has_barrier(300));
    assert_eq!(pd.advance_gc(500), 200);
}

/// Go "stalled metadata fetch does not block healthy keyspace renewal".
#[test]
fn test_gc_barrier_daemon_stalled_fetch() {
    let healthy_read_ts = 200;
    let ttl = Duration::from_millis(200);
    let task_timeout = Duration::from_millis(30);
    let _timing = override_timing(None, Some(ttl), Some(task_timeout));
    let mut pd = ExpiringPd::with(0, &[(healthy_read_ts, ttl)]);
    pd.ks_ids = HashMap::from([("ks-healthy".to_owned(), 1001)]);
    let pd = Arc::new(pd);
    let task_mgr = Arc::new(MockTaskManager::default());
    let (stalled, _) = make_query_task(1, "ks-stalled", tidb_dxf::TASK_STATE_PENDING, 100);
    let (healthy, healthy_full) = make_query_task(
        2,
        "ks-healthy",
        tidb_dxf::TASK_STATE_PAUSED,
        healthy_read_ts,
    );
    task_mgr.expect(
        "GetAllTasks",
        Ok::<Vec<TaskBase>, StorageError>(vec![stalled, healthy]),
    );
    expect_stalled_task(&task_mgr, 1, task_timeout);
    expect_task(&task_mgr, healthy_full);

    let start = Instant::now();
    daemon(&task_mgr, Some(Arc::clone(&pd))).run_once(&Context::background());
    assert!(start.elapsed() < ttl);
    assert_eq!(pd.renewed.load(Ordering::SeqCst), 1);
    assert!(pd.advance_gc(healthy_read_ts + 1000) <= healthy_read_ts);
}

/// Go "renews across many keyspaces before barrier expires under active
/// GC".
#[test]
fn test_gc_barrier_daemon_many_keyspaces() {
    const KS_COUNT: i64 = 24;
    let paused_read_ts = 100;
    let ttl = Duration::from_millis(200);
    let _timing = override_timing(None, Some(ttl), None);
    let mut pd = ExpiringPd::with(0, &[(paused_read_ts, ttl)]);
    pd.delay = Duration::from_millis(20);
    let task_mgr = Arc::new(MockTaskManager::default());
    let mut basics = Vec::new();
    let mut fulls = Vec::new();
    for i in 1..=KS_COUNT {
        let ks_name = format!("ks-{i}");
        pd.ks_ids.insert(ks_name.clone(), 1000 + i as u32);
        let (read_ts, state) = if i == KS_COUNT {
            (paused_read_ts, tidb_dxf::TASK_STATE_PAUSED)
        } else {
            (paused_read_ts + i as u64, tidb_dxf::TASK_STATE_PENDING)
        };
        let (basic, full) = make_query_task(i, &ks_name, state, read_ts);
        basics.push(basic);
        fulls.push(full);
    }
    let pd = Arc::new(pd);
    for _ in 0..2 {
        task_mgr.expect(
            "GetAllTasks",
            Ok::<Vec<TaskBase>, StorageError>(basics.clone()),
        );
    }
    for full in fulls {
        expect_task(&task_mgr, full);
    }
    let mut d = daemon(&task_mgr, Some(Arc::clone(&pd)));
    {
        let _gc = start_advancing_gc(&pd, Duration::from_millis(10), paused_read_ts + 1000);
        d.run_once(&Context::background());
        d.run_once(&Context::background());
    }
    task_mgr.assert_satisfied();
    assert_eq!(pd.renewed.load(Ordering::SeqCst), (KS_COUNT * 2) as i32);
    assert_eq!(pd.rejected.load(Ordering::SeqCst), 0);
    assert_eq!(pd.load_calls.load(Ordering::SeqCst), KS_COUNT as i32);
    assert!(pd.advance_gc(paused_read_ts + 1000) <= paused_read_ts);
}

/// Runs `d` until `done` holds or two seconds pass, then stops it.
fn run_until(mut d: GcBarrierDaemon, done: impl Fn() -> bool) {
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let handle = std::thread::spawn(move || d.run(&ctx));
    let deadline = Instant::now() + Duration::from_secs(2);
    while !done() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(done(), "the daemon did not renew in time");
    cancel.cancel();
    handle.join().unwrap();
}

/// Go "periodic loop keeps known barrier alive across metadata backlog
/// exceeding TTL".
#[test]
fn test_gc_barrier_daemon_backlog() {
    const STALLED: i64 = 64;
    let paused_read_ts = 100;
    let task_timeout = Duration::from_millis(30);
    let _timing = override_timing(
        Some(Duration::from_millis(40)),
        Some(Duration::from_millis(200)),
        Some(task_timeout),
    );
    let mut pd = ExpiringPd::default();
    pd.ks_ids = HashMap::from([("ks-healthy".to_owned(), 1001)]);
    let pd = Arc::new(pd);
    let task_mgr = Arc::new(MockTaskManager::default());
    let (paused, paused_full) =
        make_query_task(1, "ks-healthy", tidb_dxf::TASK_STATE_PAUSED, paused_read_ts);
    let mut backlog: Vec<TaskBase> = (2..=STALLED + 1)
        .map(|i| {
            make_query_task(
                i,
                &format!("ks-stalled-{i}"),
                tidb_dxf::TASK_STATE_PENDING,
                500,
            )
            .0
        })
        .collect();
    backlog.push(paused.clone());
    task_mgr.expect(
        "GetAllTasks",
        Ok::<Vec<TaskBase>, StorageError>(vec![paused]),
    );
    for _ in 0..200 {
        task_mgr.expect(
            "GetAllTasks",
            Ok::<Vec<TaskBase>, StorageError>(backlog.clone()),
        );
    }
    expect_task(&task_mgr, paused_full);
    for _ in 0..200 {
        for i in 2..=STALLED + 1 {
            expect_stalled_task(&task_mgr, i, task_timeout);
        }
    }
    let _gc = start_advancing_gc(&pd, Duration::from_millis(10), paused_read_ts + 1000);
    let observed = Arc::clone(&pd);
    run_until(daemon(&task_mgr, Some(Arc::clone(&pd))), move || {
        observed.renewed.load(Ordering::SeqCst) >= 3
    });
    drop(_gc);
    assert_eq!(pd.rejected.load(Ordering::SeqCst), 0);
    assert!(pd.advance_gc(paused_read_ts + 1000) <= paused_read_ts);
}

/// Go "fresh owner advances scan cursor past stalled prefix".
#[test]
fn test_gc_barrier_daemon_scan_cursor() {
    const STALLED: i64 = 16;
    let paused_read_ts = 100;
    let ttl = Duration::from_millis(250);
    let task_timeout = Duration::from_millis(30);
    let _timing = override_timing(
        Some(Duration::from_millis(35)),
        Some(ttl),
        Some(task_timeout),
    );
    let mut pd = ExpiringPd::with(0, &[(paused_read_ts, ttl)]);
    pd.ks_ids = HashMap::from([("ks-healthy".to_owned(), 1001)]);
    let pd = Arc::new(pd);
    let task_mgr = Arc::new(MockTaskManager::default());
    let healthy_id = STALLED + 1;
    let mut basics: Vec<TaskBase> = (1..=STALLED)
        .map(|i| {
            make_query_task(
                i,
                &format!("ks-stalled-{i}"),
                tidb_dxf::TASK_STATE_PENDING,
                500,
            )
            .0
        })
        .collect();
    let (healthy, healthy_full) = make_query_task(
        healthy_id,
        "ks-healthy",
        tidb_dxf::TASK_STATE_PAUSED,
        paused_read_ts,
    );
    basics.push(healthy);
    for _ in 0..200 {
        task_mgr.expect(
            "GetAllTasks",
            Ok::<Vec<TaskBase>, StorageError>(basics.clone()),
        );
    }
    expect_task(&task_mgr, healthy_full);
    for _ in 0..200 {
        for i in 1..=STALLED {
            expect_stalled_task(&task_mgr, i, task_timeout);
        }
    }
    let _gc = start_advancing_gc(&pd, Duration::from_millis(10), paused_read_ts + 1000);
    let observed = Arc::clone(&pd);
    run_until(daemon(&task_mgr, Some(Arc::clone(&pd))), move || {
        observed.renewed.load(Ordering::SeqCst) >= 2
    });
    drop(_gc);
    assert_eq!(pd.rejected.load(Ordering::SeqCst), 0);
    assert!(pd.advance_gc(paused_read_ts + 1000) <= paused_read_ts);
}
