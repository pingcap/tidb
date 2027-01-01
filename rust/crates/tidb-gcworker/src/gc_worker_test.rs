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

//! Go `pkg/store/gcworker/gc_worker_test.go` and `gc_affinity_test.go`: a
//! bootstrapped embedded store of three TiKV stores, whose client offers each
//! request to the test's handlers first and whose oracle is client-go's
//! `MockOracle`, which tests move forward.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tidb_goruntime::proc::GoBlockOn as _;
use tidb_goruntime::sync::Mutex;

use tidb_ddl::ddl_delete_range::{load_delete_ranges, load_done_delete_ranges, DelRangeTask};
use tidb_ddl::embedded_store::MockOptions;
use tidb_domain_infosync::{info_syncer, tiflash_manager};
use tidb_gocontext::Context;
use tidb_kv::driver::gc::{AdvanceTxnSafePointResult, GcState};
use tidb_kv::driver::tikv_store::TikvStore;
use tidb_kv::pd_client::PdClient as _;
use tidb_session::domain::cluster_session_node::SystemSqlExecutor;
use tidb_session::domain::mock_store::MockStoreDomain;
use tidb_session::testkit::TestKit;
use tidb_unistore::mock::StorePdClient;
use tidb_unistore_tikv::region_manager::MockRegionManager;
use tikv_client::oracle::oracles::MockOracle;
use tikv_client::proto::keyspacepb::{keyspace_meta, KeyspaceMeta};
use tikv_client::proto::{kvrpcpb, metapb};
use tikv_client::request::MAX_KEYSPACE_ID;
use tikv_client::transaction::gc::{
    new_gc_resolve_lock_max_backoffer, resolve_locks_for_range, BaseRegionLockResolver,
    KeyLocation, RegionLockResolver, SharedBackoffer,
};

use crate::gc_worker::*;
use tikv_client::pd_keyspace::{
    KEYSPACE_CONFIG_GC_MANAGEMENT_TYPE, KEYSPACE_CONFIG_GC_MANAGEMENT_TYPE_KEYSPACE_LEVEL,
    KEYSPACE_CONFIG_GC_MANAGEMENT_TYPE_UNIFIED,
};

type DestroyHandler = Box<
    dyn Fn(&str, &kvrpcpb::UnsafeDestroyRangeRequest) -> tikv_client::Result<Box<dyn Any>>
        + Send
        + Sync,
>;
/// One sent `UnsafeDestroyRange`: (address, start, end).
type DestroyRequest = (String, Vec<u8>, Vec<u8>);
/// One scan-lock request: (start, end, txn safe point).
type ScanLockRequest = (Vec<u8>, Vec<u8>, u64);
/// The failing (start key, store address) of `test_delete_ranges_failure`.
type FailingRequest = Arc<Mutex<Option<(Vec<u8>, String)>>>;

/// Go `mockGCWorkerClient`: records the GC requests, and answers
/// `UnsafeDestroyRange` where a test sets a handler.
#[derive(Default)]
struct MockGcWorkerClient {
    unsafe_destroy_range_handler: Mutex<Option<DestroyHandler>>,
    destroy_requests: Mutex<Vec<DestroyRequest>>,
    delete_range_requests: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
    scan_lock_requests: Mutex<Vec<ScanLockRequest>>,
}

impl MockGcWorkerClient {
    /// Go `SendRequest`; `None` passes the request on to the store.
    fn send_request(
        &self,
        address: &str,
        request: &dyn Any,
    ) -> Option<tikv_client::Result<Box<dyn Any>>> {
        if let Some(request) = request.downcast_ref::<kvrpcpb::UnsafeDestroyRangeRequest>() {
            self.destroy_requests.lock().unwrap().push((
                address.to_owned(),
                request.start_key.clone(),
                request.end_key.clone(),
            ));
            let handler = self.unsafe_destroy_range_handler.lock().unwrap();
            return handler.as_ref().map(|handler| handler(address, request));
        }
        if let Some(request) = request.downcast_ref::<kvrpcpb::DeleteRangeRequest>() {
            let range = (request.start_key.clone(), request.end_key.clone());
            self.delete_range_requests.lock().unwrap().push(range);
        }
        if let Some(request) = request.downcast_ref::<kvrpcpb::ScanLockRequest>() {
            // Resolving locks scans at txn safe point - 1.
            let range = (
                request.start_key.clone(),
                request.end_key.clone(),
                request.max_version + 1,
            );
            self.scan_lock_requests.lock().unwrap().push(range);
        }
        None
    }
}

/// Go `gcProbe`: a key with two versions, the first collectable.
struct GcProbe {
    key: Vec<u8>,
    v1_ts: u64,
    v2_ts: u64,
}

/// Go `mockGCWorkerSuite`.
struct Suite {
    /// Go `s.oracle`, installed as the store's oracle.
    oracle: MockOracle,
    /// Go `s.dom`.
    domain: Arc<MockStoreDomain>,
    /// Go `s.tikvStore`.
    tikv: TikvStore<StorePdClient>,
    cluster: Arc<MockRegionManager>,
    client: Arc<MockGcWorkerClient>,
    worker: GcWorker<StorePdClient>,
}

/// Go `config.DefSchemaLease`.
const DEF_SCHEMA_LEASE: Duration = Duration::from_secs(45);

/// Go `gcContext()`.
fn gc_context() -> Context {
    tidb_kv::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_TXN_GC)
}

/// Go `createGCWorkerSuite`: three stores, the worker created and ticked
/// once (Go's `Start` ticks immediately, then the suite closes it).
fn create_gc_worker_suite() -> Suite {
    create_gc_worker_suite_with(DEF_SCHEMA_LEASE, MockOptions::default())
}

/// `createGCWorkerSuite(t, withSchemaLease(lease), withMockStoreOptions(options))`.
fn create_gc_worker_suite_with(lease: Duration, mut options: MockOptions) -> Suite {
    options.tikv_stores = 3;
    let domain = MockStoreDomain::create_with_options(lease, &options).unwrap();
    let stack = domain.stack();
    let client = Arc::new(MockGcWorkerClient::default());
    let hijacker = Arc::clone(&client);
    stack
        .rpc
        .set_client_hijacker(Some(Arc::new(move |address, request| {
            hijacker.send_request(address, request.as_any())
        })));
    let tikv = stack.opener.store().clone();
    // Go: `store.GetOracle().Close(); store.SetOracle(s.oracle)`.
    let oracle = MockOracle::new();
    tikv.store().set_oracle(Arc::new(oracle.clone()));
    let mut worker = GcWorker::new(&stack.factory, &tikv).unwrap();
    worker.tick(&gc_context());
    Suite {
        oracle,
        tikv,
        cluster: Arc::clone(&stack.mock_region_manager),
        client,
        worker,
        domain,
    }
}

impl Suite {
    fn job(&self) -> &GcJobContext<StorePdClient> {
        &self.worker.job
    }

    /// The embedded store's PD.
    fn mock_pd(&self) -> Arc<tidb_unistore_tikv::mock_pd::MockPd> {
        Arc::clone(self.domain.stack().pd_client.mock_pd())
    }

    /// Go `s.pdClient.GetGCStatesClient(keyspace).GetGCState`.
    fn gc_state(&self) -> GcState {
        self.mock_pd()
            .gc_states()
            .get_gc_states_client(self.job().keyspace_id)
            .get_gc_state(false)
    }

    /// Go `s.pdClient.GetGCInternalController(keyspace).AdvanceTxnSafePoint`.
    fn advance_txn_safe_point(&self, target: u64) -> AdvanceTxnSafePointResult {
        self.mock_pd()
            .gc_states()
            .get_gc_internal_controller(self.job().keyspace_id)
            .advance_txn_safe_point(target)
            .unwrap()
    }

    /// Go `s.oracle.AddOffset`.
    fn add_offset(&self, offset: Duration) {
        self.oracle
            .add_offset_milliseconds(i64::try_from(offset.as_millis()).unwrap());
    }

    fn block_on<F: std::future::Future + Send>(&self, future: F) -> F::Output
    where
        F::Output: Send,
    {
        self.tikv.runtime().go_block_on(future)
    }

    /// Go `meta.NewMutator(txn).AddHistoryDDLJob(job, true)` in a transaction
    /// of its own.
    fn add_history_ddl_job(&self, mut job: tidb_model::Job) {
        let store = self
            .domain
            .stack()
            .factory
            .store
            .get()
            .expect("the domain's store");
        tidb_kv::run_in_new_txn(&gc_context(), &**store, false, |_, txn| {
            tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn))
                .add_history_ddl_job(&mut job, true)?;
            Ok(())
        })
        .unwrap();
    }

    /// Go `createSession(s.store)`.
    fn create_session(&self) -> SystemSqlExecutor {
        create_session(&Arc::downgrade(&self.domain.stack().factory)).unwrap()
    }

    /// The region that holds the empty key: Go `s.initRegion` before a split.
    fn init_region(&self) -> tikv_client::RegionVerId {
        let pd = self.tikv.store().pd_client();
        self.block_on(tikv_client::PdClient::region_for_key(
            pd.as_ref(),
            &tikv_client::Key::from(Vec::new()),
        ))
        .unwrap()
        .ver_id()
    }

    /// Go `mustPut`.
    fn must_put(&self, key: &[u8], value: &[u8]) {
        self.block_on(async {
            let mut txn = self.tikv.store().begin_optimistic().await.unwrap();
            txn.put(key.to_vec(), value.to_vec()).await.unwrap();
            txn.commit().await.unwrap();
        });
    }

    fn snapshot_get(&self, key: &[u8], ts: u64) -> tikv_client::Result<Option<Vec<u8>>> {
        self.block_on(async {
            let mut snapshot = self.tikv.store().snapshot(
                <tikv_client::Timestamp as tikv_client::TimestampExt>::from_version(ts),
                tikv_client::transaction::TransactionOptions::new_optimistic(),
            );
            snapshot.get(key.to_vec()).await
        })
    }

    /// Go `mustGet`.
    fn must_get(&self, key: &[u8], ts: u64) -> Vec<u8> {
        self.snapshot_get(key, ts).unwrap().unwrap_or_default()
    }

    /// Go `mustGetNone`: unistore's GC rides compaction, so a version still
    /// there is no failure; only an error other than not-found is.
    fn must_get_none(&self, key: &[u8], ts: u64) {
        self.snapshot_get(key, ts).unwrap();
    }

    /// Go `createGCProbe`: `key` at "v1" then "v2", a timestamp after each.
    fn create_gc_probe(&self, key: &[u8]) -> GcProbe {
        self.must_put(key, b"v1");
        let v1_ts = self.must_alloc_ts();
        self.must_put(key, b"v2");
        let v2_ts = self.must_alloc_ts();
        let probe = GcProbe {
            key: key.to_vec(),
            v1_ts,
            v2_ts,
        };
        self.check_not_collected(&probe);
        probe
    }

    /// Go `checkCollected`.
    fn check_collected(&self, probe: &GcProbe) {
        self.must_get_none(&probe.key, probe.v1_ts);
        assert_eq!(b"v2".to_vec(), self.must_get(&probe.key, probe.v2_ts));
    }

    /// Go `checkNotCollected`.
    fn check_not_collected(&self, probe: &GcProbe) {
        assert_eq!(b"v1".to_vec(), self.must_get(&probe.key, probe.v1_ts));
        assert_eq!(b"v2".to_vec(), self.must_get(&probe.key, probe.v2_ts));
    }

    /// A pessimistic transaction holding `key` (Go: `Begin`, `Set`,
    /// `LockKeys` with `ForUpdateTS` = start ts), at `start_ts` or a fresh
    /// timestamp.
    fn pending_pessimistic_txn(
        &self,
        start_ts: Option<u64>,
        key: &[u8],
        value: &[u8],
    ) -> tikv_client::transaction::Transaction<StorePdClient> {
        self.block_on(async {
            let mut options = tikv_client::transaction::TransactionOptions::new_pessimistic();
            if let Some(start_ts) = start_ts {
                options = options.start_timestamp(
                    <tikv_client::Timestamp as tikv_client::TimestampExt>::from_version(start_ts),
                );
            }
            let mut txn = self.tikv.store().begin_with_options(options).await.unwrap();
            txn.put(key.to_vec(), value.to_vec()).await.unwrap();
            txn.lock_keys(vec![key.to_vec()]).await.unwrap();
            txn
        })
    }

    /// Go `leaderTick`, then waiting for the job it starts.
    fn leader_tick_and_wait(&mut self) {
        self.worker.leader_tick(&gc_context()).unwrap();
        self.worker
            .done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("receive from s.gcWorker.done")
            .unwrap();
        self.worker.gc_is_running = false;
    }

    /// Go `loadTxnSafePoint`.
    fn load_txn_safe_point(&self) -> u64 {
        self.gc_state().txn_safe_point
    }

    /// Go `splitAtKeys`: the cluster split at the raw keys (the store's PD
    /// keeps no region cache to invalidate).
    fn split_at_keys(&self, keys: &[Vec<u8>]) {
        let mut keys = keys.to_vec();
        keys.sort();
        self.cluster.split_arbitrary(&keys);
    }

    /// Go sets its package variable `txnSafePointSyncWaitTime`.
    fn set_sync_wait_time(&self, wait: Duration) {
        set_txn_safe_point_sync_wait_time(wait);
    }

    /// Go `mustAllocTs`.
    fn must_alloc_ts(&self) -> u64 {
        self.tikv.current_timestamp().unwrap()
    }

    /// Go `INSERT INTO mysql.gc_delete_range VALUES (...)`, whose keys are
    /// hex.
    fn insert_delete_ranges(&self, rows: &[(i64, i64, &str, &str, u64)]) {
        let se = self.create_session();
        for &(job_id, element_id, start_key, end_key, ts) in rows {
            tidb_sqlexec::exec_sql(
                &gc_context(),
                &se,
                "INSERT INTO mysql.gc_delete_range VALUES (%?, %?, %?, %?, %?)",
                &[
                    job_id.into(),
                    element_id.into(),
                    start_key.into(),
                    end_key.into(),
                    ts.into(),
                ],
            )
            .unwrap();
        }
    }

    /// Go `util.LoadDeleteRanges` or, for `done`, `LoadDoneDeleteRanges`.
    fn load_delete_ranges(&self, done: bool, safe_point: u64) -> Vec<DelRangeTask> {
        let load = if done {
            load_done_delete_ranges
        } else {
            load_delete_ranges
        };
        load(&gc_context(), &self.create_session(), safe_point).unwrap()
    }

    /// `range` as a request carries it: with the store's keyspace prefix.
    fn encoded(&self, range: &DelRangeTask) -> (Vec<u8>, Vec<u8>) {
        self.tikv
            .store()
            .keyspace()
            .encode_range(&range.start_key, &range.end_key)
    }

    /// Go `checkDestroyRangeReq`: every range sent to every store, sorted by
    /// start key then address.
    fn check_destroy_range_req(&self, expected_ranges: &[DelRangeTask], stores: &[metapb::Store]) {
        let mut sent = std::mem::take(&mut *self.client.destroy_requests.lock().unwrap());
        sent.sort_by(|left, right| left.1.cmp(&right.1).then_with(|| left.0.cmp(&right.0)));
        let mut sorted_ranges = expected_ranges.to_vec();
        sorted_ranges.sort_by(|left, right| left.start_key.cmp(&right.start_key));
        assert_eq!(sent.len(), sorted_ranges.len() * stores.len());
        for (range_index, range) in sorted_ranges.iter().enumerate() {
            for (store_index, store) in stores.iter().enumerate() {
                let request = &sent[range_index * stores.len() + store_index];
                assert_eq!(store.address, request.0);
                assert_eq!(self.encoded(range), (request.1.clone(), request.2.clone()));
            }
        }
    }

    /// Go `checkDestroyRangeReqV2`.
    fn check_destroy_range_req_v2(&self, expected_ranges: &[DelRangeTask]) {
        let mut sent = std::mem::take(&mut *self.client.delete_range_requests.lock().unwrap());
        sent.sort();
        let mut sorted_ranges = expected_ranges.to_vec();
        sorted_ranges.sort_by(|left, right| left.start_key.cmp(&right.start_key));
        assert_eq!(sent.len(), sorted_ranges.len());
        for (request, range) in sent.iter().zip(&sorted_ranges) {
            assert_eq!(self.encoded(range), *request);
        }
    }
}

fn time_equal(
    left: chrono::DateTime<chrono::FixedOffset>,
    right: chrono::DateTime<chrono::FixedOffset>,
    epsilon: Duration,
) {
    let difference = (left - right).num_milliseconds().unsigned_abs();
    assert!(
        difference < epsilon.as_millis() as u64,
        "{left} and {right} differ by {difference}ms"
    );
}

const MINUTE: Duration = Duration::from_secs(60);
const MINUTE_NANOS: i64 = 60 * 1_000_000_000;

/// Go's tests over delete ranges: `mockHistoryJobForGC` (`return(1)`) and
/// `mockHistoryJob` (`return("schema/d1/t1")`).
fn mock_delete_range_history_jobs() -> [tidb_failpoint::Guard; 2] {
    [
        tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJobForGC",
            "return(1)",
        ),
        tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJob",
            r#"return("schema/d1/t1")"#,
        ),
    ]
}

impl Suite {
    /// Go `newTestGCWorker(t, s.store, s.pdClient)`.
    fn new_test_gc_worker(&self) -> GcWorker<StorePdClient> {
        GcWorker::new(&self.domain.stack().factory, &self.tikv).unwrap()
    }
}

/// Restores the global config when dropped (Go `t.Cleanup(config.RestoreFunc())`).
struct RestoreConfig(Box<dyn Fn()>);

impl Drop for RestoreConfig {
    fn drop(&mut self) {
        (self.0)();
    }
}

fn restore_config() -> RestoreConfig {
    RestoreConfig(Box::new(tidb_config::config_tree::config::restore_func()))
}

fn set_disable_gc(disable_gc: bool) {
    tidb_config::config_tree::config::update_global(|conf| conf.disable_gc = disable_gc);
}

/// Restores the deploy mode when dropped (Go `deploymode.Set(mode)`).
struct RestoreDeployMode(tidb_config_deploymode::Mode);

impl Drop for RestoreDeployMode {
    fn drop(&mut self) {
        let _ = tidb_config_deploymode::set(self.0);
    }
}

/// Go `TestCheckGCEnableWithDisableGC` (3a30ff20633).
#[test]
fn test_check_gc_enable_with_disable_gc() {
    // Starter can schedule a GC job on the first tick in a normal build.
    let _mode = tidb_config_kerneltype::is_next_gen().then(|| {
        let mode = RestoreDeployMode(tidb_config_deploymode::get());
        tidb_config_deploymode::set(tidb_config_deploymode::Mode::Starter).unwrap();
        mode
    });
    let _restore = restore_config();
    set_disable_gc(true);
    let s = create_gc_worker_suite();
    let mut tk = TestKit::from_session(s.domain.new_session().unwrap());
    for (name, disable_gc, sql_enable, want) in [
        ("config overrides SQL on", true, "ON", false),
        ("config with SQL off", true, "OFF", false),
        ("SQL on without config override", false, "ON", true),
        ("SQL off without config override", false, "OFF", false),
    ] {
        set_disable_gc(disable_gc);
        let worker = s.new_test_gc_worker();
        // A live worker retains the configuration it started with.
        set_disable_gc(!disable_gc);
        tk.must_exec(&format!("SET GLOBAL tidb_gc_enable = {sql_enable}"));
        assert_eq!(worker.job.check_gc_enable().unwrap(), want, "{name}");
        let enable = tk.must_query("SHOW GLOBAL VARIABLES LIKE 'tidb_gc_enable'");
        assert_eq!(enable.rows()[0][1], sql_enable, "{name}");
    }
}

/// Go `TestDisableGCDoesNotInitializeEnable` (3a30ff20633).
#[test]
fn test_disable_gc_does_not_initialize_enable() {
    let _restore = restore_config();
    set_disable_gc(true);
    let s = create_gc_worker_suite();
    let se = s.create_session();
    let delete = "DELETE FROM mysql.tidb WHERE variable_name = %?";
    tidb_sqlexec::exec_sql(&gc_context(), &se, delete, &[GC_ENABLE_KEY.into()]).unwrap();

    assert!(!s.job().check_gc_enable().unwrap());
    assert_eq!(
        s.job().load_value_from_sys_table(GC_ENABLE_KEY).unwrap(),
        ""
    );

    set_disable_gc(false);
    let worker = s.new_test_gc_worker();
    assert!(worker.job.check_gc_enable().unwrap());
    assert_eq!(
        s.job().load_value_from_sys_table(GC_ENABLE_KEY).unwrap(),
        BOOLEAN_TRUE
    );
}

/// Go `TestDisableGCAcrossWorkerRestart`: a frozen worker keeps the leader
/// lease but moves no safe point; the next worker, started without
/// `disable-gc`, moves them up to a barrier. Go also wraps the PD client to
/// see that a keyspace's worker writes no other keyspace's safe point.
#[test]
fn test_disable_gc_across_worker_restart() {
    let _restore = restore_config();
    set_disable_gc(true);
    let s = create_gc_worker_suite();
    s.set_sync_wait_time(Duration::ZERO);
    let job = s.job();

    let now = job.get_oracle_time().unwrap();
    let old_safe_point_time = now - chrono::Duration::hours(2);
    let old_safe_point = go_time_to_ts(old_safe_point_time);
    let old_last_run = now - chrono::Duration::hours(1);
    job.save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_TRUE)
        .unwrap();
    job.save_time(GC_LAST_RUN_TIME_KEY, old_last_run).unwrap();
    job.save_time(GC_SAFE_POINT_KEY, old_safe_point_time)
        .unwrap();
    let old_last_run = job.load_time(GC_LAST_RUN_TIME_KEY).unwrap().unwrap();
    s.advance_txn_safe_point(old_safe_point);
    let pd = s.mock_pd();
    pd.gc_states()
        .get_gc_internal_controller(job.keyspace_id)
        .advance_gc_safe_point(old_safe_point)
        .unwrap();
    let barrier = go_time_to_ts(now - chrono::Duration::minutes(5));
    pd.gc_states()
        .get_gc_states_client(job.keyspace_id)
        .set_gc_barrier("backup", barrier, Duration::MAX)
        .unwrap();

    for frozen in [true, false] {
        set_disable_gc(frozen);
        let mut worker = s.new_test_gc_worker();
        // The first tick with an expired leader lease and startup cooldown.
        let expired = chrono::Local::now().fixed_offset()
            - chrono::Duration::from_std(GC_WORKER_LEASE).unwrap();
        worker.job.save_time(GC_LEADER_LEASE_KEY, expired).unwrap();
        worker.last_finish = Instant::now() - GC_WAIT_TIME;
        worker.tick(&gc_context());
        if worker.gc_is_running {
            worker
                .done_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("waiting for GC")
                .unwrap();
        }
        assert_eq!(!frozen, worker.gc_is_running);
        assert_eq!(
            worker.job.uuid,
            worker
                .job
                .load_value_from_sys_table(GC_LEADER_UUID_KEY)
                .unwrap()
        );

        let last_run = worker.job.load_time(GC_LAST_RUN_TIME_KEY).unwrap().unwrap();
        let sql_safe_point = worker.job.load_time(GC_SAFE_POINT_KEY).unwrap().unwrap();
        let state = s.gc_state();
        if frozen {
            assert_eq!(old_last_run, last_run);
            assert_eq!(old_safe_point, state.gc_safe_point);
        } else {
            assert!(last_run > old_last_run);
            assert!(state.gc_safe_point > old_safe_point);
        }
        assert_eq!(state.gc_safe_point, state.txn_safe_point);
        assert_eq!(state.gc_safe_point, go_time_to_ts(sql_safe_point));
        assert!(state
            .gc_barriers
            .iter()
            .flatten()
            .any(|kept| kept.barrier_id == "backup" && kept.barrier_ts == barrier));
    }
}

#[test]
fn test_get_oracle_time() {
    let s = create_gc_worker_suite();
    let t1 = s.job().get_oracle_time().unwrap();
    time_equal(
        chrono::Local::now().fixed_offset(),
        t1,
        Duration::from_millis(10),
    );

    s.add_offset(Duration::from_secs(10));
    let t2 = s.job().get_oracle_time().unwrap();
    time_equal(
        t2,
        t1 + chrono::Duration::seconds(10),
        Duration::from_millis(10),
    );
}

#[test]
fn test_prepare_gc() {
    let s = create_gc_worker_suite_with(220 * MINUTE, MockOptions::default());
    let job = s.job();

    let now = job.get_oracle_time().unwrap();
    let last_run_before = job.load_time(GC_LAST_RUN_TIME_KEY).unwrap().unwrap();
    let safe_point_before = job.load_time(GC_SAFE_POINT_KEY).unwrap().unwrap();
    time_equal(
        safe_point_before + chrono::Duration::nanoseconds(GC_DEFAULT_LIFE_TIME),
        now,
        Duration::from_secs(2),
    );

    let (ok, _) = job.prepare(&gc_context()).unwrap();
    assert!(!ok);
    let last_run = job.load_time(GC_LAST_RUN_TIME_KEY).unwrap().unwrap();
    let safe_point = job.load_time(GC_SAFE_POINT_KEY).unwrap().unwrap();
    assert_eq!(last_run_before, last_run);
    assert_eq!(safe_point_before, safe_point);
    time_equal(
        safe_point + chrono::Duration::nanoseconds(GC_DEFAULT_LIFE_TIME),
        last_run,
        Duration::from_secs(2),
    );

    // Change the GC run interval.
    job.save_duration(GC_RUN_INTERVAL_KEY, 5 * MINUTE_NANOS)
        .unwrap();
    s.add_offset(4 * MINUTE);
    assert!(!job.prepare(&gc_context()).unwrap().0);
    s.add_offset(2 * MINUTE);
    assert!(job.prepare(&gc_context()).unwrap().0);

    // Change the GC life time.
    job.save_duration(GC_LIFE_TIME_KEY, 30 * MINUTE_NANOS)
        .unwrap();
    s.add_offset(5 * MINUTE);
    assert!(!job.prepare(&gc_context()).unwrap().0);
    s.add_offset(40 * MINUTE);
    assert!(job.prepare(&gc_context()).unwrap().0);
    let last_run = job.load_time(GC_LAST_RUN_TIME_KEY).unwrap().unwrap();
    let safe_point = job.load_time(GC_SAFE_POINT_KEY).unwrap().unwrap();
    time_equal(
        safe_point + chrono::Duration::minutes(30),
        last_run,
        Duration::from_secs(2),
    );

    // Change the GC concurrency.
    let (concurrency, result) = job.load_gc_concurrency_with_default();
    result.unwrap();
    assert_eq!(GC_DEFAULT_CONCURRENCY, concurrency);

    job.save_value_to_sys_table(GC_CONCURRENCY_KEY, &GC_MIN_CONCURRENCY.to_string())
        .unwrap();
    let (concurrency, result) = job.load_gc_concurrency_with_default();
    result.unwrap();
    assert_eq!(GC_MIN_CONCURRENCY, concurrency);

    job.save_value_to_sys_table(GC_CONCURRENCY_KEY, "-1")
        .unwrap();
    let (concurrency, result) = job.load_gc_concurrency_with_default();
    result.unwrap();
    assert_eq!(GC_MIN_CONCURRENCY, concurrency);

    job.save_value_to_sys_table(GC_CONCURRENCY_KEY, "1000000")
        .unwrap();
    let (concurrency, result) = job.load_gc_concurrency_with_default();
    result.unwrap();
    assert_eq!(GC_MAX_CONCURRENCY, concurrency);

    // Change the GC enable status.
    s.add_offset(40 * MINUTE);
    job.save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_FALSE)
        .unwrap();
    assert!(!job.prepare(&gc_context()).unwrap().0);
    job.save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_TRUE)
        .unwrap();
    assert!(job.prepare(&gc_context()).unwrap().0);

    // A GC life time below the minimum.
    s.add_offset(40 * MINUTE);
    job.save_duration(GC_LIFE_TIME_KEY, MINUTE_NANOS).unwrap();
    assert!(job.prepare(&gc_context()).unwrap().0);
    let life_time = job.load_duration(GC_LIFE_TIME_KEY).unwrap().unwrap();
    assert_eq!(GC_MIN_LIFE_TIME, life_time);

    s.add_offset(40 * MINUTE);
    job.save_duration(GC_LIFE_TIME_KEY, 30 * MINUTE_NANOS)
        .unwrap();
    assert!(job.prepare(&gc_context()).unwrap().0);
    let life_time = job.load_duration(GC_LIFE_TIME_KEY).unwrap().unwrap();
    assert_eq!(30 * MINUTE_NANOS, life_time);

    // Change the auto concurrency.
    job.save_value_to_sys_table(GC_AUTO_CONCURRENCY_KEY, BOOLEAN_FALSE)
        .unwrap();
    assert!(!job.check_use_auto_concurrency().unwrap());
    job.save_value_to_sys_table(GC_AUTO_CONCURRENCY_KEY, BOOLEAN_TRUE)
        .unwrap();
    assert!(job.check_use_auto_concurrency().unwrap());

    // GC is skipped when the safe point does not move: a GC barrier blocks it.
    let last_txn_safe_point = s.gc_state().txn_safe_point;
    assert_ne!(0, last_txn_safe_point);
    s.mock_pd()
        .gc_states()
        .get_gc_states_client(s.job().keyspace_id)
        .set_gc_barrier("a", last_txn_safe_point, Duration::MAX)
        .unwrap();
    s.add_offset(40 * MINUTE);
    let (ok, safe_point) = job.prepare(&gc_context()).unwrap();
    assert!(!ok);
    assert_eq!(0, safe_point);
}

#[test]
fn test_status_vars() {
    let s = create_gc_worker_suite();
    // The safe point and the last run time exist after the first tick.
    let safe_point = s
        .job()
        .load_value_from_sys_table(GC_SAFE_POINT_KEY)
        .unwrap();
    let last_run_time = s
        .job()
        .load_value_from_sys_table(GC_LAST_RUN_TIME_KEY)
        .unwrap();

    let status_vars = s.worker.stats();
    assert_eq!(Some(&safe_point), status_vars.get(TIDB_GC_SAFE_POINT));
    assert_eq!(Some(&last_run_time), status_vars.get(TIDB_GC_LAST_RUN_TIME));
}

#[test]
fn test_get_gc_concurrency() {
    let s = create_gc_worker_suite();
    let job = s.job();

    // A concurrency that differs from the number of stores.
    let concurrency_config = 25;
    assert_ne!(s.cluster.get_all_stores().len(), concurrency_config);
    job.save_value_to_sys_table(GC_CONCURRENCY_KEY, &concurrency_config.to_string())
        .unwrap();

    job.save_value_to_sys_table(GC_AUTO_CONCURRENCY_KEY, BOOLEAN_FALSE)
        .unwrap();
    assert_eq!(
        concurrency_config,
        job.get_gc_concurrency(&gc_context()).unwrap().v
    );

    job.save_value_to_sys_table(GC_AUTO_CONCURRENCY_KEY, BOOLEAN_TRUE)
        .unwrap();
    assert_eq!(
        s.cluster.get_all_stores().len(),
        job.get_gc_concurrency(&gc_context()).unwrap().v
    );
}

#[test]
fn test_check_gc_mode() {
    let s = create_gc_worker_suite();
    let job = s.job();

    assert!(job.check_use_distributed_gc());
    // The row now holds the default.
    assert_eq!(
        GC_MODE_DISTRIBUTED,
        job.load_value_from_sys_table(GC_MODE_KEY).unwrap()
    );

    // Central mode is deprecated since v5.0.
    job.save_value_to_sys_table(GC_MODE_KEY, GC_MODE_CENTRAL)
        .unwrap();
    assert!(job.check_use_distributed_gc());

    job.save_value_to_sys_table(GC_MODE_KEY, GC_MODE_DISTRIBUTED)
        .unwrap();
    assert!(job.check_use_distributed_gc());

    job.save_value_to_sys_table(GC_MODE_KEY, "invalid_mode")
        .unwrap();
    assert!(job.check_use_distributed_gc());
}

#[test]
fn test_needs_gc_operation_for_store() {
    let new_store = |state: metapb::StoreState, has_engine_label: bool, engine_label: &str| {
        let mut store = metapb::Store {
            state: state as i32,
            ..metapb::Store::default()
        };
        if has_engine_label {
            store.labels = vec![metapb::StoreLabel {
                key: tidb_placement::ENGINE_LABEL_KEY.to_owned(),
                value: engine_label.to_owned(),
            }];
        }
        store
    };

    // TiKV needs the store-level GC operations.
    for state in [
        metapb::StoreState::Up,
        metapb::StoreState::Offline,
        metapb::StoreState::Tombstone,
    ] {
        let need_gc = state != metapb::StoreState::Tombstone;
        assert_eq!(
            need_gc,
            needs_gc_operation_for_store(&new_store(state, false, "")).unwrap()
        );
        assert_eq!(
            need_gc,
            needs_gc_operation_for_store(&new_store(state, true, "")).unwrap()
        );
        assert_eq!(
            need_gc,
            needs_gc_operation_for_store(&new_store(
                state,
                true,
                tidb_placement::ENGINE_LABEL_TIKV
            ))
            .unwrap()
        );
        // TiFlash does not.
        assert!(!needs_gc_operation_for_store(&new_store(
            state,
            true,
            tidb_placement::ENGINE_LABEL_TIFLASH
        ))
        .unwrap());
    }
    // An unknown store type is an error.
    assert!(
        needs_gc_operation_for_store(&new_store(metapb::StoreState::Up, true, "invalid")).is_err()
    );
}

const FAIL_RPC_ERR: usize = 0;
const FAIL_NIL_RESP: usize = 1;
const FAIL_ERR_RESP: usize = 2;

#[test]
fn test_delete_ranges_failure() {
    let s = create_gc_worker_suite();
    let _history = mock_delete_range_history_jobs();
    for fail_type in [FAIL_RPC_ERR, FAIL_NIL_RESP, FAIL_ERR_RESP] {
        // Some delete range tasks.
        s.insert_delete_ranges(&[
            (1, 2, "31", "32", 10),
            (3, 4, "33", "34", 10),
            (5, 6, "35", "36", 10),
        ]);
        let task = |job_id, element_id, start: &str, end: &str| DelRangeTask {
            job_id,
            element_id,
            start_key: start.as_bytes().to_vec(),
            end_key: end.as_bytes().to_vec(),
        };
        let mut ranges = vec![
            task(1, 2, "1", "2"),
            task(3, 4, "3", "4"),
            task(5, 6, "5", "6"),
        ];
        assert_eq!(ranges, s.load_delete_ranges(false, 20));

        let mut stores = s.job().get_stores_for_gc(&gc_context()).unwrap();
        assert_eq!(3, stores.len());
        stores.sort_by(|left, right| left.address.cmp(&right.address));

        // The request for one key on one store fails.
        let fail: FailingRequest = Arc::new(Mutex::new(None));
        let handler_fail = Arc::clone(&fail);
        let keyspace = s.tikv.store().keyspace();
        *s.client.unsafe_destroy_range_handler.lock().unwrap() =
            Some(Box::new(move |address, request| {
                let fails = handler_fail
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|(key, store)| {
                        keyspace.encode_range(key, b"").0 == request.start_key && store == address
                    });
                Ok(Box::new(match fail_type {
                    FAIL_RPC_ERR if fails => {
                        return Err(tikv_client::Error::StringError("error".to_owned()))
                    }
                    FAIL_NIL_RESP if fails => return Ok(Box::new(())),
                    FAIL_ERR_RESP if fails => kvrpcpb::UnsafeDestroyRangeResponse {
                        error: "error".to_owned(),
                        ..Default::default()
                    },
                    _ => kvrpcpb::UnsafeDestroyRangeResponse::default(),
                }))
            }));

        let concurrency = GcConcurrency {
            v: 1,
            is_auto: false,
        };
        let check = |redo: bool, ranges: &[DelRangeTask]| {
            let delete = |safe_point| {
                if redo {
                    s.job()
                        .redo_delete_ranges(&gc_context(), safe_point, concurrency)
                } else {
                    s.job()
                        .delete_ranges(&gc_context(), safe_point, concurrency)
                }
            };
            // The first request fails.
            *fail.lock().unwrap() = Some((ranges[0].start_key.clone(), stores[0].address.clone()));
            delete(20).unwrap();
            s.check_destroy_range_req(ranges, &stores);

            // The first task stays, since it did not succeed.
            assert_eq!(ranges[..1].to_vec(), s.load_delete_ranges(redo, 20));

            *fail.lock().unwrap() = None;
            // Delete the remaining range again.
            delete(20).unwrap();
            s.check_destroy_range_req(&ranges[..1], &stores);
            assert!(s.load_delete_ranges(redo, 20).is_empty());
        };

        check(false, &ranges);
        // The first range was the last one deleted successfully.
        ranges.rotate_left(1);
        // Go's redo reads `safePoint - 24h` as a TSO; the done rows' ts of 10
        // sits below it only through the unsigned wrap Go also performs.
        check(true, &ranges);
    }
}

#[test]
fn test_concurrent_delete_ranges() {
    // The parallelization of deleteRanges works.
    let s = create_gc_worker_suite();
    let _history = mock_delete_range_history_jobs();
    s.insert_delete_ranges(&[
        (1, 2, "31", "32", 10),
        (3, 4, "33", "34", 10),
        (5, 6, "35", "36", 15),
        (7, 8, "37", "38", 15),
        (9, 10, "39", "40", 15),
    ]);
    let ranges = s.load_delete_ranges(false, 20);
    assert_eq!(5, ranges.len());

    let mut stores = s.job().get_stores_for_gc(&gc_context()).unwrap();
    assert_eq!(3, stores.len());
    stores.sort_by(|left, right| left.address.cmp(&right.address));

    s.job()
        .delete_ranges(
            &gc_context(),
            20,
            GcConcurrency {
                v: 3,
                is_auto: false,
            },
        )
        .unwrap();
    s.check_destroy_range_req(&ranges, &stores);
    assert!(s.load_delete_ranges(false, 20).is_empty());
}

#[test]
fn test_unsafe_destroy_range_for_raftkv2() {
    let s = create_gc_worker_suite();
    let _raft_kv2 = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/util/IsRaftKv2",
        "return(true)",
    );
    let _history = mock_delete_range_history_jobs();
    s.insert_delete_ranges(&[
        (1, 2, "31", "32", 5),
        (3, 4, "33", "34", 10),
        (5, 6, "35", "36", 15),
        (7, 8, "37", "38", 15),
    ]);
    let ranges = s.load_delete_ranges(false, 20);
    assert_eq!(4, ranges.len());

    let concurrency = GcConcurrency {
        v: 1,
        is_auto: false,
    };
    s.job()
        .delete_ranges(&gc_context(), 8, concurrency)
        .unwrap();
    s.check_destroy_range_req_v2(&ranges[..1]);
    assert_eq!(ranges[1..].to_vec(), s.load_delete_ranges(false, 20));

    s.job()
        .delete_ranges(&gc_context(), 20, concurrency)
        .unwrap();
    s.check_destroy_range_req_v2(&ranges[1..]);

    // raft-kv2 records no done range.
    assert!(s.load_delete_ranges(true, 20).is_empty());
}

#[test]
fn test_leader_tick() {
    let mut s = create_gc_worker_suite_with(60 * MINUTE, MockOptions::default());
    s.set_sync_wait_time(Duration::ZERO);

    let very_long = Duration::from_nanos((GC_DEFAULT_LIFE_TIME * 10) as u64);
    // Avoid failing at the interval check; `lastFinish` is checked by OS time.
    s.worker.last_finish = Instant::now() - very_long;
    // Central mode is configured, and distributed mode runs anyway.
    s.job()
        .save_value_to_sys_table(GC_MODE_KEY, GC_MODE_CENTRAL)
        .unwrap();
    let p = s.create_gc_probe(b"k1");
    s.add_offset(Duration::from_nanos((GC_DEFAULT_LIFE_TIME * 2) as u64));
    let reset_last_run = |s: &Suite| {
        let long_ago =
            get_time_from_ts(s.must_alloc_ts()) - chrono::Duration::from_std(very_long).unwrap();
        s.job().save_time(GC_LAST_RUN_TIME_KEY, long_ago).unwrap();
    };
    let gc_safe_point = |s: &Suite| s.gc_state().gc_safe_point;

    // Skipped while GC is running.
    let before = gc_safe_point(&s);
    s.worker.gc_is_running = true;
    s.worker.leader_tick(&gc_context()).unwrap();
    assert!(s.worker.done_rx.try_recv().is_err());
    s.check_not_collected(&p);
    s.worker.gc_is_running = false;
    reset_last_run(&s);

    // Skipped when prepare fails (disabled GC makes it answer false).
    s.job()
        .save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_FALSE)
        .unwrap();
    s.worker.leader_tick(&gc_context()).unwrap();
    assert!(!s.worker.gc_is_running);
    s.check_not_collected(&p);
    s.job()
        .save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_TRUE)
        .unwrap();
    reset_last_run(&s);

    // Skipped when gcWaitTime has not passed.
    s.worker.last_finish = Instant::now();
    s.worker.leader_tick(&gc_context()).unwrap();
    assert!(!s.worker.gc_is_running);
    s.check_not_collected(&p);
    s.worker.last_finish = Instant::now() - very_long;
    reset_last_run(&s);
    // The skipped tick's prepare advanced PD's txn safe point; move the
    // oracle so the next target is strictly higher.
    s.add_offset(Duration::from_secs(1));
    assert_eq!(before, gc_safe_point(&s));

    // GC runs once every check passes.
    s.worker.leader_tick(&gc_context()).unwrap();
    assert!(s.worker.gc_is_running);
    s.worker
        .done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the GC job finishes")
        .unwrap();
    s.worker.gc_is_running = false;
    s.check_collected(&p);
    let first = gc_safe_point(&s);
    assert!(first > before);

    // Again, so the hand-off between threads is right.
    reset_last_run(&s);
    s.worker.last_finish = Instant::now() - very_long;
    let p = s.create_gc_probe(b"k1");
    s.add_offset(Duration::from_nanos((GC_DEFAULT_LIFE_TIME * 2) as u64));
    s.worker.leader_tick(&gc_context()).unwrap();
    s.worker
        .done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the GC job finishes")
        .unwrap();
    s.worker.gc_is_running = false;
    s.check_collected(&p);
    assert!(gc_safe_point(&s) > first);

    // No other signal.
    assert!(s
        .worker
        .done_rx
        .recv_timeout(Duration::from_secs(1))
        .is_err());
}

/// Go `TestGCWithPendingTxn`. Go's `ServerMinStartTSPath` put into the
/// safe-point KV is skipped: the worker no longer reads it (Go's own TODO says
/// the mock PD ignores it).
#[test]
fn test_gc_with_pending_txn() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut s = create_gc_worker_suite_with(30 * MINUTE, MockOptions::default());
    s.set_sync_wait_time(Duration::ZERO);
    s.job()
        .save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_FALSE)
        .unwrap();

    // Lock the key.
    let mut txn = s.pending_pessimistic_txn(None, b"tk1", b"v1");

    // Prepare to run gc with txn's startTS as the safepoint ts.
    let very_long = chrono::Duration::nanoseconds(GC_DEFAULT_LIFE_TIME * 100);
    s.job()
        .save_time(
            GC_LAST_RUN_TIME_KEY,
            get_time_from_ts(s.must_alloc_ts()) - very_long,
        )
        .unwrap();
    s.worker.last_finish =
        Instant::now() - Duration::from_nanos((GC_DEFAULT_LIFE_TIME * 10) as u64);
    s.add_offset(10 * MINUTE);
    s.job()
        .save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_TRUE)
        .unwrap();
    // Trigger the tick let the gc job start.
    s.leader_tick_and_wait();

    // Go's TODO: the mock PD keeps no `SafePointKV` data, so the commit fails.
    assert!(s.block_on(txn.commit()).is_err());
}

/// Go `TestGCWithPendingTxn2`: two pessimistic locks newer than the job's
/// safe point survive it, and both transactions commit.
#[test]
fn test_gc_with_pending_txn2() {
    let mut s = create_gc_worker_suite_with(10 * MINUTE, MockOptions::default());
    s.set_sync_wait_time(Duration::ZERO);
    s.job()
        .save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_FALSE)
        .unwrap();
    let now = s.must_alloc_ts();

    let very_long = chrono::Duration::nanoseconds(GC_DEFAULT_LIFE_TIME * 100);
    s.job()
        .save_time(
            GC_LAST_RUN_TIME_KEY,
            get_time_from_ts(s.must_alloc_ts()) - very_long,
        )
        .unwrap();
    s.worker.last_finish =
        Instant::now() - Duration::from_nanos((GC_DEFAULT_LIFE_TIME * 10) as u64);
    s.job()
        .save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_TRUE)
        .unwrap();

    // Lock key1 at now, key2 ten seconds later.
    let mut txn = s.pending_pessimistic_txn(Some(now), b"tk1", b"v1");
    // Go `oracle.ComposeTS(ExtractPhysical(now)+10000, ExtractLogical(now))`.
    let start_ts = (((now >> 18) + 10_000) << 18) | (now & ((1 << 18) - 1));
    let mut txn2 = s.pending_pessimistic_txn(Some(start_ts), b"tk2", b"v2");

    // Trigger the tick let the gc job start.
    s.add_offset(5 * MINUTE);
    s.leader_tick_and_wait();

    s.block_on(txn.commit()).unwrap();
    s.block_on(txn2.commit()).unwrap();
}

/// Go `TestSkipGCAndOnlyResolveLock`: with a life time pushing the new safe
/// point below the saved one, the tick skips GC, the lock is not resolved,
/// and the last run time stays.
#[test]
fn test_skip_gc_and_only_resolve_lock() {
    let mut s = create_gc_worker_suite_with(10 * MINUTE, MockOptions::default());
    s.set_sync_wait_time(Duration::ZERO);
    let job = s.job();
    job.save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_FALSE)
        .unwrap();
    let now = s.must_alloc_ts();

    assert_eq!(
        now,
        job.set_gc_worker_service_safe_point(&gc_context(), now)
            .unwrap()
    );
    let very_long = chrono::Duration::nanoseconds(GC_DEFAULT_LIFE_TIME * 100);
    let last_run_time = get_time_from_ts(s.must_alloc_ts()) - very_long;
    let new_gc_life_time: i64 = 24 * 60 * 60 * 1_000_000_000;
    job.save_time(GC_LAST_RUN_TIME_KEY, last_run_time).unwrap();
    job.save_time(
        GC_SAFE_POINT_KEY,
        get_time_from_ts(s.must_alloc_ts()) - chrono::Duration::minutes(10),
    )
    .unwrap();
    job.save_duration(GC_LIFE_TIME_KEY, new_gc_life_time)
        .unwrap();
    s.worker.last_finish =
        Instant::now() - Duration::from_nanos((GC_DEFAULT_LIFE_TIME * 10) as u64);
    s.job()
        .save_value_to_sys_table(GC_ENABLE_KEY, BOOLEAN_TRUE)
        .unwrap();

    // Lock key1.
    let mut txn = s.pending_pessimistic_txn(Some(now), b"tk1", b"v1");

    // Trigger the tick let the gc job start.
    s.add_offset(5 * MINUTE);
    s.worker.leader_tick(&gc_context()).unwrap();

    // The lock has not been resolved.
    s.block_on(txn.commit()).unwrap();

    // GC was skipped.
    let last = s.job().load_time(GC_LAST_RUN_TIME_KEY).unwrap().unwrap();
    assert_eq!(last.timestamp(), last_run_time.timestamp());
}

type ScanLocksFn = Arc<
    dyn Fn(&[kvrpcpb::LockInfo], &[u8]) -> (Vec<kvrpcpb::LockInfo>, Option<KeyLocation>)
        + Send
        + Sync,
>;
type BatchResolveLocksFn = Arc<
    dyn Fn(&[kvrpcpb::LockInfo], Option<KeyLocation>) -> tikv_client::Result<Option<KeyLocation>>
        + Send
        + Sync,
>;

/// Go `mockGCWorkerLockResolver`: the store's resolver, with the scanned
/// locks and their location replaced by `scan_locks` and the resolution by
/// `batch_resolve_locks` when set.
struct MockGcWorkerLockResolver<PdC: tikv_client::PdClient> {
    inner: BaseRegionLockResolver<PdC>,
    scan_locks: Arc<Mutex<Option<ScanLocksFn>>>,
    batch_resolve_locks: Mutex<Option<BatchResolveLocksFn>>,
}

impl<PdC: tikv_client::PdClient> MockGcWorkerLockResolver<PdC> {
    fn new(inner: BaseRegionLockResolver<PdC>) -> Self {
        Self {
            inner,
            scan_locks: Arc::default(),
            batch_resolve_locks: Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl<PdC: tikv_client::PdClient> RegionLockResolver for MockGcWorkerLockResolver<PdC> {
    fn identifier(&self) -> String {
        "gc worker test".to_owned()
    }

    async fn resolve_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        locks: Vec<kvrpcpb::LockInfo>,
        location: Option<KeyLocation>,
    ) -> tikv_client::Result<Option<KeyLocation>> {
        let batch = self.batch_resolve_locks.lock().unwrap().clone();
        match batch {
            Some(batch) => batch(&locks, location),
            None => {
                self.inner
                    .resolve_locks_in_one_region(bo, locks, location)
                    .await
            }
        }
    }

    async fn scan_locks_in_one_region(
        &self,
        bo: &SharedBackoffer,
        key: &[u8],
        end_key: &[u8],
        max_version: u64,
        scan_limit: u32,
    ) -> tikv_client::Result<(Vec<kvrpcpb::LockInfo>, Option<KeyLocation>)> {
        let (mut locks, mut location) = self
            .inner
            .scan_locks_in_one_region(bo, key, end_key, max_version, scan_limit)
            .await?;
        let scan = self.scan_locks.lock().unwrap().clone();
        if let Some(scan) = scan {
            let (mock_locks, mock_location) = scan(&locks, key);
            // Append the mock's locks; use its location.
            locks.extend(mock_locks);
            location = mock_location;
        }
        Ok((locks, location))
    }
}

/// Go `tikv.NewGcResolveLockMaxBackoffer` with a budget that ends at once.
fn small_budget_backoffer(cancellation: tikv_client::async_util::Cancellation) -> SharedBackoffer {
    SharedBackoffer::new(tokio::sync::Mutex::new(
        tikv_client::retry::RetryBackoffer::new(cancellation, 1),
    ))
}

/// Go `tikv.NewRegionVerID(id, confVer, ver)` as a location with no bounds.
fn location_of(id: u64, conf_ver: u64, ver: u64) -> KeyLocation {
    KeyLocation {
        region: tikv_client::RegionVerId { id, conf_ver, ver },
        start_key: Vec::new(),
        end_key: Vec::new(),
    }
}

fn lock(key: &[u8], txn_id: u64, ttl: u64) -> kvrpcpb::LockInfo {
    kvrpcpb::LockInfo {
        key: key.to_vec(),
        lock_version: txn_id,
        lock_ttl: ttl,
        ..kvrpcpb::LockInfo::default()
    }
}

/// Go `TestResolveLockRangeInfine`: a resolution error stops the range.
/// Go also enables client-go's `invalidCacheAndRetry` failpoint; the store's
/// PD keeps no region cache to invalidate.
#[test]
fn test_resolve_lock_range_infine() {
    let s = create_gc_worker_suite();
    let resolver = MockGcWorkerLockResolver::new(BaseRegionLockResolver::new(
        "test",
        (**s.tikv.store()).clone(),
    ));
    *resolver.scan_locks.lock().unwrap() =
        Some(Arc::new(|_, _| (Vec::new(), Some(location_of(0, 0, 0)))));
    // A mock error, to test the backoff.
    *resolver.batch_resolve_locks.lock().unwrap() = Some(Arc::new(|_, _| {
        Err(tikv_client::Error::StringError("mock error".to_owned()))
    }));
    let (_, result) = s.block_on(resolve_locks_for_range(
        tikv_client::async_util::Cancellation::default(),
        &resolver,
        1,
        vec![0],
        vec![1],
        &small_budget_backoffer,
        10,
    ));
    assert!(result.is_err());
}

/// Go `TestResolveLockRangeMeetRegionCacheMiss`: a resolution that answers
/// no location makes the range scan the region again.
#[test]
fn test_resolve_lock_range_meet_region_cache_miss() {
    let s = create_gc_worker_suite();
    let safepoint_ts: u64 = 434_245_550_444_904_450;
    let all_locks = vec![
        // TxnID < safepointTS
        lock(&[1], 434_245_550_444_904_449, 5),
        // safepointTS < TxnID < lowResolveTS, TxnID + TTL < lowResolveTS
        lock(&[2], 434_245_550_445_166_592, 10),
        // safepointTS < TxnID < lowResolveTS, TxnID + TTL > lowResolveTS
        lock(&[3], 434_245_550_445_166_593, 20),
        // TxnID > lowResolveTS
        lock(&[4], 434_245_550_449_099_752, 20),
    ];
    let scan_cnt = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let resolve_cnt = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let resolver = MockGcWorkerLockResolver::new(BaseRegionLockResolver::new(
        "test",
        (**s.tikv.store()).clone(),
    ));
    let region_id = s.init_region().id;
    let scans = Arc::clone(&scan_cnt);
    *resolver.scan_locks.lock().unwrap() = Some(Arc::new(move |_, _| {
        scans.fetch_add(1, Ordering::AcqRel);
        (all_locks.clone(), Some(location_of(region_id, 0, 0)))
    }));
    let resolves = Arc::clone(&resolve_cnt);
    *resolver.batch_resolve_locks.lock().unwrap() = Some(Arc::new(move |_, location| {
        if resolves.fetch_add(1, Ordering::AcqRel) == 0 {
            // The region cache misses: no location, so the region is scanned
            // again (Go invalidates the cached region first).
            return Ok(None);
        }
        Ok(location)
    }));
    let (_, result) = s.block_on(resolve_locks_for_range(
        tikv_client::async_util::Cancellation::default(),
        &resolver,
        safepoint_ts,
        vec![0],
        vec![10],
        &small_budget_backoffer,
        10,
    ));
    result.unwrap();
    assert_eq!(2, resolve_cnt.load(Ordering::Acquire));
    assert_eq!(2, scan_cnt.load(Ordering::Acquire));
}

/// Go `TestResolveLockRangeMeetRegionEnlargeCausedByRegionMerge`, on
/// client-go's mock cluster (Go's `MockTiKV`): the region merges while its
/// locks resolve, and the rescan of the merged region resolves all four.
#[test]
fn test_resolve_lock_range_meet_region_enlarge_caused_by_region_merge() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    use tikv_client::mock::mocktikv::{
        bootstrap_with_multi_stores as mock_bootstrap_with_multi_stores, new_tikv_and_pd_client,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (_rpc, cluster, pd) = new_tikv_and_pd_client("", None).unwrap();
    let (_, _, init_region_id, _) = mock_bootstrap_with_multi_stores(&cluster, 3);
    let store = runtime
        .go_block_on(tikv_client::transaction::Client::new_with_pd_client(
            Arc::new(pd),
            tikv_client::Config::default(),
        ))
        .unwrap();

    // key range: ['' - 'm' - 'z']
    let region2 = cluster.alloc_id();
    let new_peers = cluster.alloc_ids(3);
    cluster.split(init_region_id, region2, b"m", &new_peers, new_peers[0]);

    let resolver = Arc::new(MockGcWorkerLockResolver::new(BaseRegionLockResolver::new(
        "test", store,
    )));
    let region_location = |region: &tikv_client::proto::metapb::Region| {
        let epoch = region.region_epoch.clone().unwrap_or_default();
        location_of(region.id, epoch.conf_ver, epoch.version)
    };
    let region_by_key = {
        let cluster = cluster.clone();
        move |key: &[u8]| {
            let mut encoded = Vec::new();
            tidb_codec::encode_bytes(&mut encoded, key);
            cluster.region_by_key(&encoded).map(|lookup| lookup.0)
        }
    };
    *resolver.scan_locks.lock().unwrap() = Some(Arc::new(move |_, key| {
        let Some(region) = region_by_key(key) else {
            return (Vec::new(), None);
        };
        // First scans: two locks in each region.
        if region.id == init_region_id {
            return (
                vec![lock(b"a", 0, 0), lock(b"b", 0, 0)],
                Some(region_location(&region)),
            );
        }
        if region.id == region2 {
            return (
                vec![lock(b"o", 0, 0), lock(b"p", 0, 0)],
                Some(region_location(&region)),
            );
        }
        (Vec::new(), None)
    }));
    let first_access = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let resolved_lock: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
    let scan_locks = Arc::clone(&resolver.scan_locks);
    let resolved = Arc::clone(&resolved_lock);
    *resolver.batch_resolve_locks.lock().unwrap() = Some(Arc::new(move |locks, location| {
        let location = location.expect("a location");
        if location.region.id == init_region_id && first_access.swap(false, Ordering::AcqRel) {
            // Merge region2 into region1 and answer EpochNotMatch; the mock
            // PD keeps no region cache to update.
            cluster.merge(init_region_id, region2);
            let merged = cluster.region_by_id(init_region_id).unwrap().0;
            let merged_location = region_location(&merged);
            // Region1 now holds all four locks.
            *scan_locks.lock().unwrap() = Some(Arc::new(move |_, key| {
                if key.is_empty() {
                    let locks = vec![
                        lock(b"a", 0, 0),
                        lock(b"b", 0, 0),
                        lock(b"o", 0, 0),
                        lock(b"p", 0, 0),
                    ];
                    if let Some(i) = locks.iter().position(|lock| key <= lock.key.as_slice()) {
                        return (locks[i..].to_vec(), Some(merged_location.clone()));
                    }
                }
                (Vec::new(), None)
            }));
            return Ok(None);
        }
        resolved
            .lock()
            .unwrap()
            .extend(locks.iter().map(|lock| lock.key.clone()));
        Ok(Some(location))
    }));
    let (_, result) = runtime.go_block_on(resolve_locks_for_range(
        tikv_client::async_util::Cancellation::default(),
        resolver.as_ref(),
        1,
        Vec::new(),
        b"z".to_vec(),
        &new_gc_resolve_lock_max_backoffer,
        10,
    ));
    result.unwrap();
    assert_eq!(
        *resolved_lock.lock().unwrap(),
        vec![b"a".to_vec(), b"b".to_vec(), b"o".to_vec(), b"p".to_vec()]
    );
}

/// Go `TestResolveLocksNearTxnSafePoint`: of three pessimistic locks at
/// the txn safe point - 1, at it and + 1, GC resolves only the first. Of three
/// competing lockers one proceeds at once and two wait in the store's lock
/// waiter until the holders commit, then answer a write conflict.
#[test]
fn test_resolve_locks_near_txn_safe_point() {
    let s = create_gc_worker_suite();
    let current_ts = s.must_alloc_ts();
    let txn_safe_point = go_time_to_ts(get_time_from_ts(current_ts) - chrono::Duration::minutes(5));

    let mut txns = Vec::new();
    for (i, start_ts) in [txn_safe_point - 1, txn_safe_point, txn_safe_point + 1]
        .into_iter()
        .enumerate()
    {
        txns.push(s.block_on(async {
            let mut txn = s
                .tikv
                .store()
                .begin_with_options(
                    tikv_client::transaction::TransactionOptions::new_pessimistic()
                        .start_timestamp(
                            <tikv_client::Timestamp as tikv_client::TimestampExt>::from_version(
                                start_ts,
                            ),
                        ),
                )
                .await
                .unwrap();
            txn.lock_keys(vec![format!("k{}", i + 1).into_bytes()])
                .await
                .unwrap();
            txn
        }));
    }

    s.job()
        .resolve_locks(&gc_context(), txn_safe_point, 1)
        .unwrap();

    // Prevent amending lock behavior by making new write to the keys.
    let (results_tx, results_rx) = tidb_goruntime::chan::unbounded();
    for i in 0..3 {
        let store = (**s.tikv.store()).clone();
        let results_tx = results_tx.clone();
        s.tikv.runtime().spawn(async move {
            let mut txn = store.begin_pessimistic().await.unwrap();
            let result = txn
                .lock_keys(vec![format!("k{}", i + 1).into_bytes()])
                .await;
            results_tx.send((result, txn)).unwrap();
        });
    }

    // Only the first transaction in `txns` was rolled back by GC, so one of
    // the competing lockers proceeds while the other two wait.
    let (first, mut first_txn) = results_rx
        .recv_timeout(Duration::from_millis(200))
        .expect("no transaction is resolved, which is not expected");
    first.unwrap();
    assert!(
        results_rx.recv_timeout(Duration::from_millis(50)).is_err(),
        "more than one transaction is resolved, which is not expected"
    );

    let mut txns = txns.into_iter();
    assert!(s.block_on(txns.next().unwrap().commit()).is_err());
    s.block_on(txns.next().unwrap().commit()).unwrap();
    s.block_on(txns.next().unwrap().commit()).unwrap();

    let mut others = vec![];
    for _ in 0..2 {
        let (result, txn) = results_rx
            .recv_timeout(Duration::from_millis(200))
            .expect("not all transactions are finished");
        let error = result.expect_err("a write conflict");
        assert!(
            format!("{error:?}").to_lowercase().contains("conflict"),
            "{error:?}"
        );
        others.push(txn);
    }

    // Clear unfinished transactions.
    s.block_on(first_txn.rollback()).unwrap();
    for mut txn in others {
        s.block_on(txn.rollback()).unwrap();
    }
}

#[test]
fn test_unified_gc_needs_to_wait() {
    if tidb_config_kerneltype::is_classic() {
        // The starter deploy mode exists only in the nextgen kernel.
        return;
    }
    let original = tidb_config_deploymode::get();
    let cases = [
        // (deploy mode, in test, finished first job, expected)
        (tidb_config_deploymode::Mode::Starter, true, false, true),
        (tidb_config_deploymode::Mode::Starter, false, false, false),
        (tidb_config_deploymode::Mode::Starter, false, true, true),
        (tidb_config_deploymode::Mode::Premium, false, false, true),
    ];
    for (mode, in_test, finished, expected) in cases {
        tidb_config_deploymode::set(mode).unwrap();
        let mut s = create_gc_worker_suite();
        s.worker.in_test = in_test;
        s.worker.last_finish = Instant::now();
        s.worker.has_finished_first_gc_job = finished;
        assert_eq!(expected, s.worker.needs_to_wait(), "{mode:?}");
    }
    tidb_config_deploymode::set(original).unwrap();
}

fn make_keyspace(id: u32, name: &str, keyspace_level_gc: bool) -> KeyspaceMeta {
    let management_type = if keyspace_level_gc {
        KEYSPACE_CONFIG_GC_MANAGEMENT_TYPE_KEYSPACE_LEVEL
    } else {
        KEYSPACE_CONFIG_GC_MANAGEMENT_TYPE_UNIFIED
    };
    KeyspaceMeta {
        keyspace: Some(keyspace_meta::Keyspace::Id(id)),
        name: name.to_owned(),
        config: HashMap::from([(
            KEYSPACE_CONFIG_GC_MANAGEMENT_TYPE.to_owned(),
            management_type.to_owned(),
        )]),
        ..KeyspaceMeta::default()
    }
}

struct StubGcV2Manager {
    role: &'static str,
    meta: KeyspaceMeta,
    fail_recycle: bool,
    register_count: Mutex<usize>,
    recycle: Mutex<Vec<u64>>,
}

/// Go's `stubGCV2Manager` embeds a nil `extworkload.Manager`: a call the GC
/// worker does not make panics.
impl tidb_extworkload::Manager for StubGcV2Manager {
    fn role(&self) -> tidb_config::external_workload::ExternalWorkloadRole {
        tidb_config::external_workload::ExternalWorkloadRole(self.role.to_owned())
    }

    fn meta(&self) -> &KeyspaceMeta {
        &self.meta
    }

    fn register_gcv2(
        &self,
        _safe_point: u64,
        _life_time: Duration,
    ) -> Result<(), tidb_extworkload::client::ClientError> {
        *self.register_count.lock().unwrap() += 1;
        Ok(())
    }

    fn recycle_gcv2(&self, safe_point: u64) -> Result<(), tidb_extworkload::client::ClientError> {
        self.recycle.lock().unwrap().push(safe_point);
        if self.fail_recycle {
            return Err(tidb_extworkload::client::ClientError::Other(
                "mock recycle GCV2 failure".to_owned(),
            ));
        }
        Ok(())
    }

    fn close(&self) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn initialize_gcv2(&self, _: Duration) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn abort_gcv2(&self) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn update_gc_life_time(
        &self,
        _: Duration,
    ) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn register_ttl_table_info(
        &self,
        _: i64,
        _: bool,
    ) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn delete_ttl_table_info(&self, _: i64) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn recycle_ttl_task(&self, _: u64) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn update_ttl_job_enable(&self, _: bool) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn register_auto_analyze(&self, _: u64) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
    fn recycle_auto_analyze(&self, _: u64) -> Result<(), tidb_extworkload::client::ClientError> {
        unreachable!()
    }
}

#[test]
fn test_notify_gcv2_after_gc_for_dedicated_worker() {
    const SAFE_POINT: u64 = 123;
    for (name, keyspace_level, fail_recycle, want_recycle) in [
        ("keyspace level GC", true, false, 1),
        ("recycle failure is best effort", true, true, 1),
        ("unified GC", false, false, 0),
    ] {
        let manager = Arc::new(StubGcV2Manager {
            role: tidb_config::external_workload::ROLE_GCV2_WORKER,
            meta: make_keyspace(1, "ks", keyspace_level),
            fail_recycle,
            register_count: Mutex::new(0),
            recycle: Mutex::new(Vec::new()),
        });
        let options = MockOptions::default().with_current_keyspace_meta(Some(manager.meta.clone()));
        let stack = tidb_ddl::embedded_store::in_process_stack_from_image(
            &tidb_pd_client::ClusterSecurity::plaintext(),
            None,
            &options,
        )
        .unwrap();
        tidb_extworkload::set_manager_for_store(Some(manager.clone()));
        job_without_store(
            new_region_lock_resolver(String::new(), &stack.tikv_store),
            &stack.tikv_store,
            "",
        )
        .notify_gcv_2_after_gc(SAFE_POINT);
        tidb_extworkload::set_manager_for_store(None);
        assert_eq!(0, *manager.register_count.lock().unwrap(), "{name}");
        let recycle = manager.recycle.lock().unwrap();
        assert_eq!(want_recycle, recycle.len(), "{name}");
        if want_recycle > 0 {
            assert_eq!(SAFE_POINT, recycle[0], "{name}");
        }
    }
}

/// Go `makeKey`: `key` under keyspace `id`'s txn prefix.
fn make_key(id: u32, key: &str) -> Vec<u8> {
    let mut encoded = vec![b'x'];
    encoded.extend_from_slice(&id.to_be_bytes()[1..]);
    encoded.extend_from_slice(key.as_bytes());
    encoded
}

/// Go `collectAndMergeRanges`: the scan-lock ranges merged where they touch;
/// an empty key stands for the unbounded end.
fn collect_and_merge_ranges(kv: &MockGcWorkerClient) -> Vec<(Vec<u8>, Vec<u8>, u64)> {
    let mut ranges = kv.scan_lock_requests.lock().unwrap().clone();
    ranges.sort_by(|left, right| left.0.cmp(&right.0));
    let mut merged: Vec<(Vec<u8>, Vec<u8>, u64)> = Vec::new();
    for range in ranges {
        match merged.last_mut() {
            Some(previous) if !previous.1.is_empty() && range.0 <= previous.1 => {
                if range.1.is_empty() || range.1 > previous.1 {
                    previous.1 = range.1;
                }
            }
            _ => merged.push(range),
        }
    }
    merged
}

fn scan_lock_count(kv: &MockGcWorkerClient) -> usize {
    kv.scan_lock_requests.lock().unwrap().len()
}

/// Go `createSuiteForTestResolveLocks` with `WithKeyspacesAndCurrentKeyspaceID`.
fn create_gc_worker_suite_with_keyspaces(
    keyspaces: Vec<KeyspaceMeta>,
    current: Option<u32>,
) -> Suite {
    let options = MockOptions::default().with_keyspaces_and_current_keyspace_id(keyspaces, current);
    create_gc_worker_suite_with(DEF_SCHEMA_LEASE, options)
}

fn req(start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>, u64) {
    (start.to_vec(), end.to_vec(), 100)
}

#[test]
fn test_resolve_locks_with_keyspaces_null_keyspace_only() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let s = create_gc_worker_suite_with_keyspaces(Vec::new(), None);
    s.job().resolve_locks(&gc_context(), 100, 1).unwrap();
    // With no keyspace in the cluster at all, nothing is excluded.
    assert_eq!(vec![req(b"", b"")], collect_and_merge_ranges(&s.client));
    assert_eq!(1, scan_lock_count(&s.client));
}

#[test]
fn test_resolve_locks_with_keyspaces_null_keyspace_only_multi_region() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let s = create_gc_worker_suite_with_keyspaces(Vec::new(), None);
    s.split_at_keys(&[b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    s.job().resolve_locks(&gc_context(), 100, 1).unwrap();
    assert_eq!(vec![req(b"", b"")], collect_and_merge_ranges(&s.client));
    assert_eq!(4, scan_lock_count(&s.client));
}

#[test]
fn test_resolve_locks_with_keyspaces_null_keyspace_in_multi_keyspace_environment() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let s = create_gc_worker_suite_with_keyspaces(
        vec![make_keyspace(1, "ks1", true), make_keyspace(3, "ks3", true)],
        None,
    );
    let mut splits = Vec::new();
    for id in 1..=4 {
        splits.push(make_key(id, ""));
        splits.push(make_key(id, "a"));
    }
    splits.extend([b"t1".to_vec(), b"t2".to_vec(), b"m".to_vec()]);
    s.split_at_keys(&splits);
    s.job().resolve_locks(&gc_context(), 100, 2).unwrap();
    // The ranges outside every keyspace.
    assert_eq!(
        vec![req(b"", b"r"), req(b"s", b"x"), req(b"y", b"")],
        collect_and_merge_ranges(&s.client)
    );
    assert_eq!(6, scan_lock_count(&s.client));
}

#[test]
fn test_resolve_locks_with_keyspaces_non_null_keyspace_in_multi_keyspace_environment() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let system = make_keyspace(MAX_KEYSPACE_ID - 1, "SYSTEM", true);
    let s = create_gc_worker_suite_with_keyspaces(
        vec![
            make_keyspace(1, "ks1", true),
            make_keyspace(3, "ks3", true),
            system,
        ],
        Some(MAX_KEYSPACE_ID - 1),
    );
    s.split_at_keys(&[make_key(MAX_KEYSPACE_ID - 1, "a")]);
    s.job().resolve_locks(&gc_context(), 100, 2).unwrap();
    // Go's test documents these physical bounds as the intended wire result;
    // its mock strips prefixes, while this native fixture retains them.
    assert_eq!(
        vec![req(
            &make_key(MAX_KEYSPACE_ID - 1, ""),
            &make_key(MAX_KEYSPACE_ID, "")
        )],
        collect_and_merge_ranges(&s.client)
    );
    assert_eq!(2, scan_lock_count(&s.client));
}

#[test]
fn test_resolve_locks_with_keyspaces_unified_gc_in_mixed_usage() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let s = create_gc_worker_suite_with_keyspaces(
        vec![
            make_keyspace(0, "DEFAULT", false),
            make_keyspace(1, "ks1", true),
            make_keyspace(2, "ks2", false),
            make_keyspace(3, "ks3", true),
            make_keyspace(5, "ks5", false),
            make_keyspace(8, "ks8", true),
        ],
        None,
    );
    let mut splits = vec![b"t1".to_vec(), b"t2".to_vec(), b"m".to_vec()];
    for id in 0..8 {
        splits.push(make_key(id, ""));
        splits.push(make_key(id, "a"));
    }
    s.split_at_keys(&splits);
    s.job().resolve_locks(&gc_context(), 100, 2).unwrap();
    assert_eq!(
        vec![
            req(b"", b"r"),
            req(b"s", b"x"),
            req(b"x\x00\x00\x00", b"x\x00\x00\x01"),
            req(b"x\x00\x00\x02", b"x\x00\x00\x03"),
            req(b"x\x00\x00\x05", b"x\x00\x00\x06"),
            req(b"y", b""),
        ],
        collect_and_merge_ranges(&s.client)
    );
    assert_eq!(12, scan_lock_count(&s.client));
}

#[test]
fn test_resolve_locks_with_keyspaces_unified_gc_with_max_keyspace_id() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let s = create_gc_worker_suite_with_keyspaces(
        vec![make_keyspace(MAX_KEYSPACE_ID, "max", false)],
        None,
    );
    s.split_at_keys(&[
        b"t1".to_vec(),
        b"t2".to_vec(),
        b"m".to_vec(),
        make_key(MAX_KEYSPACE_ID, ""),
        make_key(MAX_KEYSPACE_ID, "a"),
        b"y".to_vec(),
        b"y\x00\x00\x00".to_vec(),
    ]);
    s.job().resolve_locks(&gc_context(), 100, 2).unwrap();
    assert_eq!(
        vec![req(b"", b"r"), req(b"s", b"x"), req(b"x\xff\xff\xff", b"")],
        collect_and_merge_ranges(&s.client)
    );
    // The range ["y", "y\x00\x00\x00") is handled twice, as in Go.
    assert_eq!(10, scan_lock_count(&s.client));
}

fn test_unified_gc_in_multi_batches_of_keyspaces(
    start_id: u32,
    count: u32,
    step: u32,
    load_batch_size: u32,
    expected_batch_count: usize,
) {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut keyspaces = Vec::new();
    let mut splits = vec![b"t1".to_vec(), b"t2".to_vec(), b"m".to_vec()];
    let mut expected = vec![req(b"", b"r"), req(b"s", b"x")];
    for i in 0..count {
        let id = start_id + i * step;
        keyspaces.push(make_keyspace(id, &format!("ks{id}"), false));
        splits.push(make_key(id, ""));
        splits.push(make_key(id, "a"));
        let start = make_key(id, "");
        let end = tikv_client::kv::prefix_next_key(&start);
        let last = expected.last_mut().unwrap();
        if start == last.1 {
            last.1 = end;
        } else {
            expected.push((start, end, 100));
        }
    }
    let last = expected.last_mut().unwrap();
    if last.1.as_slice() >= b"y".as_slice() {
        last.1 = Vec::new();
    } else {
        expected.push(req(b"y", b""));
    }

    let s = create_gc_worker_suite_with_keyspaces(keyspaces, None);
    let _batch_size = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/overrideLoadKeyspacesBatchSize",
        &format!("return({load_batch_size})"),
    );
    let batch_count = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&batch_count);
    let _batch_count = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/getLoadKeyspacesBatchCount",
        move |count| {
            observed.store(
                *count.downcast_mut::<usize>().expect("the batch count"),
                Ordering::Release,
            );
        },
    );
    s.split_at_keys(&splits);
    s.job().resolve_locks(&gc_context(), 100, 10).unwrap();
    assert_eq!(expected, collect_and_merge_ranges(&s.client));
    assert_eq!(count as usize * 2 + 6, scan_lock_count(&s.client));
    assert_eq!(expected_batch_count, batch_count.load(Ordering::Acquire));
}

#[test]
fn test_resolve_locks_with_keyspaces_unified_gc_in_multi_batches_of_keyspaces_8() {
    // Batches: [1,2,3], [4,5,6], [7,8], [].
    test_unified_gc_in_multi_batches_of_keyspaces(1, 8, 1, 3, 4);
}

#[test]
fn test_resolve_locks_with_keyspaces_unified_gc_in_multi_batches_of_keyspaces_last8_step2() {
    // Batches: [max-14, -12, -10], [-8, -6, -4], [-2, max].
    test_unified_gc_in_multi_batches_of_keyspaces(MAX_KEYSPACE_ID - 14, 8, 2, 3, 3);
}

#[test]
fn test_resolve_locks_with_keyspaces_unified_gc_in_multi_batches_of_keyspaces_multiple_of_batch_size(
) {
    // Batches: [1,2,3], [4,5,6], [].
    test_unified_gc_in_multi_batches_of_keyspaces(1, 6, 1, 3, 3);
}

#[test]
fn test_resolve_locks_with_keyspaces_unified_gc_in_multi_batches_of_keyspaces_multiple_of_batch_size_to_end(
) {
    // Batches: [max-5, -4, -3], [-2, -1, max].
    test_unified_gc_in_multi_batches_of_keyspaces(MAX_KEYSPACE_ID - 5, 6, 1, 3, 2);
}

/// Go `runGCJob`'s `mockRunGCJobFail`: the job fails before it starts.
#[test]
fn mock_run_gc_job_fail_fails_the_job() {
    let s = create_gc_worker_suite();
    s.set_sync_wait_time(Duration::ZERO);
    let concurrency = GcConcurrency {
        v: 1,
        is_auto: false,
    };
    let safe_point = s.must_alloc_ts();
    let _guard = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/mockRunGCJobFail",
        "return",
    );
    let error = s
        .job()
        .run_gc_job(&gc_context(), safe_point, concurrency)
        .unwrap_err();
    assert!(
        error.to_string().contains("mock failure of runGCJoB"),
        "{error}"
    );
}

#[test]
fn test_run_gc_job() {
    let s = create_gc_worker_suite();
    s.set_sync_wait_time(Duration::ZERO);
    let job = s.job();
    let concurrency = GcConcurrency {
        v: 1,
        is_auto: false,
    };

    assert!(job.check_use_distributed_gc());
    let safe_point = s.must_alloc_ts();
    // runGCJob does not advance the txn safe point itself.
    let new = s.advance_txn_safe_point(safe_point).new_txn_safe_point;
    assert_eq!(safe_point, new);
    job.run_gc_job(&gc_context(), safe_point, concurrency)
        .unwrap();
    assert_eq!(safe_point, s.gc_state().gc_safe_point);

    job.save_time(GC_SAFE_POINT_KEY, get_time_from_ts(safe_point))
        .unwrap();
    assert_eq!(
        get_time_from_ts(safe_point),
        job.load_time(GC_SAFE_POINT_KEY).unwrap().unwrap()
    );
    assert_eq!(safe_point, s.gc_state().txn_safe_point);

    // A regressing safe point fails.
    assert!(job
        .run_gc_job(&gc_context(), safe_point - 1, concurrency)
        .is_err());

    // Central mode falls back to distributed mode.
    job.save_value_to_sys_table(GC_MODE_KEY, GC_MODE_CENTRAL)
        .unwrap();
    assert!(job.check_use_distributed_gc());

    let p = s.create_gc_probe(b"k1");
    let safe_point = s.must_alloc_ts();
    let new = s.advance_txn_safe_point(safe_point).new_txn_safe_point;
    assert_eq!(safe_point, new);
    job.run_gc_job(&gc_context(), safe_point, concurrency)
        .unwrap();
    s.check_collected(&p);
    assert_eq!(safe_point, s.load_txn_safe_point());
}

/// Go `TestDoGCForOneRegion`.
#[test]
fn test_do_gc_for_one_region() {
    let s = create_gc_worker_suite();
    let region = s.init_region();
    // Go `tikv.NewBackofferWithVars(ctx, gcOneRegionMaxBackoff, nil)`.
    let do_gc = || {
        let backoffer = tikv_client::retry::RetryBackoffer::new(Default::default(), 20_000);
        let bo = SharedBackoffer::new(tokio::sync::Mutex::new(backoffer));
        s.job().do_gc_for_region(bo, s.must_alloc_ts(), &region)
    };

    let p = s.create_gc_probe(b"k1");
    let region_error = do_gc().unwrap();
    assert_eq!(None, region_error);
    s.check_collected(&p);

    // Go `failpoint.Enable("tikvclient/tikvStoreSendReqResult", ...)`.
    let scenario = fail::FailScenario::setup();
    fail::cfg("tikvStoreSendReqResult", "return(timeout)").unwrap();
    assert!(do_gc().is_err());
    fail::remove("tikvStoreSendReqResult");

    fail::cfg("tikvStoreSendReqResult", "return(GCNotLeader)").unwrap();
    let region_error = do_gc().unwrap();
    assert!(region_error.unwrap().not_leader.is_some());
    fail::remove("tikvStoreSendReqResult");

    fail::cfg("tikvStoreSendReqResult", "return(GCServerIsBusy)").unwrap();
    let region_error = do_gc().unwrap();
    assert!(region_error.unwrap().server_is_busy.is_some());
    fail::remove("tikvStoreSendReqResult");
    scenario.teardown();
}

/// Go's lock resolver without locks: `mockGCWorkerLockResolver` whose scans
/// find none.
fn lockless_resolver(s: &Suite) -> Arc<dyn RegionLockResolver> {
    Arc::new(MockGcWorkerLockResolver::new(BaseRegionLockResolver::new(
        "test",
        (**s.tikv.store()).clone(),
    )))
}

/// Go `TestRunGCJobAPI`.
#[test]
fn test_run_gc_job_api() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let s = create_gc_worker_suite();
    let p = s.create_gc_probe(b"k1");
    let safe_point = s.must_alloc_ts();
    s.set_sync_wait_time(Duration::ZERO);
    run_gc_job(
        &gc_context(),
        lockless_resolver(&s),
        &s.tikv,
        safe_point,
        "mock",
        1,
    )
    .unwrap();
    s.check_collected(&p);
    assert_eq!(safe_point, s.load_txn_safe_point());
}

/// Go `TestRunDistGCJobAPI`.
#[test]
fn test_run_dist_gc_job_api() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let s = create_gc_worker_suite();
    let safe_point = s.must_alloc_ts();
    s.set_sync_wait_time(Duration::ZERO);
    run_distributed_gc_job(
        &gc_context(),
        lockless_resolver(&s),
        &s.tikv,
        safe_point,
        "mock",
        1,
    )
    .unwrap();
    assert_eq!(safe_point, s.gc_state().gc_safe_point);
    assert_eq!(safe_point, s.load_txn_safe_point());
}

#[test]
fn test_set_service_safe_point() {
    let s = create_gc_worker_suite();
    let job = s.job();
    let must_set_tidb = |safe_point: u64, expected_min: u64| {
        assert_eq!(
            expected_min,
            job.set_gc_worker_service_safe_point(&gc_context(), safe_point)
                .unwrap()
        );
    };
    let min_service_safe_point = || {
        s.tikv
            .update_service_gc_safe_point(&gc_context(), "test", 0, 0)
            .unwrap()
    };
    let must_update = |service: &str, safe_point: u64, expected_min: u64| {
        assert_eq!(
            expected_min,
            s.tikv
                .update_service_gc_safe_point(&gc_context(), service, i64::MAX, safe_point)
                .unwrap()
        );
    };
    let must_remove = |service: &str, safe_point: u64, expected_min: u64| {
        assert_eq!(
            expected_min,
            s.tikv
                .update_service_gc_safe_point(&gc_context(), service, 0, safe_point)
                .unwrap()
        );
    };

    // Safe point calculations are based on time rather than ts value.
    let mut safe_point = s.must_alloc_ts();
    must_set_tidb(safe_point, safe_point);
    assert_eq!(safe_point, min_service_safe_point());

    // Advance the service safe point.
    safe_point += 100;
    must_set_tidb(safe_point, safe_point);
    assert_eq!(safe_point, min_service_safe_point());

    // A greater safe point of another service does not matter.
    safe_point += 100;
    must_update("svc1", safe_point + 10, safe_point - 100);
    must_set_tidb(safe_point, safe_point);
    assert_eq!(safe_point, min_service_safe_point());

    // A smaller safe point of another service holds GC back.
    safe_point += 100;
    must_update("svc1", safe_point - 10, safe_point - 100);
    must_set_tidb(safe_point, safe_point - 10);
    assert_eq!(safe_point - 10, min_service_safe_point());

    // Removing the minimum: the compatible wrapper around GC barriers keeps
    // "gc_worker" blocked at `safePoint - 10`.
    must_remove("svc1", safe_point - 10, safe_point - 10);
    assert_eq!(safe_point - 10, min_service_safe_point());
    must_set_tidb(safe_point, safe_point);

    // Many safe points.
    safe_point += 100;
    for i in 0..10u64 {
        must_update(&format!("svc{i}"), safe_point + i * 10, safe_point - 100);
    }
    must_set_tidb(safe_point + 50, safe_point);
}

#[test]
fn test_start_with_run_gc_job_failures() {
    let s = create_gc_worker_suite();
    let done = s.worker.done_tx.clone();
    let handle = s.worker.start();
    // The worker survives failing jobs.
    for _ in 0..3 {
        done.send(Err(GcError::new("mock error"))).unwrap();
    }
    tidb_goruntime::proc::sleep(Duration::from_millis(100));
    handle.close();
    drop(handle);
}

/// Go `infosync.PutRuleBundles` of a non-empty bundle for each table.
fn put_rule_bundles(table_ids: &[i64]) {
    let settings = tidb_model::PlacementSettings {
        primary_region: "r1".into(),
        regions: "r1, r2".into(),
        ..Default::default()
    };
    let bundles: Vec<_> = table_ids
        .iter()
        .map(|&id| {
            let mut bundle = tidb_placement::new_bundle_from_options(Some(&settings)).unwrap();
            bundle.id = tidb_placement::group_id(id);
            bundle
        })
        .collect();
    info_syncer::put_rule_bundles(&bundles).unwrap();
    for &id in table_ids {
        assert!(has_rule_bundle(id));
    }
}

/// Go `!infosync.GetRuleBundle(ctx, placement.GroupID(id)).IsEmpty()`.
fn has_rule_bundle(table_id: i64) -> bool {
    !info_syncer::get_rule_bundle(&tidb_placement::group_id(table_id))
        .unwrap()
        .is_empty()
}

fn del_range(job_id: i64, element_id: i64) -> DelRangeTask {
    DelRangeTask {
        job_id,
        element_id,
        start_key: Vec::new(),
        end_key: Vec::new(),
    }
}

/// Go `TestGCPlacementRules`. Go counts the deletions with a failpoint its
/// product code no longer has; putting the bundle back shows the second call
/// deletes nothing.
#[test]
fn test_gc_placement_rules() {
    let s = create_gc_worker_suite();
    let _history = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJobForGC",
        "return(10)",
    );
    put_rule_bundles(&[10]);

    let cache = Mutex::new(std::collections::HashSet::new());
    let range = del_range(1, 10);
    s.job().do_gc_placement_rules(&range, &cache).unwrap();
    assert!(cache.lock().unwrap().contains(&10));
    assert!(!has_rule_bundle(10));

    // The same table id again is skipped.
    put_rule_bundles(&[10]);
    s.job().do_gc_placement_rules(&range, &cache).unwrap();
    assert!(cache.lock().unwrap().contains(&10));
    assert!(has_rule_bundle(10));
}

/// A dropped table's delete-range task whose label-rule delete fails (a
/// rule the PD journal cutover held back) stays pending, and completes once
/// the delete goes through.
#[test]
fn a_failed_label_rule_delete_keeps_its_delete_range_task() {
    let s = create_gc_worker_suite();
    let _history = mock_delete_range_history_jobs();
    s.insert_delete_ranges(&[(1, 2, "31", "32", 10)]);
    let concurrency = GcConcurrency { v: 1, is_auto: false };
    let hold = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/gcworker/holdLabelDelete", "return(1)");
    s.job().delete_ranges(&gc_context(), 20, concurrency).unwrap();
    assert_eq!(s.load_delete_ranges(false, 20).len(), 1, "the task stays pending");
    drop(hold);
    s.job().delete_ranges(&gc_context(), 20, concurrency).unwrap();
    assert!(s.load_delete_ranges(false, 20).is_empty());
}

#[test]
fn test_gc_label_rules() {
    let s = create_gc_worker_suite();
    let _history = mock_delete_range_history_jobs();
    s.job().do_gc_label_rules(&del_range(1, 1)).unwrap();
}

/// Go `doGCLabelRules` deletes the label rules of a dropped table and of a
/// dropped materialized view, its log and its shadow table.
#[test]
fn the_label_rules_of_a_dropped_materialized_view_are_deleted() {
    use tidb_model::ActionType;
    let s = create_gc_worker_suite();
    let manager = info_syncer::label_rule_manager();
    for (job_id, (action, deletes)) in (9001..).zip([
        (ActionType::ACTION_DROP_TABLE, true),
        (ActionType::ACTION_DROP_MATERIALIZED_VIEW, true),
        (ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG, true),
        (ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW, true),
        (ActionType::ACTION_TRUNCATE_TABLE, false),
    ]) {
        let mut rule = tidb_ddl_label::Rule::new();
        rule.labels = vec![tidb_ddl_label::RegionLabel {
            key: "merge_option".to_owned(),
            value: "allow".to_owned(),
            ..Default::default()
        }]
        .into();
        rule.reset(&tidb_ddl_label::CodecV1, "db", "mv", "", &[30]);
        let rule_id = rule.id.clone();
        manager.put_label_rule(&rule).unwrap();
        let mut job = tidb_model::Job::default();
        job.version = tidb_model::job_enums::get_job_ver_in_use();
        job.id = job_id;
        job.type_ = action;
        job.table_id = 30;
        job.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropTableArgs {
            old_rule_ids: vec![rule_id.clone()],
            ..Default::default()
        })));
        s.add_history_ddl_job(job);
        s.job().do_gc_label_rules(&del_range(job_id, 1)).unwrap();
        assert_eq!(
            manager.get_label_rules(&[rule_id]).unwrap().is_empty(),
            deletes,
            "{action:?}"
        );
    }
}

#[test]
fn test_calc_delete_range_concurrency() {
    let cases = [
        ("Auto: Low concurrency, few ranges", 16, true, 50_000, 1),
        (
            "Auto: High concurrency, many ranges",
            400,
            true,
            1_000_000,
            10,
        ),
        ("Auto: High concurrency, few ranges", 400, true, 50_000, 1),
        ("Auto: Low concurrency, many ranges", 16, true, 1_000_000, 4),
        ("Non-auto: Low concurrency", 16, false, 1_000_000, 4),
        ("Non-auto: High concurrency", 400, false, 50_000, 100),
        ("Edge case: Zero concurrency", 0, true, 100_000, 1),
        ("Edge case: Zero ranges", 100, true, 0, 1),
        ("Large range number", 400, true, 10_000_000, 100),
        ("Exact RequestsPerThread", 400, true, 200_000, 2),
    ];
    for (name, v, is_auto, range_num, expected) in cases {
        let result = calc_delete_range_concurrency(GcConcurrency { v, is_auto }, range_num);
        assert_eq!(expected, result, "{name}");
        assert!(result >= 1, "{name}");
    }
}

#[test]
fn leader_desc_renders_the_start_time_as_go_time_string() {
    use chrono::TimeZone;
    let time = chrono::Local
        .with_ymd_and_hms(2026, 10, 19, 12, 12, 25)
        .unwrap()
        + chrono::Duration::microseconds(258_428);
    let rendered = go_time_string(time);
    // The fraction loses its trailing zeros; the offset and a zone name follow.
    assert!(
        rendered.starts_with("2026-10-19 12:12:25.258428 "),
        "{rendered}"
    );
    assert_eq!(4, rendered.split(' ').count(), "{rendered}");
    let whole = chrono::Local
        .with_ymd_and_hms(2026, 10, 19, 12, 12, 25)
        .unwrap();
    assert!(
        go_time_string(whole).starts_with("2026-10-19 12:12:25 "),
        "a whole second prints no fraction"
    );
}

/// Go `zzprobe/o15_keyspace_codec.TestNamedGCRequests`: dropped-table range
/// destruction carries API V2 physical bounds, including the keyspace end.
#[test]
fn test_named_gc_requests() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = requests.clone();
    let options =
        MockOptions::default().with_current_keyspace_meta(Some(make_keyspace(7, "tenant", true)));
    let stack = tidb_ddl::embedded_store::in_process_stack_from_image(
        &tidb_pd_client::ClusterSecurity::plaintext(),
        None,
        &options,
    )
    .unwrap();
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        if let Some(request) = request
            .as_any()
            .downcast_ref::<kvrpcpb::UnsafeDestroyRangeRequest>()
        {
            captured.lock().unwrap().push(request.clone());
        }
    })));
    let job = job_without_store(
        new_region_lock_resolver(String::new(), &stack.tikv_store),
        &stack.tikv_store,
        "",
    );
    for end in [b"z".as_slice(), b""] {
        job.do_unsafe_destroy_range_request(&gc_context(), b"a", end)
            .unwrap();
    }
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (request, end) in requests
        .iter()
        .zip([b"x\x00\x00\x07z".as_slice(), b"x\x00\x00\x08"])
    {
        assert_eq!(request.start_key, b"x\x00\x00\x07a");
        assert_eq!(request.end_key, end);
        let context = request.context.as_ref().unwrap();
        assert_eq!(context.api_version, kvrpcpb::ApiVersion::V2 as i32);
        assert_eq!(
            context.keyspace,
            Some(kvrpcpb::context::Keyspace::KeyspaceId(7))
        );
    }
}

/// Go `TestGCPlacementRulesForMaterializedViewOutOfPlaceCutover`'s table
/// cases.
#[test]
fn test_gc_placement_rules_for_materialized_view_out_of_place_cutover() {
    let cases: [(&str, &str, Vec<i64>, Vec<i64>); 3] = [
        ("without log", "mview-cutover:20:30", vec![20], vec![30, 50]),
        (
            "with log",
            "mview-cutover:20:30:40",
            vec![20, 40],
            vec![30, 50],
        ),
        (
            "cancelled",
            "mview-cutover:20:30:40:50",
            vec![50],
            vec![20, 30, 40],
        ),
    ];
    let s = create_gc_worker_suite();
    for (name, history_job, retired, preserved) in cases {
        let tiflash = Arc::new(tiflash_manager::MockTiFlash::new());
        info_syncer::set_mock_tiflash(Arc::clone(&tiflash));
        let _history = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJobForGC",
            &format!("return({history_job:?})"),
        );
        let tables = [retired.as_slice(), preserved.as_slice()].concat();
        put_rule_bundles(&tables);
        for &id in &tables {
            tiflash_manager::configure_tiflash_pd_for_table(id, 1, &[]).unwrap();
        }
        let cache = Mutex::new(std::collections::HashSet::new());
        s.job()
            .do_gc_placement_rules(&del_range(1, retired[0]), &cache)
            .unwrap();
        let cache = cache.lock().unwrap();
        for (ids, kept) in [(&retired, false), (&preserved, true)] {
            for &id in ids {
                assert_eq!(cache.contains(&id), !kept, "{name}: {id}");
                assert_eq!(has_rule_bundle(id), kept, "{name}: {id}");
                let rule = tiflash.get_placement_rule(&tiflash_manager::make_rule_id(id));
                assert_eq!(rule.is_some(), kept, "{name}: {id}");
            }
        }
        tiflash.close_status_server();
    }
}

/// Go `TestGCPlacementRulesForCreateMaterializedViewRollback`: a rolled-back
/// CREATE MATERIALIZED VIEW, a dropped materialized view or log, and an
/// out-of-place cutover each empty the retired table's bundle; a cutover
/// keeps its shadow table's.
#[test]
fn test_gc_placement_rules_for_create_materialized_view_rollback() {
    let s = create_gc_worker_suite();
    for (history_job, table_id, shadow_table_id) in [
        ("create-mv-rollback:20", 20, None),
        ("drop-mview:20", 20, None),
        ("drop-mlog:30", 30, None),
        ("mview-cutover:40:41", 40, Some(41)),
    ] {
        let _history = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJobForGC",
            &format!("return({history_job:?})"),
        );
        put_rule_bundles(&[table_id]);
        put_rule_bundles(shadow_table_id.as_slice());
        let cache = Mutex::new(std::collections::HashSet::new());
        s.job()
            .do_gc_placement_rules(&del_range(1, table_id), &cache)
            .unwrap();
        assert!(cache.lock().unwrap().contains(&table_id), "{history_job}");
        assert!(!has_rule_bundle(table_id), "{history_job}");
        assert!(shadow_table_id.is_none_or(has_rule_bundle), "{history_job}");
    }
}

/// Go master `gcAffinityMockPDClient` (6cc48a0c639).
#[derive(Default)]
struct GcAffinityMockPdClient {
    groups: Mutex<BTreeMap<String, usize>>,
    delete_err: Mutex<Option<tidb_domain_affinity::PdHttpError>>,
    prefix_err: Mutex<Option<tidb_domain_affinity::PdHttpError>>,
    delete_hook: Mutex<Option<Arc<dyn Fn(&[String]) + Send + Sync>>>,
    delete_calls: AtomicUsize,
    prefix_calls: AtomicUsize,
}

impl GcAffinityMockPdClient {
    fn seed(&self, ids: &[&str]) {
        let mut groups = self.groups.lock().unwrap();
        for id in ids {
            groups.insert((*id).to_owned(), 1);
        }
    }
    fn has(&self, id: &str) -> bool {
        self.groups.lock().unwrap().contains_key(id)
    }
    fn states(
        &self,
        ids: impl Iterator<Item = String>,
    ) -> tidb_domain_affinity::AffinityGroupStates {
        let groups = self.groups.lock().unwrap();
        ids.filter_map(|id| {
            groups.get(&id).map(|count| {
                let mut state = tidb_domain_affinity::AffinityGroupState::default();
                state.affinity_group.id = id.clone();
                state.range_count = *count as i64;
                (id, state)
            })
        })
        .collect()
    }
}

impl tidb_domain_affinity::PdAffinityClient for GcAffinityMockPdClient {
    fn create_affinity_groups(
        &self,
        groups: &tidb_domain_affinity::AffinityGroups,
        _: bool,
        _: &BTreeMap<String, String>,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        {
            let mut held = self.groups.lock().unwrap();
            for (id, ranges) in groups {
                held.insert(id.clone(), ranges.len());
            }
        }
        Ok(self.states(groups.keys().cloned()))
    }
    fn get_affinity_groups(
        &self,
        ids: &[String],
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        Ok(self.states(ids.iter().cloned()))
    }
    fn get_affinity_groups_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        self.prefix_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = self.prefix_err.lock().unwrap().clone() {
            return Err(error);
        }
        let ids: Vec<String> = self
            .groups
            .lock()
            .unwrap()
            .keys()
            .filter(|id| id.starts_with(prefix))
            .cloned()
            .collect();
        Ok(self.states(ids.into_iter()))
    }
    /// Go's embedded nil `pdhttp.Client`: never called.
    fn get_region_label_rules_by_ids(
        &self,
        _: &[String],
    ) -> Result<Vec<tidb_domain_affinity::LabelRule>, tidb_domain_affinity::PdHttpError> {
        unreachable!("GetRegionLabelRulesByIDs")
    }

    fn update_affinity_group_policies(
        &self,
        ids: &[String],
        _: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        Ok(self.states(ids.iter().cloned()))
    }
    fn batch_delete_affinity_groups(
        &self,
        ids: &[String],
        _: bool,
    ) -> Result<(), tidb_domain_affinity::PdHttpError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        let hook = self.delete_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(ids);
        }
        if let Some(error) = self.delete_err.lock().unwrap().clone() {
            return Err(error);
        }
        let mut groups = self.groups.lock().unwrap();
        for id in ids {
            groups.remove(id);
        }
        Ok(())
    }
}

/// Go `encodeDecodeJob`: the job as the history stores it.
fn encode_decode_job(mut job: tidb_model::Job) -> tidb_model::Job {
    let mut decoded = tidb_model::Job::default();
    decoded.decode(&job.encode(true).unwrap()).unwrap();
    decoded
}

/// Go `fmt.Errorf("request pd http api failed with status: ...")`.
fn pd_http_error(status: &str, body: &str) -> tidb_domain_affinity::PdHttpError {
    tidb_domain_affinity::PdHttpError::Message(format!(
        "request pd http api failed with status: '{status}', body: '{body}'"
    ))
}

/// A finished DROP TABLE history job of `table_id` with `affinity`.
fn drop_table_history_job(
    job_id: i64,
    table_id: i64,
    affinity: Option<&str>,
    old_partition_ids: Vec<i64>,
) -> tidb_model::Job {
    let mut job = tidb_model::Job::default();
    job.version = tidb_model::JobVersion::V2;
    job.id = job_id;
    job.type_ = tidb_model::ActionType::ACTION_DROP_TABLE;
    job.table_id = table_id;
    job.binlog_info = Some(tidb_model::GoShared::new(tidb_model::HistoryInfo::default()));
    let info = tidb_model::TableInfo {
        id: table_id,
        affinity: affinity
            .and_then(|level| tidb_model::new_table_affinity_info_with_level(level).unwrap())
            .map(tidb_model::GoShared::new),
        ..Default::default()
    };
    job.finish_table_job(
        tidb_model::JobState::DONE,
        tidb_model::SchemaState::NONE,
        1,
        Some(tidb_model::GoShared::new(info)),
    );
    job.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropTableArgs {
        old_partition_ids,
        ..Default::default()
    })));
    encode_decode_job(job)
}

/// Go master `TestDoGCAffinityGroups` (6cc48a0c639): a retired job's groups
/// go once per job and GC round; a non-affinity job asks PD nothing; a
/// transient failure is cached for the round and retried by the next one;
/// an older PD without the API does not block GC.
#[test]
fn test_do_gc_affinity_groups() {
    let s = create_gc_worker_suite();
    let cli = Arc::new(GcAffinityMockPdClient::default());
    tidb_domain_affinity::init_manager(Some(
        Arc::clone(&cli) as Arc<dyn tidb_domain_affinity::PdAffinityClient>
    ));
    let current_job = Arc::new(Mutex::new(None::<tidb_model::Job>));
    let _history = {
        let current_job = Arc::clone(&current_job);
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob",
            move |arg| {
                let (_, dst) = arg
                    .downcast_mut::<(i64, Option<tidb_model::Job>)>()
                    .expect("(job id, job)");
                *dst = current_job.lock().unwrap().clone();
            },
        )
    };
    let range = del_range;
    let codec = s.tikv.store().keyspace();
    let table_group = |id| tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, id);
    let partition_group =
        |id, part| tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, id, part);

    // A non-affinity table makes zero PD calls.
    *current_job.lock().unwrap() = Some(drop_table_history_job(101, 10, None, vec![11]));
    let cache = Mutex::new(HashMap::new());
    s.job()
        .do_gc_affinity_groups(&range(101, 1), &cache)
        .unwrap();
    assert_eq!(cli.delete_calls.load(Ordering::SeqCst), 0);
    assert!(cache.lock().unwrap().contains_key(&101));

    // A dropped partitioned table, deduplicated by job across its ranges.
    let (g1, g2) = (partition_group(20, 21), partition_group(20, 22));
    cli.seed(&[&g1, &g2]);
    *current_job.lock().unwrap() = Some(drop_table_history_job(
        102,
        20,
        Some("partition"),
        vec![21, 22],
    ));
    let cache = Mutex::new(HashMap::new());
    let before = cli.delete_calls.load(Ordering::SeqCst);
    for element_id in 1..=8 {
        s.job()
            .do_gc_affinity_groups(&range(102, element_id), &cache)
            .unwrap();
    }
    assert_eq!(cli.delete_calls.load(Ordering::SeqCst), before + 1);
    assert!(!cli.has(&g1) && !cli.has(&g2));

    // A transient PD error is cached within the round, retried by the next.
    let g40 = table_group(40);
    cli.seed(&[&g40]);
    *current_job.lock().unwrap() = Some(drop_table_history_job(107, 40, Some("table"), Vec::new()));
    *cli.delete_err.lock().unwrap() = Some(pd_http_error("503 Service Unavailable", "busy"));
    let before = cli.delete_calls.load(Ordering::SeqCst);
    let same_round: GcAffinityJobCache = Mutex::new(HashMap::new());
    s.job()
        .do_gc_affinity_groups(&range(107, 1), &same_round)
        .unwrap_err();
    assert!(same_round.lock().unwrap()[&107]
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .is_err());
    assert!(cli.has(&g40));
    s.job()
        .do_gc_affinity_groups(&range(107, 2), &same_round)
        .unwrap_err();
    assert_eq!(
        cli.delete_calls.load(Ordering::SeqCst),
        before + 1,
        "the cached failure issues no other PD call"
    );
    *cli.delete_err.lock().unwrap() = None;
    let next_round: GcAffinityJobCache = Mutex::new(HashMap::new());
    s.job()
        .do_gc_affinity_groups(&range(107, 1), &next_round)
        .unwrap();
    assert!(next_round.lock().unwrap()[&107]
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .is_ok());
    assert!(!cli.has(&g40));

    // An older PD without the affinity API (404) does not block GC.
    let not_found = pd_http_error("404 Not Found", "404 page not found");
    let g41 = table_group(41);
    cli.seed(&[&g41]);
    *current_job.lock().unwrap() = Some(drop_table_history_job(108, 41, Some("table"), Vec::new()));
    *cli.delete_err.lock().unwrap() = Some(not_found.clone());
    let cache: GcAffinityJobCache = Mutex::new(HashMap::new());
    s.job()
        .do_gc_affinity_groups(&range(108, 1), &cache)
        .unwrap();
    *cli.delete_err.lock().unwrap() = None;
    assert!(cache.lock().unwrap()[&108]
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .is_ok());

    // DROP DATABASE lists the namespace's groups; an older PD's 404 there too.
    let mut drop_db = tidb_model::Job::default();
    drop_db.version = tidb_model::JobVersion::V2;
    drop_db.id = 1080;
    drop_db.type_ = tidb_model::ActionType::ACTION_DROP_SCHEMA;
    drop_db.state = tidb_model::JobState::DONE;
    drop_db.fill_finished_args(Some(tidb_model::GoShared::new(
        tidb_model::DropSchemaArgs {
            all_dropped_table_ids: tidb_model::GoField::new(vec![41_i64].into()),
            has_affinity_tables: tidb_model::GoField::new(Some(true)),
            ..Default::default()
        },
    )));
    *current_job.lock().unwrap() = Some(encode_decode_job(drop_db));
    *cli.prefix_err.lock().unwrap() = Some(not_found);
    s.job()
        .do_gc_affinity_groups(&range(1080, 1), &Mutex::new(HashMap::new()))
        .unwrap();
    *cli.prefix_err.lock().unwrap() = None;
    // With PD answering, the dropped table's group goes.
    s.job()
        .do_gc_affinity_groups(&range(1080, 1), &Mutex::new(HashMap::new()))
        .unwrap();
    assert!(!cli.has(&g41));

    // Per-job locking (matching Go's `sync.Map` of `*gcAffinityJobState`):
    // concurrent delete-range workers for different jobs do not block one
    // another while waiting on PD, while concurrent workers for the same job
    // synchronize on its state and issue a single PD deletion.
    let (g50, g60) = (table_group(50), table_group(60));
    cli.seed(&[&g50, &g60]);
    let jobs_by_id: Arc<HashMap<i64, tidb_model::Job>> = Arc::new(
        [
            (
                201,
                drop_table_history_job(201, 50, Some("table"), Vec::new()),
            ),
            (
                202,
                drop_table_history_job(202, 60, Some("table"), Vec::new()),
            ),
        ]
        .into_iter()
        .collect(),
    );
    drop(_history);
    let _history_by_id = {
        let jobs_by_id = Arc::clone(&jobs_by_id);
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob",
            move |arg| {
                let (job_id, dst) = arg
                    .downcast_mut::<(i64, Option<tidb_model::Job>)>()
                    .expect("(job id, job)");
                *dst = jobs_by_id.get(job_id).cloned();
            },
        )
    };
    let rendezvous = Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
    {
        let rendezvous = Arc::clone(&rendezvous);
        *cli.delete_hook.lock().unwrap() = Some(Arc::new(move |_| {
            let (lock, cvar) = &*rendezvous;
            let mut arrived = lock.lock().unwrap();
            *arrived += 1;
            if *arrived >= 2 {
                cvar.notify_all();
                return;
            }
            let (arrived, timeout) = cvar
                .wait_timeout_while(arrived, Duration::from_secs(2), |count| *count < 2)
                .unwrap();
            assert!(
                !timeout.timed_out() && *arrived >= 2,
                "second job was blocked by global cache lock"
            );
        }));
    }
    let concurrent_cache: GcAffinityJobCache = Mutex::new(HashMap::new());
    let before = cli.delete_calls.load(Ordering::SeqCst);
    let job = s.job();
    std::thread::scope(|scope| {
        let cache = &concurrent_cache;
        let t1 = scope.spawn(move || job.do_gc_affinity_groups(&range(201, 1), cache));
        let t2 = scope.spawn(move || job.do_gc_affinity_groups(&range(202, 1), cache));
        let t3 = scope.spawn(move || job.do_gc_affinity_groups(&range(201, 2), cache));
        t1.join().unwrap().unwrap();
        t2.join().unwrap().unwrap();
        t3.join().unwrap().unwrap();
    });
    *cli.delete_hook.lock().unwrap() = None;
    assert_eq!(
        cli.delete_calls.load(Ordering::SeqCst),
        before + 2,
        "exactly one PD delete per distinct job"
    );
    assert!(!cli.has(&g50) && !cli.has(&g60));
    tidb_domain_affinity::init_manager(None);
}

/// The history a GC affinity test hands the worker (Go's `currentJob`).
fn mock_affinity_history_job(job: tidb_model::Job) -> impl Drop {
    tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob",
        move |arg| {
            let (_, dst) = arg
                .downcast_mut::<(i64, Option<tidb_model::Job>)>()
                .expect("(job id, job)");
            *dst = Some(job.clone());
        },
    )
}

/// Go `decodeStoredJob`: a history job of the given raw arguments.
fn stored_job(
    version: tidb_model::JobVersion,
    id: i64,
    type_: tidb_model::ActionType,
    state: tidb_model::JobState,
    table_id: i64,
    raw_args: &str,
) -> tidb_model::Job {
    let mut job = tidb_model::Job::default();
    (job.version, job.id, job.type_, job.state, job.table_id) =
        (version, id, type_, state, table_id);
    job.raw_args = Some(tidb_model::PersistedRawJson::from_string(raw_args.to_owned()).unwrap());
    let mut decoded = tidb_model::Job::default();
    decoded.decode(&job.encode(false).unwrap()).unwrap();
    decoded
}

/// Go `TestDoGCAffinityGroups`' "mview cutover V1 slot 12 and V2
/// compatibility": only a finished cutover that recorded
/// `OldMViewHasAffinity` retires a group, and only the old view's.
#[test]
fn test_do_gc_affinity_groups_of_a_materialized_view_cutover() {
    use tidb_model::{JobState, JobVersion};
    let s = create_gc_worker_suite();
    let cli = Arc::new(GcAffinityMockPdClient::default());
    tidb_domain_affinity::init_manager(Some(
        Arc::clone(&cli) as Arc<dyn tidb_domain_affinity::PdAffinityClient>
    ));
    let codec = s.tikv.store().keyspace();
    let group = |id| tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, id);
    let (old_mview, shadow, old_mlog) = (group(3301), group(3302), group(3303));
    let cutover = tidb_model::ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER;
    let job = |version, id, state, raw_args: &str| {
        stored_job(version, id, cutover, state, 3301, raw_args)
    };
    let gc = |id| {
        s.job()
            .do_gc_affinity_groups(&del_range(id, 1), &Mutex::new(HashMap::new()))
    };

    // The 12-slot V1 layout; PD fails once.
    cli.seed(&[&old_mview, &shadow, &old_mlog]);
    let raw = "[3301,3302,1,0,false,null,false,null,null,3303,0,true]";
    let history = mock_affinity_history_job(job(JobVersion::V1, 109, JobState::DONE, raw));
    *cli.delete_err.lock().unwrap() = Some(pd_http_error("503 Service Unavailable", "busy"));
    gc(109).unwrap_err();
    assert!(cli.has(&old_mview));
    *cli.delete_err.lock().unwrap() = None;
    gc(109).unwrap();
    assert!(!cli.has(&old_mview));
    assert!(cli.has(&shadow) && cli.has(&old_mlog));
    drop(history);

    // V2, twice.
    cli.seed(&[&old_mview]);
    let raw = r#"{"old_mview_id":3301,"shadow_table_id":3302,"build_read_tso":1,"build_sources":null,"old_mview_has_affinity":true}"#;
    let history = mock_affinity_history_job(job(JobVersion::V2, 1090, JobState::DONE, raw));
    gc(1090).unwrap();
    assert!(!cli.has(&old_mview));
    gc(1090).unwrap();
    drop(history);

    // Neither a view without affinity nor a cancelled cutover asks PD.
    cli.seed(&[&old_mview]);
    let before = cli.delete_calls.load(Ordering::SeqCst);
    for (id, state, has_affinity) in [
        (110, JobState::DONE, false),
        (111, JobState::CANCELLED, true),
    ] {
        let raw = format!("[3301,3302,1,0,false,null,false,null,null,0,0,{has_affinity}]");
        let _history = mock_affinity_history_job(job(JobVersion::V1, id, state, &raw));
        gc(id).unwrap();
        assert_eq!(cli.delete_calls.load(Ordering::SeqCst), before);
        assert!(cli.has(&old_mview));
    }
    tidb_domain_affinity::init_manager(None);
}

/// Go `TestDoGCAffinityGroups`' "drop schema tri-state HasAffinityTables and
/// old-owner history rewrite".
#[test]
fn test_do_gc_affinity_groups_of_a_dropped_schema() {
    use tidb_model::{JobState, JobVersion};
    let s = create_gc_worker_suite();
    let cli = Arc::new(GcAffinityMockPdClient::default());
    tidb_domain_affinity::init_manager(Some(
        Arc::clone(&cli) as Arc<dyn tidb_domain_affinity::PdAffinityClient>
    ));
    let codec = s.tikv.store().keyspace();
    let table = tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, 101);
    let partition = tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, 202, 203);
    // A group an earlier partition of a dropped table left behind.
    let orphan = tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, 202, 1103);
    let unrelated = tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, 999_001);
    let drop_schema = tidb_model::ActionType::ACTION_DROP_SCHEMA;
    let calls = || {
        (
            cli.prefix_calls.load(Ordering::SeqCst),
            cli.delete_calls.load(Ordering::SeqCst),
        )
    };
    let unavailable = || Some(pd_http_error("503 Service Unavailable", "busy"));

    for (version, base, unknown) in [
        (JobVersion::V1, 120, "[[101,202,203]]"),
        (
            JobVersion::V2,
            130,
            r#"{"all_dropped_table_ids":[101,202,203]}"#,
        ),
    ] {
        let finished = |id, has_affinity_tables| {
            let mut job = tidb_model::Job::default();
            (job.version, job.id, job.type_, job.state) =
                (version, id, drop_schema, JobState::SYNCED);
            job.fill_finished_args(Some(tidb_model::GoShared::new(
                tidb_model::DropSchemaArgs {
                    all_dropped_table_ids: tidb_model::GoField::new(vec![101_i64, 202, 203].into()),
                    has_affinity_tables: tidb_model::GoField::new(Some(has_affinity_tables)),
                    ..Default::default()
                },
            )));
            encode_decode_job(job)
        };
        let gc = |id, element_id, cache: &GcAffinityJobCache| {
            s.job()
                .do_gc_affinity_groups(&del_range(id, element_id), cache)
        };
        let new_round = || GcAffinityJobCache::new(HashMap::new());

        // 1. A schema known to have no affinity asks PD nothing.
        *cli.prefix_err.lock().unwrap() = unavailable();
        let before = calls();
        let history = mock_affinity_history_job(finished(base + 1, false));
        gc(base + 1, 1, &new_round()).unwrap();
        assert_eq!(calls(), before);
        drop(history);

        // 2. One known to have some fails while PD does, then drops every
        // group of its tables.
        cli.seed(&[&table, &partition, &orphan, &unrelated]);
        let history = mock_affinity_history_job(finished(base + 2, true));
        gc(base + 2, 1, &new_round()).unwrap_err();
        assert!(cli.has(&table) && cli.has(&partition) && cli.has(&orphan));
        *cli.prefix_err.lock().unwrap() = None;
        gc(base + 2, 1, &new_round()).unwrap();
        assert!(!cli.has(&table) && !cli.has(&partition) && !cli.has(&orphan));
        assert!(cli.has(&unrelated));
        drop(history);

        // 3. An old owner rewrote the job without `HasAffinityTables`: PD is
        // asked, once per round.
        cli.seed(&[&table, &partition, &unrelated]);
        *cli.prefix_err.lock().unwrap() = unavailable();
        let _history = mock_affinity_history_job(stored_job(
            version,
            base + 3,
            drop_schema,
            JobState::SYNCED,
            0,
            unknown,
        ));
        let before = calls();
        let round = new_round();
        gc(base + 3, 1, &round).unwrap_err();
        gc(base + 3, 2, &round).unwrap_err();
        assert_eq!(calls().0, before.0 + 1);
        assert!(cli.has(&table) && cli.has(&partition));
        *cli.prefix_err.lock().unwrap() = None;
        gc(base + 3, 1, &new_round()).unwrap();
        assert!(!cli.has(&table) && !cli.has(&partition));
        assert!(cli.has(&unrelated));
    }
    tidb_domain_affinity::init_manager(None);
}

/// Go `TestDeleteRangesGCAffinityEndToEnd`: dropped, truncated and
/// partitioned tables keep their groups until the delete ranges run, a PD
/// failure keeps the ranges for the next round, and a job whose history an
/// old owner rewrote without `HasAffinityTables` still looks for its groups.
#[test]
fn test_delete_ranges_gc_affinity_end_to_end() {
    tidb_ddl_util::emulator_gc_disable();
    let s = create_gc_worker_suite_with(220 * MINUTE, MockOptions::default());
    let cli = Arc::new(GcAffinityMockPdClient::default());
    tidb_domain_affinity::init_manager(Some(
        Arc::clone(&cli) as Arc<dyn tidb_domain_affinity::PdAffinityClient>
    ));
    let mut tk = TestKit::from_session(s.domain.new_session().unwrap());
    let partitions = "partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)";
    for sql in [
        "use test",
        "create table t_drop(a int) affinity='table'",
        &format!("create table tp_drop(a int) affinity='partition' {partitions}"),
        "create table t_trunc(a int) affinity='table'",
        &format!("create table tp_trunc(a int) affinity='partition' {partitions}"),
        "create database db_drop_aff",
        "create table db_drop_aff.td1(a int) affinity='table'",
        "create database db_drop_rewritten",
        "create table db_drop_rewritten.tr1(a int) affinity='table'",
        "create database db_drop_plain",
        "create table db_drop_plain.tp1(a int)",
    ] {
        tk.must_exec(sql);
    }
    let codec = s.tikv.store().keyspace();
    let catalog = &s.domain.stack().factory.catalog;
    let groups = |db: &str, table: &str| -> Vec<String> {
        let (_, info) = catalog
            .get_latest()
            .table_info_by_name(db, table)
            .expect(table);
        let info = info.read();
        match info.get_partition_info() {
            None => vec![tidb_ddl::ddl_affinity::get_table_affinity_group_id(
                &codec, info.id,
            )],
            Some(partition) => partition
                .read()
                .definitions
                .snapshot()
                .iter()
                .map(|definition| {
                    tidb_ddl::ddl_affinity::get_partition_affinity_group_id(
                        &codec,
                        info.id,
                        definition.id,
                    )
                })
                .collect(),
        }
    };
    let schema_id = |db: &str| {
        let row = tk_schema_id(&s, db);
        assert_ne!(row, 0, "{db}");
        row
    };
    let mut retired = groups("test", "t_drop");
    retired.extend(groups("test", "tp_drop"));
    retired.extend(groups("test", "t_trunc"));
    retired.push(groups("test", "tp_trunc")[0].clone());
    retired.extend(groups("db_drop_aff", "td1"));
    retired.extend(groups("db_drop_rewritten", "tr1"));
    let (plain_db, rewritten_db) = (schema_id("db_drop_plain"), schema_id("db_drop_rewritten"));

    for sql in [
        "drop table t_drop",
        "drop table tp_drop",
        "truncate table t_trunc",
        "alter table tp_trunc truncate partition p0",
        "drop database db_drop_aff",
        "drop database db_drop_rewritten",
        "drop database db_drop_plain",
    ] {
        tk.must_exec(sql);
    }
    let all = |kept: bool| retired.iter().all(|id| cli.has(id) == kept);
    assert!(all(true), "the groups stay until the safe point passes");

    *s.client.unsafe_destroy_range_handler.lock().unwrap() = Some(Box::new(|_, _| {
        Ok(Box::new(kvrpcpb::UnsafeDestroyRangeResponse::default()))
    }));
    let future = s.must_alloc_ts() + 1000;
    let (mut plain_job, mut rewritten_job) = (0, 0);
    let mut rewritten_history = None;
    for range in s.load_delete_ranges(false, future) {
        let job = s.job().get_history_job(range.job_id).unwrap();
        if job.type_ != tidb_model::ActionType::ACTION_DROP_SCHEMA {
            continue;
        }
        if job.schema_id == plain_db {
            plain_job = range.job_id;
        } else if job.schema_id == rewritten_db {
            rewritten_job = range.job_id;
            let args = tidb_model::get_finished_drop_schema_args(&mut job.clone())
                .unwrap()
                .expect("arguments");
            let mut rewritten = tidb_model::Job::default();
            rewritten.version = job.version;
            rewritten.id = job.id;
            rewritten.type_ = job.type_;
            rewritten.schema_id = job.schema_id;
            rewritten.schema_name = job.schema_name.clone();
            rewritten.state = tidb_model::JobState::SYNCED;
            rewritten.fill_finished_args(Some(tidb_model::GoShared::new(
                tidb_model::DropSchemaArgs {
                    all_dropped_table_ids: args.read().all_dropped_table_ids.clone(),
                    ..Default::default()
                },
            )));
            rewritten_history = Some(encode_decode_job(rewritten));
        }
    }
    assert_ne!(plain_job, 0);
    assert_ne!(rewritten_job, 0);
    let _history = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob",
        move |arg| {
            let (job_id, dst) = arg
                .downcast_mut::<(i64, Option<tidb_model::Job>)>()
                .expect("(job id, job)");
            if *job_id == rewritten_job {
                dst.clone_from(&rewritten_history);
            }
        },
    );

    let unavailable = pd_http_error("503 Service Unavailable", "temporary");
    *cli.prefix_err.lock().unwrap() = Some(unavailable.clone());
    *cli.delete_err.lock().unwrap() = Some(unavailable);
    let concurrency = GcConcurrency {
        v: 1,
        is_auto: false,
    };
    s.job()
        .delete_ranges(&gc_context(), future, concurrency)
        .unwrap();
    assert!(all(true));
    let pending: Vec<i64> = s
        .load_delete_ranges(false, future)
        .iter()
        .map(|range| range.job_id)
        .collect();
    assert!(
        !pending.contains(&plain_job),
        "a database without affinity completes though PD fails"
    );
    assert!(
        pending.contains(&rewritten_job),
        "the rewritten job's range waits for PD"
    );

    *cli.prefix_err.lock().unwrap() = None;
    *cli.delete_err.lock().unwrap() = None;
    s.job()
        .delete_ranges(&gc_context(), future, concurrency)
        .unwrap();
    assert!(all(false));
    assert!(s.load_delete_ranges(false, future).is_empty());

    // The groups of the tables that took their place stay.
    for id in groups("test", "t_trunc")
        .iter()
        .chain(&groups("test", "tp_trunc"))
    {
        assert!(cli.has(id), "{id}");
    }
    tidb_domain_affinity::init_manager(None);
}

/// Go `dom.InfoSchema().SchemaByName(db)`'s ID.
fn tk_schema_id(s: &Suite, db: &str) -> i64 {
    s.domain
        .stack()
        .factory
        .catalog
        .get_latest()
        .schema_by_name(db)
        .map_or(0, |schema| schema.read().id)
}

/// Go `TestDeleteRangesDedupsSameJobAffinityFailurePerRound`: the ranges of
/// one job ask PD once per round, whether it fails or answers.
#[test]
fn test_delete_ranges_dedups_same_job_affinity_failure_per_round() {
    const TABLE_COUNT: usize = 4;
    tidb_ddl_util::emulator_gc_disable();
    let s = create_gc_worker_suite_with(220 * MINUTE, MockOptions::default());
    let cli = Arc::new(GcAffinityMockPdClient::default());
    tidb_domain_affinity::init_manager(Some(
        Arc::clone(&cli) as Arc<dyn tidb_domain_affinity::PdAffinityClient>
    ));
    *s.client.unsafe_destroy_range_handler.lock().unwrap() = Some(Box::new(|_, _| {
        Ok(Box::new(kvrpcpb::UnsafeDestroyRangeResponse::default()))
    }));
    let mut tk = TestKit::from_session(s.domain.new_session().unwrap());
    tk.must_exec("create database db_drop_dedup");
    for i in 0..TABLE_COUNT {
        tk.must_exec(&format!(
            "create table db_drop_dedup.t{i}(a int) affinity='table'"
        ));
    }
    let groups: Vec<String> = cli.groups.lock().unwrap().keys().cloned().collect();
    assert_eq!(groups.len(), TABLE_COUNT);
    tk.must_exec("drop database db_drop_dedup");

    let future = s.must_alloc_ts() + 1000;
    assert_eq!(s.load_delete_ranges(false, future).len(), TABLE_COUNT);
    let unavailable = pd_http_error("503 Service Unavailable", "temporary");
    for (error, left) in [(Some(unavailable), TABLE_COUNT), (None, 0)] {
        *cli.delete_err.lock().unwrap() = error;
        let before = cli.delete_calls.load(Ordering::SeqCst);
        let concurrency = GcConcurrency {
            v: TABLE_COUNT * CONCURRENCY_DIVISOR,
            is_auto: false,
        };
        s.job()
            .delete_ranges(&gc_context(), future, concurrency)
            .unwrap();
        assert_eq!(cli.delete_calls.load(Ordering::SeqCst), before + 1);
        assert_eq!(s.load_delete_ranges(false, future).len(), left);
        assert_eq!(groups.iter().filter(|id| cli.has(id)).count(), left);
    }
    tidb_domain_affinity::init_manager(None);
}
