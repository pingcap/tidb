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

//! Go `pkg/ddl/affinity_reconcile_test.go`: the DDL owner's reconciliation
//! of PD's affinity groups with the schema. Go's cases of a nil group state
//! and of the context a metadata read carries have no counterpart: the PD
//! client answers no nil state, and a snapshot read takes no context.

use super::*;
use crate::domain::mock_store::MockStoreDomain;
use crate::testkit::{affinity_policies, TempDisableEmulatorGc, TestKit};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicI64;
use tidb_ddl::affinity_reconcile::AffinityReconciler;
use tidb_ddl::ddl_affinity::{build_affinity_group_definitions, get_partition_affinity_group_id, get_table_affinity_group_id};
use tidb_domain_affinity::{
    AffinityGroup, AffinityGroupKeyRange, AffinityGroupState, AffinityGroupStates, AffinityGroups, LabelRule,
    PdAffinityClient, PdHttpError,
};
use tidb_gocontext::Context;
use tidb_goruntime::go_hex;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::testify::eventuallyf;
use tidb_model::{ActionType, TableInfo};
use tidb_tablecodec::table_key::{encode_table_index_prefix, encode_table_prefix};

const DDL: &str = "github.com/pingcap/tidb/pkg/ddl/";
const UNAVAILABLE: &str = "request pd http api failed with status: '503 Service Unavailable', body: 'temporary error'";

type Hook = Arc<dyn Fn(&[String]) + Send + Sync>;

/// The state of [`ReconcilePdClient`].
#[derive(Default)]
struct PdState {
    groups: BTreeMap<String, AffinityGroupState>,
    ranges: BTreeMap<String, Vec<AffinityGroupKeyRange>>,
    get_all_err: Option<&'static str>,
    get_all_calls: usize,
    /// Go `panicOncePrefixPDClient`: the next read of all groups panics.
    get_all_panics: bool,
    create_err: Option<&'static str>,
    create_calls: Vec<Vec<String>>,
    delete_err: Option<&'static str>,
    delete_err_once_on: Option<String>,
    delete_batches: Vec<Vec<String>>,
    on_after_create: Option<Hook>,
    on_before_create: Option<Hook>,
    on_before_delete: Option<Hook>,
}

/// Go `reconcilePDClient`.
#[derive(Default)]
struct ReconcilePdClient(Mutex<PdState>);

fn message(text: &str) -> PdHttpError {
    PdHttpError::Message(text.to_owned())
}

impl ReconcilePdClient {
    fn set<T>(&self, change: impl FnOnce(&mut PdState) -> T) -> T {
        change(&mut self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    /// Runs the hook `of` names, outside the client's lock.
    fn call(&self, of: impl FnOnce(&PdState) -> &Option<Hook>, ids: &[String]) {
        let hook = self.set(|state| of(state).clone());
        if let Some(hook) = hook {
            hook(ids);
        }
    }

    /// Go `seedGroupWithRangeCount`.
    fn seed_group_with_range_count(&self, id: &str, range_count: i64) {
        let affinity_group = AffinityGroup { id: id.to_owned(), ..Default::default() };
        let state = AffinityGroupState { affinity_group, range_count, ..Default::default() };
        self.set(|pd| pd.groups.insert(id.to_owned(), state));
    }

    /// Go `seedGroup`.
    fn seed_group<S: AsRef<str>>(&self, ids: impl IntoIterator<Item = S>) {
        for id in ids {
            self.seed_group_with_range_count(id.as_ref(), 1);
        }
    }

    /// Go `seedGroupWithRanges`.
    fn seed_group_with_ranges(&self, id: &str, start_key: Vec<u8>, end_key: Vec<u8>) {
        self.seed_group_with_range_count(id, 1);
        self.set(|pd| pd.ranges.insert(id.to_owned(), vec![AffinityGroupKeyRange { start_key, end_key }]));
    }

    fn has_group(&self, id: &str) -> bool {
        self.set(|pd| pd.groups.contains_key(id))
    }

    /// Go `deleteGroupDirect`.
    fn delete_group_direct<S: AsRef<str>>(&self, ids: impl IntoIterator<Item = S>) {
        self.set(|pd| {
            for id in ids {
                pd.groups.remove(id.as_ref());
                pd.ranges.remove(id.as_ref());
            }
        });
    }

    /// Go `resetCalls` and `snapshotCalls`: the calls since the last time.
    fn take_calls(&self) -> (usize, Vec<Vec<String>>, Vec<Vec<String>>) {
        self.set(|pd| {
            (
                std::mem::take(&mut pd.get_all_calls),
                std::mem::take(&mut pd.create_calls),
                std::mem::take(&mut pd.delete_batches),
            )
        })
    }
}

fn ranges_overlap(a: &AffinityGroupKeyRange, b: &AffinityGroupKeyRange) -> bool {
    a.start_key < b.end_key && b.start_key < a.end_key
}

impl PdAffinityClient for ReconcilePdClient {
    fn create_affinity_groups(
        &self,
        groups: &AffinityGroups,
        _: bool,
        _: &BTreeMap<String, String>,
    ) -> Result<AffinityGroupStates, PdHttpError> {
        let ids: Vec<String> = groups.keys().cloned().collect();
        self.call(|pd| &pd.on_before_create, &ids);
        let created = self.set(|pd| {
            pd.create_calls.push(ids.clone());
            if let Some(error) = pd.create_err {
                return Err(message(error));
            }
            // Mirror PD's validateNoOverlapLocked: reject creating a group whose key
            // range overlaps with any existing distinct group.
            for (new_id, new_ranges) in groups.iter().filter(|(id, _)| !pd.groups.contains_key(*id)) {
                for (existing_id, existing_ranges) in pd.ranges.iter().filter(|(id, _)| *id != new_id) {
                    if new_ranges.iter().any(|new| existing_ranges.iter().any(|old| ranges_overlap(new, old))) {
                        return Err(message(&format!(
                            "request pd http api failed with status: '400 Bad Request', body: '[PD:affinity:ErrAffinityGroupContent]key range overlaps between groups: {new_id} and {existing_id}'"
                        )));
                    }
                }
            }
            let mut states = AffinityGroupStates::new();
            for (id, ranges) in groups {
                let state = pd.groups.entry(id.clone()).or_insert_with(|| {
                    pd.ranges.insert(id.clone(), ranges.clone());
                    let affinity_group = AffinityGroup { id: id.clone(), ..Default::default() };
                    AffinityGroupState { affinity_group, range_count: ranges.len() as i64, ..Default::default() }
                });
                states.insert(id.clone(), state.clone());
            }
            Ok(states)
        })?;
        self.call(|pd| &pd.on_after_create, &ids);
        Ok(created)
    }

    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        Ok(self.set(|pd| ids.iter().filter_map(|id| Some((id.clone(), pd.groups.get(id)?.clone()))).collect()))
    }

    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.set(|pd| {
            pd.get_all_calls += 1;
            assert!(!std::mem::take(&mut pd.get_all_panics), "injected panic during reconcile");
            if let Some(error) = pd.get_all_err {
                return Err(message(error));
            }
            let of_prefix = pd.groups.iter().filter(|(id, _)| id.starts_with(prefix));
            Ok(of_prefix.map(|(id, state)| (id.clone(), state.clone())).collect())
        })
    }

    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.set(|pd| {
            for id in ids {
                if let Some(state) = pd.groups.get_mut(id) {
                    state.affinity_group.balance_policy = policy.to_owned();
                }
            }
        });
        self.get_affinity_groups(ids)
    }

    fn batch_delete_affinity_groups(&self, ids: &[String], _: bool) -> Result<(), PdHttpError> {
        self.call(|pd| &pd.on_before_delete, ids);
        self.set(|pd| {
            pd.delete_batches.push(ids.to_vec());
            if let Some(error) = pd.delete_err {
                return Err(message(error));
            }
            if let Some(id) = pd.delete_err_once_on.take_if(|id| ids.contains(id)) {
                return Err(message(&format!("injected batch delete failure on {id}")));
            }
            for id in ids {
                pd.groups.remove(id);
                pd.ranges.remove(id);
            }
            Ok(())
        })
    }

    /// Go's embedded nil `pdhttp.Client`: never called.
    fn get_region_label_rules_by_ids(&self, _: &[String]) -> Result<Vec<LabelRule>, PdHttpError> {
        unreachable!("GetRegionLabelRulesByIDs")
    }
}

/// A hook that reports its first call and holds every call until it is
/// released.
struct Pause {
    hook: Hook,
    started: Receiver<()>,
    release: Sender<()>,
}

fn pause() -> Pause {
    let (started_tx, started) = bounded(1);
    let (release, released) = bounded::<()>(0);
    let hook = Arc::new(move |_: &[String]| {
        let _ = started_tx.try_send(());
        let _ = released.recv();
    });
    Pause { hook, started, release }
}

impl Pause {
    fn wait_started(&self) {
        self.started.recv_timeout(Duration::from_secs(10)).expect("timed out waiting for the reconcile PD request");
    }
}

/// Go `setupReconcileTest`.
struct ReconcileTest {
    domain: Arc<MockStoreDomain>,
    tk: TestKit,
    cli: Arc<ReconcilePdClient>,
    reconciler: Arc<AffinityReconciler>,
}

impl Drop for ReconcileTest {
    fn drop(&mut self) {
        tidb_domain_affinity::init_manager(None);
    }
}

fn setup_reconcile_test() -> ReconcileTest {
    setup_on(MockStoreDomain::create().unwrap())
}

fn setup_on(domain: Arc<MockStoreDomain>) -> ReconcileTest {
    let mut tk = TestKit::from_session(domain.new_session().unwrap());
    let reconciler = Arc::clone(tk.session().domain_services().unwrap().ddl.affinity_reconciler());
    reconciler.disable_background_for_test();
    let cli = Arc::new(ReconcilePdClient::default());
    tidb_domain_affinity::init_manager(Some(Arc::clone(&cli) as Arc<dyn PdAffinityClient>));
    tk.must_exec("use test");
    ReconcileTest { domain, tk, cli, reconciler }
}

fn ddl_session_pool(domain: &MockStoreDomain) -> crate::ddl_session_pool::NodeDdlSessionPool {
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::default();
    pool.bind(&domain.stack().factory);
    pool
}

/// Go `ReconcileAffinityOnceForTest` on a session of the DDL package.
fn reconcile_with(domain: &MockStoreDomain, reconciler: &AffinityReconciler, ctx: &Context) -> Result<(), String> {
    let pool = ddl_session_pool(domain);
    let session = tidb_ddl_build::session_pool::pooled_session(&pool).unwrap();
    reconciler.reconcile_once(ctx, &session.session())
}

impl ReconcileTest {
    fn new_tk(&self) -> TestKit {
        let mut tk = TestKit::from_session(self.domain.new_session().unwrap());
        tk.must_exec("use test");
        tk
    }

    fn codec(&self) -> tikv_client::request::Keyspace {
        self.domain.stack().opener.store().store().keyspace()
    }

    fn reconcile(&self) -> Result<(), String> {
        reconcile_with(&self.domain, &self.reconciler, &Context::background())
    }

    /// A reconciliation round on a goroutine of its own.
    fn reconcile_in_background(&self) -> std::thread::JoinHandle<Result<(), String>> {
        let (domain, reconciler) = (Arc::clone(&self.domain), Arc::clone(&self.reconciler));
        std::thread::spawn(move || reconcile_with(&domain, &reconciler, &Context::background()))
    }

    fn table(&self, name: &str) -> TableInfo {
        let is = self.domain.stack().factory.catalog.get_latest();
        is.table_info_by_name("test", name).expect(name).1.read().clone_like_go()
    }

    fn table_group(&self, table_id: i64) -> String {
        get_table_affinity_group_id(&self.codec(), table_id)
    }

    /// The group of the table `name`.
    fn group_of(&self, name: &str) -> String {
        self.table_group(self.table(name).id)
    }

    /// The groups of the partitions of the table `name`.
    fn partition_groups_of(&self, name: &str) -> Vec<String> {
        let table = self.table(name);
        let partition = table.partition.as_ref().expect(name).read();
        partition
            .definitions
            .snapshot()
            .iter()
            .map(|definition| get_partition_affinity_group_id(&self.codec(), table.id, definition.id))
            .collect()
    }

    fn set_gc_safe_point(&mut self) {
        let safe_point = (chrono::Local::now() - chrono::Duration::hours(1)).format("%Y%m%d-%H:%M:%S %z");
        self.tk.must_exec(&format!(
            "insert into mysql.tidb values ('tikv_gc_safe_point', '{safe_point}', '') on duplicate key update variable_value = values(variable_value)"
        ));
    }

    fn insert_delete_range(&mut self, table: &str, job_id: i64, start_key: &[u8], end_key: &[u8]) {
        let (start_key, end_key) = (go_hex::encode_to_string(start_key), go_hex::encode_to_string(end_key));
        self.tk.must_exec(&format!(
            "insert into mysql.{table} (job_id, element_id, start_key, end_key, ts) values ({job_id}, 1, '{start_key}', '{end_key}', 100)"
        ));
    }

    /// The key range of the whole table `name`, as its group has it.
    fn region_range(&self, name: &str) -> (Vec<u8>, Vec<u8>) {
        let groups = build_affinity_group_definitions(&self.codec(), &self.table(name), None).unwrap();
        let range = groups.into_values().next().unwrap().remove(0);
        (range.start_key, range.end_key)
    }
}

/// Go `insertFakeDDLJobRow`.
fn insert_fake_ddl_job_row(tk: &mut TestKit, job_id: i64, job_type: ActionType, schema_ids: &str, table_ids: &str) {
    tk.must_exec(&format!(
        "insert into mysql.tidb_ddl_job (job_id, reorg, schema_ids, table_ids, job_meta, type, processing) values ({job_id}, 0, '{schema_ids}', '{table_ids}', '', {}, 0)",
        job_type.0
    ));
}

/// Go `deleteFakeDDLJob`.
fn delete_fake_ddl_job(tk: &mut TestKit, job_id: i64) {
    tk.must_exec(&format!("delete from mysql.tidb_ddl_job where job_id = {job_id}"));
}

/// Waits until an ALTER TABLE ... AFFINITY job is queued.
fn wait_alter_affinity_queued(tk: &mut TestKit) {
    let sql =
        format!("select count(*) from mysql.tidb_ddl_job where type = {}", ActionType::ACTION_ALTER_TABLE_AFFINITY.0);
    eventuallyf(
        || tk.must_query(&sql).rows()[0][0] != "0",
        Duration::from_secs(10),
        Duration::from_millis(10),
        "the ALTER TABLE ... AFFINITY job must enter the queue and wait for the round",
    );
}

/// Go `testfailpoint.EnableCall` with a function that acts on its first call;
/// the flag tells that it did.
fn enable_once(name: &str, act: impl FnOnce() + Send + 'static) -> (tidb_failpoint::Guard, Arc<AtomicBool>) {
    let act = Mutex::new(Some(act));
    let called = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&called);
    let guard = tidb_failpoint::enable_call_for_test(&format!("{DDL}{name}"), move |_| {
        let act = act.lock().unwrap().take();
        if let Some(act) = act {
            act();
            seen.store(true, Ordering::SeqCst);
        }
    });
    (guard, called)
}

fn fail_loading(name: &str) -> tidb_failpoint::Guard {
    tidb_failpoint::enable_for_test(&format!("{DDL}{name}"), "return(true)")
}

#[test]
fn test_affinity_reconcile_repair_and_unsupported_pd() {
    let mut s = setup_reconcile_test();
    s.tk.must_exec("create table t1(a int) affinity='table'");
    s.tk.must_exec("create table tp1(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)");
    s.tk.must_exec("create table t_zero_range(a int) affinity='table'");
    let t1_group = s.group_of("t1");
    let partitions = s.partition_groups_of("tp1");
    let zero_range_group = s.group_of("t_zero_range");

    // Simulate PD losing groups, and an existing shell without key ranges.
    s.cli.delete_group_direct([&t1_group, &partitions[0]]);
    s.cli.seed_group_with_range_count(&zero_range_group, 0);
    assert!(s.cli.has_group(&partitions[1]));

    s.cli.take_calls();
    s.reconcile().unwrap();
    for id in [&t1_group, &partitions[0], &partitions[1]] {
        assert!(s.cli.has_group(id));
    }
    // The shell is logged, not passed to the creation, which would fail the batch.
    let (_, create_calls, _) = s.cli.take_calls();
    assert_eq!(create_calls.len(), 1);
    assert!(!create_calls[0].contains(&zero_range_group));

    // An old PD without the API ends the round after one PD request, without a
    // creation or a tidb_ddl_job query.
    s.cli.set(|pd| {
        pd.get_all_err = Some("request pd http api failed with status: '404 Not Found', body: '404 page not found'");
    });
    let _fail = fail_loading("mockAffinityReconcileGetDDLJobsErr");
    s.reconcile().unwrap();
    assert_eq!(s.cli.take_calls(), (1, vec![], vec![]));
}

#[test]
fn test_affinity_reconcile_delete_batching_and_partial_retry() {
    let s = setup_reconcile_test();
    let mut orphans: Vec<String> = (0..105).map(|i| s.table_group(900_001 + i)).collect();
    orphans.sort();
    s.cli.seed_group(&orphans);

    // Round 1 chunks into [100, 5]; fail chunk 2 after chunk 1 succeeds.
    s.cli.set(|pd| pd.delete_err_once_on = Some(orphans[100].clone()));
    s.reconcile().unwrap_err();
    let (_, _, delete_batches) = s.cli.take_calls();
    assert_eq!(delete_batches, [&orphans[..100], &orphans[100..]]);
    assert!(orphans[..100].iter().all(|id| !s.cli.has_group(id)));
    assert!(orphans[100..].iter().all(|id| s.cli.has_group(id)));

    // Round 2 retries and deletes the remaining 5 orphans.
    s.reconcile().unwrap();
    let (_, _, delete_batches) = s.cli.take_calls();
    assert_eq!(delete_batches, [&orphans[100..]]);
    assert!(orphans.iter().all(|id| !s.cli.has_group(id)));
}

#[test]
fn test_affinity_reconcile_keyspace_isolation() {
    let s = setup_reconcile_test();
    let keyspace = |keyspace_id| tikv_client::request::Keyspace::Enable { keyspace_id };
    let in_keyspace_42 = s.reconciler.configured_for_test(Some(Arc::new(keyspace(42))), None, None);
    let next_gen = tidb_config_kerneltype::is_next_gen();
    let (reconciler, active_codec) =
        if next_gen { (&in_keyspace_42, keyspace(42)) } else { (&*s.reconciler, s.codec()) };
    let reconcile = |reconciler: &AffinityReconciler| {
        reconcile_with(&s.domain, reconciler, &Context::background()).unwrap();
    };

    let own_orphans = [
        get_table_affinity_group_id(&active_codec, 880_001),
        get_partition_affinity_group_id(&active_codec, 880_002, 880_003),
    ];
    let foreign = [
        "custom_app_group_1",
        "_tidb_ks43_t_880005",
        if next_gen { "_tidb_t_880004" } else { "_tidb_ks42_t_880006" },
    ];
    s.cli.seed_group(&own_orphans);
    s.cli.seed_group(foreign);
    reconcile(reconciler);
    assert!(own_orphans.iter().all(|id| !s.cli.has_group(id)));
    for id in foreign {
        assert!(s.cli.has_group(id), "{id} must never be deleted");
    }

    if !next_gen {
        // Classic mode configured with an API V2 keyspace writes unprefixed
        // _tidb_t_* IDs, so the reconciler must skip rather than delete across
        // the keyspaces that share PD.
        s.cli.seed_group(["_tidb_t_880099"]);
        reconcile(&in_keyspace_42);
        assert!(s.cli.has_group("_tidb_t_880099"));
    }
}

#[test]
fn test_affinity_reconcile_protects_pending_gc_delete_range() {
    let _gc = TempDisableEmulatorGc::new();
    let mut s = setup_reconcile_test();
    let (pending_table, pending_parent, pending_partition, done_table) = (910_001, 910_002, 910_003, 910_004);
    for (table, job_id, id) in [
        ("gc_delete_range", 99_001, pending_table),
        ("gc_delete_range", 99_002, pending_partition),
        ("gc_delete_range_done", 99_003, done_table),
    ] {
        s.insert_delete_range(table, job_id, &encode_table_prefix(id), &encode_table_prefix(id + 1));
    }
    let pending_groups = [
        s.table_group(pending_table),
        get_partition_affinity_group_id(&s.codec(), pending_parent, pending_partition),
    ];
    let done_group = s.table_group(done_table);
    s.cli.seed_group(&pending_groups);
    s.cli.seed_group([&done_group]);

    s.reconcile().unwrap();
    assert!(pending_groups.iter().all(|id| s.cli.has_group(id)));
    assert!(!s.cli.has_group(&done_group));
}

#[test]
fn test_affinity_reconcile_index_gc_delete_range_does_not_protect_table() {
    let _gc = TempDisableEmulatorGc::new();
    let mut s = setup_reconcile_test();
    let (index_id, table_id, partial_id) = (940_001, 940_002, 940_003);
    s.insert_delete_range(
        "gc_delete_range",
        99_101,
        &encode_table_index_prefix(index_id, 1),
        &encode_table_index_prefix(index_id, 2),
    );
    s.insert_delete_range("gc_delete_range", 99_102, &encode_table_prefix(table_id), &encode_table_prefix(table_id + 1));
    // GC advances start_key into an index key and leaves end_key at the next table prefix.
    s.insert_delete_range(
        "gc_delete_range",
        99_103,
        &encode_table_index_prefix(partial_id, 1),
        &encode_table_prefix(partial_id + 1),
    );
    let groups = [index_id, table_id, partial_id].map(|id| s.table_group(id));
    s.cli.seed_group(&groups);

    s.reconcile().unwrap();
    assert_eq!(groups.each_ref().map(|id| s.cli.has_group(id)), [false, true, true]);
}

/// A table whose affinity is gone while its group is left in PD.
fn create_table_with_leftover_group(s: &mut ReconcileTest, name: &str) -> String {
    s.tk.must_exec(&format!("create table {name}(a int) affinity='table'"));
    let group = s.group_of(name);
    assert!(s.cli.has_group(&group));
    remove_affinity_leaving_group(s, name, &group);
    group
}

fn remove_affinity_leaving_group(s: &mut ReconcileTest, name: &str, group: &str) {
    s.cli.set(|pd| pd.delete_err = Some(UNAVAILABLE));
    s.tk.must_exec(&format!("alter table {name} affinity=''"));
    assert!(s.cli.has_group(group), "a failed PD delete leaves the group after affinity is removed");
    s.cli.set(|pd| pd.delete_err = None);
}

/// Runs `sqls` on a connection of their own while a reconciliation round is
/// held in the PD request that `hold` installs its hook for; the first of
/// them, an ALTER TABLE ... AFFINITY, must wait for the round.
fn run_during_round(s: &ReconcileTest, hold: impl Fn(&mut PdState, Option<Hook>), sqls: &[&str]) {
    let paused = pause();
    s.cli.set(|pd| hold(pd, Some(Arc::clone(&paused.hook))));
    let round = s.reconcile_in_background();
    paused.wait_started();
    let mut tk2 = s.new_tk();
    let sqls: Vec<String> = sqls.iter().map(|sql| (*sql).to_owned()).collect();
    let altering = std::thread::spawn(move || {
        for sql in sqls {
            tk2.must_exec(&sql);
        }
    });
    wait_alter_affinity_queued(&mut s.new_tk());
    assert!(!altering.is_finished(), "ALTER TABLE ... AFFINITY finished during the round's PD request");
    // The round and the statement's own PD requests go on.
    drop(paused.release);
    round.join().unwrap().unwrap();
    altering.join().unwrap();
    s.cli.set(|pd| hold(pd, None));
}

#[test]
fn test_affinity_reconcile_rechecks_schema_before_delete() {
    let _gc = TempDisableEmulatorGc::new();
    let mut s = setup_reconcile_test();
    s.set_gc_safe_point();

    // 1. Even after a round passes its schema version check and enters the PD
    // delete call, a concurrent ALTER TABLE ... AFFINITY='table' waits until the
    // delete completes, so the re-enabled group and its later
    // AFFINITY_POLICY='fixed' cannot be clobbered by the stale delete.
    let group = create_table_with_leftover_group(&mut s, "t_recheck");
    let hold_delete = |pd: &mut PdState, hook| pd.on_before_delete = hook;
    run_during_round(
        &s,
        hold_delete,
        &["alter table t_recheck affinity='table'", "alter table t_recheck affinity_policy='fixed'"],
    );
    assert_eq!(affinity_policies(&[group.clone()]), ["fixed"]);
    s.reconcile().unwrap();
    assert_eq!(affinity_policies(&[group]), ["fixed"]);

    // 2. The same, then dropping the table into mysql.gc_delete_range: RECOVER
    // TABLE and the next round both preserve 'fixed'.
    let gc_group = create_table_with_leftover_group(&mut s, "t_recheck_gc");
    run_during_round(
        &s,
        hold_delete,
        &[
            "alter table t_recheck_gc affinity='table'",
            "alter table t_recheck_gc affinity_policy='fixed'",
            "drop table t_recheck_gc",
        ],
    );
    assert_eq!(affinity_policies(&[gc_group.clone()]), ["fixed"], "a dropped table in gc_delete_range keeps its group");
    s.tk.must_exec("recover table t_recheck_gc");
    s.reconcile().unwrap();
    assert_eq!(affinity_policies(&[gc_group]), ["fixed"], "a recovered table keeps its policy");

    // 3. Even if a round has entered the PD creation of a missing partition
    // group, a concurrent ALTER AFFINITY='' waits for it, deletes the group, and
    // lets EXCHANGE PARTITION and the standalone table's AFFINITY='table' succeed
    // without a key range overlap in PD.
    s.tk.must_exec("create table tp_exch(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)");
    s.tk.must_exec("create table t_exch_target(a int)");
    let p0_group = s.partition_groups_of("tp_exch").remove(0);
    s.cli.delete_group_direct([&p0_group]);
    run_during_round(
        &s,
        |pd, hook| pd.on_before_create = hook,
        &["alter table tp_exch affinity=''", "alter table tp_exch exchange partition p0 with table t_exch_target"],
    );
    assert!(!s.cli.has_group(&p0_group));
    s.tk.must_exec("alter table t_exch_target affinity='table'");
    assert!(s.cli.has_group(&s.group_of("t_exch_target")));

    // 4. An unrelated DDL advancing the schema version defers the current round,
    // and the next round converges.
    let deferred_orphan = s.table_group(995_100);
    s.cli.seed_group([&deferred_orphan]);
    let mut tk2 = s.new_tk();
    let (enabled, called) =
        enable_once("beforeAffinityReconcileDelete", move || tk2.must_exec("create table t_unrelated_bump(a int)"));
    s.reconcile().unwrap();
    drop(enabled);
    assert!(called.load(Ordering::SeqCst));
    assert!(s.cli.has_group(&deferred_orphan), "an unrelated DDL in the round defers the deletion");
    s.reconcile().unwrap();
    assert!(!s.cli.has_group(&deferred_orphan));
}

/// The same test's case 5: FLASHBACK CLUSTER waits for an in-flight orphan
/// delete before it validates the affinity groups, and then fails instead of
/// silently losing 'fixed'.
#[test]
fn test_affinity_reconcile_flashback_cluster_waits_for_in_flight_orphan_delete() {
    use crate::tests_flashback_cluster::{flashback_to, get_timestamp, inject_safe_ts};
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen.
        return;
    }
    let _gc = TempDisableEmulatorGc::new();
    let mut s = setup_reconcile_test();
    s.set_gc_safe_point();
    s.tk.must_exec("create table t_fb_fixed(a int) affinity='table'");
    s.tk.must_exec("alter table t_fb_fixed affinity_policy='fixed'");
    let group = s.group_of("t_fb_fixed");
    assert_eq!(affinity_policies(&[group.clone()]), ["fixed"]);

    tidb_goruntime::proc::sleep(Duration::from_millis(10));
    let ts = get_timestamp(s.tk.session());
    let _mock = fail_loading("mockFlashbackTest");
    let _safe_ts = inject_safe_ts(ts);
    remove_affinity_leaving_group(&mut s, "t_fb_fixed", &group);

    let paused = pause();
    s.cli.set(|pd| pd.on_before_delete = Some(Arc::clone(&paused.hook)));
    let round = s.reconcile_in_background();
    paused.wait_started();
    let mut tk2 = s.new_tk();
    let flashback = std::thread::spawn(move || tk2.exec_to_err(&flashback_to(ts)));
    let mut tk3 = s.new_tk();
    eventuallyf(
        || {
            let jobs = tk3.must_query("admin show ddl jobs 5");
            jobs.rows().iter().any(|row| row[3] == "flashback cluster" && row[4] == "delete only")
        },
        Duration::from_secs(10),
        Duration::from_millis(10),
        "flashback cluster must reach delete only and wait for the round",
    );
    assert!(!flashback.is_finished(), "flashback cluster finished during the round's delete");
    drop(paused.release);
    round.join().unwrap().unwrap();
    let error = flashback.join().unwrap().expect("flashback cluster must fail");
    assert!(error.message.contains("Detected affinity changes of table"), "{}", error.message);
    assert!(!s.cli.has_group(&group));
}

/// The same test's case 6: `waitIdle` honours the end of its context while a
/// round holds the gate.
#[test]
fn test_affinity_reconcile_wait_idle_returns_on_context_end() {
    let s = setup_reconcile_test();
    let orphan = s.table_group(995_101);
    s.cli.seed_group([&orphan]);
    let paused = pause();
    s.cli.set(|pd| pd.on_before_delete = Some(Arc::clone(&paused.hook)));
    let round = s.reconcile_in_background();
    paused.wait_started();
    let (wait_ctx, _cancel) = Context::with_timeout(&Context::background(), Duration::from_millis(30));
    assert_eq!(s.reconciler.wait_idle(&wait_ctx), Err("context deadline exceeded".to_owned()));
    drop(paused.release);
    round.join().unwrap().unwrap();
    assert!(!s.cli.has_group(&orphan));
}

#[test]
fn test_affinity_reconcile_pd_read_before_snapshot() {
    let s = setup_reconcile_test();
    // One unrelated orphan keeps the round off the empty fast path.
    s.cli.seed_group([s.table_group(995_001)]);
    let (mut tk2, cli) = (s.new_tk(), Arc::clone(&s.cli));
    let (_enabled, called) = enable_once("afterAffinityReconcileBeginTxn", move || {
        assert_eq!(cli.set(|pd| pd.get_all_calls), 1, "the PD read must precede the snapshot");
        tk2.must_exec("create table t_after_s(a int) affinity='table'");
    });
    s.reconcile().unwrap();
    assert!(called.load(Ordering::SeqCst));
    assert!(s.cli.has_group(&s.group_of("t_after_s")), "a group created after the snapshot must not be deleted");
}

#[test]
fn test_affinity_reconcile_repair_bisect_preserves_context_error() {
    let mut s = setup_reconcile_test();
    s.tk.must_exec("create table t_bisect_left(a int) affinity='table'");
    s.tk.must_exec("create table t_bisect_right(a int) affinity='table'");
    let mut ids = [s.group_of("t_bisect_left"), s.group_of("t_bisect_right")];
    ids.sort();
    s.cli.delete_group_direct(&ids);
    s.cli.take_calls();

    let (round_ctx, cancel) = Context::with_cancel(&Context::background());
    let cli = Arc::downgrade(&s.cli);
    s.cli.set(|pd| {
        pd.create_err = Some("request pd http api failed with status: '400 Bad Request', body: 'overlap'");
        pd.on_before_create = Some(Arc::new(move |ids| {
            if ids.len() == 1 {
                cli.upgrade().unwrap().set(|pd| pd.create_err = None);
            }
        }));
        pd.on_after_create = Some(Arc::new(move |_| cancel.cancel()));
    });
    let error = reconcile_with(&s.domain, &s.reconciler, &round_ctx).unwrap_err();
    assert!(error.contains("context canceled"), "{error}");
    assert!(s.cli.has_group(&ids[0]), "the first group must be created before the context ends");
    assert!(!s.cli.has_group(&ids[1]), "the second group must not be after the context ends");
    assert_eq!(s.cli.take_calls().1, [&ids[..], &ids[..1]]);
}

/// The same test's three repairs of a synthetic missing map.
#[test]
fn test_affinity_reconcile_repair_falls_back_to_single_groups() {
    let s = setup_reconcile_test();
    // `count` missing groups from table `first` on, of which the tables in
    // `first..conflict_end` overlap a third-party group.
    for (first, count, conflict_end) in [
        // Healthy chunk 2 must not be starved by conflicting chunk 1.
        (1000, 110, 1100),
        // A lone healthy group behind 99 persistent conflicts.
        (2000, 100, 2099),
        // The healthy right half of a chunk.
        (2000, 100, 2050),
    ] {
        let cli = Arc::new(ReconcilePdClient::default());
        tidb_domain_affinity::init_manager(Some(Arc::clone(&cli) as Arc<dyn PdAffinityClient>));
        let id = |table_id: i64| format!("_tidb_t_{table_id}");
        let missing: AffinityGroups = (first..first + count)
            .map(|table_id| {
                let (start_key, end_key) = (encode_table_prefix(table_id), encode_table_prefix(table_id + 1));
                (id(table_id), vec![AffinityGroupKeyRange { start_key, end_key }])
            })
            .collect();
        cli.seed_group_with_ranges("custom_overlap", encode_table_prefix(first), encode_table_prefix(conflict_end));

        let error = s.reconciler.repair_missing_groups_for_test(&missing).unwrap_err();
        assert!(error.contains("400 Bad Request"), "{error}");
        for table_id in first..first + count {
            assert_eq!(cli.has_group(&id(table_id)), table_id >= conflict_end, "{table_id}");
        }
        assert!(cli.has_group("custom_overlap"));
        // Pass 1 attempts each chunk first; pass 2 is bounded by the chunk.
        let (_, calls, _) = cli.take_calls();
        let chunks: Vec<usize> = if count > 100 { vec![100, 10] } else { vec![100] };
        assert!(calls.len() <= chunks.len() + 100);
        assert_eq!(calls[..chunks.len()].iter().map(Vec::len).collect::<Vec<_>>(), chunks);
    }
}

#[test]
fn test_affinity_reconcile_protects_in_flight_ddl() {
    let mut s = setup_reconcile_test();
    s.tk.must_exec("create table t_mut(a int) affinity='table'");
    let table_id = s.table("t_mut").id;
    let mut_group = s.table_group(table_id);
    let reconciler = s.reconciler.configured_for_test(None, Some(Arc::new(|| true)), None);
    let domain = Arc::clone(&s.domain);
    let reconcile = || reconcile_with(&domain, &reconciler, &Context::background()).unwrap();
    // Stop the DDL owner's scheduler so the synthetic jobs stay in flight.
    Arc::clone(&s.tk.session().domain_services().unwrap().ddl).stop();

    // 1. In-flight CREATE TABLE, TRUNCATE TABLE ("old,new"), TRUNCATE PARTITION,
    // RECOVER TABLE, and ALTER AFFINITY, which suppresses the repair.
    let protected = [
        s.table_group(920_001),
        s.table_group(920_002),
        s.table_group(920_003),
        get_partition_affinity_group_id(&s.codec(), 920_004, 920_005),
        s.table_group(920_006),
    ];
    let real_orphan = s.table_group(920_099);
    s.cli.delete_group_direct([&mut_group]);
    s.cli.seed_group(&protected);
    s.cli.seed_group([&real_orphan]);
    for (job_id, job_type, table_ids) in [
        (880_001, ActionType::ACTION_CREATE_TABLE, "920001"),
        (880_002, ActionType::ACTION_TRUNCATE_TABLE, "920002,920003"),
        (880_003, ActionType::ACTION_TRUNCATE_TABLE_PARTITION, "920004"),
        (880_004, ActionType::ACTION_RECOVER_TABLE, "920006"),
        (880_010, ActionType::ACTION_ALTER_TABLE_AFFINITY, &*table_id.to_string()),
    ] {
        insert_fake_ddl_job_row(&mut s.tk, job_id, job_type, "1", table_ids);
    }
    reconcile();
    assert!(protected.iter().all(|id| s.cli.has_group(id)));
    assert!(!s.cli.has_group(&real_orphan));
    assert!(!s.cli.has_group(&mut_group), "no repair while ALTER AFFINITY is in flight");

    // 2. CREATE TABLES with table_ids="0" suppresses orphan deletion, while
    // unrelated zero-table-ID actions (e.g. a paused CREATE DATABASE) do not.
    let batch_orphan = s.table_group(920_098);
    s.cli.seed_group([&batch_orphan]);
    insert_fake_ddl_job_row(&mut s.tk, 880_005, ActionType::ACTION_CREATE_TABLES, "1", "0");
    reconcile();
    assert!(s.cli.has_group(&batch_orphan));
    delete_fake_ddl_job(&mut s.tk, 880_005);
    insert_fake_ddl_job_row(&mut s.tk, 880_007, ActionType::ACTION_CREATE_SCHEMA, "99", "0");
    reconcile();
    assert!(!s.cli.has_group(&batch_orphan));
    delete_fake_ddl_job(&mut s.tk, 880_007);

    // 3. FLASHBACK CLUSTER skips the entire round.
    let flashback_orphan = s.table_group(920_100);
    s.cli.seed_group([&flashback_orphan]);
    delete_fake_ddl_job(&mut s.tk, 880_010);
    insert_fake_ddl_job_row(&mut s.tk, 880_006, ActionType::ACTION_FLASHBACK_CLUSTER, "0", "0");
    reconcile();
    assert!(s.cli.has_group(&flashback_orphan));
    assert!(!s.cli.has_group(&mut_group));
    delete_fake_ddl_job(&mut s.tk, 880_006);
    reconcile();
    assert!(!s.cli.has_group(&flashback_orphan));
    assert!(s.cli.has_group(&mut_group));
}

#[test]
fn test_affinity_reconcile_concurrent_commit_and_recover() {
    let _gc = TempDisableEmulatorGc::new();
    let mut s = setup_reconcile_test();
    s.set_gc_safe_point();

    // 1. DROP TABLE commits right after the snapshot's tidb_ddl_job read: the one
    // start timestamp keeps the schema and gc_delete_range consistent.
    s.tk.must_exec("create table t_drop_race(a int) affinity='table'");
    let drop_group = s.group_of("t_drop_race");
    let mut tk2 = s.new_tk();
    let (enabled, called) =
        enable_once("afterAffinityReconcileReadDDLJobs", move || tk2.must_exec("drop table t_drop_race"));
    s.reconcile().unwrap();
    drop(enabled);
    assert!(called.load(Ordering::SeqCst));
    assert!(s.cli.has_group(&drop_group), "a table dropped during the snapshot must stay protected");

    // 2. CREATE TABLE creates its PD group and pauses before finishing; the round
    // reads that group, then CREATE finishes before the snapshot, whose schema
    // protects it.
    let paused = pause();
    s.cli.set(|pd| pd.on_after_create = Some(Arc::clone(&paused.hook)));
    let mut tk2 = s.new_tk();
    let creating = std::thread::spawn(move || tk2.must_exec("create table t_create_race(a int) affinity='table'"));
    paused.wait_started();
    let (_, mut create_calls, _) = s.cli.take_calls();
    let create_group = create_calls.pop().unwrap().remove(0);
    assert!(s.cli.has_group(&create_group), "the PD group must exist before the round reads PD");
    let release = paused.release;
    let (enabled, called) = enable_once("afterAffinityReconcileReadPD", move || {
        drop(release);
        creating.join().unwrap();
    });
    s.reconcile().unwrap();
    drop(enabled);
    assert!(called.load(Ordering::SeqCst));
    assert_eq!(create_group, s.group_of("t_create_race"));
    assert!(s.cli.has_group(&create_group), "a table created before the snapshot must stay protected");
    s.cli.set(|pd| pd.on_after_create = None);

    // 3. RECOVER TABLE commits during the snapshot: the group and its custom
    // policy are both kept.
    s.tk.must_exec("create table t_rec_snap(a int) affinity='table'");
    s.tk.must_exec("alter table t_rec_snap affinity_policy='fixed'");
    let recovered_group = s.group_of("t_rec_snap");
    assert_eq!(affinity_policies(&[recovered_group.clone()]), ["fixed"]);
    s.tk.must_exec("drop table t_rec_snap");
    let mut tk2 = s.new_tk();
    let (_enabled, called) =
        enable_once("afterAffinityReconcileReadDDLJobs", move || tk2.must_exec("recover table t_rec_snap"));
    s.reconcile().unwrap();
    assert!(called.load(Ordering::SeqCst));
    assert_eq!(affinity_policies(&[recovered_group]), ["fixed"]);
}

#[test]
fn test_affinity_reconcile_lagging_info_cache_and_consecutive_empty_diffs() {
    let mut s = setup_on(MockStoreDomain::create_with_schema_lease(Duration::from_secs(600)).unwrap());
    s.tk.must_exec("create table t_lag(a int)");
    let orphan = s.table_group(925_001);
    s.cli.seed_group([&orphan]);

    let factory = Arc::clone(&s.domain.stack().factory);
    let schema_version = || factory.catalog.get_latest().schema_meta_version();
    let ddl = Arc::clone(&s.tk.session().domain_services().unwrap().ddl);
    let reload = || ddl.reload_schema().unwrap();
    // A new schema version in the store only, with the diff `diff` makes of it.
    let gen_schema_version = |diff: Option<&dyn Fn(i64) -> tidb_model::SchemaDiff>| {
        let mut version = 0;
        let ctx = tidb_kv::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_TXN_ADMIN);
        tidb_kv::run_in_new_txn(&ctx, &**factory.store.get().unwrap(), true, |_, txn| {
            let meta = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn));
            version = meta.gen_schema_version()?;
            if let Some(diff) = diff {
                meta.set_schema_diff(&diff(version))?;
            }
            Ok(())
        })
        .unwrap();
        version
    };
    reload();

    // 1. A store ahead of the schema cache: the round does nothing, and does not
    // reload the schema itself.
    let schema_id = factory.catalog.get_latest().schema_by_name("test").unwrap().read().id;
    let table_id = s.table("t_lag").id;
    let version = gen_schema_version(Some(&|version| tidb_model::SchemaDiff {
        version,
        action_type: ActionType::ACTION_MODIFY_TABLE_COMMENT,
        schema_id,
        table_id,
        ..Default::default()
    }));
    assert!(schema_version() < version);
    s.reconcile().unwrap();
    assert!(schema_version() < version, "a round must not reload the schema");
    assert!(s.cli.has_group(&orphan));

    // A cancelled context ends the round without calling PD.
    let (cancelled_ctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    s.cli.take_calls();
    reconcile_with(&s.domain, &s.reconciler, &cancelled_ctx).unwrap();
    assert_eq!(s.cli.take_calls().0, 0);

    // 130 consecutive empty schema versions, as failed and cancelled DDLs leave.
    reload();
    assert_eq!(schema_version(), version);
    for _ in 0..130 {
        gen_schema_version(None);
    }
    s.reconcile().unwrap();
    assert!(!s.cli.has_group(&orphan), "consecutive empty schema diffs must not wedge the reconciliation");

    // 2. The cache holds versions N+1 and N-1 while the snapshot needs N.
    let before = factory.catalog.get_latest();
    s.tk.must_exec("create table t_gap_active(a int) affinity='table'");
    let active_group = s.group_of("t_gap_active");
    let target = schema_version();
    assert!(target > before.schema_meta_version());
    let gap_orphan = s.table_group(993_001);
    s.cli.seed_group([&gap_orphan]);
    let mut tk2 = s.new_tk();
    let catalog = Arc::clone(&factory.catalog);
    let (enabled, called) = enable_once("afterAffinityReconcileBeginTxn", move || {
        tk2.must_exec("create table t_gap_newer(a int)");
        let newer = catalog.get_latest();
        assert!(newer.schema_meta_version() > target);
        catalog.upsert_replacing(before, 1);
        assert!(catalog.insert(newer));
        assert!(catalog.get_by_version(target).is_none_or(|is| is.schema_meta_version() != target));
    });
    s.reconcile().unwrap();
    drop(enabled);
    assert!(called.load(Ordering::SeqCst));
    assert!(s.cli.has_group(&active_group));
    assert!(s.cli.has_group(&gap_orphan), "a gap in the cached versions must skip the deletion");

    reload();
    s.reconcile().unwrap();
    assert!(s.cli.has_group(&active_group));
    assert!(!s.cli.has_group(&gap_orphan));
}

#[test]
fn test_affinity_reconcile_steady_state_and_fast_path() {
    let mut s = setup_reconcile_test();
    // 1. No PD group and no affinity table (on infoschema V1): the round ends
    // without querying tidb_ddl_job.
    let cache_size = s.tk.must_query("select @@global.tidb_schema_cache_size").rows()[0][0].clone();
    s.tk.must_exec("set @@global.tidb_schema_cache_size = 0");
    s.tk.must_exec("create table t_v1_no_affinity(a int)");
    assert!(!s.domain.stack().factory.catalog.get_latest().is_v2());
    let fail = fail_loading("mockAffinityReconcileGetDDLJobsErr");
    s.reconcile().unwrap();
    drop(fail);
    s.tk.must_exec(&format!("set @@global.tidb_schema_cache_size = {cache_size}"));

    // 2. The steady state must not scan mysql.gc_delete_range.
    s.tk.must_exec("create table t_steady(a int) affinity='table'");
    let fail = fail_loading("mockAffinityReconcileLoadGCRangesErr");
    s.reconcile().unwrap();
    drop(fail);

    // 3. More than 100 missing partition groups are repaired in chunks.
    let partitions: Vec<String> =
        (0..120).map(|i| format!("partition p{i} values less than ({})", (i + 1) * 10)).collect();
    s.tk.must_exec(&format!(
        "create table tp_many(a int) affinity='partition' partition by range(a) ({})",
        partitions.join(", ")
    ));
    let missing = s.partition_groups_of("tp_many");
    assert_eq!(missing.len(), 120);
    s.cli.delete_group_direct(&missing);
    s.cli.take_calls();
    s.reconcile().unwrap();
    let (_, create_calls, _) = s.cli.take_calls();
    assert_eq!(create_calls.iter().map(Vec::len).collect::<Vec<_>>(), [100, 20]);
    assert!(missing.iter().all(|id| s.cli.has_group(id)));
}

#[test]
fn test_affinity_reconcile_fail_closed_alter_fallback_and_owner_loss() {
    let mut s = setup_reconcile_test();
    let orphan = s.table_group(930_001);
    s.cli.seed_group([&orphan]);

    // 1, 2. A failed read of tidb_ddl_job or gc_delete_range deletes nothing.
    for failpoint in ["mockAffinityReconcileGetDDLJobsErr", "mockAffinityReconcileLoadGCRangesErr"] {
        let _fail = fail_loading(failpoint);
        s.reconcile().unwrap_err();
        assert!(s.cli.has_group(&orphan));
    }

    // 3. Orphans go before the repair, so an orphan partition group that holds a
    // live table's key range does not block the table's own group.
    s.tk.must_exec("create table t_pitr_overlap(a int) affinity='table'");
    let table_id = s.table("t_pitr_overlap").id;
    let live_group = s.table_group(table_id);
    let conflicting_orphan = get_partition_affinity_group_id(&s.codec(), table_id + 1000, table_id);
    s.cli.delete_group_direct([&live_group]);
    let (start_key, end_key) = s.region_range("t_pitr_overlap");
    s.cli.seed_group_with_ranges(&conflicting_orphan, start_key, end_key);
    s.reconcile().unwrap();
    assert!(!s.cli.has_group(&conflicting_orphan));
    assert!(s.cli.has_group(&live_group));

    // 3b. One persistent HTTP 400 overlap falls back to single groups, so the
    // other missing tables converge; a 503 or 429 does not split the batch.
    let tables = ["t_overlap_bad", "t_overlap_good1", "t_overlap_good2"];
    for name in tables {
        s.tk.must_exec(&format!("create table {name}(a int) affinity='table'"));
    }
    let groups = tables.map(|name| s.group_of(name));
    s.cli.delete_group_direct(&groups);
    let (start_key, end_key) = s.region_range("t_overlap_bad");
    s.cli.seed_group_with_ranges("custom_app_overlap", start_key, end_key);
    s.reconcile().unwrap_err();
    assert!(s.cli.has_group("custom_app_overlap"), "a third-party group must never be deleted");
    assert_eq!(groups.each_ref().map(|id| s.cli.has_group(id)), [false, true, true]);
    s.cli.delete_group_direct(["custom_app_overlap", &groups[1], &groups[2]]);
    for error in [
        "request pd http api failed with status: '503 Service Unavailable', body: 'temporary outage'",
        "request pd http api failed with status: '429 Too Many Requests', body: 'slow down'",
    ] {
        s.cli.set(|pd| pd.create_err = Some(error));
        s.cli.take_calls();
        s.reconcile().unwrap_err();
        s.cli.set(|pd| pd.create_err = None);
        let (_, create_calls, _) = s.cli.take_calls();
        assert!(!create_calls.is_empty());
        assert!(create_calls.iter().all(|ids| ids.len() == 3), "{error} must not split the batch");
    }
    s.reconcile().unwrap();
    assert!(groups.iter().all(|id| s.cli.has_group(id)));

    // 4. A failed repair does not stop the deletion, nor a failed deletion the repair.
    s.tk.must_exec("create table t_repair_err(a int) affinity='table'");
    let repair_group = s.group_of("t_repair_err");
    let orphan = s.table_group(930_003);
    s.cli.seed_group([&orphan]);
    s.cli.delete_group_direct([&repair_group]);
    s.cli.set(|pd| {
        pd.create_err =
            Some("request pd http api failed with status: '400 Bad Request', body: 'injected repair failure'");
    });
    s.reconcile().unwrap_err();
    s.cli.set(|pd| pd.create_err = None);
    assert!(!s.cli.has_group(&orphan));
    assert!(!s.cli.has_group(&repair_group));
    let orphan = s.table_group(930_002);
    s.cli.seed_group([&orphan]);
    s.cli.set(|pd| pd.delete_err = Some(UNAVAILABLE));
    s.reconcile().unwrap_err();
    assert!(s.cli.has_group(&repair_group));
    assert!(s.cli.has_group(&orphan));

    // 5. ALTER TABLE ... AFFINITY = '' succeeds although PD's delete fails; the
    // reconciliation cleans up.
    let alter_group = create_table_with_leftover_group(&mut s, "t_alter");
    s.reconcile().unwrap();
    assert!(s.cli.has_group(&repair_group));
    assert!(!s.cli.has_group(&alter_group));
    assert!(!s.cli.has_group(&orphan));

    // 6. Losing the ownership before the deletion or the repair ends the round
    // without calling PD.
    let is_owner = Arc::new(AtomicBool::new(true));
    let owner = Arc::clone(&is_owner);
    let reconciler = s.reconciler.configured_for_test(None, Some(Arc::new(move || owner.load(Ordering::SeqCst))), None);
    let orphan = s.table_group(982_001);
    s.cli.delete_group_direct([&repair_group]);
    s.cli.seed_group([&orphan]);
    for failpoint in ["beforeAffinityReconcileDelete", "beforeAffinityReconcileRepair"] {
        is_owner.store(true, Ordering::SeqCst);
        s.cli.take_calls();
        let owner = Arc::clone(&is_owner);
        let (_enabled, called) = enable_once(failpoint, move || owner.store(false, Ordering::SeqCst));
        reconcile_with(&s.domain, &reconciler, &Context::background()).unwrap();
        assert!(called.load(Ordering::SeqCst), "{failpoint}");
        let (_, create_calls, delete_batches) = s.cli.take_calls();
        assert!(create_calls.is_empty() && delete_batches.is_empty(), "{failpoint}");
        assert!(!s.cli.has_group(&repair_group));
        // The repair's round has no orphan to delete first.
        s.cli.delete_group_direct([&orphan]);
    }

    // 7. The round's context ending between the deletion and the repair is the
    // round's error, so that the tick logs the incomplete round.
    is_owner.store(true, Ordering::SeqCst);
    let orphan = s.table_group(982_002);
    s.cli.seed_group([&orphan]);
    let (round_ctx, cancel) = Context::with_cancel(&Context::background());
    s.cli.set(|pd| pd.on_before_delete = Some(Arc::new(move |_| cancel.cancel())));
    assert_eq!(reconcile_with(&s.domain, &reconciler, &round_ctx), Err("context canceled".to_owned()));
    let (_, create_calls, delete_batches) = s.cli.take_calls();
    assert_eq!((create_calls.len(), delete_batches.len()), (0, 1));
    assert!(!s.cli.has_group(&orphan));
    assert!(!s.cli.has_group(&repair_group));
}

#[test]
fn test_affinity_reconcile_samples_min_job_id_before_snapshot_begin() {
    let mut s = setup_reconcile_test();
    let curr_min_job_id = Arc::new(AtomicI64::new(882_001));
    let min_job_id = Arc::clone(&curr_min_job_id);
    let reconciler = s.reconciler.configured_for_test(
        None,
        Some(Arc::new(|| true)),
        Some(Arc::new(move || min_job_id.load(Ordering::SeqCst))),
    );
    Arc::clone(&s.tk.session().domain_services().unwrap().ddl).stop();
    let group = s.table_group(992_001);
    s.cli.seed_group([&group]);
    insert_fake_ddl_job_row(&mut s.tk, 882_001, ActionType::ACTION_RECOVER_TABLE, "1", "992001");
    let mut tk2 = s.new_tk();
    let (_enabled, called) = enable_once("afterAffinityReconcileBeginTxn", move || {
        delete_fake_ddl_job(&mut tk2, 882_001);
        curr_min_job_id.store(882_002, Ordering::SeqCst);
    });
    reconcile_with(&s.domain, &reconciler, &Context::background()).unwrap();
    assert!(called.load(Ordering::SeqCst));
    assert!(s.cli.has_group(&group), "the snapshot must use the minimum job ID from before it began");
}

/// Go `TestAffinityReconcilePropagatesContextToMetaReaderGets`'s outcome: a
/// round whose context ends during the snapshot deletes nothing.
#[test]
fn test_affinity_reconcile_context_ending_in_the_snapshot_deletes_nothing() {
    let s = setup_reconcile_test();
    let orphan = s.table_group(994_001);
    s.cli.seed_group([&orphan]);
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let (_enabled, called) = enable_once("afterAffinityReconcileReadDDLJobs", move || cancel.cancel());
    assert!(reconcile_with(&s.domain, &s.reconciler, &ctx).unwrap_err().contains("context canceled"));
    assert!(called.load(Ordering::SeqCst));
    assert!(s.cli.has_group(&orphan));
}

/// Go `TestAffinityReconcileTickRecoversPanicAndClosedPool`. A DDL session
/// pool here opens a session for each `Get`, so none can leak.
#[test]
fn test_affinity_reconcile_tick_recovers_panic_and_closed_pool() {
    use tidb_ddl_build::session_pool::DdlSessionPool as _;
    let s = setup_reconcile_test();
    let owner = s.reconciler.configured_for_test(None, Some(Arc::new(|| true)), None);
    let run = |pool: crate::ddl_session_pool::NodeDdlSessionPool| {
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let reconciler = owner.clone();
        let running = std::thread::spawn(move || reconciler.run_for_test(&ctx, &pool, Duration::from_millis(5)));
        (cancel, running)
    };

    // A round whose PD read panics is recovered, and the loop keeps ticking.
    s.cli.take_calls();
    s.cli.set(|pd| pd.get_all_panics = true);
    let (cancel, running) = run(ddl_session_pool(&s.domain));
    let calls = || s.cli.set(|pd| pd.get_all_calls);
    eventuallyf(|| calls() >= 2, Duration::from_secs(10), Duration::from_millis(5), "the loop must keep ticking");
    cancel.cancel();
    running.join().unwrap();

    // Without a pool, or with a closed one, a round does nothing.
    let closed = ddl_session_pool(&s.domain);
    closed.sess_pool().unwrap().close();
    for pool in [crate::ddl_session_pool::NodeDdlSessionPool::default(), closed] {
        s.cli.take_calls();
        let (cancel, running) = run(pool);
        tidb_goruntime::proc::sleep(Duration::from_millis(50));
        cancel.cancel();
        running.join().unwrap();
        assert_eq!(calls(), 0);
    }
}
