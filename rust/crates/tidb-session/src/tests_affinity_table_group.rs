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

//! Go `pkg/ddl/tests/affinitytablegroup/affinity_table_group_test.go`.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_ast::CiString;
use tidb_domain_affinity::{
    AffinityGroupKeyRange, AffinityGroupState, AffinityGroupStates, AffinityGroups, PdAffinityClient, PdHttpError, LabelRule,
};
use tidb_domain_serverinfo::serverinfo_syncer::set_affinity_table_group_capability_for_test;
use tidb_goruntime::sync::Mutex;
use tidb_model::{ActionType, AffinityTableGroupInfo, Job, JobState, SchemaState};
use tidb_errno::errcode;

use crate::domain::mock_store::{domain_of, MockStoreDomain};
use crate::testkit::TestKit;

const OP_CREATE: &str = "create";
const OP_DELETE: &str = "delete";
const OP_READ: &str = "read";
const OP_RANGES: &str = "ranges";

fn pd_error(status: &str) -> PdHttpError {
    PdHttpError::Message(format!("request pd http api failed with status: '{status}', body: 'injected'"))
}

type Ranges = BTreeMap<String, Vec<AffinityGroupKeyRange>>;
/// Runs before a request, which fails with the returned error.
type Hook = Box<dyn FnMut(&mut Ranges, &str) -> Result<(), PdHttpError> + Send>;

/// Go `fakePD`: keeps affinity groups with their key ranges as PD does:
/// creation skips existing IDs whatever their ranges are, and deletion ignores
/// missing IDs.
#[derive(Default)]
struct FakePd(Mutex<FakePdState>);

#[derive(Default)]
struct FakePdState {
    ranges: Ranges,
    calls: HashMap<String, i64>,
    hook: Option<Hook>,
    /// Commits this many groups when `hook` fails a creation.
    commit_before_fail: usize,
}

impl FakePdState {
    fn before(&mut self, op: &str) -> Result<(), PdHttpError> {
        *self.calls.entry(op.to_owned()).or_default() += 1;
        match &mut self.hook {
            Some(hook) => hook(&mut self.ranges, op),
            None => Ok(()),
        }
    }

    fn states<'a>(&self, ids: impl Iterator<Item = &'a String>) -> AffinityGroupStates {
        ids.filter_map(|id| {
            self.ranges.get(id).map(|ranges| {
                let mut state = AffinityGroupState::default();
                state.affinity_group.id = id.clone();
                state.range_count = ranges.len() as i64;
                (id.clone(), state)
            })
        })
        .collect()
    }
}

impl PdAffinityClient for FakePd {
    fn create_affinity_groups(
        &self,
        groups: &AffinityGroups,
        _: bool,
        _: &BTreeMap<String, String>,
    ) -> Result<AffinityGroupStates, PdHttpError> {
        let mut pd = self.0.lock().unwrap();
        let result = pd.before(OP_CREATE);
        let groups: BTreeMap<_, _> = groups.iter().collect();
        let committed = if result.is_err() { pd.commit_before_fail } else { groups.len() };
        for (id, ranges) in groups.iter().take(committed) {
            pd.ranges.entry((*id).clone()).or_insert_with(|| (*ranges).clone());
        }
        result.map(|()| pd.states(groups.keys().copied()))
    }

    fn batch_delete_affinity_groups(&self, ids: &[String], _: bool) -> Result<(), PdHttpError> {
        let mut pd = self.0.lock().unwrap();
        pd.before(OP_DELETE)?;
        for id in ids {
            pd.ranges.remove(id);
        }
        Ok(())
    }

    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        let mut pd = self.0.lock().unwrap();
        pd.before(OP_READ)?;
        Ok(pd.states(ids.iter()))
    }

    fn get_region_label_rules_by_ids(&self, rule_ids: &[String]) -> Result<Vec<LabelRule>, PdHttpError> {
        let mut pd = self.0.lock().unwrap();
        pd.before(OP_RANGES)?;
        let hex = tidb_goruntime::go_hex::encode_to_string;
        Ok(rule_ids
            .iter()
            .filter_map(|rule_id| {
                let ranges = pd.ranges.get(rule_id.strip_prefix("affinity_group/")?)?;
                let data = ranges
                    .iter()
                    .map(|range| serde_json::json!({"start_key": hex(&range.start_key), "end_key": hex(&range.end_key)}))
                    .collect();
                Some(LabelRule { id: rule_id.clone(), data: serde_json::Value::Array(data), ..LabelRule::default() })
            })
            .collect())
    }

    /// Go's embedded nil `pdhttp.Client`: never called.
    fn get_affinity_groups_by_prefix(&self, _: &str) -> Result<AffinityGroupStates, PdHttpError> {
        unreachable!("GetAffinityGroupsByPrefix")
    }

    fn update_affinity_group_policies(&self, _: &[String], _: &str) -> Result<AffinityGroupStates, PdHttpError> {
        unreachable!("UpdateAffinityGroupPolicies")
    }
}

impl FakePd {
    fn set_hook(&self, hook: impl FnMut(&mut Ranges, &str) -> Result<(), PdHttpError> + Send + 'static) {
        let mut pd = self.0.lock().unwrap();
        pd.hook = Some(Box::new(hook));
        pd.calls.clear();
    }

    fn clear_hook(&self) {
        let mut pd = self.0.lock().unwrap();
        pd.hook = None;
        pd.calls.clear();
    }

    fn set_commit_before_fail(&self, groups: usize) {
        self.0.lock().unwrap().commit_before_fail = groups;
    }

    fn snapshot(&self) -> Ranges {
        self.0.lock().unwrap().ranges.clone()
    }
}

/// Go `testEnv`, without its own test kit: what a failpoint callback needs.
#[derive(Clone)]
struct Env {
    domain: Arc<MockStoreDomain>,
    pd: Arc<FakePd>,
    codec: tikv_client::request::Keyspace,
}

struct TestEnv {
    tk: TestKit,
    env: Env,
}

impl std::ops::Deref for TestEnv {
    type Target = Env;
    fn deref(&self) -> &Env {
        &self.env
    }
}

/// Go `newTestEnv`: a cluster that supports affinity table groups with the
/// switch on. nextest runs each test in its own process, so nothing is
/// restored afterwards.
fn new_test_env() -> TestEnv {
    let _keep = set_affinity_table_group_capability_for_test();
    let mut e = new_test_env_without_capability();
    e.tk.must_exec("set global tidb_enable_affinity_table_group = on");
    e
}

fn new_test_env_without_capability() -> TestEnv {
    let mut tk = TestKit::new();
    let domain = domain_of(tk.session()).expect("a mock-store session");
    let codec = tk.session().region_store().keyspace();
    let pd = Arc::new(FakePd::default());
    tidb_domain_affinity::init_manager(Some(Arc::clone(&pd) as Arc<dyn PdAffinityClient>));
    TestEnv { tk, env: Env { domain, pd, codec } }
}

impl Env {
    /// Go `testkit.NewTestKit(e.T, e.store)`.
    fn new_tk(&self) -> TestKit {
        TestKit::from_session(self.domain.new_session().unwrap())
    }

    /// Go `kv.RunInNewTxn` with a `meta.Mutator`.
    fn meta<T>(
        &self,
        f: impl Fn(&tidb_meta::transaction::Mutator<tidb_meta::transaction::KvTransaction<'_>>) -> tidb_meta::Result<T>,
    ) -> T {
        let mut res = None;
        tidb_kv::run_in_new_txn(&tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL), &**self.domain.factory().store.get().unwrap(), true, |_, txn| {
                res = Some(f(&tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn)))?);
                Ok(())
            })
            .unwrap();
        res.unwrap()
    }

    fn global_id(&self) -> i64 {
        self.meta(|meta| meta.global_id())
    }

    fn info_schema(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        self.domain.domain().catalog.get_latest()
    }

    /// The group in the schema, which must be the same as in the meta.
    fn group(&self, name: &str) -> AffinityTableGroupInfo {
        let group = self.info_schema().affinity_table_group_by_name(&CiString::new(name)).cloned().expect(name);
        assert_eq!(self.meta(|meta| meta.affinity_table_group(group.id)), Some(group.clone()));
        group
    }

    fn require_no_group(&self) {
        assert!(self.meta(|meta| meta.list_affinity_table_groups()).is_empty());
        assert!(self.info_schema().all_affinity_table_groups().next().is_none());
    }

    fn ordinal_id(&self, group_id: i64, ordinal: i64) -> String {
        let table_group_id = tidb_ddl::ddl_affinity::get_table_affinity_group_id(&self.codec, group_id);
        format!("{}_i{ordinal}", table_group_id.replacen("t_", "tg_", 1))
    }

    /// Go `pdGroups`: what PD must have for the group.
    fn pd_groups(&self, group: &AffinityTableGroupInfo) -> Ranges {
        use tidb_tablecodec::table_key::encode_table_prefix;
        (0..group.partitions)
            .map(|i| {
                let (start_key, end_key) = self.codec.encode_region_range(
                    &encode_table_prefix(group.start_id + i * group.member_slots),
                    &encode_table_prefix(group.start_id + (i + 1) * group.member_slots),
                );
                (self.ordinal_id(group.id, i), vec![AffinityGroupKeyRange { start_key, end_key }])
            })
            .collect()
    }

    /// Go `lastJob`: the finished job of the last DDL statement.
    fn last_job(&self) -> Job {
        let id = self.new_tk().must_query("admin show ddl jobs 1").rows()[0][0].parse().unwrap();
        self.meta(|meta| meta.get_history_ddl_job(id)).expect("a finished job")
    }

    /// Go `onStep`: runs `f` before the steps of jobs with the given type.
    fn on_step(&self, action: ActionType, f: impl Fn(&Env, &mut Job) + Send + Sync + 'static) -> tidb_failpoint::Guard {
        let env = self.clone();
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |job: &mut dyn Any| {
            let job = job.downcast_mut::<Job>().expect("the step's job");
            if job.type_ == action {
                f(&env, job);
            }
        })
    }

    fn cancel(&self, job: &Job) -> String {
        self.new_tk().must_query(&format!("admin cancel ddl jobs {}", job.id)).rows()[0][1].clone()
    }
}

/// Go `require.ErrorContains(t, tk.ExecToErr(sql), ...)`; answers the text.
fn error_contains(tk: &mut TestKit, sql: &str, wants: &[&str]) -> String {
    let error = tk.must_exec_to_err(sql).error_string();
    for want in wants {
        assert!(error.contains(want), "{error:?} does not contain {want:?}");
    }
    error
}

/// Go `TestCreateAndDropAffinityTableGroup`.
#[test]
fn test_create_and_drop_affinity_table_group() {
    let mut e = new_test_env();
    for cache_size in ["0", "512MB"] {
        e.tk.must_exec(&format!("set global tidb_schema_cache_size = {cache_size}"));
        e.require_no_group();
        let before = e.global_id();
        // More groups than fit into one PD request.
        e.tk.must_exec("create affinity table group G1 partitions 130 member_slots = 8");
        let group = e.group("g1");
        assert_eq!(
            group,
            AffinityTableGroupInfo {
                id: before + 1,
                name: CiString::new("G1"),
                partitions: 130,
                member_slots: 8,
                start_id: before + 3,
                state: SchemaState::PUBLIC,
            }
        );
        assert_eq!(e.pd.snapshot(), e.pd_groups(&group));
        assert_eq!(e.global_id(), before + 2 + 130 * 8);
        let job = e.last_job();
        assert_eq!(job.state, JobState::SYNCED);
        assert_eq!(job.schema_id, group.id);

        // Other DDL and a full reload keep the group, and new tables get later
        // IDs.
        e.tk.must_exec("create table t (a int)");
        let table_id: i64 =
            e.tk.must_query("select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't'")
                .rows()[0][0]
                .parse()
                .unwrap();
        assert!(table_id >= group.start_id + group.partitions * group.member_slots);
        e.tk.must_exec("drop table t");
        assert_eq!(e.group("g1"), group);
        e.tk.must_exec("begin");
        let snapshot_ts = e.tk.must_query("select @@tidb_current_ts").rows()[0][0].parse().unwrap();
        e.tk.must_exec("rollback");

        e.tk.must_exec("create affinity table group g2 partitions 1");
        assert_eq!(e.group("g2").member_slots, tidb_model::DEF_AFFINITY_TABLE_GROUP_MEMBER_SLOTS);
        e.tk.must_exec("drop affinity table group g2");

        e.tk.must_exec("drop affinity table group G1");
        e.require_no_group();
        assert!(e.pd.snapshot().is_empty());
        let snapshot =
            crate::domain::cluster_session_node::get_snapshot_info_schema(e.domain.domain(), snapshot_ts).unwrap();
        assert_eq!(snapshot.all_affinity_table_groups().collect::<Vec<_>>(), [&group]);
    }
}

/// Go `TestAffinityTableGroupStatementChecks`.
#[test]
fn test_affinity_table_group_statement_checks() {
    let mut e = new_test_env();
    let before = e.global_id();
    for options in [
        "g partitions 0",
        "g partitions 8193",
        "g partitions 18446744073709551615",
        "g partitions 1 member_slots = 0",
        "g partitions 1 member_slots = 16777217",
        "g partitions 257 member_slots = 16777216",
        "`a*/b` partitions 1",
    ] {
        e.tk.must_get_err_code(&format!("create affinity table group {options}"), errcode::ErrInvalidAffinityTableGroup);
    }
    let long = "组".repeat(65);
    e.tk.must_get_err_code(&format!("create affinity table group `{long}` partitions 1"), errcode::ErrTooLongIdent);
    e.tk.must_get_err_code("drop affinity table group g", errcode::ErrAffinityTableGroupNotExists);
    e.tk.must_exec("drop affinity table group if exists G");
    e.tk.must_query("show warnings").check(["Note 8280 Unknown affinity table group 'G'"]);
    assert_eq!(e.global_id(), before);

    let longest = "组".repeat(64);
    e.tk.must_exec(&format!("create affinity table group `{longest}` partitions 1 member_slots = 1"));
    e.tk.must_exec("create affinity table group G partitions 2 member_slots = 4");
    e.tk.must_exec("set global tidb_affinity_table_group_max_global_id = 8589934592");
    e.tk.must_exec("create affinity table group largest partitions 256 member_slots = 16777216");
    let before = e.global_id();
    e.tk.must_get_err_code("create affinity table group g partitions 2 member_slots = 4", errcode::ErrAffinityTableGroupExists);
    e.tk.must_exec("create affinity table group if not exists g partitions 2 member_slots = 4");
    e.tk.must_query("show warnings").check(["Note 8279 Affinity table group 'g' already exists"]);
    e.tk.must_exec("create affinity table group if not exists g partitions 2");
    e.tk.must_query("show warnings")
        .check(["Warning 8279 Affinity table group 'G' already exists with PARTITIONS 2 MEMBER_SLOTS = 4"]);

    // The PD probe runs before IDs are reserved.
    e.pd.set_hook(|_, _| Err(pd_error("404 Not Found")));
    e.tk.must_get_err_code("create affinity table group g3 partitions 1", errcode::ErrAffinityTableGroupUnavailable);
    e.pd.clear_hook();
    assert_eq!(e.global_id(), before);

    // The switch only stops creation.
    e.tk.must_exec("set global tidb_enable_affinity_table_group = off");
    e.tk.must_get_err_code("create affinity table group g3 partitions 1", errcode::ErrAffinityTableGroupUnavailable);
    e.tk.must_exec("drop affinity table group g");
}

/// Go `TestAffinityTableGroupCapability`.
#[test]
fn test_affinity_table_group_capability() {
    let mut e = new_test_env_without_capability();
    let switch = |tk: &mut TestKit, value: &str| {
        tk.must_query("select @@global.tidb_enable_affinity_table_group").check([value]);
    };
    switch(&mut e.tk, "0");
    e.tk.must_get_err_code("set global tidb_enable_affinity_table_group = on", errcode::ErrAffinityTableGroupUnavailable);
    switch(&mut e.tk, "0");
    e.tk.must_exec("set global tidb_enable_affinity_table_group = off");

    // Changing the system table directly turns the variable on, but creation
    // still fails before reserving IDs.
    e.tk.must_exec(
        "update mysql.global_variables set variable_value = 'ON' where variable_name = 'tidb_enable_affinity_table_group'",
    );
    e.domain.domain().global_vars.rebuild_sys_var_cache().unwrap();
    assert!(tidb_vardef::ENABLE_AFFINITY_TABLE_GROUP.load(Ordering::SeqCst));
    let before = e.global_id();
    e.tk.must_get_err_code("create affinity table group g partitions 1", errcode::ErrAffinityTableGroupUnavailable);
    assert_eq!(e.global_id(), before);

    // The owner checks again, because a node may join after the submission.
    let restore = Arc::new(set_affinity_table_group_capability_for_test());
    e.tk.must_exec("create affinity table group g partitions 1 member_slots = 1");
    for (action, sql) in [
        (ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP, "create affinity table group g2 partitions 1 member_slots = 1"),
        (ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP, "drop affinity table group g"),
    ] {
        let groups = e.pd.snapshot();
        let step = Arc::clone(&restore);
        let _step = e.on_step(action, move |_, _| step());
        e.tk.must_get_err_code(sql, errcode::ErrAffinityTableGroupUnavailable);
        assert_eq!(e.pd.snapshot(), groups);
        // The executor rejects the statement before allocating a job ID.
        let before = e.global_id();
        e.tk.must_get_err_code(sql, errcode::ErrAffinityTableGroupUnavailable);
        assert_eq!(e.global_id(), before);
        let _keep = set_affinity_table_group_capability_for_test();
    }
    assert_eq!(e.group("g").state, SchemaState::PUBLIC);
}

/// Go `TestCreateAffinityTableGroupFailures`.
#[test]
fn test_create_affinity_table_group_failures() {
    const CREATE: &str = "create affinity table group g partitions 5 member_slots = 2";
    let mut e = new_test_env();
    e.tk.must_exec("create affinity table group keep partitions 2 member_slots = 2");
    let keep = e.group("keep");
    let require_rolled_back = |e: &Env, extra: Ranges| {
        let job = e.last_job();
        assert_eq!(job.type_, ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP);
        assert_eq!(job.state, JobState::ROLLBACK_DONE);
        assert!(e.info_schema().affinity_table_group_by_name(&CiString::new("g")).is_none());
        assert_eq!(e.meta(|meta| meta.list_affinity_table_groups()), [keep.clone()]);
        let mut expected = e.pd_groups(&keep);
        expected.extend(extra);
        assert_eq!(e.pd.snapshot(), expected);
    };

    // deterministic error
    e.pd.set_commit_before_fail(2);
    e.pd.set_hook(|_, op| if op == OP_CREATE { Err(pd_error("400 Bad Request")) } else { Ok(()) });
    error_contains(&mut e.tk, CREATE, &["[ddl:8284]", "400 Bad Request"]);
    assert_eq!(e.pd.0.lock().unwrap().calls[OP_CREATE], 1, "a rejected request must not be retried");
    require_rolled_back(&e, Ranges::new());

    // conflicting range: another range already has the ID of ordinal 3. Reads
    // fail for a while during the rollback, and must neither end it nor hide
    // the conflict.
    e.pd.set_commit_before_fail(0);
    let conflict_id = e.ordinal_id(e.global_id() + 1, 3);
    let conflict = Ranges::from([(
        conflict_id.clone(),
        vec![AffinityGroupKeyRange { start_key: b"a".to_vec(), end_key: b"b".to_vec() }],
    )]);
    let rollback_reads = Arc::new(AtomicI64::new(0));
    let error_count = Arc::new(AtomicI64::new(0));
    e.pd.set_hook({
        let (conflict, rollback_reads, error_count) = (conflict.clone(), Arc::clone(&rollback_reads), Arc::clone(&error_count));
        let mut created = false;
        move |ranges, op| {
            if op == OP_CREATE && !created {
                created = true;
                ranges.extend(conflict.clone());
            }
            if error_count.load(Ordering::SeqCst) > 0
                && op == OP_READ
                && rollback_reads.fetch_add(1, Ordering::SeqCst) < 6
            {
                return Err(pd_error("503 Service Unavailable"));
            }
            Ok(())
        }
    });
    let step = e.on_step(ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP, {
        let error_count = Arc::clone(&error_count);
        move |_, job| {
            if job.state == JobState::ROLLINGBACK && error_count.load(Ordering::SeqCst) == 0 {
                error_count.store(job.error_count, Ordering::SeqCst);
            }
        }
    });
    error_contains(&mut e.tk, CREATE, &[&conflict_id, "[ddl:8284]"]);
    drop(step);
    assert_eq!(error_count.load(Ordering::SeqCst), 1, "a conflict must not be retried");
    assert!(rollback_reads.load(Ordering::SeqCst) >= 7);
    require_rolled_back(&e, conflict);
    e.pd.clear_hook();
    e.pd.batch_delete_affinity_groups(&[conflict_id], true).unwrap();

    // API disappears during rollback
    let mut rejected = false;
    e.pd.set_hook(move |_, op| {
        if op == OP_CREATE {
            rejected = true;
            return Err(pd_error("400 Bad Request"));
        }
        if rejected {
            return Err(pd_error("404 Not Found"));
        }
        Ok(())
    });
    error_contains(&mut e.tk, CREATE, &["400 Bad Request"]);
    require_rolled_back(&e, Ranges::new());
}

/// Go `TestCancelAffinityTableGroupJobs`.
#[test]
fn test_cancel_affinity_table_group_jobs() {
    const CREATE: &str = "create affinity table group g partitions 3 member_slots = 2";
    let mut e = new_test_env();

    // Cancel after some groups are created in PD.
    e.pd.set_commit_before_fail(2);
    e.pd.set_hook(|_, op| if op == OP_CREATE { Err(pd_error("503 Service Unavailable")) } else { Ok(()) });
    let cancelled = Arc::new(Mutex::new(None));
    let step = e.on_step(ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP, {
        let cancelled = Arc::clone(&cancelled);
        move |e, job| {
            if cancelled.lock().unwrap().is_none() && !e.pd.snapshot().is_empty() {
                let result = e.cancel(job);
                *cancelled.lock().unwrap() = Some(result);
            }
        }
    });
    // The result keeps the error that the job hit before.
    error_contains(&mut e.tk, CREATE, &["503 Service Unavailable"]);
    assert_eq!(cancelled.lock().unwrap().as_deref(), Some("successful"));
    assert_eq!(e.last_job().state, JobState::ROLLBACK_DONE);
    e.require_no_group();
    assert!(e.pd.snapshot().is_empty());
    e.pd.clear_hook();
    drop(step);
    e.tk.must_exec(CREATE);
    let group = e.group("g");

    // A drop can be cancelled until the group is delete-only.
    let cancel_at = |e: &Env, state: SchemaState| {
        let result = Arc::new(Mutex::new(None));
        let step = e.on_step(ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP, {
            let result = Arc::clone(&result);
            move |e, job| {
                if result.lock().unwrap().is_none() && job.schema_state == state {
                    let answer = e.cancel(job);
                    *result.lock().unwrap() = Some(answer);
                }
            }
        });
        (step, result)
    };
    let (step, result) = cancel_at(&e, SchemaState::PUBLIC);
    e.tk.must_get_err_code("drop affinity table group g", errcode::ErrCancelledDDLJob);
    drop(step);
    assert_eq!(result.lock().unwrap().as_deref(), Some("successful"));
    assert_eq!(e.group("g"), group);
    assert_eq!(e.pd.snapshot(), e.pd_groups(&group));

    let (step, result) = cancel_at(&e, SchemaState::DELETE_ONLY);
    e.tk.must_exec("drop affinity table group g");
    drop(step);
    let result = result.lock().unwrap().take().unwrap();
    assert!(result.contains("[ddl:8226]"), "{result}");
    e.require_no_group();
    assert!(e.pd.snapshot().is_empty());
}

/// Go `TestDropAffinityTableGroupMovesForward`.
#[test]
fn test_drop_affinity_table_group_moves_forward() {
    let mut e = new_test_env();
    e.tk.must_exec("set global tidb_ddl_error_count_limit = 1");
    e.tk.must_exec("create affinity table group g partitions 3 member_slots = 2");
    let group = e.group("g");
    // The ranges of a group do not matter for dropping it.
    e.pd.0.lock().unwrap().ranges.insert(e.ordinal_id(group.id, 1), Vec::new());

    // While the group is delete-only, statements with the same name wait for
    // the job instead of using the old group.
    let failures = Arc::new(AtomicI64::new(0));
    let statements = Arc::new(Mutex::new(Vec::new()));
    let step = e.on_step(ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP, {
        let (failures, statements) = (Arc::clone(&failures), Arc::clone(&statements));
        let started = AtomicBool::new(false);
        move |e, job| {
            if job.schema_state != SchemaState::DELETE_ONLY || started.swap(true, Ordering::SeqCst) {
                return;
            }
            assert_eq!(e.group("g").state, SchemaState::DELETE_ONLY);
            for sql in [
                "create affinity table group if not exists g partitions 3 member_slots = 4",
                "create affinity table group if not exists g partitions 3 member_slots = 5",
                // This job refers to the group that is already being dropped.
                "drop affinity table group if exists g",
            ] {
                let e = e.clone();
                statements.lock().unwrap().push(tidb_goruntime::goroutine::spawn(move || {
                    let mut tk = e.new_tk();
                    tk.must_exec(sql);
                    tk.must_query("show warnings").len()
                }));
            }
            let mut tk = e.new_tk();
            let deadline = Instant::now() + Duration::from_secs(10);
            while tk.must_query("select count(*) from mysql.tidb_ddl_job").rows()[0][0] != "4" {
                assert!(Instant::now() < deadline, "the statements never queued their jobs");
                tidb_goruntime::proc::sleep(Duration::from_millis(10));
            }
            // PD fails for longer than the error limit. A 404 response, which
            // a deletion takes for success, must not complete the job either.
            let failures = Arc::clone(&failures);
            e.pd.set_hook(move |_, _| match failures.fetch_add(1, Ordering::SeqCst) {
                0..12 => Err(pd_error("503 Service Unavailable")),
                12..14 => Err(pd_error("404 Not Found")),
                _ => Ok(()),
            });
        }
    });
    e.tk.must_exec("drop affinity table group g");
    let statements = std::mem::take(&mut *statements.lock().unwrap());
    assert_eq!(statements.len(), 3);
    let warnings: usize = statements.into_iter().map(|statement| statement.join().unwrap()).sum();
    drop(step);
    // The concurrent creations also call the PD hook, so read this after they
    // finish.
    assert!(failures.load(Ordering::SeqCst) > 14);
    // One creation succeeds. The other one finds the new group, and the second
    // drop finds that its group is gone.
    assert_eq!(warnings, 2);
    let recreated = e.group("g");
    assert_ne!(recreated.id, group.id);
    assert_eq!(recreated.state, SchemaState::PUBLIC);
    assert_eq!(e.pd.snapshot(), e.pd_groups(&recreated));
}

/// Go `TestAffinityTableGroupOwnerChange`.
#[test]
fn test_affinity_table_group_owner_change() {
    let mut e = new_test_env();
    let resigned = Arc::new(AtomicBool::new(false));
    // PD commits some groups, but the owner loses the responses and then its
    // role.
    e.pd.set_commit_before_fail(2);
    e.pd.set_hook({
        let resigned = Arc::clone(&resigned);
        move |_, op| {
            if op == OP_CREATE && !resigned.load(Ordering::SeqCst) {
                return Err(PdHttpError::Message("context deadline exceeded".to_owned()));
            }
            Ok(())
        }
    });
    let _step = e.on_step(ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP, {
        let resigned = Arc::clone(&resigned);
        move |e, job| {
            if job.state != JobState::QUEUEING && !resigned.swap(true, Ordering::SeqCst) {
                let owner = e.domain.domain().ddl.owner_manager().expect("the DDL started");
                owner.resign_owner(&tidb_owner::Context::background()).unwrap();
            }
        }
    });
    e.tk.must_exec("create affinity table group g partitions 3 member_slots = 2");
    assert!(resigned.load(Ordering::SeqCst));
    assert!(e.last_job().error_count > 0);
    let group = e.group("g");
    assert_eq!(e.pd.snapshot(), e.pd_groups(&group));
}

/// Go `TestAffinityTableGroupIDBudget`.
#[test]
fn test_affinity_table_group_id_budget() {
    let mut e = new_test_env();
    // Leave room for one group with 1000 physical IDs, but not for two.
    let target = tidb_vardef::defaults::DEF_TIDB_AFFINITY_TABLE_GROUP_MAX_GLOBAL_ID - 1500;
    e.meta(|meta| meta.advance_global_ids(i32::try_from(target - meta.global_id()?).unwrap()));
    let before = e.global_id();
    assert_eq!(before, target);
    // The executor checks the budget before it probes PD.
    let create = "create affinity table group g partitions 2 member_slots = 1000";
    e.pd.set_hook(|_, _| Err(pd_error("404 Not Found")));
    e.tk.must_get_err_code(create, errcode::ErrAffinityTableGroupIDBudget);
    e.pd.clear_hook();

    // Submit all jobs in one batch. The group that does not fit must not fail
    // the others.
    let sqls = [
        "create table t1 (a int)",
        "create affinity table group g1 partitions 1 member_slots = 1000",
        "create affinity table group g2 partitions 1 member_slots = 1000",
        "create table t2 (a int)",
    ];
    let batched = Arc::new(AtomicBool::new(false));
    let batch = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh", {
        let (env, batched) = (e.env.clone(), Arc::clone(&batched));
        move |ch: &mut dyn Any| {
            let ch = ch.downcast_mut::<tidb_ddl::LimitJobCh>().expect("the submit channel");
            // Do not panic, which would stop the submitter and hang the
            // statements.
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline && env.global_id() == before {
                if ch.len() == sqls.len() - 1 {
                    batched.store(true, Ordering::SeqCst);
                    return;
                }
                tidb_goruntime::proc::sleep(Duration::from_millis(1));
            }
        }
    });
    let statements = sqls.map(|sql| {
        let e = e.env.clone();
        tidb_goruntime::goroutine::spawn(move || {
            let mut tk = e.new_tk();
            tk.must_exec("use test");
            tk.exec_to_err(sql).map(|error| error.error_string())
        })
    });
    let errors = statements.map(|statement| statement.join().unwrap());
    drop(batch);
    assert!(batched.load(Ordering::SeqCst), "the statements were not submitted in one batch");
    assert_eq!((&errors[0], &errors[3]), (&None, &None));
    assert_eq!(e.info_schema().all_affinity_table_groups().count(), 1);
    // DDLExec reports 8028 instead if the other group has already changed the
    // schema version.
    let failed = errors[1].as_ref().or(errors[2].as_ref()).expect("one group does not fit");
    assert!(failed.starts_with("[ddl:8283]") || failed.starts_with("[domain:8028]"), "{failed}");

    // Raising the limit allows new groups again, up to half of the global IDs.
    error_contains(&mut e.tk, create, &["tidb_affinity_table_group_max_global_id = 2147483648"]);
    e.tk.must_exec("set global tidb_affinity_table_group_max_global_id = 18446744073709551615");
    e.tk.must_query("show warnings").check([
        "Warning 1292 Truncated incorrect tidb_affinity_table_group_max_global_id value: '18446744073709551615'",
    ]);
    e.tk.must_query("select @@global.tidb_affinity_table_group_max_global_id").check(["140737488355328"]);
    e.tk.must_exec(create);
}
