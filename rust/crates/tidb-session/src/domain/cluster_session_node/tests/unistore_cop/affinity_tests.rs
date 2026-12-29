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

//! Go `pkg/ddl/affinity_test.go`: the PD affinity groups follow the outcome
//! of CREATE, ALTER, TRUNCATE TABLE and TRUNCATE PARTITION jobs, including
//! the ones that fail or are cancelled.

use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicI64};
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_model::{GoField, GoShared};
use tidb_domain_affinity::{
    AffinityGroupKeyRange, AffinityGroupState, AffinityGroupStates, AffinityGroups, PdAffinityClient,
    PdHttpError,
};
use tidb_model::{ActionType, Job, SchemaState, TableInfo};

const PARTITIONS: &str =
    "partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)";

/// Go `truncateAffinityPDClient`: PD's affinity groups, each with the label
/// rule holding its key ranges, and the scripted failures.
#[derive(Default)]
struct TruncateAffinityPdClient {
    /// Group id -> its label rule's key ranges.
    label_rules: Mutex<BTreeMap<String, Vec<AffinityGroupKeyRange>>>,
    fail_create: AtomicBool,
    fail_delete: AtomicBool,
    /// Go `failAffinityAPI`, `getAllTimeouts`: listing the groups times out.
    fail_list: AtomicBool,
    list_calls: AtomicI64,
    /// Cancellation tests exhaust the three lightweight retries after a
    /// partial commit or a lost response.
    retry_failures: AtomicI64,
    retry_error: Mutex<Option<PdHttpError>>,
    fail_503_once: AtomicBool,
    fail_once: AtomicBool,
    fail_after_create: AtomicBool,
    last_created_groups: Mutex<AffinityGroups>,
    create_calls: AtomicI64,
    create_failures: AtomicI64,
    /// Go `notFoundCreates`: this many creations answer an older PD's 404.
    not_found_creates: AtomicI64,
    delete_calls: AtomicI64,
    /// Go `failPolicy`: policy updates fail with a 500.
    fail_policy: AtomicBool,
    /// Go `policyChunkSize`: a failing update commits this many groups first.
    policy_chunk_size: AtomicI64,
    /// Go `policyCalls`.
    policy_calls: AtomicI64,
    /// Go's mock manager's balance policy of each held group.
    policies: Mutex<BTreeMap<String, String>>,
    /// When positive, a creation request commits at most this many of its
    /// groups and then fails, after `partial_create_skip` requests succeed.
    partial_create_limit: AtomicI64,
    partial_create_skip: AtomicI64,
    partial_created_ids: Mutex<Vec<String>>,
    /// Every group id PD has committed, deleted ones included.
    ever_created: Mutex<BTreeSet<String>>,
}

impl TruncateAffinityPdClient {
    fn commit(&self, groups: &AffinityGroups) {
        let mut rules = self.label_rules.lock().unwrap();
        let mut ever = self.ever_created.lock().unwrap();
        for (id, ranges) in groups {
            rules.entry(id.clone()).or_insert_with(|| ranges.clone());
            ever.insert(id.clone());
        }
    }

    fn exhaust_creation_retries(&self, error: PdHttpError) -> PdHttpError {
        *self.retry_error.lock().unwrap() = Some(error.clone());
        self.retry_failures.store(3, Ordering::SeqCst);
        error
    }

    /// Go `createPartially`: commits groups in id order and fails if it
    /// reaches `limit`.
    fn create_partially(&self, groups: &AffinityGroups, limit: usize) -> Result<AffinityGroupStates, PdHttpError> {
        let committed: AffinityGroups = groups.iter().take(limit).map(|(id, ranges)| (id.clone(), ranges.clone())).collect();
        self.commit(&committed);
        *self.partial_created_ids.lock().unwrap() = committed.keys().cloned().collect();
        if committed.len() == limit {
            return Err(self.exhaust_creation_retries(PdHttpError::Message(format!(
                "injected affinity creation failure after {limit} of {} groups",
                groups.len()
            ))));
        }
        let ids: Vec<String> = committed.keys().cloned().collect();
        self.get_affinity_groups(&ids)
    }

    fn require_ever_created(&self, groups: &AffinityGroups) {
        assert!(!groups.is_empty());
        let ever = self.ever_created.lock().unwrap();
        for id in groups.keys() {
            assert!(ever.contains(id), "group {id} must have been created before the job was cancelled");
        }
    }

    fn last_created(&self) -> AffinityGroups {
        self.last_created_groups.lock().unwrap().clone()
    }

    /// Go `mockManager.UpdateAffinityGroupPolicies`: every group must exist.
    fn update_policies(&self, ids: &[String], policy: &str) -> Result<(), PdHttpError> {
        let rules = self.label_rules.lock().unwrap();
        if let Some(id) = ids.iter().find(|id| !rules.contains_key(*id)) {
            return Err(PdHttpError::GroupNotFound(Box::new(PdHttpError::Message(format!(
                "affinity group {id} not found"
            )))));
        }
        let mut policies = self.policies.lock().unwrap();
        for id in ids {
            policies.insert(id.clone(), policy.to_owned());
        }
        Ok(())
    }
}

impl PdAffinityClient for TruncateAffinityPdClient {
    fn create_affinity_groups(
        &self,
        groups: &AffinityGroups,
        _: bool,
        _: &BTreeMap<String, String>,
    ) -> Result<AffinityGroupStates, PdHttpError> {
        self.create_calls.fetch_add(1, Ordering::SeqCst);
        if self.retry_failures.load(Ordering::SeqCst) > 0 {
            self.retry_failures.fetch_sub(1, Ordering::SeqCst);
            return Err(self.retry_error.lock().unwrap().clone().unwrap());
        }
        if self.not_found_creates.load(Ordering::SeqCst) > 0 {
            self.not_found_creates.fetch_sub(1, Ordering::SeqCst);
            return Err(PdHttpError::Message(
                "request pd http api failed with status: '404 Not Found', body: 'unsupported affinity POST'".to_owned(),
            ));
        }
        if self.fail_503_once.swap(false, Ordering::SeqCst) {
            self.create_failures.fetch_add(1, Ordering::SeqCst);
            return Err(PdHttpError::Message(
                "request pd http api failed with status: '503 Service Unavailable', body: 'injected transient creation failure'".to_owned(),
            ));
        }
        if self.fail_create.load(Ordering::SeqCst) || self.fail_once.swap(false, Ordering::SeqCst) {
            self.create_failures.fetch_add(1, Ordering::SeqCst);
            return Err(PdHttpError::Message("injected affinity creation failure".to_owned()));
        }
        if self.partial_create_limit.load(Ordering::SeqCst) > 0 && self.partial_create_skip.fetch_sub(1, Ordering::SeqCst) - 1 < 0 {
            let limit = self.partial_create_limit.swap(0, Ordering::SeqCst) as usize;
            return self.create_partially(groups, limit);
        }
        self.commit(groups);
        *self.last_created_groups.lock().unwrap() = groups.clone();
        if self.fail_after_create.swap(false, Ordering::SeqCst) {
            return Err(self.exhaust_creation_retries(PdHttpError::Message(
                "injected response loss after affinity creation".to_owned(),
            )));
        }
        let ids: Vec<String> = groups.keys().cloned().collect();
        self.get_affinity_groups(&ids)
    }

    /// Go's mock manager: each held group's state, with its range count
    /// and balance policy.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        let rules = self.label_rules.lock().unwrap();
        let policies = self.policies.lock().unwrap();
        Ok(ids
            .iter()
            .filter_map(|id| {
                rules.get(id).map(|ranges| {
                    let mut state = AffinityGroupState::default();
                    state.group.id = id.clone();
                    state.group.balance_policy = policies.get(id).cloned().unwrap_or_default();
                    state.range_count = ranges.len() as i64;
                    (id.clone(), state)
                })
            })
            .collect())
    }

    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_list.load(Ordering::SeqCst) {
            return Err(PdHttpError::Message("context deadline exceeded".to_owned()));
        }
        let ids: Vec<String> = self.label_rules.lock().unwrap().keys().filter(|id| id.starts_with(prefix)).cloned().collect();
        self.get_affinity_groups(&ids)
    }

    /// Go's embedded nil `pdhttp.Client`: never called.
    fn get_region_label_rules_by_ids(
        &self,
        _: &[String],
    ) -> Result<Vec<tidb_domain_affinity::RegionLabelRule>, PdHttpError> {
        unreachable!("GetRegionLabelRulesByIDs")
    }

    /// Go `truncateAffinityPDClient.UpdateAffinityGroupPolicies`: the mock
    /// manager's update, or a 500 after the first `policy_chunk_size` groups.
    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.policy_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_policy.load(Ordering::SeqCst) {
            let chunk_size = self.policy_chunk_size.load(Ordering::SeqCst) as usize;
            if chunk_size > 0 && ids.len() > chunk_size {
                self.update_policies(&ids[..chunk_size], policy)?;
            }
            return Err(PdHttpError::Message(
                "request pd http api failed with status: '500 Internal Server Error', body: 'injected policy failure'".to_owned(),
            ));
        }
        self.update_policies(ids, policy)?;
        self.get_affinity_groups(ids)
    }

    fn batch_delete_affinity_groups(&self, ids: &[String], _: bool) -> Result<(), PdHttpError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_delete.load(Ordering::SeqCst) {
            return Err(PdHttpError::Message("injected affinity deletion failure".to_owned()));
        }
        let mut rules = self.label_rules.lock().unwrap();
        let mut policies = self.policies.lock().unwrap();
        for id in ids {
            rules.remove(id);
            policies.remove(id);
        }
        Ok(())
    }
}

/// Go `affinityDDLTest`.
struct AffinityDdlTest {
    stack: UnistoreClusterStack,
    cli: Arc<TruncateAffinityPdClient>,
    tk: crate::testkit::TestKit,
    tk_cancel: Arc<Mutex<crate::testkit::TestKit>>,
    schema_id: i64,
}

fn new_affinity_ddl_test() -> AffinityDdlTest {
    let (stack, _users) = cop_backed_stack();
    let cli = Arc::new(TruncateAffinityPdClient::default());
    tidb_domain_affinity::init_manager(Some(Arc::clone(&cli) as Arc<dyn PdAffinityClient>));
    let mut tk = testkit(&stack, 9301);
    tk.must_exec("use test");
    let tk_cancel = Arc::new(Mutex::new(testkit(&stack, 9302)));
    let schema_id = stack.factory.catalog.get_latest().schema_by_name("test").unwrap().read().id;
    AffinityDdlTest { stack, cli, tk, tk_cancel, schema_id }
}

impl Drop for AffinityDdlTest {
    fn drop(&mut self) {
        tidb_domain_affinity::init_manager(None);
    }
}

impl AffinityDdlTest {
    fn table_info(&self, name: &str) -> TableInfo {
        self.stack.factory.catalog.get_latest().table_info_by_name("test", name).expect(name).1.read().clone_like_go()
    }

    /// Go `meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTable`.
    fn persisted(&mut self, id: i64) -> Option<TableInfo> {
        let schema_id = self.schema_id;
        let session = self.tk.session();
        let domain = session.domain_services().unwrap().domain.upgrade().unwrap();
        let ts = domain.transactions.store().get_oracle().get_timestamp().unwrap();
        let mut meta = domain.get_snapshot_meta(ts).unwrap();
        tidb_infoschema::cluster_catalog::with_meta_reader(&mut meta, |reader| reader.table(schema_id, id)).unwrap()
    }

    fn groups_of(&self, info: &TableInfo) -> AffinityGroups {
        let codec = self.stack.opener.store().store().keyspace();
        tidb_ddl::ddl_affinity::build_affinity_group_definitions(&codec, info, None).unwrap()
    }
}

/// Go `newlyRequestedGroups`: the requested groups that did not already
/// belong to the table.
fn newly_requested_groups(requested: &AffinityGroups, original: &AffinityGroups) -> AffinityGroups {
    requested
        .iter()
        .filter(|(id, _)| !original.contains_key(*id))
        .map(|(id, ranges)| (id.clone(), ranges.clone()))
        .collect()
}

/// Go `latestHistoryJobByType`: the newest of the last 20 history jobs of
/// `action`.
fn latest_history_job_by_type(tk: &mut crate::testkit::TestKit, action: ActionType) -> Job {
    for row in tk.must_query("select hex(job_meta) from mysql.tidb_ddl_history order by job_id desc limit 20").rows().to_vec() {
        let hex = &row[0];
        let bytes: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
        let mut job = Job::default();
        job.decode(&bytes).unwrap();
        if job.type_ == action {
            return job;
        }
    }
    panic!("history job not found: action={action:?}");
}

fn json(info: &Option<TableInfo>) -> String {
    serde_json::to_string(info).unwrap()
}

/// Go `requireAffinityGroupsWithLabelRules`: both the groups and the label
/// rules holding their key ranges.
#[track_caller]
fn require_affinity_groups_with_label_rules(
    cli: &TruncateAffinityPdClient,
    groups: &AffinityGroups,
    should_exist: bool,
    msg: &str,
) {
    assert!(!groups.is_empty(), "{msg}");
    let ids: Vec<String> = groups.keys().cloned().collect();
    let states = tidb_domain_affinity::get_groups(&ids).unwrap();
    let rules = cli.label_rules.lock().unwrap();
    for (id, ranges) in groups {
        if should_exist {
            assert!(states.contains_key(id), "group {id}: {msg}");
            assert_eq!(rules.get(id), Some(ranges), "label rule of group {id} should exist: {msg}");
        } else {
            assert!(!states.contains_key(id), "group {id}: {msg}");
            assert!(!rules.contains_key(id), "label rule of group {id} should be deleted: {msg}");
        }
    }
}

fn job_arg(arg: &mut dyn std::any::Any) -> &mut Job {
    arg.downcast_mut::<Job>().expect("a job")
}

fn error_text(tk: &mut crate::testkit::TestKit, sql: &str) -> String {
    tk.exec_to_err(sql).unwrap_or_else(|| panic!("{sql} must fail")).error_string()
}

/// Go `TestAffinityTruncateTableFailureAtomicity`.
#[test]
fn test_affinity_truncate_table_failure_atomicity() {
    for with_policy in [false, true] {
        let mut s = new_affinity_ddl_test();
        s.tk.must_exec("create table t(a int) affinity='table'");
        s.tk.must_exec("insert into t values (1)");
        if with_policy {
            s.tk.must_exec("create masking policy mp on t(a) as a");
        }
        let before = s.table_info("t");
        let persisted_before = json(&s.persisted(before.id));
        for after_create in [false, true] {
            s.cli.fail_create.store(!after_create, Ordering::SeqCst);
            s.cli.fail_after_create.store(after_create, Ordering::SeqCst);
            let failure = if after_create {
                "injected response loss after affinity creation"
            } else {
                "injected affinity creation failure"
            };
            let error = error_text(&mut s.tk, "truncate table t");
            assert!(error.contains(failure), "policy={with_policy} loss={after_create}: {error}");
            s.cli.fail_create.store(false, Ordering::SeqCst);
            assert_eq!(
                json(&s.persisted(before.id)),
                persisted_before,
                "failed truncate must preserve persistent table metadata"
            );
            s.tk.must_query("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='t'")
                .check([before.id.to_string()]);
            if with_policy {
                s.tk.must_query("select table_id from mysql.tidb_masking_policy where policy_name='mp'")
                    .check([before.id.to_string()]);
            }
            s.tk.must_query("select * from t").check(["1"]);
            require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&before), true, "failed truncate must keep the original groups");
            if after_create {
                require_affinity_groups_with_label_rules(&s.cli, &s.cli.last_created(), false, "failed truncate must clean up new table groups");
            }
        }
        s.tk.must_exec("truncate table t");
        s.tk.must_query("select * from t").check(Vec::<String>::new());
    }
}

/// Go `TestAffinityTruncatePartitionCreateResponseLoss`.
#[test]
fn test_affinity_truncate_partition_create_response_loss() {
    for fail_delete in [false, true] {
        let mut s = new_affinity_ddl_test();
        s.tk.must_exec(&format!("create table p(a int) affinity='partition' {PARTITIONS}"));
        s.tk.must_exec("insert into p values (1),(11)");
        let before = s.table_info("p");
        let persisted_before = json(&s.persisted(before.id));
        let original_groups = s.groups_of(&before);
        s.cli.fail_after_create.store(true, Ordering::SeqCst);
        s.cli.fail_delete.store(fail_delete, Ordering::SeqCst);
        // Go `TestAffinityTruncatePartitionCancelDuringCreate`: the in-step
        // rollback, not only the cancellation cleanup, removes the
        // replacement group.
        let removed_during_rollback = Arc::new(Mutex::new(None::<bool>));
        let rollback_hook = {
            let (cli, removed, original) = (Arc::clone(&s.cli), Arc::clone(&removed_during_rollback), original_groups.clone());
            tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", move |arg| {
                let job = job_arg(arg);
                let mut removed = removed.lock().unwrap();
                if job.type_ != ActionType::ACTION_TRUNCATE_TABLE_PARTITION || !job.is_cancelled() || removed.is_some() {
                    return;
                }
                let rules = cli.label_rules.lock().unwrap();
                *removed = Some(cli.last_created().keys().all(|id| original.contains_key(id) || !rules.contains_key(id)));
            })
        };
        let error = error_text(&mut s.tk, "alter table p truncate partition p0");
        drop(rollback_hook);
        assert!(error.contains("injected response loss"), "{error}");
        assert_eq!(
            *removed_during_rollback.lock().unwrap(),
            Some(!fail_delete),
            "the in-step rollback must remove the replacement group's label rule"
        );
        s.cli.fail_delete.store(false, Ordering::SeqCst);
        assert_eq!(json(&Some(s.table_info("p"))), json(&Some(before.clone_like_go())));
        assert_eq!(json(&s.persisted(before.id)), persisted_before);
        s.tk.must_query("select * from p order by a").check(["1", "11"]);
        require_affinity_groups_with_label_rules(&s.cli, &original_groups, true, "cleanup must preserve both original partition groups");
        let replacement_groups = newly_requested_groups(&s.cli.last_created(), &original_groups);
        assert_eq!(replacement_groups.len(), 1, "the PD request must contain exactly one replacement group");
        require_affinity_groups_with_label_rules(&s.cli, &replacement_groups, fail_delete, "failed cleanup must not prevent cancellation");
    }
}

/// Go `TestAffinityTruncatePartitionFailure`.
#[test]
fn test_affinity_truncate_partition_failure() {
    let mut s = new_affinity_ddl_test();
    s.tk.must_exec(&format!("create table p(a int, b int, unique key idx(b) global) affinity='partition' {PARTITIONS}"));
    s.tk.must_exec("insert into p values (1,1),(2,2),(11,11),(12,12)");
    let before = s.table_info("p");
    s.cli.fail_create.store(true, Ordering::SeqCst);
    let error = error_text(&mut s.tk, "alter table p truncate partition p0");
    assert!(error.contains("injected affinity creation failure"), "{error}");
    s.cli.fail_create.store(false, Ordering::SeqCst);
    assert_eq!(
        json(&Some(s.table_info("p"))),
        json(&Some(before.clone_like_go())),
        "failed affinity creation must not publish new partition IDs or DDL state"
    );
    s.tk.must_query("select * from p order by a").check(["1 1", "2 2", "11 11", "12 12"]);
    s.tk.must_query("select * from p use index(idx) order by a").check(["1 1", "2 2", "11 11", "12 12"]);
    s.tk.must_exec("admin check table p");
    require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&before), true, "the groups must stay");

    s.tk.must_exec("alter table p truncate partition p0");
    assert_eq!(
        s.cli.create_failures.load(Ordering::SeqCst),
        4,
        "only the exhausted attempts before replacement failed"
    );
    let after = s.table_info("p");
    let definitions = |info: &TableInfo| info.get_partition_info().unwrap().read().definitions.snapshot();
    assert_ne!(definitions(&before)[0].id, definitions(&after)[0].id);
    assert_eq!(definitions(&before)[1].id, definitions(&after)[1].id);
    assert_eq!(after.get_partition_info().unwrap().read().ddl_state, SchemaState::NONE);
    assert!(after.get_partition_info().unwrap().read().dropping_definitions.snapshot().is_empty());
    s.tk.must_query("select * from p order by a").check(["11 11", "12 12"]);
    s.tk.must_exec("admin check table p");
    require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&after), true, "the new groups must exist");
    let codec = s.stack.opener.store().store().keyspace();
    let old_id = tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, before.id, definitions(&before)[0].id);
    // Go master 6cc48a0c639: the old partition's group stays until
    // delete-range GC.
    assert!(
        tidb_domain_affinity::get_groups(&[old_id.clone()]).unwrap().contains_key(&old_id),
        "old partition affinity group must stay until delete-range GC"
    );
    let end_key = tidb_tablecodec::table_key::encode_table_prefix(definitions(&before)[0].id + 1)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    s.tk.must_query(&format!(
        "select count(*) from (select end_key from mysql.gc_delete_range union all select end_key from mysql.gc_delete_range_done) ranges_to_delete where end_key='{end_key}'"
    ))
    .check(["1"]);

    for scenario in ["delete succeeds", "delete fails", "metadata not committed"] {
        s.tk.must_exec("drop table if exists pc");
        s.tk.must_exec(&format!("create table pc(a int) affinity='partition' {PARTITIONS}"));
        s.tk.must_exec("insert into pc values (1),(11)");
        let before = s.table_info("pc");
        let persisted_before = s.persisted(before.id).unwrap();
        s.cli.fail_delete.store(scenario == "delete fails", Ordering::SeqCst);
        let cancelled = Arc::new(AtomicBool::new(false));
        let replacement_id = Arc::new(AtomicI64::new(0));
        let mut guards = Vec::new();
        const UPDATE_HOOK: &str = "github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr";
        if scenario == "metadata not committed" {
            // Fail the first step after PD has created the replacement groups,
            // before the replacement ids reach the persistent metadata.
            guards.push(tidb_failpoint::enable_for_test(UPDATE_HOOK, "return(1)"));
            let table_id = before.id;
            guards.push(tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", move |arg| {
                let job = job_arg(arg);
                if job.table_id == table_id && job.schema_state == SchemaState::WRITE_ONLY {
                    tidb_failpoint::disable(UPDATE_HOOK);
                }
            }));
        }
        {
            let (cancelled, replacement_id, tk_cancel) = (Arc::clone(&cancelled), Arc::clone(&replacement_id), Arc::clone(&s.tk_cancel));
            let (table_id, metadata_not_committed) = (before.id, scenario == "metadata not committed");
            guards.push(tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |arg| {
                let job = job_arg(arg);
                let ready_to_cancel = if metadata_not_committed {
                    // The restoration keeps the schema state public after the
                    // failed step resets.
                    job.schema_state == SchemaState::PUBLIC && job.error_count > 0
                } else {
                    job.schema_state == SchemaState::WRITE_ONLY
                };
                if job.table_id == table_id
                    && job.type_ == ActionType::ACTION_TRUNCATE_TABLE_PARTITION
                    && ready_to_cancel
                    && !cancelled.swap(true, Ordering::SeqCst)
                {
                    let args = tidb_model::get_truncate_table_args(job).unwrap().unwrap();
                    replacement_id.store(args.read().new_partition_ids.get().snapshot()[0], Ordering::SeqCst);
                    tk_cancel.lock().unwrap().must_exec(&format!("admin cancel ddl jobs {}", job.id));
                }
            }));
        }
        assert!(s.tk.exec_to_err("alter table pc truncate partition p0").is_some(), "{scenario}");
        drop(guards);
        s.cli.fail_delete.store(false, Ordering::SeqCst);
        assert!(cancelled.load(Ordering::SeqCst), "{scenario}: expected partition truncate cancellation");
        assert_ne!(replacement_id.load(Ordering::SeqCst), 0);
        let after_cancel = s.table_info("pc");
        assert_eq!(after_cancel.get_partition_info().unwrap().read().ddl_state, SchemaState::NONE, "{scenario}");
        let persisted = s.persisted(before.id).unwrap();
        assert_eq!(
            serde_json::to_string(&persisted.partition).unwrap(),
            serde_json::to_string(&persisted_before.partition).unwrap(),
            "{scenario}"
        );
        assert_eq!(definitions(&after_cancel).iter().map(|d| d.id).collect::<Vec<_>>(), definitions(&before).iter().map(|d| d.id).collect::<Vec<_>>());
        assert!(after_cancel.get_partition_info().unwrap().read().new_partition_ids.is_empty());
        assert_eq!(after_cancel.get_partition_info().unwrap().read().ddl_action, ActionType::ACTION_NONE);
        s.tk.must_query("select * from pc order by a").check(["1", "11"]);
        require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&before), true, "the original groups stay");
        let new_group_id = tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, before.id, replacement_id.load(Ordering::SeqCst));
        let groups = tidb_domain_affinity::get_groups(std::slice::from_ref(&new_group_id)).unwrap();
        if scenario == "delete fails" {
            assert!(groups.contains_key(&new_group_id), "failed cleanup must not prevent metadata rollback");
        } else {
            assert!(groups.is_empty(), "{scenario}: successful rollback must remove replacement groups");
        }
    }
}

/// Go `TestAffinityTruncateTableCancelKeepsOriginalGroups`.
#[test]
fn test_affinity_truncate_table_cancel_keeps_original_groups() {
    let mut s = new_affinity_ddl_test();
    for level in ["table", "partition"] {
        for (point, want_err) in [
            ("beforeUpdateSchemaVersion", "injected schema version update failure"),
            ("asyncNotifyEventError", "mock publish event error"),
            ("afterUpdateJobToTable", "Cancelled DDL job"),
            ("truncateTableErr", "occur an error after dropping table"),
        ] {
            if point == "truncateTableErr" && level != "partition" {
                continue;
            }
            s.tk.must_exec("drop table if exists t");
            if level == "partition" {
                s.tk.must_exec(&format!("create table t(a int) affinity='partition' {PARTITIONS}"));
            } else {
                s.tk.must_exec("create table t(a int) affinity='table'");
            }
            s.tk.must_exec("insert into t values (1),(11)");
            let before = s.table_info("t");
            let persisted_before = json(&s.persisted(before.id));
            let original_groups = s.groups_of(&before);
            let table_id = before.id;
            let matches = move |job: &Job| job.type_ == ActionType::ACTION_TRUNCATE_TABLE && job.table_id == table_id;
            let error = fail_and_cancel(&mut s, point, matches, |s| error_text(&mut s.tk, "truncate table t"));
            assert!(error.contains(want_err), "{level}/{point}: {error}");
            assert_eq!(json(&s.persisted(before.id)), persisted_before, "{level}/{point}: cancelled truncate must preserve table metadata");
            s.tk.must_query("select * from t order by a").check(["1", "11"]);
            require_affinity_groups_with_label_rules(&s.cli, &original_groups, true, "cancelled truncate must keep the original groups");
            let replacement_groups = s.cli.last_created();
            assert_eq!(replacement_groups.len(), original_groups.len(), "{level}/{point}");
            for id in replacement_groups.keys() {
                assert!(!original_groups.contains_key(id), "the failed attempt must create replacement groups");
            }
            require_affinity_groups_with_label_rules(&s.cli, &replacement_groups, false, "cancelled truncate must delete the replacement groups");

            s.tk.must_exec("truncate table t");
            s.tk.must_query("select * from t").check(Vec::<String>::new());
            let truncated = s.table_info("t");
            require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&truncated), true, "committed truncate must create the new groups");
            require_affinity_groups_with_label_rules(&s.cli, &original_groups, true, "committed truncate must keep the original groups until delete-range GC");
        }
    }
}

/// Go `failAndCancel`: injects a failure after the PD group creation. Most
/// cases cancel the retry through a separate session; the event publication
/// uses the error limit, and `truncateTableErr` cancels before PD.
fn fail_and_cancel(
    s: &mut AffinityDdlTest,
    point: &str,
    matches: impl Fn(&Job) -> bool + Send + Sync + Clone + 'static,
    run: impl FnOnce(&mut AffinityDdlTest) -> String,
) -> String {
    const PREFIX: &str = "github.com/pingcap/tidb/pkg/ddl/";
    let failed = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut guards = Vec::new();
    let inject_schema_version = {
        let (failed, matches) = (Arc::clone(&failed), matches.clone());
        move |arg: &mut dyn std::any::Any| {
            let call = arg.downcast_mut::<(Job, Option<String>)>().unwrap();
            if matches(&call.0) && !failed.swap(true, Ordering::SeqCst) {
                call.1 = Some("injected schema version update failure".to_owned());
            }
        }
    };
    match point {
        "asyncNotifyEventError" => {
            s.tk.must_exec("set @@global.tidb_ddl_error_count_limit = 1");
            guards.push(tidb_failpoint::enable_for_test(&format!("{PREFIX}{point}"), "return"));
        }
        "truncateTableErr" => {
            guards.push(tidb_failpoint::enable_call_for_test(&format!("{PREFIX}beforeUpdateSchemaVersion"), inject_schema_version));
            guards.push(tidb_failpoint::enable_for_test(&format!("{PREFIX}{point}"), "1*return(false)->return(true)"));
        }
        "beforeUpdateSchemaVersion" => {
            guards.push(tidb_failpoint::enable_call_for_test(&format!("{PREFIX}{point}"), inject_schema_version));
        }
        "afterUpdateJobToTable" => {
            let (failed, matches) = (Arc::clone(&failed), matches.clone());
            guards.push(tidb_failpoint::enable_call_ref_for_test::<tidb_ddl::cluster_ddl::AfterUpdateJobToTable>(
                &format!("{PREFIX}{point}"),
                Arc::new(move |job, err| {
                    if matches(job) && !failed.swap(true, Ordering::SeqCst) {
                        *err = Some(tidb_ddl_build::plan_error::DdlPlanError::Unsupported(
                            "injected schema version update failure".to_owned(),
                        ));
                    }
                }),
            ));
        }
        other => panic!("unknown failure point {other}"),
    }
    if point != "asyncNotifyEventError" && point != "truncateTableErr" {
        let (failed, cancelled, tk_cancel) = (Arc::clone(&failed), Arc::clone(&cancelled), Arc::clone(&s.tk_cancel));
        guards.push(tidb_failpoint::enable_call_for_test(&format!("{PREFIX}beforeRefreshJob"), move |arg| {
            let job = job_arg(arg);
            if matches(job) && failed.load(Ordering::SeqCst) && !cancelled.swap(true, Ordering::SeqCst) {
                tk_cancel.lock().unwrap().must_exec(&format!("admin cancel ddl jobs {}", job.id));
            }
        }));
    }
    let error = run(s);
    drop(guards);
    if point == "asyncNotifyEventError" {
        s.tk.must_exec("set @@global.tidb_ddl_error_count_limit = default");
    } else {
        assert!(failed.load(Ordering::SeqCst), "the failed attempt must precede cancellation");
        if point != "truncateTableErr" {
            assert!(cancelled.load(Ordering::SeqCst), "the retry must be cancelled by the user");
        }
    }
    error
}

/// Go `captureCreateJob`: the table infos of the first job of type `tp`.
fn capture_create_job(tp: ActionType) -> (Arc<Mutex<Option<Job>>>, tidb_failpoint::Guard) {
    let captured = Arc::new(Mutex::new(None::<Job>));
    let sink = Arc::clone(&captured);
    let guard = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", move |arg| {
        let job = job_arg(arg);
        let mut captured = sink.lock().unwrap();
        if job.type_ == tp && job.schema_name.to_string() == "test" && captured.is_none() {
            *captured = Some(job.clone());
        }
    });
    (captured, guard)
}

fn captured_tables(captured: &Mutex<Option<Job>>) -> Vec<TableInfo> {
    let mut job = captured.lock().unwrap().clone().expect("the create job must have run");
    if job.type_ == ActionType::ACTION_CREATE_TABLES {
        let args = tidb_model::get_batch_create_table_args(&mut job).unwrap().unwrap();
        return args
            .read()
            .tables
            .get()
            .handles()
            .into_iter()
            .map(|table| table.unwrap().read().table_info.get().unwrap().read().clone_like_go())
            .collect();
    }
    let args = tidb_model::get_create_table_args(&mut job).unwrap().unwrap();
    let info = args.read().table_info.get().unwrap().read().clone_like_go();
    vec![info]
}

fn with_affinity(info: &TableInfo, level: &str) -> TableInfo {
    let mut info = info.clone_like_go();
    info.affinity = tidb_model::new_table_affinity_info_with_level(level).unwrap().map(GoShared::new);
    info
}

/// Go master `TestAffinityMViewOutOfPlaceCutoverCleanup` (5b1bb528c61,
/// 6cc48a0c639): the cutover records whether the retired view had affinity
/// (whatever the shadow carries) and defers deleting its group to
/// delete-range GC, which resolves exactly that group from the job.
#[test]
fn test_affinity_mview_out_of_place_cutover_cleanup() {
    for (name, old_affinity, shadow_affinity) in [
        ("without_affinity", false, false),
        ("with_affinity", true, true),
        ("shadow_only", false, true),
        ("old_only", true, false),
    ] {
        let mut s = new_affinity_ddl_test();
        s.tk.must_exec("set tidb_mview_enable = on");
        s.tk.must_exec("create table source (a int not null)");
        s.tk.must_exec("create materialized view log on source (a)");
        s.tk.must_exec("create materialized view mv (a, cnt) as select a, count(*) from source group by a");
        let mut old_mv = s.table_info("mv");
        if old_affinity {
            old_mv = with_affinity(&old_mv, "table");
            let schema_id = s.schema_id;
            tidb_kv::run_in_new_txn(&tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL), &**s.stack.factory.store.get().unwrap(), true, |_, txn| {
                    tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn)).update_table(schema_id, &mut old_mv.clone_like_go())?;
                    Ok(())
                })
                .unwrap();
            tidb_domain_affinity::create_groups_if_not_exists(&s.groups_of(&old_mv)).unwrap();
        }
        let shadow_name = "__mv_shadow_affinity_cleanup";
        let mut shadow = tidb_ddl_build::table_info_build::build_table_info_with_like(
            "test",
            shadow_name,
            &old_mv,
            tidb_ast::CreateTableTemporary::None,
            false,
        )
        .unwrap();
        shadow.materialized_view_shadow = Some(GoShared::new(tidb_model::table::MaterializedViewShadowInfo {
            source_mview_id: old_mv.id,
            ..Default::default()
        }));
        // The cleanup decision must describe the retired table, even when the
        // internal DDL API is given a shadow with different affinity metadata.
        shadow.affinity = None;
        if shadow_affinity {
            shadow = with_affinity(&shadow, "table");
        }
        let ddl = Arc::clone(&s.tk.session().domain_services().unwrap().ddl);
        let context = s.tk.session().ddl_statement_context();
        ddl.create_materialized_view_shadow_table(s.schema_id, "test", shadow, &context).expect("the shadow is created");
        let shadow = s.table_info(shadow_name);
        let source = s.table_info("source");
        let sources = vec![tidb_model::MViewRefreshSource {
            table_id: source.id,
            mlog_id: source.materialized_view_base.as_ref().unwrap().read().mlog_id,
        }];
        s.tk.must_exec(&format!(
            "update mysql.tidb_mview_refresh_info set last_success_read_tso = null where mview_id = {}",
            old_mv.id
        ));
        s.cli.delete_calls.store(0, Ordering::SeqCst);
        let args = tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs {
            old_mview_id: old_mv.id,
            shadow_table_id: shadow.id,
            build_read_tso: 123456789,
            build_sources: Some(sources),
            expected_last_success_read_tso_null: true,
            ..Default::default()
        };
        let context = s
            .tk
            .session()
            .ddl_statement_context()
            .with_ddl_query("REFRESH MATERIALIZED VIEW mv COMPLETE OUT OF PLACE".to_owned());
        ddl.refresh_materialized_view_complete_out_of_place_cutover(s.schema_id, "test", "mv", args, &context)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(s.table_info("mv").id, shadow.id, "{name}: cutover must promote shadow table");
        assert_eq!(
            s.cli.delete_calls.load(Ordering::SeqCst),
            0,
            "{name}: cutover must defer affinity group deletion to delete-range GC"
        );
        let mut cutover_job = latest_history_job_by_type(&mut s.tk, ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER);
        let cutover_args = tidb_model::get_refresh_materialized_view_complete_out_of_place_cutover_args(&mut cutover_job)
            .unwrap()
            .unwrap();
        assert_eq!(cutover_args.read().old_mview_has_affinity, old_affinity, "{name}");
        let codec = s.stack.opener.store().store().keyspace();
        let resolved = tidb_ddl::ddl_affinity::resolve_retired_affinity_group_ids(&codec, &mut cutover_job).unwrap();
        if old_affinity {
            assert_eq!(resolved, [tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, old_mv.id)], "{name}");
            require_affinity_groups_with_label_rules(
                &s.cli,
                &s.groups_of(&old_mv),
                true,
                "retired MV's group must stay until delete-range GC",
            );
        } else {
            assert!(resolved.is_empty(), "{name}: {resolved:?}");
        }
        if shadow_affinity {
            require_affinity_groups_with_label_rules(
                &s.cli,
                &s.groups_of(&shadow),
                true,
                "cutover must preserve the replacement MV's group",
            );
        }
    }
}

/// Go `TestAffinityCancelledDDLGroupCleanup`: partial PD creation, and a
/// later step failure followed by cancellation, for CREATE and ALTER.
#[test]
fn test_affinity_cancelled_ddl_group_cleanup() {
    let mut s = new_affinity_ddl_test();
    let fail_creation = |cli: &TruncateAffinityPdClient, skip: i64| {
        cli.partial_created_ids.lock().unwrap().clear();
        cli.partial_create_skip.store(skip, Ordering::SeqCst);
        cli.partial_create_limit.store(1, Ordering::SeqCst);
    };
    let require_partially_created = |cli: &TruncateAffinityPdClient, groups: &AffinityGroups| {
        assert_eq!(cli.partial_create_limit.load(Ordering::SeqCst), 0, "the partial creation failure must have been injected");
        let committed = cli.partial_created_ids.lock().unwrap().clone();
        assert!(!committed.is_empty());
        for id in &committed {
            assert!(groups.contains_key(id));
        }
    };

    for (level, delayed) in [("table", false), ("partition", false), ("partition", true)] {
        s.tk.must_exec("drop table if exists c");
        let mut create_sql = format!("create table c(a int) affinity='{level}'");
        if level == "partition" {
            create_sql = format!("{create_sql} {PARTITIONS}");
        }
        let (captured, capture) = capture_create_job(ActionType::ACTION_CREATE_TABLE);
        let error = if delayed {
            let sql = create_sql.clone();
            fail_and_cancel(&mut s, "beforeUpdateSchemaVersion", |job| job.type_ == ActionType::ACTION_CREATE_TABLE, move |s| error_text(&mut s.tk, &sql))
        } else {
            fail_creation(&s.cli, 0);
            error_text(&mut s.tk, &create_sql)
        };
        drop(capture);
        let want = if delayed { "injected schema version update failure" } else { "injected affinity creation failure after 1 of" };
        assert!(error.contains(want), "create/{level}/{delayed}: {error}");
        let created = captured_tables(&captured).remove(0);
        let groups = s.groups_of(&created);
        if delayed {
            s.cli.require_ever_created(&groups);
        } else {
            require_partially_created(&s.cli, &groups);
        }
        assert!(s.persisted(created.id).is_none());
        assert!(error_text(&mut s.tk, "select * from c").contains("doesn't exist"));
        require_affinity_groups_with_label_rules(&s.cli, &groups, false, "cancelled CREATE must delete unused groups");
        if !delayed {
            s.tk.must_exec(&create_sql);
            require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&s.table_info("c")), true, "the created table has its groups");
        }
    }

    // ALTER, with the old level set through SQL where SQL allows it.
    for (name, old_level, new_level, partitioned) in [
        ("none to partition", "", "partition", true),
        ("partition to none", "partition", "", true),
        ("unchanged table", "table", "table", false),
        ("unchanged partition", "partition", "partition", true),
    ] {
        for delayed in [false, true] {
            if (!delayed && new_level.is_empty()) || (delayed && old_level == new_level) {
                continue;
            }
            s.tk.must_exec("drop table if exists a");
            s.tk.must_exec(&if partitioned { format!("create table a(a int) {PARTITIONS}") } else { "create table a(a int)".to_owned() });
            if !old_level.is_empty() {
                s.tk.must_exec(&format!("alter table a affinity='{old_level}'"));
            }
            let before = s.table_info("a");
            let persisted_before = json(&s.persisted(before.id));
            let old_groups = s.groups_of(&before);
            let new_groups = (!new_level.is_empty()).then(|| s.groups_of(&with_affinity(&before, new_level)));
            let alter_sql = format!("alter table a affinity='{new_level}'");
            if delayed {
                let (sql, table_id) = (alter_sql.clone(), before.id);
                let error = fail_and_cancel(
                    &mut s,
                    "beforeUpdateSchemaVersion",
                    move |job| job.type_ == ActionType::ACTION_ALTER_TABLE_AFFINITY && job.table_id == table_id,
                    move |s| error_text(&mut s.tk, &sql),
                );
                assert!(error.contains("injected schema version update failure"), "alter/{name}: {error}");
                if let Some(new_groups) = &new_groups {
                    s.cli.require_ever_created(new_groups);
                }
            } else {
                fail_creation(&s.cli, 0);
                let error = error_text(&mut s.tk, &alter_sql);
                assert!(error.contains("injected affinity creation failure after 1 of"), "alter/{name}: {error}");
                require_partially_created(&s.cli, new_groups.as_ref().unwrap());
            }
            assert_eq!(json(&s.persisted(before.id)), persisted_before, "alter/{name}: cancelled ALTER must keep its metadata");
            if !old_groups.is_empty() {
                require_affinity_groups_with_label_rules(&s.cli, &old_groups, true, "cancelled ALTER must keep its original groups");
            }
            if let Some(new_groups) = &new_groups {
                require_affinity_groups_with_label_rules(&s.cli, new_groups, old_level == new_level, "cancelled ALTER must delete only groups of a new level");
            }
            if old_level != new_level {
                s.tk.must_exec(&alter_sql);
                if let Some(new_groups) = &new_groups {
                    require_affinity_groups_with_label_rules(&s.cli, new_groups, true, "committed ALTER must create the new groups");
                }
                if !old_groups.is_empty() {
                    require_affinity_groups_with_label_rules(&s.cli, &old_groups, false, "committed ALTER must delete the old groups");
                }
            }
        }
    }
}

/// Go `TestAffinityTruncateTablePartitionGrowth` (the response-loss
/// variant): a TRUNCATE queued before the table gained a partition reserves
/// the missing replacement id in its own step, then cancels on the PD
/// failure and leaves no replacement group behind.
#[test]
fn test_affinity_truncate_table_partition_growth() {
    let version = tidb_model::get_job_ver_in_use();
    for job_version in [tidb_model::JobVersion::V1, tidb_model::JobVersion::V2] {
        tidb_model::set_job_ver_in_use(job_version);
        let mut s = new_affinity_ddl_test();
        s.tk.must_exec("create table p(a int) partition by range(a) (partition p0 values less than (10))");
        s.tk.must_exec("insert into p values (1)");
        let original = s.table_info("p");
        let (read_table_tx, read_table_rx) = tidb_goruntime::chan::unbounded::<()>();
        let (resume_tx, resume_rx) = tidb_goruntime::chan::unbounded::<()>();
        let resume_rx = Mutex::new(resume_rx);
        let read_table_tx = Mutex::new(read_table_tx);
        let held = AtomicBool::new(false);
        let original_id = original.id;
        let _hold = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterCheckTruncateTableMaterializedViewConstraints",
            move |arg| {
                if *arg.downcast_mut::<i64>().unwrap() == original_id && !held.swap(true, Ordering::SeqCst) {
                    read_table_tx.lock().unwrap().send(()).unwrap();
                    let _ = resume_rx.lock().unwrap().recv();
                }
            },
        );
        let job_id = Arc::new(AtomicI64::new(0));
        let initial_ids = Arc::new(AtomicI64::new(-1));
        let _step = {
            let (job_id, initial_ids, cli) = (Arc::clone(&job_id), Arc::clone(&initial_ids), Arc::clone(&s.cli));
            tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |arg| {
                let job = job_arg(arg);
                if job.type_ == ActionType::ACTION_TRUNCATE_TABLE
                    && job.table_id == original_id
                    && job_id.compare_exchange(0, job.id, Ordering::SeqCst, Ordering::SeqCst).is_ok()
                {
                    let args = tidb_model::get_truncate_table_args(job).unwrap().unwrap();
                    initial_ids.store(args.read().new_partition_ids.get().len() as i64, Ordering::SeqCst);
                    cli.fail_after_create.store(true, Ordering::SeqCst);
                }
            })
        };
        let mut tk = testkit(&s.stack, 9303);
        tk.must_exec("use test");
        let truncate = std::thread::spawn(move || error_text(&mut tk, "truncate table p"));
        read_table_rx.recv_timeout(std::time::Duration::from_secs(30)).expect("TRUNCATE reads the table");
        s.tk.must_exec("alter table p add partition (partition p1 values less than (20))");
        s.tk.must_exec("alter table p affinity='partition'");
        let original_groups = s.groups_of(&s.table_info("p"));
        resume_tx.send(()).unwrap();
        let error = truncate.join().unwrap();
        assert!(error.contains("injected response loss after affinity creation"), "{job_version:?}: {error}");
        assert_eq!(initial_ids.load(Ordering::SeqCst), 1);
        let created = s.cli.last_created();
        assert_eq!(created.len(), 2, "{job_version:?}");
        let after = s.table_info("p");
        assert_eq!(after.get_partition_info().unwrap().read().definitions.len(), 2);
        assert_eq!(after.id, original.id);
        s.tk.must_query("select * from p").check(["1"]);
        require_affinity_groups_with_label_rules(&s.cli, &original_groups, true, "old groups follow the metadata commit");
        require_affinity_groups_with_label_rules(&s.cli, &created, false, "all replacement groups follow the DDL outcome");
    }
    tidb_model::set_job_ver_in_use(version);
}

/// Go `TestAffinityCreateTransient503`.
#[test]
fn test_affinity_create_transient_503() {
    let mut s = new_affinity_ddl_test();
    s.cli.fail_503_once.store(true, Ordering::SeqCst);
    s.tk.must_exec("create table retry_create(a int) affinity='table'");
    assert_eq!(s.cli.create_failures.load(Ordering::SeqCst), 1);
    assert_eq!(s.cli.create_calls.load(Ordering::SeqCst), 2);
    require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&s.table_info("retry_create")), true, "created after one retry");
    s.tk.must_exec("create table retry_alter(a int)");
    s.cli.fail_503_once.store(true, Ordering::SeqCst);
    s.tk.must_exec("alter table retry_alter affinity='table'");
    assert_eq!(s.cli.create_failures.load(Ordering::SeqCst), 2);
    require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&s.table_info("retry_alter")), true, "altered after one retry");
}

/// SHOW reads the resident tables only and applies LIKE before reading a
/// partition list. Hold a nonmatching table's partition metadata exclusively
/// so eager expansion would block the query.
#[test]
fn test_show_affinity_filters_before_loading_partitions() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9492);
    tk.must_exec("use test");
    tk.must_exec("create table ordinary (a int)");
    tk.must_exec("create table warm (a int) affinity='table'");
    tk.must_exec(&format!("create table tp(a int) affinity='partition' {PARTITIONS}"));
    let latest = stack.factory.catalog.get_latest();
    let v2 = latest.v2().expect("infoschema v2");
    let ordinary_id = v2.table_item_by_name("test", "ordinary").unwrap().table_id;
    v2.evict_table("test", "ordinary");
    assert!(!v2.table_is_cached(ordinary_id));
    assert_eq!(tk.must_query("show affinity").rows().len(), 3);
    assert!(!v2.table_is_cached(ordinary_id));

    let resident = v2.list_tables_with_special_attribute(|table| table.name.lowercase() == "tp");
    let partitions = resident[0].1[0].read().get_partition_info().unwrap();
    let guard = partitions.write();
    let (done_tx, done_rx) = tidb_goruntime::chan::unbounded();
    let query = std::thread::spawn(move || {
        let rows = tk.must_query("show affinity like 'warm'").rows().to_vec();
        done_tx.send(()).unwrap();
        rows
    });
    let finished = done_rx.recv_timeout(std::time::Duration::from_secs(10));
    drop(guard);
    let rows = query.join().unwrap();
    finished.expect("SHOW read the partition metadata of a filtered table");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], "warm");
}

/// Under infoschema v1, a session-local temporary table named like a
/// persistent affinity table must not hide it from `SHOW AFFINITY`: Go reads
/// `e.is.ListTablesWithSpecialAttribute`, which knows no temporary tables.
#[test]
fn test_show_affinity_v1_not_hidden_by_local_temporary_table() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9493);
    tk.must_exec("use test");
    tk.must_exec("set @@global.tidb_schema_cache_size = 0");
    tk.must_exec("create table t1 (id int) affinity='table'");
    assert!(stack.factory.catalog.get_latest().v2().is_none(), "the test needs infoschema v1");
    tk.must_exec("create temporary table t1 (id int)");
    let rows = tk.must_query("show affinity").rows().to_vec();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!((rows[0][0].as_str(), rows[0][1].as_str()), ("test", "t1"));
}

/// Go master `TestShowAffinitySnapshot` (727915525b9): SHOW AFFINITY lists
/// the tables of the statement's infoschema, so `tidb_snapshot` shows the
/// tables as they were.
#[test]
fn test_show_affinity_snapshot() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(9303)).unwrap();
    rows(&mut session, "use test");
    rows(&mut session, "insert into mysql.tidb (variable_name, variable_value) values ('tikv_gc_safe_point', '20060102-15:04:05 +0000 UTC')");
    rows(
        &mut session,
        "create table p (id int) affinity='partition' partition by range (id) (partition p0 values less than (10), partition p1 values less than maxvalue)",
    );
    rows(&mut session, "begin");
    rows(&mut session, "select 1");
    let snapshot = session.current_tso().value() as u64;
    rows(&mut session, "rollback");
    rows(&mut session, "drop table p");
    rows(&mut session, "create table current_t (id int) affinity='table'");
    let first_three = |rows: Vec<Vec<String>>| -> Vec<Vec<String>> {
        let mut rows: Vec<Vec<String>> = rows.into_iter().map(|row| row[..3].to_vec()).collect();
        rows.sort();
        rows
    };
    assert_eq!(first_three(displayed(rows(&mut session, "show affinity"))), [["test", "current_t", "NULL"]]);
    // A session-local temporary table sharing the persistent table's name must
    // not shadow it in InfoSchemaV2's special-attribute enumeration.
    rows(&mut session, "create temporary table current_t (id int)");
    assert_eq!(first_three(displayed(rows(&mut session, "show affinity"))), [["test", "current_t", "NULL"]]);
    rows(&mut session, "drop temporary table current_t");

    rows(&mut session, &format!("set @@tidb_snapshot = {snapshot}"));
    assert_eq!(
        first_three(displayed(rows(&mut session, "show affinity"))),
        [["test", "p", "p0"], ["test", "p", "p1"]]
    );
}

/// Go master `TestAffinityTruncatePartitionPreparation` (727915525b9): the
/// first step prepares every post-truncate group (backfilling untouched ones)
/// and records it, so finalization creates nothing; a job an older owner left
/// in write-only without that record prepares there and rolls back cleanly on
/// a PD refusal; one an older owner published unprepared retries the
/// finalization's creation past the DDL error limit.
#[test]
fn test_affinity_truncate_partition_preparation() {
    const BEFORE_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";
    let original_version = tidb_model::get_job_ver_in_use();
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_millis(60));
    for version in [tidb_model::JobVersion::V1, tidb_model::JobVersion::V2] {
        for scenario in ["prepared", "legacy write only", "legacy finalization"] {
            let name = format!("{version:?}/{scenario}");
            let mut s = new_affinity_ddl_test();
            tidb_model::set_job_ver_in_use(version);
            s.tk.must_exec(&format!("create table p(a int) affinity='partition' {PARTITIONS}"));
            s.tk.must_exec("insert into p values (1),(11)");
            let before = s.persisted(s.table_info("p").id).unwrap();
            let before_definitions = before.get_partition_info().unwrap().read().definitions.snapshot();
            let codec = s.stack.opener.store().store().keyspace();
            let untouched_id = tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, before.id, before_definitions[1].id);
            if scenario == "prepared" {
                // Groups can be missing when the table was created before PD supported affinity.
                s.cli.batch_delete_affinity_groups(&[untouched_id.clone()], true).unwrap();
                // Both groups fit below the injection limit, so the partial path succeeds.
                s.cli.partial_create_limit.store(3, Ordering::SeqCst);
            }
            let error_limit = (scenario == "legacy finalization").then(|| {
                let limit = s.tk.must_query("select @@global.tidb_ddl_error_count_limit").rows()[0][0].clone();
                s.tk.must_exec("set global tidb_ddl_error_count_limit = 1");
                limit
            });
            let final_attempts = Arc::new(Mutex::new(Vec::<std::time::Instant>::new()));
            let injected = Arc::new(AtomicBool::new(false));
            let rollback_args = Arc::new(Mutex::new(None::<(Vec<i64>, Vec<i64>, bool)>));
            let original_args = Arc::new(Mutex::new(None::<(Vec<i64>, Vec<i64>, bool)>));
            let job_id = Arc::new(AtomicI64::new(0));
            let prepared_at_write_only = Arc::new(AtomicBool::new(false));
            let hook = {
                let prepared_at_write_only = Arc::clone(&prepared_at_write_only);
                let (cli, final_attempts, injected, rollback_args, original_args, job_id, untouched_id) = (
                    Arc::clone(&s.cli),
                    Arc::clone(&final_attempts),
                    Arc::clone(&injected),
                    Arc::clone(&rollback_args),
                    Arc::clone(&original_args),
                    Arc::clone(&job_id),
                    untouched_id.clone(),
                );
                let table_id = before.id;
                tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
                    let job = job_arg(arg);
                    if job.type_ != ActionType::ACTION_TRUNCATE_TABLE_PARTITION {
                        return;
                    }
                    let ids = |job: &mut Job| {
                        let args = tidb_model::get_truncate_table_args(job).unwrap().unwrap();
                        let args = args.read();
                        (
                            args.old_partition_ids.get().snapshot(),
                            args.new_partition_ids.get().snapshot(),
                            args.affinity_groups_prepared.get(),
                        )
                    };
                    if job.is_rollingback() {
                        *rollback_args.lock().unwrap() = Some(ids(job));
                        return;
                    }
                    // The first step records the prepared groups, so a
                    // write-only step of a current owner prepares nothing.
                    if scenario == "prepared" && job.schema_state == SchemaState::WRITE_ONLY {
                        prepared_at_write_only.store(ids(job).2, Ordering::SeqCst);
                    }
                    let state =
                        if scenario == "legacy write only" { SchemaState::WRITE_ONLY } else { SchemaState::DELETE_REORGANIZATION };
                    if job.schema_state != state {
                        return;
                    }
                    if scenario == "legacy finalization" {
                        final_attempts.lock().unwrap().push(std::time::Instant::now());
                    }
                    if injected.swap(true, Ordering::SeqCst) {
                        return;
                    }
                    job_id.store(job.id, Ordering::SeqCst);
                    if scenario != "prepared" {
                        let (old_ids, new_ids, _) = ids(job);
                        // Re-encode the job with only the fields written by older owners.
                        job.fill_args(Some(GoShared::new(tidb_model::TruncateTableArgs {
                            old_partition_ids: GoField::new(GoSharedSlice::from_vec(old_ids.clone())),
                            new_partition_ids: GoField::new(GoSharedSlice::from_vec(new_ids.clone())),
                            ..Default::default()
                        })));
                        job.encode(true).unwrap();
                        *original_args.lock().unwrap() = Some((old_ids, new_ids.clone(), false));
                        if scenario == "legacy finalization" {
                            // Simulate missing groups on an owner upgrade.
                            let replacement_id = tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, table_id, new_ids[0]);
                            cli.batch_delete_affinity_groups(&[replacement_id, untouched_id.clone()], true).unwrap();
                        }
                    }
                    cli.not_found_creates.store(if scenario == "legacy finalization" { 3 } else { 1 }, Ordering::SeqCst);
                })
            };
            let error = s.tk.exec_to_err("alter table p truncate partition p0");
            drop(hook);
            if let Some(limit) = error_limit {
                s.tk.must_exec(&format!("set global tidb_ddl_error_count_limit = {limit}"));
            }
            assert!(injected.load(Ordering::SeqCst), "{name}");
            let after = s.persisted(before.id).unwrap();
            let after_definitions = after.get_partition_info().unwrap().read().definitions.snapshot();
            if scenario == "legacy write only" {
                let error = error.expect("the truncate fails").error_string();
                assert!(error.contains("unsupported affinity POST"), "{name}: {error}");
                assert_eq!(
                    serde_json::to_string(&after.partition).unwrap(),
                    serde_json::to_string(&before.partition).unwrap(),
                    "{name}"
                );
                assert_eq!(*rollback_args.lock().unwrap(), *original_args.lock().unwrap(), "{name}");
                assert!(rollback_args.lock().unwrap().is_some(), "{name}");
                let hex = s
                    .tk
                    .must_query(&format!(
                        "select hex(job_meta) from mysql.tidb_ddl_history where job_id = {}",
                        job_id.load(Ordering::SeqCst)
                    ))
                    .rows()[0][0]
                    .clone();
                let bytes: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
                let mut history = Job::default();
                history.decode(&bytes).unwrap();
                assert_eq!(history.state, tidb_model::JobState::CANCELLED, "{name}");
                assert!(history.error.unwrap().read().to_string().contains("unsupported affinity POST"), "{name}");
                s.tk.must_query("select * from p order by a").check(["1", "11"]);
            } else {
                assert!(error.is_none(), "{name}: {:?}", error.map(|error| error.error_string()));
                assert_ne!(before_definitions[0].id, after_definitions[0].id, "{name}");
                assert_eq!(before_definitions[1].id, after_definitions[1].id, "{name}");
                if scenario == "prepared" {
                    assert_eq!(s.cli.not_found_creates.load(Ordering::SeqCst), 1, "{name}: finalization must not send a create request");
                    assert!(prepared_at_write_only.load(Ordering::SeqCst), "{name}: the public step records the prepared groups");
                } else {
                    assert_eq!(s.cli.not_found_creates.load(Ordering::SeqCst), 0, "{name}: legacy finalization must retry a failed create");
                    let times = final_attempts.lock().unwrap().clone();
                    assert_eq!(times.len(), 4, "{name}");
                    for pair in times.windows(2) {
                        assert!(pair[1] - pair[0] >= std::time::Duration::from_millis(60), "{name}: legacy finalization keeps backing off beyond the DDL error limit");
                    }
                    let replacement_id = tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, before.id, after_definitions[0].id);
                    let created = s.cli.last_created();
                    assert!(created.contains_key(&replacement_id), "{name}");
                    assert!(created.contains_key(&untouched_id), "{name}");
                }
                require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&after), true, "all current partition groups must exist");
                s.tk.must_query("select * from p order by a").check(["11"]);
            }
            s.tk.must_exec("admin check table p");
        }
    }
    tidb_model::set_job_ver_in_use(original_version);
}

/// Go master (`./gorun-master`): SHOW TABLES under `tidb_snapshot` lists the
/// tables of the snapshot's infoschema (the executor's `e.is`), as every
/// SHOW does.
#[test]
fn test_show_tables_follows_tidb_snapshot() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(9304)).unwrap();
    rows(&mut session, "use test");
    rows(&mut session, "insert into mysql.tidb (variable_name, variable_value) values ('tikv_gc_safe_point', '20060102-15:04:05 +0000 UTC')");
    rows(&mut session, "create table snap_t (id int)");
    rows(&mut session, "insert into snap_t values (7)");
    rows(&mut session, "begin");
    rows(&mut session, "select 1");
    let snapshot = session.current_tso().value() as u64;
    rows(&mut session, "rollback");
    rows(&mut session, "drop table snap_t");
    rows(&mut session, "create table now_t (id int)");
    // Go master lists no LOCAL temporary table.
    rows(&mut session, "create temporary table tmp_t (id int)");
    assert_eq!(displayed(rows(&mut session, "show tables")), [["now_t"]]);
    rows(&mut session, "drop temporary table tmp_t");
    rows(&mut session, &format!("set @@tidb_snapshot = {snapshot}"));
    assert_eq!(displayed(rows(&mut session, "select * from snap_t")), [["7"]]);
    assert_eq!(displayed(rows(&mut session, "show tables")), [["snap_t"]]);
}

/// Go `executor.AlterTableAffinityPolicy`'s job for ALTER TABLE `table`
/// [PARTITION `partitions`] AFFINITY_POLICY = `policy`; the job resolves its
/// groups when it runs. (The statement's grammar is not in this parser yet,
/// so the tests submit the job the executor builds.)
fn affinity_policy_job(stack: &UnistoreClusterStack, table: &str, policy: &str, partitions: &[&str]) -> tidb_ddl::JobWrapper {
    let catalog = stack.factory.catalog.get_latest();
    let schema_id = catalog.schema_by_name("test").unwrap().read().id;
    let (_, info) = catalog.table_info_by_name("test", table).expect(table);
    let info = info.read();
    let mut job = Job::default();
    job.version = tidb_model::get_job_ver_in_use();
    job.schema_id = schema_id;
    job.table_id = info.id;
    job.schema_name = "test".into();
    job.table_name = info.name.lowercase().to_owned().into();
    job.type_ = ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY;
    job.binlog_info = Some(GoShared::new(Default::default()));
    let args = tidb_model::AlterTableAffinityPolicyArgs {
        policy: policy.to_owned(),
        partition_names: partitions.iter().map(|name| tidb_ast::CiString::new(*name)).collect(),
    };
    tidb_ddl::JobWrapper {
        job,
        args: tidb_model::JobArgsValue::AlterTableAffinityPolicy(Some(GoShared::new(args))),
        id_allocated: true,
    }
}

/// Go `ExecutorForTest.DoDDLJobWrapper`.
fn deliver_job(tk: &mut crate::testkit::TestKit, mut job: tidb_ddl::JobWrapper) -> Result<(), String> {
    job.job.query = "skip".into();
    let session = tk.session();
    let ddl = Arc::clone(&session.domain_services().unwrap().ddl);
    ddl.do_ddl_job_wrapper(&session.ddl_statement_context(), job).map(|_| ()).map_err(|error| error.to_string())
}

fn alter_affinity_policy(
    stack: &UnistoreClusterStack,
    tk: &mut crate::testkit::TestKit,
    table: &str,
    policy: &str,
    partitions: &[&str],
) -> Result<(), String> {
    deliver_job(tk, affinity_policy_job(stack, table, policy, partitions))
}

/// Go `affinityPolicies`: the balance policy of each group in PD, or
/// "missing" for a group PD does not have.
fn affinity_policies(ids: &[String]) -> Vec<String> {
    let groups = tidb_domain_affinity::get_groups(ids).unwrap();
    ids.iter()
        .map(|id| groups.get(id).map_or_else(|| "missing".to_owned(), |group| group.group.balance_policy.clone()))
        .collect()
}

/// Go `affinityGroupIDsOf`: a table's group IDs in partition order.
fn affinity_group_ids_of(stack: &UnistoreClusterStack, name: &str) -> Vec<String> {
    affinity_group_ids_in(stack, "test", name)
}

fn affinity_group_ids_in(stack: &UnistoreClusterStack, db: &str, name: &str) -> Vec<String> {
    let codec = stack.opener.store().store().keyspace();
    let (_, info) = stack.factory.catalog.get_latest().table_info_by_name(db, name).expect(name);
    let info = info.read();
    match info.get_partition_info() {
        None => vec![tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, info.id)],
        Some(partition) => partition
            .read()
            .definitions
            .snapshot()
            .iter()
            .map(|definition| tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, info.id, definition.id))
            .collect(),
    }
}

fn last_ddl_job(tk: &mut crate::testkit::TestKit) -> Vec<String> {
    tk.must_query("admin show ddl jobs 1").rows()[0].clone()
}

fn policies(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[test]
fn test_affinity_policy_uses_store_keyspace() {
    let mut s = new_affinity_ddl_test();
    s.tk.must_exec("create table t(a int) affinity='table'");
    s.tk.must_exec(&format!("create table tp(a int) affinity='partition' {PARTITIONS}"));
    s.tk.must_exec("alter table t affinity_policy='fixed'");
    s.tk.must_exec("alter table tp partition p1 affinity_policy='fixed'");

    // Check the IDs sent to PD independently of the DDL and SHOW helpers.
    let prefix = if tidb_config_kerneltype::is_next_gen() {
        let tikv_client::request::Keyspace::Enable { keyspace_id } = s.stack.opener.store().store().keyspace() else {
            panic!("NextGen mock store requires a keyspace");
        };
        format!("_tidb_ks{keyspace_id}_")
    } else {
        "_tidb_".to_owned()
    };
    let t = s.table_info("t");
    let tp = s.table_info("tp");
    let partition_id = tp.get_partition_info().unwrap().read().definitions.with_visible(|defs| defs[1].id);
    let expected = BTreeMap::from([
        (format!("{prefix}t_{}", t.id), "fixed".to_owned()),
        (format!("{prefix}pt_{}_p{partition_id}", tp.id), "fixed".to_owned()),
    ]);
    assert_eq!(*s.cli.policies.lock().unwrap(), expected);
    assert_eq!(s.tk.must_query("show affinity like 't'").rows()[0][8], "fixed");
    let rows = s.tk.must_query("show affinity like 'tp'").rows().to_vec();
    assert_eq!(rows.iter().map(|row| row[8].as_str()).collect::<Vec<_>>(), ["auto", "fixed"]);
}

/// Go `TestAffinityPolicyTransientError` (Go master dae13f380e6): a PD
/// failure that may pass keeps the job running, and the next attempt sets
/// the policy.
#[test]
fn test_affinity_policy_transient_error() {
    let mut s = new_affinity_ddl_test();
    s.tk.must_exec("create table t(a int) affinity='partition' partition by hash(a) partitions 2");
    s.cli.fail_policy.store(true, Ordering::SeqCst);
    let failed_state = Arc::new(Mutex::new(None));
    let _hook = {
        let (cli, failed_state) = (Arc::clone(&s.cli), Arc::clone(&failed_state));
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", move |arg| {
            let job = job_arg(arg);
            if job.type_ == ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY && cli.fail_policy.swap(false, Ordering::SeqCst) {
                *failed_state.lock().unwrap() = Some(job.state);
            }
        })
    };
    let err = s.tk.exec_to_err("alter table t affinity_policy='fixed'");
    assert_eq!(*failed_state.lock().unwrap(), Some(tidb_model::JobState::RUNNING));
    assert!(err.is_none(), "{err:?}");
    // Four HTTP failures exhaust the manager retries; the next worker attempt succeeds.
    assert_eq!(s.cli.policy_calls.load(Ordering::SeqCst), 5);
    assert_eq!(affinity_policies(&affinity_group_ids_of(&s.stack, "t")), policies(&["fixed", "fixed"]));
    assert_eq!(last_ddl_job(&mut s.tk)[11], "synced");
}

/// Go `TestAffinityPolicyPartialCommitOnCancellation` (Go master
/// dae13f380e6): a cancelled job keeps the policies of the groups PD
/// committed, and repeating it converges.
#[test]
fn test_affinity_policy_partial_commit_on_cancellation() {
    let mut s = new_affinity_ddl_test();
    s.tk.must_exec("create table t(a int) affinity='partition' partition by hash(a) partitions 2");
    let error_limit = s.tk.must_query("select @@global.tidb_ddl_error_count_limit").rows()[0][0].clone();
    s.tk.must_exec("set global tidb_ddl_error_count_limit = 1");
    s.cli.policy_chunk_size.store(1, Ordering::SeqCst);
    s.cli.fail_policy.store(true, Ordering::SeqCst);

    const ALTER: &str = "alter table t affinity_policy='fixed'";
    const SHOW: &str = "show affinity where Table_name = 't'";
    assert!(s.tk.exec_to_err(ALTER).is_some());
    let job = last_ddl_job(&mut s.tk);
    assert_eq!(job[3], "alter table affinity policy");
    assert_eq!(job[11], "cancelled");
    // Two DDL attempts exhaust four PD requests each before cancellation.
    assert_eq!(s.cli.policy_calls.load(Ordering::SeqCst), 8);

    // Cancellation preserves policies in the committed PD chunk. Repeating the
    // same ALTER TABLE ... AFFINITY_POLICY converges all partitions idempotently.
    let mut expected = ["fixed", "auto"];
    let ids = affinity_group_ids_of(&s.stack, "t");
    if ids[0] > ids[1] {
        // The DDL sends group IDs to PD in sorted order.
        expected.swap(0, 1);
    }
    let mut rows = s.tk.must_query(SHOW).rows().to_vec();
    rows.sort();
    assert_eq!(rows.iter().map(|row| row[2].as_str()).collect::<Vec<_>>(), ["p0", "p1"]);
    assert_eq!(rows.iter().map(|row| row[8].as_str()).collect::<Vec<_>>(), expected);

    s.cli.fail_policy.store(false, Ordering::SeqCst);
    s.tk.must_exec(ALTER);
    let mut rows = s.tk.must_query(SHOW).rows().to_vec();
    rows.sort();
    assert_eq!(rows.iter().map(|row| row[8].as_str()).collect::<Vec<_>>(), ["fixed", "fixed"]);
    s.tk.must_exec(&format!("set global tidb_ddl_error_count_limit = {error_limit}"));
}

/// Go `TestAffinityReenableResetsPolicyAfterDeleteFailure` (Go master
/// dae13f380e6): enabling AFFINITY again sets the default policy on a group
/// whose deletion failed when AFFINITY was removed.
#[test]
fn test_affinity_reenable_resets_policy_after_delete_failure() {
    let mut s = new_affinity_ddl_test();
    s.tk.must_exec("create table t(a int) affinity='table'");
    s.tk.must_exec("alter table t affinity_policy='fixed'");
    let ids = affinity_group_ids_of(&s.stack, "t");

    s.cli.fail_delete.store(true, Ordering::SeqCst);
    s.tk.must_exec("alter table t affinity=''");
    const SHOW: &str = "show affinity where Table_name = 't'";
    assert!(s.tk.must_query(SHOW).rows().is_empty());
    assert!(s.cli.delete_calls.load(Ordering::SeqCst) > 0);
    assert_eq!(affinity_policies(&ids), policies(&["fixed"]));

    s.tk.must_exec("alter table t affinity='table'");
    let rows = s.tk.must_query(SHOW).rows().to_vec();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][8], "auto");
}

/// Go master `TestAffinityPolicy` (dae13f380e6, 6cc48a0c639) end-to-end
/// through SQL statements and direct job validation: the table or partition
/// groups take the policy, AFFINITY='table' appends a Note, invalid statements
/// fail before queuing and invalid queued jobs cancel, TRUNCATE keeps the
/// policies, a missing group fails until ALTER TABLE ... AFFINITY recreates it,
/// and enabling AFFINITY sets `auto`.
#[test]
fn test_affinity_policy() {
    let (stack, _users) = cop_backed_stack();
    tidb_domain_affinity::init_manager(None);
    let mut tk = testkit(&stack, 9311);
    tk.must_exec("use test");
    tk.must_exec("create table tp(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than maxvalue)");
    tk.must_exec("create table t(a int) affinity='table'");
    tk.must_exec("create table tn(a int)");
    tk.must_exec("create table tnp(a int) partition by hash(a) partitions 2");
    let show_create = tk.must_query("show create table tp").rows().to_vec();
    let ids_of = |name: &str| affinity_group_ids_of(&stack, name);

    // New groups have no policy, which PD reads as auto.
    assert_eq!(affinity_policies(&ids_of("tp")), policies(&["", "", ""]));

    // The table clause sets every group, and the value is case-insensitive.
    tk.must_exec("alter table tp algorithm=default affinity_policy = 'FIXED'");
    assert!(tk.must_query("show warnings").rows().is_empty());
    assert_eq!(affinity_policies(&ids_of("tp")), policies(&["fixed", "fixed", "fixed"]));
    let job = last_ddl_job(&mut tk);
    assert_eq!(job[3], "alter table affinity policy");
    assert_eq!(job[11], "synced");

    // The partition clause sets one group, and repeating it changes nothing.
    tk.must_exec("alter table tp algorithm=instant partition p1 affinity_policy 'auto'");
    assert_eq!(affinity_policies(&ids_of("tp")), policies(&["fixed", "auto", "fixed"]));
    tk.must_exec("alter table tp partition P1 affinity_policy 'auto'");
    assert_eq!(affinity_policies(&ids_of("tp")), policies(&["fixed", "auto", "fixed"]));

    // PD does not balance the group of a table with AFFINITY='table'.
    tk.must_exec("alter table t affinity_policy = 'fixed'");
    let warnings = tk.must_query("show warnings").rows().to_vec();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0][0], "Note");
    assert_eq!(warnings[0][1], "1105");
    assert!(
        warnings[0][2].contains("PD does not balance the affinity group of a table with AFFINITY='table'"),
        "{warnings:?}"
    );
    assert_eq!(affinity_policies(&ids_of("t")), policies(&["fixed"]));

    // LIKE copies the affinity level. Its new groups use the default policy.
    tk.must_exec("create table tp_copy like tp");
    assert_eq!(affinity_policies(&ids_of("tp_copy")), policies(&["", "", ""]));

    // Invalid statements fail at admission/parse and change nothing.
    for (sql, expected) in [
        (
            "alter table tp affinity_policy = ''",
            "[ddl:8266]AFFINITY_POLICY must be 'auto' or 'fixed', got ''",
        ),
        (
            "alter table tp affinity_policy = 'manual'",
            "[ddl:8266]AFFINITY_POLICY must be 'auto' or 'fixed', got 'manual'",
        ),
        (
            "alter table tn affinity_policy = 'fixed'",
            "[ddl:8266]Can not set AFFINITY_POLICY on a table without AFFINITY.",
        ),
        (
            "alter table tnp partition p0 affinity_policy = 'fixed'",
            "[ddl:8266]Can not set AFFINITY_POLICY on a table without AFFINITY.",
        ),
        (
            "alter table t partition p0 affinity_policy = 'fixed'",
            "[ddl:8266]Can not set AFFINITY_POLICY on a partition of a table with AFFINITY='table'.",
        ),
    ] {
        let error = error_text(&mut tk, sql);
        assert_eq!(error, expected, "{sql}");
    }
    for (sql, fragment) in [
        ("alter table tp partition p9 affinity_policy = 'fixed'", "Unknown partition 'p9'"),
        ("alter table missing affinity_policy = 'fixed'", "doesn't exist"),
        (
            "alter table tp add column b int affinity_policy = 'auto'",
            "AFFINITY_POLICY must be the only ALTER TABLE action",
        ),
        (
            "alter table tp lock=none partition p0 affinity_policy = 'auto'",
            "AFFINITY_POLICY must be the only ALTER TABLE action",
        ),
    ] {
        let error = error_text(&mut tk, sql);
        assert!(error.contains(fragment), "{sql}: {error}");
    }

    // Invalid queued jobs (e.g. if metadata changed before running) also cancel
    // cleanly without mutating PD.
    for (table, partitions, message) in [
        ("tn", &[][..], "Can not set AFFINITY_POLICY on a table without AFFINITY."),
        ("tnp", &["p0"][..], "Can not set AFFINITY_POLICY on a table without AFFINITY."),
        ("t", &["p0"][..], "Can not set AFFINITY_POLICY on a partition of a table with AFFINITY='table'."),
        ("tp", &["p9"][..], "Unknown partition 'p9' in table 'tp'"),
    ] {
        let error = alter_affinity_policy(&stack, &mut tk, table, "fixed", partitions).unwrap_err();
        assert!(error.contains(message), "{table} {partitions:?}: {error}");
        assert_eq!(last_ddl_job(&mut tk)[11], "cancelled", "{table} {partitions:?}");
    }
    assert_eq!(affinity_policies(&ids_of("tp")), policies(&["fixed", "auto", "fixed"]));
    assert_eq!(tk.must_query("show create table tp").rows().to_vec(), show_create);

    // TRUNCATE PARTITION and TRUNCATE TABLE keep the policies.
    let old_ids = ids_of("tp");
    tk.must_exec("alter table tp truncate partition p0, p1");
    let new_ids = ids_of("tp");
    assert_ne!(old_ids[..2], new_ids[..2]);
    assert_eq!(old_ids[2], new_ids[2]);
    assert_eq!(affinity_policies(&new_ids), policies(&["fixed", "auto", "fixed"]));
    // Retired partition groups stay in PD with their policies until
    // delete-range GC (Go master 6cc48a0c639).
    assert_eq!(affinity_policies(&old_ids[..2]), policies(&["fixed", "auto"]));
    tk.must_exec("truncate table tp");
    assert_eq!(affinity_policies(&ids_of("tp")), policies(&["fixed", "auto", "fixed"]));
    tk.must_exec("truncate table t");
    assert_eq!(affinity_policies(&ids_of("t")), policies(&["fixed"]));

    // Go appends the Note before submitting the job. It survives a PD
    // rejection and precedes the statement error in SHOW WARNINGS.
    tidb_domain_affinity::delete_groups(&ids_of("t")).unwrap();
    let error = error_text(&mut tk, "alter table t affinity_policy = 'auto'");
    let missing = "an affinity group of table t does not exist in PD";
    assert!(error.contains(missing), "{error}");
    let diagnostics = tk.must_query("show warnings").rows().to_vec();
    assert_eq!(diagnostics.len(), 2, "{diagnostics:?}");
    assert_eq!(diagnostics[0], warnings[0]);
    assert_eq!(&diagnostics[1][..2], &["Error", "1105"]);
    assert!(diagnostics[1][2].contains(missing), "{diagnostics:?}");

    // A missing group fails the statement, which changes no group, and ALTER
    // TABLE ... AFFINITY with the same level creates the missing group.
    let ids = ids_of("tp");
    tidb_domain_affinity::delete_groups(&ids[1..2]).unwrap();
    let error = error_text(&mut tk, "alter table tp affinity_policy = 'auto'");
    assert!(
        error.contains(
            "an affinity group of table tp does not exist in PD, and ALTER TABLE ... AFFINITY = 'partition' creates the missing groups"
        ),
        "{error}"
    );
    assert_eq!(last_ddl_job(&mut tk)[11], "cancelled");
    assert_eq!(affinity_policies(&ids), policies(&["fixed", "missing", "fixed"]));
    tk.must_exec("alter table tp affinity = 'partition'");
    assert_eq!(affinity_policies(&ids), policies(&["fixed", "", "fixed"]));
    tk.must_exec("alter table tp affinity_policy = 'auto'");
    assert_eq!(affinity_policies(&ids), policies(&["auto", "auto", "auto"]));

    // Removing AFFINITY deletes the groups with their policies.
    tk.must_exec("alter table tp affinity_policy = 'fixed'");
    tk.must_exec("alter table tp affinity = ''");
    let error = error_text(&mut tk, "alter table tp affinity_policy = 'fixed'");
    assert_eq!(error, "[ddl:8266]Can not set AFFINITY_POLICY on a table without AFFINITY.");
    tk.must_exec("alter table tp affinity = 'partition'");
    assert_eq!(affinity_policies(&ids_of("tp")), policies(&["auto", "auto", "auto"]));
    tidb_domain_affinity::init_manager(None);
}

/// Go `TestAffinityPolicyResolvedWhenRun` (Go master dae13f380e6): a policy
/// job resolves the partition when it runs, so after a TRUNCATE PARTITION
/// queued before it the job sets the policy of the new group.
#[test]
fn test_affinity_policy_resolved_when_run() {
    const BEFORE_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";
    let (stack, _users) = cop_backed_stack();
    tidb_domain_affinity::init_manager(None);
    let mut tk = testkit(&stack, 9321);
    tk.must_exec("use test");
    tk.must_exec(&format!("create table tp(a int) affinity='partition' {PARTITIONS}"));
    let tk_policy = Arc::new(Mutex::new(testkit(&stack, 9322)));
    tk_policy.lock().unwrap().must_exec("use test");
    let tk_check = Arc::new(Mutex::new(testkit(&stack, 9323)));

    let (policy_done_tx, policy_done) = tidb_goruntime::chan::unbounded();
    let (queued_tx, queued) = tidb_goruntime::chan::unbounded();
    let once = Arc::new(AtomicBool::new(false));
    let hook = tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
        let job = job_arg(arg);
        if job.type_ != ActionType::ACTION_TRUNCATE_TABLE_PARTITION
            || job.schema_state != SchemaState::WRITE_ONLY
            || once.swap(true, Ordering::SeqCst)
        {
            return;
        }
        // Queue the policy job while the TRUNCATE job holds the table.
        let (tk_policy, policy_done_tx) = (Arc::clone(&tk_policy), policy_done_tx.clone());
        std::thread::spawn(move || {
            let result = tk_policy
                .lock()
                .unwrap()
                .exec_to_err("alter table tp partition p0 affinity_policy = 'fixed'")
                .map(|err| err.error_string());
            policy_done_tx.send(result).unwrap();
        });
        for _ in 0..500 {
            let rows = tk_check
                .lock()
                .unwrap()
                .must_query("admin show ddl jobs where job_type = 'alter table affinity policy' and state = 'queueing'")
                .rows()
                .len();
            if rows == 1 {
                queued_tx.send(Ok(())).unwrap();
                return;
            }
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
        }
        queued_tx.send(Err("the policy job is not queued")).unwrap();
    });
    let old_ids = affinity_group_ids_of(&stack, "tp");
    tk.must_exec("alter table tp truncate partition p0");
    drop(hook);
    assert_eq!(queued.recv().unwrap(), Ok(()));
    assert_eq!(policy_done.recv().unwrap(), None);
    let new_ids = affinity_group_ids_of(&stack, "tp");
    assert_ne!(old_ids[0], new_ids[0]);
    assert_eq!(affinity_policies(&new_ids), policies(&["fixed", ""]));
    tidb_domain_affinity::init_manager(None);
}

/// Go `TestAffinityTruncatePartitionInheritsPolicyWhenFinishing` (Go master
/// dae13f380e6): the new groups take the policies of the old ones when
/// TRUNCATE PARTITION creates them as it finishes, as a job an older TiDB
/// started does.
#[test]
fn test_affinity_truncate_partition_inherits_policy_when_finishing() {
    const BEFORE_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";
    let (stack, _users) = cop_backed_stack();
    tidb_domain_affinity::init_manager(None);
    let mut tk = testkit(&stack, 9331);
    tk.must_exec("use test");
    tk.must_exec(&format!("create table tp(a int) affinity='partition' {PARTITIONS}"));
    tk.must_exec("alter table tp partition p0 affinity_policy = 'fixed'");

    let once = Arc::new(AtomicBool::new(false));
    let codec = stack.opener.store().store().keyspace();
    let (deleted_tx, deleted) = tidb_goruntime::chan::unbounded();
    let hook = tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
        let job = job_arg(arg);
        if job.type_ != ActionType::ACTION_TRUNCATE_TABLE_PARTITION
            || job.schema_state != SchemaState::DELETE_REORGANIZATION
            || once.swap(true, Ordering::SeqCst)
        {
            return;
        }
        // An older owner leaves the prepared flag unset and may have
        // published the replacement without having created its group.
        let args = tidb_model::get_truncate_table_args(job).unwrap().unwrap();
        args.write().affinity_groups_prepared = GoField::new(false);
        job.fill_args(Some(args.clone()));
        job.encode(true).unwrap();
        let ids: Vec<String> = args
            .read()
            .new_partition_ids
            .get()
            .snapshot()
            .iter()
            .map(|id| tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, job.table_id, *id))
            .collect();
        deleted_tx.send(tidb_domain_affinity::delete_groups(&ids)).unwrap();
    });
    tk.must_exec("alter table tp truncate partition p0");
    drop(hook);
    assert_eq!(deleted.recv().unwrap(), Ok(()));
    assert_eq!(affinity_policies(&affinity_group_ids_of(&stack, "tp")), policies(&["fixed", ""]));
    tidb_domain_affinity::init_manager(None);
}

/// Go `TestAffinityReplacementTransient503` (Go master dae13f380e6): the
/// replacement groups of TRUNCATE TABLE and TRUNCATE PARTITION are created
/// after one retry of a 503.
#[test]
fn test_affinity_replacement_transient_503() {
    for partition in [false, true] {
        let mut s = new_affinity_ddl_test();
        let (create_sql, truncate_sql) = if partition {
            (
                format!("create table retry_truncate(a int) affinity='partition' {PARTITIONS}"),
                "alter table retry_truncate truncate partition p0",
            )
        } else {
            ("create table retry_truncate(a int) affinity='table'".to_owned(), "truncate table retry_truncate")
        };
        s.tk.must_exec(&create_sql);
        s.tk.must_exec("insert into retry_truncate values(1),(11)");
        let before = s.table_info("retry_truncate");
        s.cli.fail_503_once.store(true, Ordering::SeqCst);
        s.tk.must_exec(truncate_sql);
        assert_eq!(s.cli.create_failures.load(Ordering::SeqCst), 1, "partition={partition}");
        let after = s.table_info("retry_truncate");
        // Go `require.Equal(t, after, s.persisted(t, after.ID).Clone())`.
        let persisted = s.persisted(after.id).map(|info| info.clone_like_go());
        assert_eq!(json(&Some(after.clone_like_go())), json(&persisted), "partition={partition}");
        if partition {
            let before_definitions = before.get_partition_info().unwrap().read().definitions.snapshot();
            let after_definitions = after.get_partition_info().unwrap().read().definitions.snapshot();
            assert_ne!(before_definitions[0].id, after_definitions[0].id);
            assert_eq!(before_definitions[1].id, after_definitions[1].id);
            s.tk.must_query("select * from retry_truncate").check(["11"]);
        } else {
            assert_ne!(before.id, after.id);
            assert!(s.tk.must_query("select * from retry_truncate").rows().is_empty());
        }
        require_affinity_groups_with_label_rules(&s.cli, &s.groups_of(&after), true, "the replacement groups exist");
        s.tk.must_exec("admin check table retry_truncate");
    }
}

/// Go `TestAffinityMixedVersionClusterFallback` (6cc48a0c639): while a
/// serving TiDB server's GC worker may not know affinity groups, a finished
/// DDL deletes the groups it retired; otherwise they stay for GC, so that
/// RECOVER and FLASHBACK keep them.
#[test]
fn test_affinity_mixed_version_cluster_fallback() {
    const SERVERS: &str = "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo";
    const MIXED: &str = r#"return(`{"new":{"gc_affinity_groups":true},"old":{}}`)"#;
    let missing = |ids: &[String]| affinity_policies(ids).iter().all(|policy| policy == "missing");
    let present = |ids: &[String]| affinity_policies(ids).iter().all(|policy| policy != "missing");
    // As Go's: the emulated GC would delete what the recovery brings back.
    tidb_ddl_util::emulator_gc_disable();
    let mut s = new_affinity_ddl_test();
    let mixed = tidb_failpoint::enable_for_test(SERVERS, MIXED);

    s.tk.must_exec("create table t_mix_drop(a int) affinity='table'");
    let dropped = affinity_group_ids_of(&s.stack, "t_mix_drop");
    assert!(present(&dropped));
    s.tk.must_exec("drop table t_mix_drop");
    assert!(missing(&dropped), "a dropped table's group is deleted after the commit");

    s.tk.must_exec("create table t_mix_trunc(a int) affinity='table'");
    let truncated = affinity_group_ids_of(&s.stack, "t_mix_trunc");
    s.tk.must_exec("truncate table t_mix_trunc");
    assert!(missing(&truncated));
    assert!(present(&affinity_group_ids_of(&s.stack, "t_mix_trunc")));

    s.tk.must_exec(&format!("create table tp_mix(a int) affinity='partition' {PARTITIONS}"));
    let before = affinity_group_ids_of(&s.stack, "tp_mix");
    s.tk.must_exec("alter table tp_mix truncate partition p0");
    assert!(missing(&before[..1]));
    assert!(present(&affinity_group_ids_of(&s.stack, "tp_mix")));

    s.tk.must_exec("create database db_mix");
    s.tk.must_exec("create table db_mix.t1(a int) affinity='table'");
    s.tk.must_exec(&format!("create table db_mix.tp1(a int) affinity='partition' {PARTITIONS}"));
    s.tk.must_exec("alter table db_mix.tp1 partition p0 affinity_policy = 'fixed'");
    let earlier = affinity_group_ids_in(&s.stack, "db_mix", "tp1")[..1].to_vec();
    // An unknown topology keeps the truncated partition's group and policy.
    drop(mixed);
    let unknown = tidb_failpoint::enable_for_test(SERVERS, r#"return("{}")"#);
    s.tk.must_exec("alter table db_mix.tp1 truncate partition p0");
    assert_eq!(affinity_policies(&earlier), policies(&["fixed"]));
    drop(unknown);
    let mixed = tidb_failpoint::enable_for_test(SERVERS, MIXED);
    let mut current = affinity_group_ids_in(&s.stack, "db_mix", "t1");
    current.extend(affinity_group_ids_in(&s.stack, "db_mix", "tp1"));
    s.tk.must_exec("drop database db_mix");
    assert!(missing(&current));
    assert_eq!(affinity_policies(&earlier), policies(&["fixed"]), "an earlier truncate's group stays");

    // DROP DATABASE without affinity tables does not list PD's groups.
    s.tk.must_exec("create database db_mix_plain");
    s.tk.must_exec("create table db_mix_plain.t_plain(a int)");
    let listed = s.cli.list_calls.load(Ordering::SeqCst);
    s.tk.must_exec("drop database db_mix_plain");
    assert_eq!(s.cli.list_calls.load(Ordering::SeqCst), listed);

    // A failing PD does not fail the job; its groups stay for GC.
    s.tk.must_exec("create database db_mix_timeout");
    s.tk.must_exec("create table db_mix_timeout.t_tbl(a int) affinity='table'");
    let left = affinity_group_ids_in(&s.stack, "db_mix_timeout", "t_tbl");
    s.cli.fail_list.store(true, Ordering::SeqCst);
    s.tk.must_exec("drop database db_mix_timeout");
    s.cli.fail_list.store(false, Ordering::SeqCst);
    assert!(s.cli.list_calls.load(Ordering::SeqCst) > listed);
    let job = latest_history_job_by_type(&mut s.tk, ActionType::ACTION_DROP_SCHEMA);
    assert_eq!(job.state, tidb_model::JobState::SYNCED);
    assert!(present(&left));
    drop(mixed);

    // Every eligible server cleans the groups in GC.
    let upgraded = tidb_failpoint::enable_for_test(
        SERVERS,
        r#"return(`{"n1":{"gc_affinity_groups":true},"n2":{"gc_affinity_groups":true},"br":{"disable_rpc":true},"assumed":{"assumed_keyspace":"SYSTEM"}}`)"#,
    );
    s.tk.must_exec("create table t_upgraded(a int) affinity='table'");
    let deferred = affinity_group_ids_of(&s.stack, "t_upgraded");
    s.tk.must_exec("drop table t_upgraded");
    assert!(present(&deferred));
    drop(upgraded);

    // Unreadable servers keep the groups and policies for RECOVER TABLE.
    s.tk.must_exec("insert into mysql.tidb values ('tikv_gc_safe_point', '20200101-00:00:00 +0000 UTC', '') on duplicate key update variable_value = values(variable_value)");
    s.tk.must_exec("insert into mysql.tidb values ('tikv_gc_enable', 'true', '') on duplicate key update variable_value = values(variable_value)");
    s.tk.must_exec("create table t_topo_err(a int) affinity='table'");
    s.tk.must_exec("alter table t_topo_err affinity_policy = 'fixed'");
    let ids = affinity_group_ids_of(&s.stack, "t_topo_err");
    let _invalid = tidb_failpoint::enable_for_test(SERVERS, r#"return("invalid json")"#);
    s.tk.must_exec("drop table t_topo_err");
    s.tk.must_exec("recover table t_topo_err");
    assert_eq!(affinity_group_ids_of(&s.stack, "t_topo_err"), ids);
    assert_eq!(affinity_policies(&ids), policies(&["fixed"]));
}
