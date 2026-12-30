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

//! Go `pkg/ddl/cluster_test.go`: FLASHBACK CLUSTER on a mock store, where
//! `mockFlashbackTest` stands for the TiKV the job requires and
//! `injectSafeTS` for the stores' resolved timestamp.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use chrono::TimeZone as _;
use tidb_domain_infosync::info_syncer::{get_pd_schedule_config, set_pd_schedule_config};
use tidb_model::{ActionType, Job, JobState, SchemaState};

use super::Session;

/// Go `testfailpoint.EnableCall` with a `func(job *model.Job)` on the DDL
/// package's failpoint `name`.
fn enable_call(name: &str, callback: impl Fn(&mut Job) + Send + Sync + 'static) -> tidb_failpoint::Guard {
    tidb_failpoint::enable_call_for_test(&format!("github.com/pingcap/tidb/pkg/ddl/{name}"), move |job: &mut dyn Any| {
        callback(job.downcast_mut::<Job>().expect("the step's job"))
    })
}

fn exec(session: &mut Session, sql: &str) {
    if let Err(error) = session.run(sql) {
        panic!("{sql}: {:?}", error.to_mysql_error());
    }
}

fn error_of(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session.run(sql).expect_err(sql).to_mysql_error();
    (error.code, error.message)
}

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    crate::tests_support::row_text(session.run(sql))
}

/// `show variables like '<name>'`'s value.
fn variable(session: &mut Session, name: &str) -> String {
    rows(session, &format!("show variables like '{name}'")).remove(0).remove(1)
}

/// Go `tk.Session().GetStore().GetOracle().GetTimestamp`.
fn get_timestamp(session: &mut Session) -> u64 {
    exec(session, "begin");
    let ts = rows(session, "select @@tidb_current_ts").remove(0).remove(0).parse().expect("a timestamp");
    exec(session, "rollback");
    ts
}

/// Go `oracle.GetTimeFromTS(ts)` as Unix milliseconds.
fn physical(ts: u64) -> i64 {
    (ts >> 18) as i64
}

/// Go `flashback cluster to timestamp '<oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)>'`.
fn flashback_to(ts: u64) -> String {
    let time = chrono::Local.timestamp_millis_opt(physical(ts)).unwrap();
    // `.999999`: the fraction without trailing zeros, no point for a whole
    // second.
    let mut at = time.format("%Y-%m-%d %H:%M:%S").to_string();
    let fraction = format!("{:06}", time.timestamp_subsec_micros());
    let fraction = fraction.trim_end_matches('0');
    if !fraction.is_empty() {
        at.push('.');
        at.push_str(fraction);
    }
    format!("flashback cluster to timestamp '{at}'")
}

/// The test's setup: `mockFlashbackTest`, `injectSafeTS` ten seconds after
/// `ts`, and Go `MockGC` with its safe point 48 hours back.
fn mock_flashback(session: &mut Session, ts: u64) -> [tidb_failpoint::Guard; 2] {
    let inject_safe_ts = ((physical(ts) + 10_000) as u64) << 18;
    let guards = [
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", "return(true)"),
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/injectSafeTS", &format!("return({inject_safe_ts})")),
    ];
    let time_before_drop = (chrono::Local::now() - chrono::Duration::hours(48))
        .format("%Y%m%d-%H:%M:%S%.3f %z")
        .to_string();
    exec(
        session,
        "delete from mysql.tidb where variable_name in ( 'tikv_gc_safe_point','tikv_gc_enable' )",
    );
    exec(
        session,
        &format!(
            "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('tikv_gc_safe_point', '{time_before_drop}', '')
			       ON DUPLICATE KEY
			       UPDATE variable_value = '{time_before_drop}'"
        ),
    );
    guards
}

fn mock_store_session() -> Session {
    let domain = crate::domain::mock_store::MockStoreDomain::create()
        .unwrap_or_else(|error| panic!("boot the mock store: {error}"));
    domain.new_session().unwrap_or_else(|error| panic!("open a mock store session: {error}"))
}

/// Go `TestFlashbackCloseAndResetPDSchedule`.
#[test]
fn flashback_close_and_reset_pd_schedule_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    set_pd_schedule_config(&HashMap::from([("merge-schedule-limit".to_owned(), serde_json::json!(1))])).unwrap();
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let closed = Arc::new(Mutex::new(Vec::new()));
    let seen = closed.clone();
    // Go's `beforeRunOneJobStep` callback checks the closed schedule at
    // `StateWriteReorganization`, a step the cancellation below never lets
    // start; the value is read where the job is cancelled instead.
    let before = enable_call("beforeRunOneJobStep", |job| {
        assert_eq!(job.type_, ActionType::ACTION_FLASHBACK_CLUSTER);
    });
    let after = enable_call("afterRunOneJobStep", move |job| {
        assert_eq!(job.type_, ActionType::ACTION_FLASHBACK_CLUSTER);
        if job.schema_state == SchemaState::WRITE_REORGANIZATION {
            seen.lock().unwrap().push(get_pd_schedule_config().unwrap()["merge-schedule-limit"].clone());
            // cancel flashback job
            job.state = JobState::CANCELLED;
            job.error = Some(tidb_model::GoShared::new(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone()));
        }
    });
    assert_eq!(error_of(session, &flashback_to(ts)), (8214, "Cancelled DDL job".to_owned()));
    drop((before, after));
    assert_eq!(*closed.lock().unwrap(), [serde_json::json!(0)]);
    assert_eq!(get_pd_schedule_config().unwrap()["merge-schedule-limit"], serde_json::json!(1));
}

/// Go `TestAddDDLDuringFlashback`.
#[test]
fn add_ddl_during_flashback_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    exec(session, "use test");
    exec(session, "create table t(a int)");
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let domain = crate::domain::mock_store::domain_of(session).expect("a mock store session");
    let refused = Arc::new(Mutex::new(Vec::new()));
    let seen = refused.clone();
    let before = enable_call("beforeRunOneJobStep", move |job| {
        assert_eq!(job.type_, ActionType::ACTION_FLASHBACK_CLUSTER);
        if job.schema_state == SchemaState::WRITE_ONLY {
            let mut tk1 = domain.new_session().expect("a second session");
            seen.lock().unwrap().push(error_of(&mut tk1, "alter table test.t add column b int").1);
        }
    });
    exec(session, &flashback_to(ts));
    drop(before);
    assert_eq!(*refused.lock().unwrap(), ["Can't add ddl job, have flashback cluster job"]);
}

/// Go `TestGlobalVariablesOnFlashback`.
#[test]
fn global_variables_on_flashback_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    exec(session, "use test");
    exec(session, "create table t(a int)");
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let domain = crate::domain::mock_store::domain_of(session).expect("a mock store session");
    let during = Arc::new(Mutex::new(Vec::new()));
    let seen = during.clone();
    let before = enable_call("beforeRunOneJobStep", move |job| {
        assert_eq!(job.type_, ActionType::ACTION_FLASHBACK_CLUSTER);
        if job.schema_state == SchemaState::WRITE_REORGANIZATION {
            let mut tk = domain.new_session().expect("a second session");
            exec(&mut tk, "use test");
            seen.lock().unwrap().push(
                ["tidb_gc_enable", "tidb_enable_auto_analyze", "tidb_super_read_only", "tidb_ttl_job_enable"]
                    .map(|name| variable(&mut tk, name)),
            );
        }
    });
    // first try with `tidb_gc_enable` = on and `tidb_super_read_only` = off and `tidb_ttl_job_enable` = on
    exec(session, "set global tidb_gc_enable = on");
    exec(session, "set global tidb_super_read_only = off");
    exec(session, "set global tidb_ttl_job_enable = on");

    exec(session, &flashback_to(ts));
    assert_eq!(variable(session, "tidb_super_read_only"), "OFF");
    assert_eq!(variable(session, "tidb_gc_enable"), "ON");
    assert_eq!(variable(session, "tidb_ttl_job_enable"), "OFF");

    // second try with `tidb_gc_enable` = off and `tidb_super_read_only` = on and `tidb_ttl_job_enable` = off
    exec(session, "set global tidb_gc_enable = off");
    exec(session, "set global tidb_super_read_only = on");
    exec(session, "set global tidb_ttl_job_enable = off");

    let ts = get_timestamp(session);
    exec(session, &flashback_to(ts));
    assert_eq!(variable(session, "tidb_super_read_only"), "ON");
    assert_eq!(variable(session, "tidb_gc_enable"), "OFF");
    assert_eq!(variable(session, "tidb_ttl_job_enable"), "OFF");
    drop(before);
    assert_eq!(*during.lock().unwrap(), [["OFF", "OFF", "ON", "OFF"]; 2]);
}

/// Go `newCancelJobHook` over `afterWaitSchemaSynced`: the step that
/// reached the state has been synchronized when the hook cancels the job.
fn cancel_job_hook(session: &Session, state: SchemaState) -> (tidb_failpoint::Guard, Arc<Mutex<Vec<String>>>) {
    let domain = crate::domain::mock_store::domain_of(session).expect("a mock store session");
    let cancelled = Arc::new(Mutex::new(Vec::new()));
    let seen = cancelled.clone();
    let guard = enable_call("afterWaitSchemaSynced", move |job| {
        if job.schema_state == state && seen.lock().unwrap().is_empty() {
            let mut tk = domain.new_session().expect("a second session");
            let result = rows(&mut tk, &format!("admin cancel ddl jobs {}", job.id));
            seen.lock().unwrap().push(result[0][1].clone());
        }
    });
    (guard, cancelled)
}

/// Go `TestCancelFlashbackCluster`.
#[test]
fn cancel_flashback_cluster_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    // Try canceled on StateDeleteOnly, cancel success
    let (hook, cancelled) = cancel_job_hook(session, SchemaState::DELETE_ONLY);
    exec(session, "set global tidb_ttl_job_enable = on");
    assert_eq!(error_of(session, &flashback_to(ts)), (8214, "Cancelled DDL job".to_owned()));
    drop(hook);
    assert_eq!(*cancelled.lock().unwrap(), ["successful"]);
    assert_eq!(variable(session, "tidb_ttl_job_enable"), "ON");

    // Try canceled on StateWriteReorganization, cancel failed
    let (hook, cancelled) = cancel_job_hook(session, SchemaState::WRITE_REORGANIZATION);
    exec(session, &flashback_to(ts));
    drop(hook);
    let cancelled = cancelled.lock().unwrap();
    assert_eq!(cancelled.len(), 1);
    assert!(cancelled[0].starts_with("error: [ddl:8226]This job:") && cancelled[0].ends_with(" is almost finished, can't be cancelled now"), "{cancelled:?}");
    assert_eq!(variable(session, "tidb_ttl_job_enable"), "OFF");
}

/// Go `DDLExec.Next`'s `*ast.FlashBackToTimestampStmt` arm refuses a table or
/// database target; Go `onFlashbackCluster` refuses a store that is not TiKV.
#[test]
fn flashback_to_timestamp_refusals_like_go() {
    let mut session = mock_store_session();
    let session = &mut session;
    exec(session, "use test");
    exec(session, "create table t(a int)");
    let ts = get_timestamp(session);
    let at = flashback_to(ts).replace("flashback cluster ", "");
    assert_eq!(
        error_of(session, &format!("flashback table t {at}")),
        (8200, "Unsupported FLASHBACK table TO TIMESTAMP".to_owned())
    );
    assert_eq!(
        error_of(session, &format!("flashback database test {at}")),
        (8200, "Unsupported FLASHBACK database TO TIMESTAMP".to_owned())
    );
    exec(session, "set global tidb_ttl_job_enable = off");
    // Next-gen refuses FLASHBACK CLUSTER before the job (Go 872f496b83).
    let refusal = if tidb_config_kerneltype::is_next_gen() {
        (1235, "FLASHBACK CLUSTER is not supported in the next generation of TiDB".to_owned())
    } else {
        (1105, "Not support flashback cluster in non-TiKV env".to_owned())
    };
    assert_eq!(error_of(session, &flashback_to(ts)), refusal);
    // Go `finishFlashbackCluster`: a job that failed in StateNone saved
    // nothing, so nothing is restored from the arguments it was queued with
    // (`EnableTTLJob: true`).
    assert_eq!(variable(session, "tidb_ttl_job_enable"), "OFF");
}

/// Go `checkAndSetFlashbackClusterInfo`: a DDL job that was running at the
/// flashback timestamp refuses the flashback.
#[test]
fn a_ddl_job_at_the_flashback_timestamp_is_refused_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    exec(session, "use test");
    exec(session, "create table t(a int)");
    let domain = crate::domain::mock_store::domain_of(session).expect("a mock store session");
    let running = Arc::new(Mutex::new(None));
    let seen = running.clone();
    let before = enable_call("beforeRunOneJobStep", move |job| {
        assert_eq!(job.type_, ActionType::ACTION_ADD_COLUMN);
        let mut seen = seen.lock().unwrap();
        if seen.is_none() {
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
            *seen = Some(get_timestamp(&mut domain.new_session().expect("a second session")));
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
        }
    });
    exec(session, "alter table t add column b int");
    drop(before);
    let ts = running.lock().unwrap().expect("the job ran a step");
    let _mock = mock_flashback(session, ts);
    let flashback = flashback_to(ts);
    let at = flashback.trim_start_matches("flashback cluster to timestamp '").trim_end_matches('\'');
    assert_eq!(
        error_of(session, &flashback),
        (1105, format!("Detected another DDL job at {at}, can't do flashback"))
    );
}

/// Go `ValidateFlashbackTS`, called by `checkAndSetFlashbackClusterInfo`: a
/// timestamp ahead of the store's is refused and the job cancelled.
#[test]
fn flashback_to_a_future_timestamp_is_refused_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);
    let future = ((physical(ts) + 3_600_000) as u64) << 18;
    assert_eq!(
        error_of(session, &format!("flashback cluster to tso {future}")),
        (1105, "cannot set flashback timestamp to future time".to_owned())
    );
}

/// Go's `tidb_ddl_flashback_concurrency` `SetGlobal`:
/// `SetDDLFlashbackConcurrency(int32(tidbOptPositiveInt32(val, DefTiDBDDLFlashbackConcurrency)))`.
#[test]
fn the_flashback_concurrency_follows_its_global_variable_like_go() {
    let mut session = mock_store_session();
    let session = &mut session;
    assert_eq!(tidb_vardef::get_ddl_flashback_concurrency(), 64);
    exec(session, "set global tidb_ddl_flashback_concurrency = 32");
    assert_eq!(tidb_vardef::get_ddl_flashback_concurrency(), 32);
}

#[path = "tests_flashback_cluster_multi_keyspace.rs"]
mod multi_keyspace;

const PARTITIONS: &str =
    "partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)";

/// Go `truncateAffinityPDClient` as `TestFlashbackClusterWithAffinityChanges`
/// drives it: the mock manager behind PD's affinity API, with the scripted
/// failures and the read counters.
#[derive(Default)]
struct FlashbackAffinityPdClient {
    manager: tidb_domain_affinity::MockManager,
    fail_delete: std::sync::atomic::AtomicBool,
    fail_affinity_api: std::sync::atomic::AtomicBool,
    /// Go `unsupportedAffinityAPI`: the affinity API answers like a PD
    /// without it.
    unsupported_affinity_api: std::sync::atomic::AtomicBool,
    fail_503_reads: std::sync::atomic::AtomicI64,
    get_calls: std::sync::atomic::AtomicI64,
    get_prefix_calls: std::sync::atomic::AtomicI64,
}

impl FlashbackAffinityPdClient {
    /// Go `affinityAPIError`.
    fn affinity_api_error(&self) -> Result<(), tidb_domain_affinity::PdHttpError> {
        use std::sync::atomic::Ordering;
        if self.unsupported_affinity_api.load(Ordering::SeqCst) {
            return Err(tidb_domain_affinity::PdHttpError::Message(
                "request pd http api failed with status: '404 Not Found', body: 'route not found'".to_owned(),
            ));
        }
        if !self.fail_affinity_api.load(Ordering::SeqCst) {
            return Ok(());
        }
        Err(tidb_domain_affinity::PdHttpError::Message(
            "request pd http api failed: context deadline exceeded".to_owned(),
        ))
    }

    /// Go `readAPIError`.
    fn read_api_error(&self) -> Result<(), tidb_domain_affinity::PdHttpError> {
        use std::sync::atomic::Ordering;
        if self
            .fail_503_reads
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |rem| (rem > 0).then(|| rem - 1))
            .is_ok()
        {
            return Err(tidb_domain_affinity::PdHttpError::Message(
                "request pd http api failed with status: '503 Service Unavailable', body: 'injected transient read failure'"
                    .to_owned(),
            ));
        }
        self.affinity_api_error()
    }
}

impl tidb_domain_affinity::PdAffinityClient for FlashbackAffinityPdClient {
    fn create_affinity_groups(
        &self,
        groups: &tidb_domain_affinity::AffinityGroups,
        _: bool,
        inherit_policy_from: &std::collections::BTreeMap<String, String>,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.manager.create_replacement_affinity_groups_if_not_exists(groups, inherit_policy_from)?;
        let ids: Vec<String> = groups.keys().cloned().collect();
        self.manager.get_affinity_groups(&ids)
    }

    fn get_affinity_groups(
        &self,
        ids: &[String],
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.get_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.read_api_error()?;
        self.manager.get_affinity_groups(ids)
    }

    fn get_affinity_groups_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.get_prefix_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.read_api_error()?;
        self.manager.get_affinity_groups_by_prefix(prefix)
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
        policy: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.manager.update_affinity_group_policies(ids, policy)?;
        self.manager.get_affinity_groups(ids)
    }

    fn batch_delete_affinity_groups(&self, ids: &[String], _: bool) -> Result<(), tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.affinity_api_error()?;
        if self.fail_delete.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(tidb_domain_affinity::PdHttpError::Message(
                "injected affinity deletion failure".to_owned(),
            ));
        }
        self.manager.delete_affinity_groups(ids)
    }
}

/// A mock store session whose PD affinity API is `cli`, Go
/// `affinity.InitManager(cli)` with its cleanup, `MockGC` (emulator GC off,
/// the safe point 48 hours back) and `mockFlashbackTest`.
struct AffinityFlashbackTest {
    domain: Arc<crate::domain::mock_store::MockStoreDomain>,
    session: Session,
    cli: Arc<FlashbackAffinityPdClient>,
    _mock_flashback: tidb_failpoint::Guard,
    /// Go `MockGC`'s `originGC`.
    origin_gc: bool,
}

impl Drop for AffinityFlashbackTest {
    fn drop(&mut self) {
        tidb_domain_affinity::init_manager(None);
        // Go `MockGC`'s `resetGC`.
        if self.origin_gc {
            tidb_ddl_util::emulator_gc_enable();
        } else {
            tidb_ddl_util::emulator_gc_disable();
        }
    }
}

fn set_gc_safe_point(session: &mut Session, at: chrono::DateTime<chrono::Local>) {
    let at = at.format("%Y%m%d-%H:%M:%S%.3f %z").to_string();
    exec(
        session,
        &format!(
            "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('tikv_gc_safe_point', '{at}', '')
			       ON DUPLICATE KEY
			       UPDATE variable_value = '{at}'"
        ),
    );
}

fn new_affinity_flashback_test() -> AffinityFlashbackTest {
    let domain = crate::domain::mock_store::MockStoreDomain::create()
        .unwrap_or_else(|error| panic!("boot the mock store: {error}"));
    let mut session = domain.new_session().unwrap_or_else(|error| panic!("open a mock store session: {error}"));
    let cli = Arc::new(FlashbackAffinityPdClient::default());
    tidb_domain_affinity::init_manager(Some(Arc::clone(&cli) as Arc<dyn tidb_domain_affinity::PdAffinityClient>));
    // Go `MockGC`: disable emulator GC, otherwise it deletes the table
    // records (and the pending mysql.gc_delete_range rows) as soon as
    // possible after DROP TABLE.
    let origin_gc = tidb_ddl_util::is_emulator_gc_enable();
    tidb_ddl_util::emulator_gc_disable();
    exec(&mut session, "delete from mysql.tidb where variable_name in ( 'tikv_gc_safe_point','tikv_gc_enable' )");
    set_gc_safe_point(&mut session, chrono::Local::now() - chrono::Duration::hours(48));
    let mock_flashback =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", "return(true)");
    AffinityFlashbackTest { domain, session, cli, _mock_flashback: mock_flashback, origin_gc }
}

/// Go `testfailpoint.Enable(t, ".../injectSafeTS", ...)` ten seconds after `ts`.
fn inject_safe_ts(ts: u64) -> tidb_failpoint::Guard {
    let inject_safe_ts = ((physical(ts) + 10_000) as u64) << 18;
    tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/injectSafeTS", &format!("return({inject_safe_ts})"))
}

/// Go `tk.ExecToErr`: the error's message, if any.
fn exec_to_err(session: &mut Session, sql: &str) -> Option<String> {
    session.run(sql).err().map(|error| error.to_mysql_error().message)
}

fn require_error_contains(error: Option<String>, want: &str) {
    let error = error.unwrap_or_else(|| panic!("expected an error containing {want:?}"));
    assert!(error.contains(want), "{error:?} does not contain {want:?}");
}

impl AffinityFlashbackTest {
    /// Go `flashbackAfterFn`.
    fn flashback_after_fn(&mut self, f: impl FnOnce(&mut Self)) -> Option<String> {
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
        let ts = get_timestamp(&mut self.session);
        let _safe_ts = inject_safe_ts(ts);
        f(self);
        exec_to_err(&mut self.session, &flashback_to(ts))
    }

    /// Go `flashbackAfter`.
    fn flashback_after(&mut self, ddls: &[&str]) -> Option<String> {
        self.flashback_after_fn(|test| {
            for ddl in ddls {
                exec(&mut test.session, ddl);
            }
        })
    }

    fn exec(&mut self, sql: &str) {
        exec(&mut self.session, sql);
    }

    fn table_id(&mut self, schema: &str, table: &str) -> i64 {
        rows(
            &mut self.session,
            &format!(
                "select tidb_table_id from information_schema.tables where table_schema='{schema}' and table_name='{table}'"
            ),
        )
        .remove(0)
        .remove(0)
        .parse()
        .unwrap()
    }

    /// Go `tableGroupID`.
    fn table_group_id(&mut self, schema: &str, table: &str) -> String {
        let codec = self.session.region_store().keyspace();
        tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, self.table_id(schema, table))
    }

    /// The group IDs of a partitioned table's first two partitions.
    fn partition_group_ids(&mut self, schema: &str, table: &str) -> (String, String) {
        let table_id = self.table_id(schema, table);
        let ids: Vec<i64> = rows(
            &mut self.session,
            &format!(
                "select tidb_partition_id from information_schema.partitions where table_schema='{schema}' and table_name='{table}' order by partition_ordinal_position"
            ),
        )
        .into_iter()
        .map(|row| row[0].parse().unwrap())
        .collect();
        let codec = self.session.region_store().keyspace();
        (
            tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, table_id, ids[0]),
            tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, table_id, ids[1]),
        )
    }

    fn load(counter: &std::sync::atomic::AtomicI64) -> i64 {
        counter.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn set(flag: &std::sync::atomic::AtomicBool, value: bool) {
        flag.store(value, std::sync::atomic::Ordering::SeqCst);
    }

    /// Runs `f` on the meta of a new transaction on the store.
    fn in_meta_txn(
        &self,
        f: impl FnMut(&tidb_meta::transaction::Mutator<tidb_meta::transaction::KvTransaction<'_>>) -> tidb_meta::Result<()>,
    ) {
        let mut f = f;
        tidb_kv::run_in_new_txn(&tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL), &**self.domain.factory().store.get().unwrap(), true, |_, txn| {
                let meta = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn));
                Ok(f(&meta)?)
            })
            .unwrap();
    }

    /// The latest `drop schema` job's ID from `admin show ddl jobs`.
    fn latest_drop_schema_job_id(&mut self) -> i64 {
        rows(&mut self.session, "admin show ddl jobs 1 where job_type='drop schema'").remove(0).remove(0).parse().unwrap()
    }

    /// Go `rewriteLatestDropSchemaAsLegacy`.
    fn rewrite_latest_drop_schema_as_legacy(&mut self, version: tidb_model::JobVersion) {
        let job_id = self.latest_drop_schema_job_id();
        self.in_meta_txn(|meta| {
            let mut job: Job = meta.get_history_ddl_job(job_id)?.expect("the drop schema job's history");
            let args = tidb_model::get_finished_drop_schema_args(&mut job)
                .unwrap()
                .map(|args| args.read().clone())
                .unwrap_or_default();
            job.version = version;
            job.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropSchemaArgs {
                all_dropped_table_ids: args.all_dropped_table_ids,
                has_affinity_tables: tidb_model::GoField::new(None),
                ..Default::default()
            })));
            meta.add_history_ddl_job(&mut job, true)
        });
    }
}

/// Go `TestFlashbackClusterWithAffinityTableGroups`.
#[test]
fn flashback_cluster_with_affinity_table_groups_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let _keep = tidb_domain_serverinfo::serverinfo_syncer::set_affinity_table_group_capability_for_test();
    let mut test = new_affinity_flashback_test();
    tidb_domain_affinity::init_manager(None);
    test.exec("use test");
    test.exec("set global tidb_enable_affinity_table_group = on");
    test.exec("create affinity table group g partitions 2 member_slots = 2");

    // Existing groups do not block flashback if they are unchanged.
    assert_eq!(test.flashback_after(&["create table t (a int)"]), None);

    // Without schema diffs, comparing the groups at both endpoints finds the
    // changes.
    for sql in ["create affinity table group g2 partitions 1 member_slots = 1", "drop affinity table group g2"] {
        let error = test.flashback_after_fn(|test| {
            let schema_version = |test: &AffinityFlashbackTest| {
                let version = std::cell::Cell::new(0);
                test.in_meta_txn(|meta| {
                    version.set(meta.get_schema_version()?);
                    Ok(())
                });
                version.get()
            };
            let before = schema_version(test);
            test.exec(sql);
            for version in before + 1..=schema_version(test) {
                test.session.delete_store_key_for_test(&tidb_meta::key::schema_diff_kv_key(version)).unwrap();
            }
        });
        require_error_contains(error, "Detected affinity table group changes");
    }
}

/// Go `TestFlashbackClusterWithAffinityChanges` (8430b212fe5).
#[test]
fn flashback_cluster_with_affinity_changes_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut test = new_affinity_flashback_test();
    let cli = Arc::clone(&test.cli);
    test.exec("use test");
    test.exec("create table t(a int) affinity = 'table'");
    test.exec("create table tp(a int) affinity = 'partition' partition by hash(a) partitions 2");
    test.exec("create table t_plain(a int)");
    const ERR_MSG: &str = "Detected affinity changes of table";

    // When no DDL ran since the flashback point, skip affinity metadata and PD checks.
    AffinityFlashbackTest::set(&cli.fail_affinity_api, true);
    assert_eq!(test.flashback_after(&["insert into t values (1)"]), None);
    AffinityFlashbackTest::set(&cli.fail_affinity_api, false);
    assert_eq!(AffinityFlashbackTest::load(&cli.get_calls), 0);
    assert_eq!(AffinityFlashbackTest::load(&cli.get_prefix_calls), 0);

    // DDL that creates or replaces affinity groups.
    require_error_contains(test.flashback_after(&["create table t1(a int) affinity = 'table'"]), ERR_MSG);
    // Rejecting flashback on affinity mismatch must restore cluster sysvars.
    assert_eq!(rows(&mut test.session, "select @@global.tidb_super_read_only"), [["0"]]);
    assert_eq!(
        rows(&mut test.session, "select variable_value from mysql.tidb where variable_name = 'tikv_gc_enable'"),
        [["true"]]
    );
    require_error_contains(test.flashback_after(&["alter table t_plain affinity = 'table'"]), ERR_MSG);
    require_error_contains(test.flashback_after(&["alter table tp truncate partition p0"]), ERR_MSG);
    require_error_contains(test.flashback_after(&["truncate table t"]), ERR_MSG);

    // A table that existed at the flashback point and was only dropped keeps
    // its group in PD until GC, and the pending cleanup is rolled back with
    // it. Transient PD 503 responses during verification are retried.
    cli.fail_503_reads.store(2, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(test.flashback_after(&["drop table t1"]), None);
    assert_eq!(AffinityFlashbackTest::load(&cli.fail_503_reads), 0);

    // ALTER TABLE ... AFFINITY = '' deletes groups from PD immediately
    // without mysql.gc_delete_range: removing affinity that existed at the
    // flashback point must reject, whereas enabling and clearing affinity
    // after the flashback point leaves no PD group behind.
    require_error_contains(
        test.flashback_after(&["alter table t_plain affinity = ''"]),
        "Detected affinity changes of table test.t_plain",
    );
    assert_eq!(
        test.flashback_after(&[
            "create table t_toggle(a int) affinity = 'table'",
            "alter table t_toggle affinity = ''",
            "drop table t_toggle",
        ]),
        None
    );

    // A table created and dropped again leaves a group in PD, and flashback
    // would roll back the only record that cleans it up.
    require_error_contains(
        test.flashback_after(&["create table t3(a int) affinity = 'table'", "drop table t3"]),
        "still waiting for cleanup",
    );
    // A group that cannot be read must not count as absent.
    AffinityFlashbackTest::set(&cli.unsupported_affinity_api, true);
    require_error_contains(
        test.flashback_after(&["create table t3b(a int) affinity = 'table'", "drop table t3b"]),
        "cannot verify affinity groups in PD",
    );
    AffinityFlashbackTest::set(&cli.unsupported_affinity_api, false);

    // DROP DATABASE of a database with affinity tables enumerates the groups
    // through PD, rejecting both orphaned groups and unreadable PD states.
    test.exec("create database db_aff");
    require_error_contains(
        test.flashback_after(&["create table db_aff.x(a int) affinity = 'table'", "drop database db_aff"]),
        "still waiting for cleanup",
    );
    test.exec("create database db_aff_404");
    AffinityFlashbackTest::set(&cli.unsupported_affinity_api, true);
    require_error_contains(
        test.flashback_after(&["create table db_aff_404.x(a int) affinity = 'table'", "drop database db_aff_404"]),
        "cannot verify affinity groups in PD",
    );
    AffinityFlashbackTest::set(&cli.unsupported_affinity_api, false);

    // If ALTER TABLE ... AFFINITY = '' failed its best-effort PD delete and a
    // subsequent DROP DATABASE still records HasAffinityTables = true because
    // of another affinity table, delete-range GC would clean up the leftover
    // group via AllDroppedTableIDs (including partitions dropped after
    // clearing affinity). Flashback must reject while rolling back
    // gc_delete_range would lose that cleanup entry.
    test.exec("create database db_leftover");
    test.exec("create table db_leftover.t1(a int) affinity = 'table'");
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
    let leftover_ts = get_timestamp(&mut test.session);
    let safe_ts = inject_safe_ts(leftover_ts);
    test.exec("create table db_leftover.t2(a int) affinity = 'table'");
    let t2_group = test.table_group_id("db_leftover", "t2");
    AffinityFlashbackTest::set(&cli.fail_delete, true);
    test.exec("alter table db_leftover.t2 affinity = ''");
    AffinityFlashbackTest::set(&cli.fail_delete, false);
    test.exec("drop database db_leftover");
    let leftover_error = exec_to_err(&mut test.session, &flashback_to(leftover_ts));
    require_error_contains(leftover_error.clone(), &format!("Detected affinity group {t2_group} dropped during"));
    require_error_contains(leftover_error, "still waiting for cleanup");
    tidb_domain_affinity::delete_groups(&[t2_group]).unwrap();
    assert_eq!(exec_to_err(&mut test.session, &flashback_to(leftover_ts)), None);
    drop(safe_ts);

    test.exec("create database db_leftover_part");
    test.exec("create table db_leftover_part.t1(a int) affinity = 'table'");
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
    let leftover_part_ts = get_timestamp(&mut test.session);
    let safe_ts = inject_safe_ts(leftover_part_ts);
    test.exec(&format!("create table db_leftover_part.tp(a int) affinity = 'partition' {PARTITIONS}"));
    let (p0_group, p1_group) = test.partition_group_ids("db_leftover_part", "tp");
    AffinityFlashbackTest::set(&cli.fail_delete, true);
    test.exec("alter table db_leftover_part.tp affinity = ''");
    AffinityFlashbackTest::set(&cli.fail_delete, false);
    tidb_domain_affinity::delete_groups(&[p1_group]).unwrap();
    test.exec("alter table db_leftover_part.tp drop partition p0");
    test.exec("drop database db_leftover_part");
    let leftover_part_error = exec_to_err(&mut test.session, &flashback_to(leftover_part_ts));
    require_error_contains(leftover_part_error.clone(), &format!("Detected affinity group {p0_group} dropped during"));
    require_error_contains(leftover_part_error, "still waiting for cleanup");
    tidb_domain_affinity::delete_groups(&[p0_group]).unwrap();
    assert_eq!(exec_to_err(&mut test.session, &flashback_to(leftover_part_ts)), None);
    drop(safe_ts);

    // The cleanup entry of a table dropped before the flashback point stays,
    // so the flashback does not need PD, and neither does DROP DATABASE of a
    // database without affinity tables.
    test.exec("create table t6(a int) affinity = 'table'");
    test.exec("drop table t6");
    test.exec("create database db_old");
    test.exec("create table db_old.z(a int) affinity = 'table'");
    test.exec("drop database db_old");
    test.exec("create database db_plain");
    test.exec("create table db_plain.y(a int)");
    AffinityFlashbackTest::set(&cli.fail_affinity_api, true);
    assert_eq!(test.flashback_after(&["drop database db_plain"]), None);
    AffinityFlashbackTest::set(&cli.fail_affinity_api, false);

    for (i, version) in [tidb_model::JobVersion::V1, tidb_model::JobVersion::V2].into_iter().enumerate() {
        // A genuinely plain legacy DROP DATABASE (HasAffinityTables == nil)
        // probes PD once by prefix to check for earlier failed-delete
        // leftovers, treats an older PD's unsupported affinity endpoint (404)
        // as empty, and still fails closed on transient/timeout PD errors.
        let db_name = format!("db_legacy_plain_{i}");
        test.exec(&format!("create database {db_name}"));
        test.exec(&format!("create table {db_name}.y(a int)"));
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
        let plain_ts = get_timestamp(&mut test.session);
        let safe_ts = inject_safe_ts(plain_ts);
        test.exec(&format!("drop database {db_name}"));
        test.rewrite_latest_drop_schema_as_legacy(version);
        let plain_sql = flashback_to(plain_ts);

        let get_before = AffinityFlashbackTest::load(&cli.get_calls);
        let prefix_before = AffinityFlashbackTest::load(&cli.get_prefix_calls);
        AffinityFlashbackTest::set(&cli.unsupported_affinity_api, true);
        assert_eq!(exec_to_err(&mut test.session, &plain_sql), None);
        AffinityFlashbackTest::set(&cli.unsupported_affinity_api, false);
        assert_eq!(AffinityFlashbackTest::load(&cli.get_calls), get_before);
        assert_eq!(AffinityFlashbackTest::load(&cli.get_prefix_calls), prefix_before + 1);

        AffinityFlashbackTest::set(&cli.fail_affinity_api, true);
        require_error_contains(exec_to_err(&mut test.session, &plain_sql), "cannot verify affinity groups in PD");
        AffinityFlashbackTest::set(&cli.fail_affinity_api, false);
        drop(safe_ts);

        // When a plain legacy DROP DATABASE coexists with a retired affinity
        // table on an older PD (404), flashback must still fail closed after
        // a single prefix request without issuing a second ID-based PD call.
        let coexist_db = format!("db_legacy_plain_coexist_{i}");
        let coexist_tbl = format!("t_legacy_coexist_{i}");
        test.exec(&format!("create database {coexist_db}"));
        test.exec(&format!("create table {coexist_db}.y(a int)"));
        test.exec(&format!("create table test.{coexist_tbl}(a int) affinity = 'table'"));
        let get_before = AffinityFlashbackTest::load(&cli.get_calls);
        let prefix_before = AffinityFlashbackTest::load(&cli.get_prefix_calls);
        AffinityFlashbackTest::set(&cli.unsupported_affinity_api, true);
        let error = test.flashback_after_fn(|test| {
            test.exec(&format!("drop database {coexist_db}"));
            test.rewrite_latest_drop_schema_as_legacy(version);
            test.exec(&format!("drop table test.{coexist_tbl}"));
        });
        AffinityFlashbackTest::set(&cli.unsupported_affinity_api, false);
        require_error_contains(error, "cannot verify affinity groups in PD");
        assert_eq!(AffinityFlashbackTest::load(&cli.get_calls), get_before);
        assert_eq!(AffinityFlashbackTest::load(&cli.get_prefix_calls), prefix_before + 1);

        // A legacy DROP DATABASE whose pre-drop metadata still had an
        // affinity table rejects both an existing PD group and an unsupported
        // PD (404).
        let aff_db = format!("db_legacy_aff_{i}");
        test.exec(&format!("create database {aff_db}"));
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
        let aff_ts = get_timestamp(&mut test.session);
        let safe_ts = inject_safe_ts(aff_ts);
        test.exec(&format!("create table {aff_db}.x(a int) affinity = 'table'"));
        test.exec(&format!("drop database {aff_db}"));
        test.rewrite_latest_drop_schema_as_legacy(version);
        let aff_sql = flashback_to(aff_ts);
        require_error_contains(exec_to_err(&mut test.session, &aff_sql), "still waiting for cleanup");
        AffinityFlashbackTest::set(&cli.unsupported_affinity_api, true);
        require_error_contains(exec_to_err(&mut test.session, &aff_sql), "cannot verify affinity groups in PD");
        AffinityFlashbackTest::set(&cli.unsupported_affinity_api, false);
        drop(safe_ts);

        // A legacy DROP DATABASE (HasAffinityTables == nil) without any
        // remaining affinity table must still catch a leftover PD group whose
        // post-commit delete failed after clearing affinity, whether that
        // clear occurred after or before flashbackTS.
        for pre_restore in [false, true] {
            let suffix = if pre_restore { "pre" } else { "post" };
            let leftover_legacy_db = format!("db_legacy_leftover_{suffix}_{i}");
            test.exec(&format!("create database {leftover_legacy_db}"));
            let mut legacy_leftover_ts = 0;
            if !pre_restore {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
                legacy_leftover_ts = get_timestamp(&mut test.session);
            }
            test.exec(&format!("create table {leftover_legacy_db}.t(a int) affinity = 'table'"));
            let lt_group = test.table_group_id(&leftover_legacy_db, "t");
            AffinityFlashbackTest::set(&cli.fail_delete, true);
            test.exec(&format!("alter table {leftover_legacy_db}.t affinity = ''"));
            AffinityFlashbackTest::set(&cli.fail_delete, false);
            if pre_restore {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
                legacy_leftover_ts = get_timestamp(&mut test.session);
            }
            let safe_ts = inject_safe_ts(legacy_leftover_ts);
            test.exec(&format!("drop database {leftover_legacy_db}"));
            test.rewrite_latest_drop_schema_as_legacy(version);
            let legacy_leftover_sql = flashback_to(legacy_leftover_ts);
            let legacy_leftover_error = exec_to_err(&mut test.session, &legacy_leftover_sql);
            require_error_contains(
                legacy_leftover_error.clone(),
                &format!("Detected affinity group {lt_group} dropped during"),
            );
            require_error_contains(legacy_leftover_error, "still waiting for cleanup");
            tidb_domain_affinity::delete_groups(&[lt_group]).unwrap();
            assert_eq!(exec_to_err(&mut test.session, &legacy_leftover_sql), None);
            drop(safe_ts);

            let leftover_legacy_part_db = format!("db_legacy_leftover_part_{suffix}_{i}");
            test.exec(&format!("create database {leftover_legacy_part_db}"));
            let mut legacy_part_ts = 0;
            if !pre_restore {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
                legacy_part_ts = get_timestamp(&mut test.session);
            }
            test.exec(&format!("create table {leftover_legacy_part_db}.tp(a int) affinity = 'partition' {PARTITIONS}"));
            let (lp0_group, lp1_group) = test.partition_group_ids(&leftover_legacy_part_db, "tp");
            AffinityFlashbackTest::set(&cli.fail_delete, true);
            test.exec(&format!("alter table {leftover_legacy_part_db}.tp affinity = ''"));
            AffinityFlashbackTest::set(&cli.fail_delete, false);
            tidb_domain_affinity::delete_groups(&[lp1_group]).unwrap();
            test.exec(&format!("alter table {leftover_legacy_part_db}.tp drop partition p0"));
            if pre_restore {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
                legacy_part_ts = get_timestamp(&mut test.session);
            }
            let safe_ts = inject_safe_ts(legacy_part_ts);
            test.exec(&format!("drop database {leftover_legacy_part_db}"));
            test.rewrite_latest_drop_schema_as_legacy(version);
            let legacy_part_sql = flashback_to(legacy_part_ts);
            let legacy_part_error = exec_to_err(&mut test.session, &legacy_part_sql);
            require_error_contains(legacy_part_error.clone(), &format!("Detected affinity group {lp0_group} dropped during"));
            require_error_contains(legacy_part_error, "still waiting for cleanup");
            tidb_domain_affinity::delete_groups(&[lp0_group]).unwrap();
            assert_eq!(exec_to_err(&mut test.session, &legacy_part_sql), None);
            drop(safe_ts);
        }
    }

    // An earlier TRUNCATE PARTITION keeps its cleanup entry for the old
    // partition group in jobsBefore (marking it covered), while a later DROP
    // DATABASE queries PD once by prefix and reuses that snapshot for
    // retired checks without a second ID-based request.
    test.exec("create database db_part");
    test.exec("create table db_part.p(a int) affinity = 'partition' partition by hash(a) partitions 2");
    test.exec("alter table db_part.p truncate partition p0");
    let get_before = AffinityFlashbackTest::load(&cli.get_calls);
    let prefix_before = AffinityFlashbackTest::load(&cli.get_prefix_calls);
    assert_eq!(test.flashback_after(&["drop database db_part"]), None);
    assert_eq!(AffinityFlashbackTest::load(&cli.get_calls), get_before);
    assert_eq!(AffinityFlashbackTest::load(&cli.get_prefix_calls), prefix_before + 1);

    // Recycle-bin interactions across flashbackTS:
    // 1. Recovering a dropped affinity table without re-dropping leaves an
    //    active group in now \ before and is rejected, whereas recovering and
    //    re-dropping while its PD group still exists restores the original
    //    cleanup entry and remains safe.
    test.exec("create table t_re_drop(a int) affinity = 'table'");
    test.exec("drop table t_re_drop");
    require_error_contains(
        test.flashback_after(&["flashback table t_re_drop"]),
        "Detected affinity changes of table test.t_re_drop",
    );
    test.exec("drop table t_re_drop");
    assert_eq!(test.flashback_after(&["flashback table t_re_drop", "drop table t_re_drop"]), None);
    // 2. Recovering a recycle-bin table or database and stripping its
    //    affinity deletes the PD group that post-flashback recovery would
    //    expect.
    test.exec("create table t_rec_strip(a int) affinity = 'table'");
    test.exec("drop table t_rec_strip");
    require_error_contains(
        test.flashback_after(&["flashback table t_rec_strip", "alter table t_rec_strip affinity = ''"]),
        "Detected affinity changes of table test.t_rec_strip",
    );
    test.exec("create database db_rec_strip");
    test.exec("create table db_rec_strip.t_aff(a int) affinity = 'table'");
    test.exec("drop database db_rec_strip");
    require_error_contains(
        test.flashback_after(&["flashback database db_rec_strip", "alter table db_rec_strip.t_aff affinity = ''"]),
        "Detected affinity changes of table db_rec_strip.t_aff",
    );
    test.exec("create table t_trunc_rec(a int) affinity = 'table'");
    test.exec("truncate table t_trunc_rec");
    let trunc_job_id = rows(
        &mut test.session,
        "admin show ddl jobs 1 where table_name='t_trunc_rec' and job_type='truncate table'",
    )
    .remove(0)
    .remove(0);
    require_error_contains(
        test.flashback_after(&[
            "rename table t_trunc_rec to t_trunc_rec_cur",
            &format!("recover table by job {trunc_job_id}"),
            "alter table t_trunc_rec affinity = ''",
        ]),
        "Detected affinity changes of table test.t_trunc_rec",
    );
    // 3. Recovering a dropped database that already had a leftover PD group
    //    (table-level or dropped partition) from a failed affinity-clear
    //    delete and re-dropping it without changing affinity (including
    //    truncating a plain partition on the recovered table) still restores
    //    the original DROP DATABASE cleanup entry covering that leftover
    //    group.
    test.exec("create database db_rec_leftover");
    test.exec("create table db_rec_leftover.t_aff(a int) affinity = 'table'");
    test.exec("create table db_rec_leftover.t_leftover(a int) affinity = 'table'");
    test.exec(&format!("create table db_rec_leftover.tp_leftover(a int) affinity = 'partition' {PARTITIONS}"));
    let rec_t_leftover_group = test.table_group_id("db_rec_leftover", "t_leftover");
    let (rec_p0_group, rec_p1_group) = test.partition_group_ids("db_rec_leftover", "tp_leftover");
    AffinityFlashbackTest::set(&cli.fail_delete, true);
    test.exec("alter table db_rec_leftover.t_leftover affinity = ''");
    test.exec("alter table db_rec_leftover.tp_leftover affinity = ''");
    AffinityFlashbackTest::set(&cli.fail_delete, false);
    tidb_domain_affinity::delete_groups(&[rec_p1_group]).unwrap();
    test.exec("alter table db_rec_leftover.tp_leftover drop partition p0");
    test.exec("drop database db_rec_leftover");
    let leftover_existing =
        tidb_domain_affinity::get_existing_groups(&[rec_t_leftover_group.clone(), rec_p0_group.clone()]).unwrap();
    assert!(leftover_existing.contains_key(&rec_t_leftover_group));
    assert!(leftover_existing.contains_key(&rec_p0_group));
    assert_eq!(
        test.flashback_after(&[
            "flashback database db_rec_leftover",
            "alter table db_rec_leftover.tp_leftover truncate partition p1",
            "drop database db_rec_leftover",
        ]),
        None
    );
    // 4. Recovering a dropped database, creating a new PD group after the
    //    restore point (via ALTER TABLE ... AFFINITY or TRUNCATE PARTITION),
    //    and dropping the database again must not treat the pre-flashback
    //    DROP DATABASE as covering the newly created PD group.
    test.exec("create database db_rec_add");
    test.exec("create table db_rec_add.t_aff(a int) affinity = 'table'");
    test.exec("create table db_rec_add.t_plain(a int)");
    test.exec("drop database db_rec_add");
    require_error_contains(
        test.flashback_after(&[
            "flashback database db_rec_add",
            "alter table db_rec_add.t_plain affinity = 'table'",
            "drop database db_rec_add",
        ]),
        "still waiting for cleanup",
    );

    test.exec("create database db_rec_add_leftover");
    test.exec("create table db_rec_add_leftover.t_aff(a int) affinity = 'table'");
    test.exec("create table db_rec_add_leftover.t_plain(a int)");
    test.exec("drop database db_rec_add_leftover");
    let fail_delete = Arc::clone(&cli);
    require_error_contains(
        test.flashback_after_fn(|test| {
            test.exec("flashback database db_rec_add_leftover");
            test.exec("alter table db_rec_add_leftover.t_plain affinity = 'table'");
            AffinityFlashbackTest::set(&fail_delete.fail_delete, true);
            test.exec("alter table db_rec_add_leftover.t_plain affinity = ''");
            AffinityFlashbackTest::set(&fail_delete.fail_delete, false);
            test.exec("drop database db_rec_add_leftover");
        }),
        "still waiting for cleanup",
    );

    test.exec("create database db_rec_plain_alter_trunc");
    test.exec("create table db_rec_plain_alter_trunc.t_aff(a int) affinity = 'table'");
    test.exec(&format!("create table db_rec_plain_alter_trunc.tp(a int) {PARTITIONS}"));
    test.exec("drop database db_rec_plain_alter_trunc");
    require_error_contains(
        test.flashback_after_fn(|test| {
            test.exec("flashback database db_rec_plain_alter_trunc");
            test.exec("alter table db_rec_plain_alter_trunc.tp affinity = 'partition'");
            test.exec("alter table db_rec_plain_alter_trunc.tp truncate partition p1");
            AffinityFlashbackTest::set(&fail_delete.fail_delete, true);
            test.exec("alter table db_rec_plain_alter_trunc.tp affinity = ''");
            AffinityFlashbackTest::set(&fail_delete.fail_delete, false);
            test.exec("drop database db_rec_plain_alter_trunc");
        }),
        "still waiting for cleanup",
    );

    test.exec("create database db_rec_trunc_part");
    test.exec("create table db_rec_trunc_part.tp(a int) affinity = 'partition' partition by hash(a) partitions 2");
    test.exec("drop database db_rec_trunc_part");
    require_error_contains(
        test.flashback_after(&[
            "flashback database db_rec_trunc_part",
            "alter table db_rec_trunc_part.tp truncate partition p0",
            "drop database db_rec_trunc_part",
        ]),
        "still waiting for cleanup",
    );

    // The group of a table at the flashback point is already gone from PD,
    // as when GC ran or an older TiDB deleted it at DROP.
    test.exec("create table t4(a int) affinity = 'table'");
    let t4_group = test.table_group_id("test", "t4");
    require_error_contains(
        test.flashback_after_fn(|test| {
            test.exec("drop table t4");
            tidb_domain_affinity::delete_groups(&[t4_group]).unwrap();
        }),
        ERR_MSG,
    );

    // DDL that keeps the expected groups does not block flashback.
    assert_eq!(test.flashback_after(&["alter table tp add column b int"]), None);
    assert_eq!(test.flashback_after(&["create table t2(a int)"]), None);
    assert_eq!(test.flashback_after(&["alter table tp affinity_policy = 'fixed'"]), None);
}

/// Go `TestFlashbackClusterWithAffinityChanges`'s "missing pre-drop
/// metadata": missing pre-drop database metadata fails closed instead of
/// treating a legacy dropped database as having no affinity tables.
#[test]
fn flashback_cluster_with_affinity_missing_pre_drop_metadata_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut test = new_affinity_flashback_test();
    test.exec("create database db_missing_meta");
    test.exec("create table db_missing_meta.x(a int) affinity = 'table'");
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(&mut test.session);
    let _safe_ts = inject_safe_ts(ts);
    test.exec("drop database db_missing_meta");
    let job_id = test.latest_drop_schema_job_id();
    test.in_meta_txn(|meta| {
        let mut job: Job = meta.get_history_ddl_job(job_id)?.expect("the drop schema job's history");
        let args = tidb_model::get_finished_drop_schema_args(&mut job)
            .unwrap()
            .map(|args| args.read().clone())
            .unwrap_or_default();
        let version = job.binlog_info.as_ref().unwrap().read().schema_version;
        let mut diff = meta.schema_diff(version)?.expect("the drop schema diff");
        const MISSING_SCHEMA_ID: i64 = 1 << 40;
        job.schema_id = MISSING_SCHEMA_ID;
        job.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropSchemaArgs {
            all_dropped_table_ids: args.all_dropped_table_ids,
            has_affinity_tables: tidb_model::GoField::new(None),
            ..Default::default()
        })));
        diff.schema_id = MISSING_SCHEMA_ID;
        meta.set_schema_diff(&diff)?;
        meta.add_history_ddl_job(&mut job, true)
    });
    require_error_contains(
        exec_to_err(&mut test.session, &flashback_to(ts)),
        "schema metadata missing before drop database job",
    );
}

/// Go `TestFlashbackClusterWithAffinityChanges`'s "expired gc safe point
/// drop": a pre-flashback dropped affinity table whose cleanup row was
/// already collected by GC past the safe point (!stayed && expired) must not
/// falsely reject flashback when another unrelated DDL runs.
#[test]
fn flashback_cluster_with_affinity_expired_gc_safe_point_drop_like_go() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut test = new_affinity_flashback_test();
    test.exec("use test");
    test.exec("create table t_gc_expired(a int) affinity = 'table'");
    let group_id = test.table_group_id("test", "t_gc_expired");
    test.exec("drop table t_gc_expired");
    let drop_job_id = rows(
        &mut test.session,
        "admin show ddl jobs 1 where table_name='t_gc_expired' and job_type='drop table'",
    )
    .remove(0)
    .remove(0);

    // Advance the safe point past the drop job, then take flashbackTS after
    // it while the delete-range row is still pending, then simulate GC
    // completing it.
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
    set_gc_safe_point(&mut test.session, chrono::Local::now());
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
    let ts = get_timestamp(&mut test.session);
    let _safe_ts = inject_safe_ts(ts);

    test.exec(&format!("delete from mysql.gc_delete_range where job_id = {drop_job_id}"));
    tidb_domain_affinity::delete_groups(&[group_id]).unwrap();
    test.exec("create table t_unrelated(a int)");

    assert_eq!(exec_to_err(&mut test.session, &flashback_to(ts)), None);
}

