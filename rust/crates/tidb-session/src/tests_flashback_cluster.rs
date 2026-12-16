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

/// A schedule manager that keeps its configuration and records every write,
/// installed as the node's until the guard drops.
#[derive(Debug, Default)]
struct RecordingScheduleManager {
    config: Mutex<HashMap<String, serde_json::Value>>,
    writes: Mutex<Vec<HashMap<String, serde_json::Value>>>,
}

impl tidb_domain_infosync::schedule_manager::ScheduleManager for RecordingScheduleManager {
    fn get_schedule_config(&self) -> Result<HashMap<String, serde_json::Value>, String> {
        Ok(self.config.lock().unwrap().clone())
    }

    fn set_schedule_config(&self, config: &HashMap<String, serde_json::Value>) -> Result<(), String> {
        self.writes.lock().unwrap().push(config.clone());
        self.config.lock().unwrap().extend(config.iter().map(|(key, value)| (key.clone(), value.clone())));
        Ok(())
    }
}

struct RecordedSchedule(Arc<RecordingScheduleManager>);

impl RecordedSchedule {
    /// Installs a recording manager whose `merge-schedule-limit` is `limit`.
    fn install(limit: i64) -> Self {
        let manager = Arc::new(RecordingScheduleManager::default());
        manager.config.lock().unwrap().insert("merge-schedule-limit".to_owned(), serde_json::json!(limit));
        tidb_domain_infosync::info_syncer::init_schedule_manager(Some(manager.clone()));
        Self(manager)
    }

    /// The `merge-schedule-limit` of every write, in order.
    fn writes(&self) -> Vec<serde_json::Value> {
        self.0.writes.lock().unwrap().iter().map(|write| write["merge-schedule-limit"].clone()).collect()
    }

    fn limit(&self) -> serde_json::Value {
        self.0.config.lock().unwrap()["merge-schedule-limit"].clone()
    }
}

impl Drop for RecordedSchedule {
    fn drop(&mut self) {
        tidb_domain_infosync::info_syncer::init_schedule_manager(None);
    }
}

fn pd_schedule_state(job: &mut Job) -> String {
    tidb_model::get_flashback_cluster_args(job).unwrap().unwrap().read().pd_schedule_state.clone()
}

/// Rewrites the job's arguments as a node without `pd_schedule_state` (a Go
/// node, or this port before the field) would have left them.
fn forget_pd_schedule_state(job: &mut Job) {
    let args = tidb_model::get_flashback_cluster_args(job).unwrap().unwrap();
    args.write().pd_schedule_state.clear();
    job.fill_args(Some(args));
    job.encode(true).unwrap();
}

/// `ADMIN CANCEL DDL JOBS` on a job between its steps: the next step
/// cancels it.
fn request_cancel(job: &mut Job) {
    job.state = JobState::CANCELLING;
}

fn cancel(job: &mut Job) {
    job.state = JobState::CANCELLED;
    job.error = Some(tidb_model::GoShared::new(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone()));
}

/// The last finished job's persisted warning, if any.
fn last_history_warning(session: &mut Session) -> Option<String> {
    let meta = rows(session, "select job_meta from mysql.tidb_ddl_history order by job_id desc limit 1").remove(0).remove(0);
    let job: serde_json::Value = serde_json::from_str(&meta).expect("a job's JSON");
    job["warning"].get("Message").or_else(|| job["warning"].get("message")).map(|message| message.to_string())
}

/// A job that closed PD's schedule limits restores them, whether it
/// finishes, is cancelled after the close, or is refused in the step that
/// closed them.
#[test]
fn flashback_restores_the_pd_schedule_it_closed() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    exec(session, "use test");
    exec(session, "create table t(a int)");
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(1);
    exec(session, &flashback_to(ts));
    assert_eq!(schedule.writes(), [serde_json::json!(0), serde_json::json!(1)]);
    assert_eq!(schedule.limit(), serde_json::json!(1));
    drop(schedule);

    let schedule = RecordedSchedule::install(3);
    let after = enable_call("afterRunOneJobStep", |job| {
        if job.schema_state == SchemaState::WRITE_REORGANIZATION {
            assert_eq!(pd_schedule_state(job), tidb_model::PD_SCHEDULE_CLOSED);
            cancel(job);
        }
    });
    let ts = get_timestamp(session);
    assert_eq!(error_of(session, &flashback_to(ts)), (8214, "Cancelled DDL job".to_owned()));
    drop(after);
    assert_eq!(schedule.writes(), [serde_json::json!(0), serde_json::json!(3)]);
    assert_eq!(last_history_warning(session), None);
}

/// A job refused in the step that closed the limits (here by a DDL job at
/// the flashback timestamp, checked after the close) restores them too.
#[test]
fn flashback_refused_after_closing_the_pd_schedule_restores_it() {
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
            std::thread::sleep(std::time::Duration::from_millis(20));
            *seen = Some(get_timestamp(&mut domain.new_session().expect("a second session")));
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    });
    exec(session, "alter table t add column b int");
    drop(before);
    let ts = running.lock().unwrap().expect("the job ran a step");
    let _mock = mock_flashback(session, ts);
    let schedule = RecordedSchedule::install(2);
    assert_eq!(error_of(session, &flashback_to(ts)).0, 1105);
    assert_eq!(schedule.writes(), [serde_json::json!(0), serde_json::json!(2)]);
}

/// A job whose step closed the limits and then hit an error it retries
/// (here the snapshot read of the flashback timestamp's schemas) keeps the
/// close on record. Cancelled before the retry, it restores the limits
/// rather than handing them off to the operator.
#[test]
fn flashback_cancelled_after_a_retryable_error_past_the_close_restores_it() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(8);
    let snapshot_read = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockFlashbackSnapshotSchemasError",
        "1*return(true)",
    );
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    // The failed step committed its retry; the cancellation comes before
    // the retry runs, as ADMIN CANCEL would.
    let before = enable_call("beforeRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY
            && job.error_count > 0
            && !job.is_cancelling()
        {
            seen.lock().unwrap().push(pd_schedule_state(job));
            request_cancel(job);
        }
    });
    // The cancelled job reports the error it last failed with.
    assert_eq!(
        error_of(session, &flashback_to(ts)),
        (
            1105,
            "DDL job rollback, error msg: mock error reading the schemas at the flashback timestamp".to_owned()
        )
    );
    drop(before);
    drop(snapshot_read);
    assert_eq!(
        *states.lock().unwrap(),
        [tidb_model::PD_SCHEDULE_CLOSED.to_owned()]
    );
    assert_eq!(
        schedule.writes(),
        [serde_json::json!(0), serde_json::json!(8)]
    );
    assert_eq!(schedule.limit(), serde_json::json!(8));
    assert_eq!(last_history_warning(session), None);
}

/// A FLASHBACK CLUSTER job admitted before the next-gen refusal (Go
/// 872f496b83), on a single-keyspace node of either kernel, is queued
/// directly through the DDL as such a node did. Its `DELETE_ONLY` step
/// records PD's acknowledged close, then hits an error it retries; cancelled
/// before the retry, the job restores the saved limits exactly once, and its
/// record reads CLOSED.
#[test]
fn a_queued_flashback_cancelled_after_a_retryable_error_past_the_close_restores_it() {
    let mut session = mock_store_session();
    let session = &mut session;
    assert!(!tidb_keyspace::is_multi_keyspace_mode(), "a single-keyspace node");
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(8);
    let snapshot_read = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockFlashbackSnapshotSchemasError",
        "1*return(true)",
    );
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    let before = enable_call("beforeRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY && job.error_count > 0 && !job.is_cancelling() {
            seen.lock().unwrap().push(pd_schedule_state(job));
            request_cancel(job);
        }
    });
    let context = tidb_sessionctx::StmtContext::default().with_ddl_query(flashback_to(ts));
    let job = tidb_ddl::cluster_ddl::flashback_cluster::flashback_cluster_job((ts >> 18) << 18, &context);
    let error = session.ddl_for_test().do_ddl_job_wrapper(&context, job).expect_err("the job was cancelled");
    drop(before);
    drop(snapshot_read);
    assert_eq!(
        (error.code, error.message.as_str()),
        (1105, "DDL job rollback, error msg: mock error reading the schemas at the flashback timestamp")
    );
    // One close and one restore of the saved value.
    assert_eq!(schedule.writes(), [serde_json::json!(0), serde_json::json!(8)]);
    assert_eq!(schedule.limit(), serde_json::json!(8));
    assert_eq!(*states.lock().unwrap(), [tidb_model::PD_SCHEDULE_CLOSED.to_owned()], "one retry, cancelled");
    assert_eq!(last_history_warning(session), None);
    let meta = rows(session, "select hex(job_meta) from mysql.tidb_ddl_history order by job_id desc limit 1")
        .remove(0)
        .remove(0);
    let bytes: Vec<u8> = (0..meta.len()).step_by(2).map(|i| u8::from_str_radix(&meta[i..i + 2], 16).unwrap()).collect();
    let mut job = Job::default();
    job.decode(&bytes).unwrap();
    assert_eq!(job.type_, ActionType::ACTION_FLASHBACK_CLUSTER);
    assert_eq!(job.state, JobState::CANCELLED);
    assert_eq!(pd_schedule_state(&mut job), tidb_model::PD_SCHEDULE_CLOSED);
}

/// A job cancelled after it saved the limits and before it asked PD to
/// close them writes nothing to PD: an operator's later setting stays.
#[test]
fn flashback_cancelled_before_closing_the_pd_schedule_writes_no_restore() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(1);
    let manager = schedule.0.clone();
    let after = enable_call("afterRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_SAVED {
            // The operator raises the limit while the job waits.
            manager.config.lock().unwrap().insert("merge-schedule-limit".to_owned(), serde_json::json!(5));
            cancel(job);
        }
    });
    assert_eq!(error_of(session, &flashback_to(ts)), (8214, "Cancelled DDL job".to_owned()));
    drop(after);
    assert!(schedule.writes().is_empty(), "{:?}", schedule.writes());
    assert_eq!(schedule.limit(), serde_json::json!(5));
    assert_eq!(last_history_warning(session), None);
}

/// The crash window: the intent to close is persisted and PD took the
/// close, but the job stopped before it recorded the close. Ending there,
/// the job cannot tell its close from an operator's: it leaves the limits
/// and hands off, naming itself and the saved value.
#[test]
fn flashback_between_the_intent_and_the_recorded_close_hands_off_to_the_operator() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(4);
    let manager = schedule.0.clone();
    // The step that persisted the intent has committed: the next step finds
    // it, and the cancellation comes before that step runs (a step's own
    // cancellation would take the job back to its entry bytes).
    let after = enable_call("beforeRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_CLOSING {
            // The close that reached PD before the node went away.
            manager.config.lock().unwrap().insert("merge-schedule-limit".to_owned(), serde_json::json!(0));
            request_cancel(job);
        }
    });
    assert_eq!(error_of(session, &flashback_to(ts)), (8214, "Cancelled DDL job".to_owned()));
    drop(after);
    assert!(schedule.writes().is_empty(), "no restore: {:?}", schedule.writes());
    assert_eq!(schedule.limit(), serde_json::json!(0));
    let warning = last_history_warning(session).expect("the handoff warning");
    assert!(warning.contains("left as they are") && warning.contains(r#"\"merge-schedule-limit\":4"#), "{warning}");
}

/// A job whose arguments carry no record (a Go node's, or this port's before
/// the record): past `DELETE_ONLY` it has closed the limits and restores
/// them; in `DELETE_ONLY` nothing proves the close, so it hands off.
#[test]
fn flashback_without_a_pd_schedule_record_restores_only_past_delete_only() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(6);
    let after = enable_call("beforeRunOneJobStep", |job| {
        if job.schema_state == SchemaState::DELETE_ONLY && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_SAVED {
            forget_pd_schedule_state(job);
            request_cancel(job);
        }
    });
    assert_eq!(error_of(session, &flashback_to(ts)), (8214, "Cancelled DDL job".to_owned()));
    drop(after);
    assert!(schedule.writes().is_empty(), "{:?}", schedule.writes());
    let warning = last_history_warning(session).expect("the handoff warning");
    assert!(warning.contains(r#"\"merge-schedule-limit\":6"#), "{warning}");
    drop(schedule);

    let schedule = RecordedSchedule::install(7);
    let after = enable_call("afterRunOneJobStep", |job| {
        if job.schema_state == SchemaState::WRITE_REORGANIZATION {
            forget_pd_schedule_state(job);
            cancel(job);
        }
    });
    let ts = get_timestamp(session);
    assert_eq!(error_of(session, &flashback_to(ts)), (8214, "Cancelled DDL job".to_owned()));
    drop(after);
    assert_eq!(schedule.writes(), [serde_json::json!(0), serde_json::json!(7)]);
}

/// Runs a flashback whose job is rewritten, once saved in `DELETE_ONLY`, as
/// a job with no record (a Go node's, or this port's before the record);
/// `operator` then changes PD's limit (`None`: leaves it). `later`, if set,
/// is the operator's setting after the step that resumes the job. Returns
/// the statement's error and the schema states the job's steps left.
fn resume_without_a_record(
    session: &mut Session,
    schedule: &RecordedSchedule,
    operator: Option<i64>,
    later: Option<i64>,
) -> ((u16, String), Vec<SchemaState>) {
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);
    let manager = schedule.0.clone();
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    let forgotten = std::sync::atomic::AtomicBool::new(false);
    let after = enable_call("afterRunOneJobStep", move |job| {
        let first = job.schema_state == SchemaState::DELETE_ONLY
            && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_SAVED
            && !forgotten.swap(true, std::sync::atomic::Ordering::SeqCst);
        if first {
            forget_pd_schedule_state(job);
            if let Some(limit) = operator {
                manager.config.lock().unwrap().insert("merge-schedule-limit".to_owned(), serde_json::json!(limit));
            }
        } else if let Some(limit) = later {
            // After the step that resumed the job, where a comparison of
            // PD's current limits would have been made.
            manager.config.lock().unwrap().insert("merge-schedule-limit".to_owned(), serde_json::json!(limit));
        }
        seen.lock().unwrap().push(job.schema_state);
    });
    let error = error_of(session, &flashback_to(ts));
    drop(after);
    let states = states.lock().unwrap().clone();
    (error, states)
}

/// A job with no record resumed in `DELETE_ONLY` cannot tell PD's current
/// limits from its own close or an operator's setting, and PD has no
/// compare-and-set to close them only while they hold its saved value: it
/// is cancelled there, writes nothing to PD, and hands the saved and
/// current values off to the operator. With an operator's 0 or 12 in place,
/// and with its saved value still in place but an operator's later setting
/// coming after the step that resumed it, that setting stays.
#[test]
fn flashback_resumed_without_a_pd_schedule_record_hands_off_without_writing() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    for (operator, later, left) in [(Some(0), None, 0), (Some(12), None, 12), (None, Some(13), 13)] {
        let schedule = RecordedSchedule::install(8);
        let ((code, message), states) = resume_without_a_record(session, &schedule, operator, later);
        assert_eq!(code, 1105, "{message}");
        assert!(message.contains("hands them off to the operator"), "{message}");
        assert!(
            !states.iter().any(|state| matches!(*state, SchemaState::WRITE_ONLY | SchemaState::WRITE_REORGANIZATION)),
            "the job advanced: {states:?}"
        );
        assert!(schedule.writes().is_empty(), "{operator:?}/{later:?}: {:?}", schedule.writes());
        assert_eq!(schedule.limit(), serde_json::json!(left));
        let warning = last_history_warning(session).expect("the handoff warning");
        assert!(warning.contains(r#"\"merge-schedule-limit\":8"#), "{warning}");
        if operator.is_some() {
            assert!(warning.contains(&format!(r#"now {{\"merge-schedule-limit\":{left}}}"#)), "{warning}");
        }
    }
}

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
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |rem| (rem > 0).then(|| rem - 1))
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
        f: impl FnMut(&tidb_meta::transaction::Mutator<&mut dyn tidb_meta::transaction::MetaTransaction>) -> tidb_meta::Result<()>,
    ) {
        let mut f = f;
        self.domain
            .factory()
            .meta_store
            .get()
            .unwrap()
            .run_in_new_txn(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL, true, &mut |txn| {
                let meta = tidb_meta::transaction::Mutator::new(txn);
                f(&meta)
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

