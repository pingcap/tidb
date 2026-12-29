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

//! Go `pkg/ddl/job_worker_test.go`'s step savepoint tests (2098c6222d2): a
//! panicking sub-job step discards its writes and returns the job to its
//! entry baseline, so rollbacks and roll-forwards still finish.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicI64};
use tidb_model::{ActionType, Job, JobState, TableInfo};

const MOCK_PANIC: &str = "github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob";
const BEFORE_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";

fn job_arg(arg: &mut dyn std::any::Any) -> &mut Job {
    arg.downcast_mut::<Job>().expect("the failpoint passes the job")
}

/// Go `armDDLStepPanic`: once armed, the next `onRunOneJobStep` makes the
/// following `runOneJobStep` -- a sub-job's in a multi-schema step --
/// panic once.
fn arm_ddl_step_panic(msg: &str) -> (Arc<AtomicBool>, Arc<AtomicI64>, tidb_failpoint::Guard) {
    let armed = Arc::new(AtomicBool::new(false));
    let hits = Arc::new(AtomicI64::new(0));
    let expr = format!("1*panic({msg:?})");
    let guard = {
        let (armed, hits) = (Arc::clone(&armed), Arc::clone(&hits));
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", move |_| {
            if armed.swap(false, Ordering::SeqCst) {
                hits.fetch_add(1, Ordering::SeqCst);
                tidb_failpoint::enable(MOCK_PANIC, &expr).unwrap();
            }
        })
    };
    (armed, hits, guard)
}

/// Go `withDDLErrorCountLimit`: restores the limit on drop.
struct ErrorCountLimit(String, Arc<tidb_goruntime::sync::Mutex<crate::testkit::TestKit>>);

fn with_ddl_error_count_limit(tk: &Arc<tidb_goruntime::sync::Mutex<crate::testkit::TestKit>>, limit: i64) -> ErrorCountLimit {
    let mut kit = tk.lock().unwrap();
    let original = kit.must_query("select @@global.tidb_ddl_error_count_limit").rows()[0][0].clone();
    kit.must_exec(&format!("set global tidb_ddl_error_count_limit = {limit}"));
    ErrorCountLimit(original, Arc::clone(tk))
}

impl Drop for ErrorCountLimit {
    fn drop(&mut self) {
        self.1.lock().unwrap().must_exec(&format!("set global tidb_ddl_error_count_limit = {}", self.0));
        tidb_failpoint::disable(MOCK_PANIC);
    }
}

/// Go `ddl.GetHistoryJobByID`.
fn history_job(tk: &mut crate::testkit::TestKit, job_id: i64) -> Job {
    let hex = tk
        .must_query(&format!("select hex(job_meta) from mysql.tidb_ddl_history where job_id = {job_id}"))
        .rows()[0][0]
        .clone();
    let bytes: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
    let mut job = Job::default();
    job.decode(&bytes).unwrap();
    job
}

/// Go `meta.NewMutator(txn).GetTable`: the durable table, non-public
/// columns and indexes included.
pub(super) fn durable_table(stack: &UnistoreClusterStack, tk: &mut crate::testkit::TestKit, name: &str) -> TableInfo {
    let catalog = stack.factory.catalog.get_latest();
    let schema_id = catalog.schema_by_name("test").unwrap().read().id;
    let table_id = catalog.table_info_by_name("test", name).expect(name).1.read().id;
    let session = tk.session();
    let domain = session.domain_services().unwrap().domain.upgrade().unwrap();
    let ts = domain.transactions.store().get_oracle().get_timestamp().unwrap();
    let mut meta = domain.get_snapshot_meta(ts).unwrap();
    tidb_infoschema::cluster_catalog::with_meta_reader(&mut meta, |reader| reader.table(schema_id, table_id))
        .unwrap()
        .expect("the table exists")
}

fn sub_states(job: &Job) -> Vec<JobState> {
    job.multi_schema_info
        .as_ref()
        .map(|info| info.read().sub_jobs.handles().into_iter().flatten().map(|sub| sub.read().state).collect())
        .unwrap_or_default()
}

fn column_names(info: &TableInfo) -> Vec<String> {
    info.columns.handles().into_iter().flatten().map(|column| column.read().name.lowercase().to_owned()).collect()
}

/// Go `TestMultiSchemaRollbackSubJobPanicAdvancesAndFinishes`: a transient
/// panic leaves both an active rollback and a pending rollback conversion
/// eligible to finish cleanup.
#[test]
fn test_multi_schema_rollback_sub_job_panic_advances_and_finishes() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9401);
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE t (id INT, c1 INT)");
    tk.must_exec("INSERT INTO t VALUES (1, 1), (2, 1)");

    let (arm, _hits, _panic) = arm_ddl_step_panic("injected rollback panic");
    let state = Arc::new(tidb_goruntime::sync::Mutex::new((0_i64, 0_u8)));
    let saw_sub0_panic = Arc::new(AtomicBool::new(false));
    let saw_sub0_cancelled = Arc::new(AtomicBool::new(false));
    let _hook = {
        let (state, saw_sub0_panic, saw_sub0_cancelled, arm) =
            (Arc::clone(&state), Arc::clone(&saw_sub0_panic), Arc::clone(&saw_sub0_cancelled), Arc::clone(&arm));
        tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
            let job = job_arg(arg);
            if job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                return;
            }
            let mut state = state.lock().unwrap();
            state.0 = job.id;
            let subs = sub_states(job);
            if !job.is_rollingback() || subs.len() != 2 {
                return;
            }
            if subs[0] == JobState::CANCELLED {
                saw_sub0_cancelled.store(true, Ordering::SeqCst);
            }
            let sub1_finished = job.multi_schema_info.as_ref().unwrap().read().sub_jobs.handles()[1]
                .as_ref()
                .unwrap()
                .read()
                .is_finished();
            match state.1 {
                0 if subs[1] == JobState::ROLLINGBACK => {
                    state.1 = 1;
                    arm.store(true, Ordering::SeqCst);
                }
                1 if sub1_finished && subs[0] == JobState::CANCELLING => {
                    state.1 = 2;
                    saw_sub0_panic.store(true, Ordering::SeqCst);
                    arm.store(true, Ordering::SeqCst);
                }
                _ => {}
            }
        })
    };

    assert!(tk.exec_to_err("ALTER TABLE t ADD COLUMN c2 INT, ADD UNIQUE INDEX idx(c1)").is_some());
    let (job_id, panic_stage) = *state.lock().unwrap();
    assert_eq!(panic_stage, 2);
    assert!(saw_sub0_panic.load(Ordering::SeqCst));
    assert!(!saw_sub0_cancelled.load(Ordering::SeqCst), "transient panic in Cancelling must not skip rollback");

    // The durable table has no residual c2 column, non-public ones included.
    let durable = durable_table(&stack, &mut tk, "t");
    assert_eq!(column_names(&durable), ["id", "c1"]);
    assert!(durable.indices.is_empty(), "rollback must remove the non-public unique index");

    let history = history_job(&mut tk, job_id);
    assert_eq!(history.state, JobState::ROLLBACK_DONE);
    assert!(history.error.is_some());
    assert_eq!(sub_states(&history), [JobState::ROLLBACK_DONE, JobState::ROLLBACK_DONE]);
    tk.must_exec("ADMIN CHECK TABLE t");
    // A subsequent ADD INDEX builds its own definition with the reused name.
    tk.must_exec("ALTER TABLE t ADD INDEX idx(id)");
    tk.must_query(
        "SELECT column_name, non_unique FROM information_schema.statistics \
         WHERE table_schema = 'test' AND table_name = 't' AND index_name = 'idx'",
    )
    .check(["id 1"]);
}

/// Go `TestMultiSchemaPanicRecoveryAndCancellation`'s "cancelling rollback
/// sub-job panics past error count limit still completes cleanup".
#[test]
fn test_multi_schema_cancelling_sub_job_panics_past_limit() {
    let (stack, _users) = cop_backed_stack();
    let tk = Arc::new(tidb_goruntime::sync::Mutex::new(testkit(&stack, 9402)));
    tk.lock().unwrap().must_exec("use test");
    tk.lock().unwrap().must_exec("CREATE TABLE t2 (id INT, c1 INT)");
    tk.lock().unwrap().must_exec("INSERT INTO t2 VALUES (1, 1), (2, 1)");
    let _limit = with_ddl_error_count_limit(&tk, 2);

    let (arm, cancelling_panics, _panic) = arm_ddl_step_panic("injected cancelling panic past limit");
    let job_id = Arc::new(AtomicI64::new(0));
    let armed_panics = Arc::new(AtomicI64::new(0));
    let saw_over_limit = Arc::new(AtomicBool::new(false));
    let _hook = {
        let (job_id, armed_panics, saw_over_limit, arm) =
            (Arc::clone(&job_id), Arc::clone(&armed_panics), Arc::clone(&saw_over_limit), Arc::clone(&arm));
        tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
            let job = job_arg(arg);
            if job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                return;
            }
            job_id.store(job.id, Ordering::SeqCst);
            let subs = sub_states(job);
            if job.is_rollingback() && subs.len() == 2 {
                let sub1_finished = job.multi_schema_info.as_ref().unwrap().read().sub_jobs.handles()[1]
                    .as_ref()
                    .unwrap()
                    .read()
                    .is_finished();
                if sub1_finished && subs[0] == JobState::CANCELLING {
                    if job.error_count > 2 {
                        saw_over_limit.store(true, Ordering::SeqCst);
                    }
                    if armed_panics.fetch_add(1, Ordering::SeqCst) + 1 <= 3 {
                        arm.store(true, Ordering::SeqCst);
                    }
                }
            }
        })
    };

    let mut kit = tk.lock().unwrap();
    assert!(kit.exec_to_err("ALTER TABLE t2 ADD COLUMN c2 INT, ADD UNIQUE INDEX idx(c1)").is_some());
    assert_eq!(cancelling_panics.load(Ordering::SeqCst), 3);
    assert!(saw_over_limit.load(Ordering::SeqCst), "pending Cancelling sub-job must stay retryable past error count limit");

    let durable = durable_table(&stack, &mut kit, "t2");
    assert_eq!(column_names(&durable), ["id", "c1"]);
    assert!(durable.indices.is_empty());

    let history = history_job(&mut kit, job_id.load(Ordering::SeqCst));
    assert_eq!(history.state, JobState::ROLLBACK_DONE);
    assert!(history.error.is_some());
    assert!(history.error_count > 2);
    assert_eq!(sub_states(&history), [JobState::ROLLBACK_DONE, JobState::ROLLBACK_DONE]);
    kit.must_exec("ADMIN CHECK TABLE t2");
}

/// Go `TestMultiSchemaPanicRecoveryAndCancellation`'s "non-revertible
/// sub-job panics past error count limit still rolls forward".
#[test]
fn test_multi_schema_non_revertible_sub_job_panics_past_limit() {
    let (stack, _users) = cop_backed_stack();
    let tk = Arc::new(tidb_goruntime::sync::Mutex::new(testkit(&stack, 9403)));
    tk.lock().unwrap().must_exec("use test");
    tk.lock().unwrap().must_exec("CREATE TABLE t4 (id INT PRIMARY KEY, c1 INT, INDEX idx_c1(c1))");
    tk.lock().unwrap().must_exec("INSERT INTO t4 VALUES (1, 10), (2, 20)");
    let _limit = with_ddl_error_count_limit(&tk, 2);

    let (arm, panic_hits, _panic) = arm_ddl_step_panic("injected non-revertible panic past limit");
    let job_id = Arc::new(AtomicI64::new(0));
    let armed_panics = Arc::new(AtomicI64::new(0));
    let saw_over_limit = Arc::new(AtomicBool::new(false));
    let _hook = {
        let (job_id, armed_panics, saw_over_limit, arm) =
            (Arc::clone(&job_id), Arc::clone(&armed_panics), Arc::clone(&saw_over_limit), Arc::clone(&arm));
        tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
            let job = job_arg(arg);
            if job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                return;
            }
            job_id.store(job.id, Ordering::SeqCst);
            if job.multi_schema_info.as_ref().is_some_and(|info| !info.read().revertible) {
                if job.error_count > 2 {
                    saw_over_limit.store(true, Ordering::SeqCst);
                }
                if armed_panics.fetch_add(1, Ordering::SeqCst) + 1 <= 3 {
                    arm.store(true, Ordering::SeqCst);
                }
            }
        })
    };

    let mut kit = tk.lock().unwrap();
    kit.must_exec("ALTER TABLE t4 DROP COLUMN c1, COMMENT = 'done'");
    assert_eq!(panic_hits.load(Ordering::SeqCst), 3);
    assert!(saw_over_limit.load(Ordering::SeqCst), "non-revertible job must stay retryable past error count limit");

    let durable = durable_table(&stack, &mut kit, "t4");
    assert_eq!(column_names(&durable), ["id"]);
    assert!(durable.indices.is_empty());
    assert_eq!(durable.comment, "done");

    let history = history_job(&mut kit, job_id.load(Ordering::SeqCst));
    assert_eq!(history.state, JobState::SYNCED);
    assert_eq!(history.error_count, 3);
    kit.must_exec("ADMIN CHECK TABLE t4");
}

/// Go `TestStepSavepointPanicAndErrEntryTooLarge`'s "panic resets
/// LastSchemaVersion and preserves error count on retry" and "panic
/// exceeding error count limit finalizes directly".
#[test]
fn test_step_savepoint_panic() {
    let (stack, _users) = cop_backed_stack();
    let tk = Arc::new(tidb_goruntime::sync::Mutex::new(testkit(&stack, 9404)));
    tk.lock().unwrap().must_exec("use test");

    // panic resets LastSchemaVersion and preserves error count on retry
    tk.lock().unwrap().must_exec("CREATE TABLE t (a INT)");
    {
        let _limit = with_ddl_error_count_limit(&tk, 2);
        let retry = Arc::new(tidb_goruntime::sync::Mutex::new(None::<(JobState, i64, i64)>));
        let job_id = Arc::new(AtomicI64::new(0));
        let _hook = {
            let (retry, job_id) = (Arc::clone(&retry), Arc::clone(&job_id));
            tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
                let job = job_arg(arg);
                if job.type_ != ActionType::ACTION_ADD_COLUMN {
                    return;
                }
                job_id.store(job.id, Ordering::SeqCst);
                let mut retry = retry.lock().unwrap();
                if job.error_count == 1 && retry.is_none() {
                    *retry = Some((job.state, job.last_schema_version, job.error_count));
                }
            })
        };
        let _panic = tidb_failpoint::enable_for_test(MOCK_PANIC, r#"1*panic("injected step panic")"#);
        let mut kit = tk.lock().unwrap();
        let error = kit.exec_to_err("ALTER TABLE t ADD COLUMN b INT").expect("the job is cancelled");
        assert!(error.to_string().contains("Cancelled DDL job"), "{error}");
        assert_eq!(*retry.lock().unwrap(), Some((JobState::CANCELLING, 0, 1)));
        let history = history_job(&mut kit, job_id.load(Ordering::SeqCst));
        assert_eq!(history.state, JobState::CANCELLED);
        assert!(history.error.is_some());
        assert_eq!(column_names(&durable_table(&stack, &mut kit, "t")), ["a"]);
        kit.must_exec("CREATE TABLE t_after (id INT)");
    }

    // panic exceeding error count limit finalizes directly
    tk.lock().unwrap().must_exec("CREATE TABLE t2 (a INT)");
    let _limit = with_ddl_error_count_limit(&tk, 0);
    let job_id = Arc::new(AtomicI64::new(0));
    let _hook = {
        let job_id = Arc::clone(&job_id);
        tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
            let job = job_arg(arg);
            if job.type_ == ActionType::ACTION_ADD_COLUMN {
                job_id.store(job.id, Ordering::SeqCst);
            }
        })
    };
    let _panic = tidb_failpoint::enable_for_test(MOCK_PANIC, r#"1*panic("injected fatal panic")"#);
    let mut kit = tk.lock().unwrap();
    let error = kit.exec_to_err("ALTER TABLE t2 ADD COLUMN b INT").expect("the job is cancelled");
    assert!(
        error.to_string().contains("panic in handling DDL logic and error count beyond the limitation 0, cancelled"),
        "{error}"
    );
    let history = history_job(&mut kit, job_id.load(Ordering::SeqCst));
    assert_eq!(history.state, JobState::CANCELLED);
}

/// Go `discardRevertibleSubJobFailure` with a panicked sub-job: a panic in a
/// revertible sub-job moving forward turns it cancelling, which rolls the
/// whole job back, while the step's writes are discarded.
#[test]
fn test_multi_schema_revertible_sub_job_panic_rolls_back() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9405);
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE t (id INT, c1 INT)");
    tk.must_exec("INSERT INTO t VALUES (1, 1), (2, 1)");

    let (arm, hits, _panic) = arm_ddl_step_panic("injected forward panic");
    let job_id = Arc::new(AtomicI64::new(0));
    let armed = Arc::new(AtomicBool::new(false));
    let _hook = {
        let (job_id, armed, arm) = (Arc::clone(&job_id), Arc::clone(&armed), Arc::clone(&arm));
        tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
            let job = job_arg(arg);
            if job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                return;
            }
            job_id.store(job.id, Ordering::SeqCst);
            let revertible = job.multi_schema_info.as_ref().is_some_and(|info| info.read().revertible);
            if revertible && !job.is_rollingback() && !armed.swap(true, Ordering::SeqCst) {
                arm.store(true, Ordering::SeqCst);
            }
        })
    };

    let error = tk.exec_to_err("ALTER TABLE t ADD COLUMN c2 INT, ADD INDEX idx(c1)").expect("the job rolls back");
    assert!(error.to_string().contains("Cancelled DDL job"), "{error}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let history = history_job(&mut tk, job_id.load(Ordering::SeqCst));
    assert_eq!(history.state, JobState::ROLLBACK_DONE);
    assert!(history.error.is_some());
    let durable = durable_table(&stack, &mut tk, "t");
    assert_eq!(column_names(&durable), ["id", "c1"]);
    assert!(durable.indices.is_empty());
    tk.must_exec("ADMIN CHECK TABLE t");
}

/// Go `TestAddPrimaryKeyNullRollbackPreservesSchemaVersion` (741a24acaf2):
/// a primary key over a column holding NULL converts the job to rollback
/// and keeps that step's metadata, so the schema version it published is
/// the one the job waits on, and NULL inserts work again afterwards.
#[test]
fn test_add_primary_key_null_rollback_preserves_schema_version() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9410);
    tk.must_exec("use test");
    tk.must_exec("create table t_pk_null_rb (a int)");
    tk.must_exec("insert into t_pk_null_rb values (1), (null)");
    let synced = Arc::new(tidb_goruntime::sync::Mutex::new(None::<(i64, i64, tidb_model::SchemaState)>));
    let _sync = {
        let synced = Arc::clone(&synced);
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", move |arg| {
            let (job, version) = arg.downcast_mut::<(Job, i64)>().expect("Go's (job, schemaVer)");
            if job.type_ == ActionType::ACTION_ADD_PRIMARY_KEY && job.is_rollingback() && *version > 0 {
                synced.lock().unwrap().get_or_insert((*version, job.last_schema_version, job.schema_state));
            }
        })
    };
    let error = tk.exec_to_err("alter table t_pk_null_rb add primary key (a)").expect("the NULL refuses the key");
    assert!(error.to_string().contains("Invalid use of NULL value"), "{error}");
    let (sync_version, job_version, schema_state) = synced.lock().unwrap().expect("the rollback step synced a version");
    assert!(sync_version > 0);
    assert_eq!(sync_version, job_version);
    // The conversion step itself keeps and publishes its rollback metadata
    // (Go `keepRollbackTransition`): the indexes back to delete-only.
    assert_eq!(schema_state, tidb_model::SchemaState::DELETE_ONLY);
    tk.must_exec("admin check table t_pk_null_rb");
    // PreventNullInsertFlag must be cleared so NULL inserts work again.
    tk.must_exec("insert into t_pk_null_rb values (null)");
}

/// Go `TestCheckConstraintMidRollbackErrorRetriesCleanly` (741a24acaf2): a
/// failed rollback-done step returns the job to rolling back, and the
/// retried step removes the constraint.
#[test]
fn test_check_constraint_mid_rollback_error_retries_cleanly() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9411);
    tk.must_exec("use test");
    tk.must_exec("set @@global.tidb_enable_check_constraint = 1");
    tk.must_exec("create table t_chk_rb (a int)");
    tk.must_exec("insert into t_chk_rb values (-1)");
    let injected = Arc::new(AtomicBool::new(false));
    let saw_restored_rollingback = Arc::new(AtomicBool::new(false));
    let _version = {
        let injected = Arc::clone(&injected);
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", move |arg| {
            let (job, error) = arg.downcast_mut::<(Job, Option<String>)>().expect("Go's (job, &err)");
            if job.type_ == ActionType::ACTION_ADD_CHECK_CONSTRAINT
                && job.is_rollback_done()
                && injected.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok()
            {
                *error = Some("mock mid-rollback update version failure".to_owned());
            }
        })
    };
    let _restored = {
        let (injected, saw) = (Arc::clone(&injected), Arc::clone(&saw_restored_rollingback));
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", move |arg| {
            let job = job_arg(arg);
            if job.type_ == ActionType::ACTION_ADD_CHECK_CONSTRAINT && injected.load(Ordering::SeqCst) && job.is_rollingback() {
                saw.store(true, Ordering::SeqCst);
            }
        })
    };
    let error = tk.exec_to_err("alter table t_chk_rb add constraint chk_pos check (a > 0)").expect("the row refuses the check");
    assert!(error.to_string().contains("mock mid-rollback update version failure"), "{error}");
    assert!(injected.load(Ordering::SeqCst));
    assert!(saw_restored_rollingback.load(Ordering::SeqCst));
    // The constraint must be fully removed by the retried rollback step.
    tk.must_exec("insert into t_chk_rb values (-2)");
    let show = tk.must_query("show create table t_chk_rb");
    assert!(!format!("{show:?}").contains("chk_pos"), "{show:?}");
    tk.must_exec("set @@global.tidb_enable_check_constraint = 0");
}

/// Go `TestRollbackPanicRecovery`'s `rollbackPanicHarness`.
#[derive(Default)]
struct RollbackPanics {
    in_rollback: bool,
    job_id: i64,
    cancelled: bool,
    panic_times: Vec<std::time::Instant>,
    retried_after_panic: bool,
    update_fails: usize,
}

/// Go `setupRollbackPanic`: cancels the first job of `action` at write-only
/// and panics in its rollback steps, `max_panics` times (0: every time).
/// The hooks end with the returned guard.
fn setup_rollback_panic(
    action: ActionType,
    retry_wait: std::time::Duration,
    max_panics: usize,
    message: &'static str,
) -> (Arc<tidb_goruntime::sync::Mutex<RollbackPanics>>, impl Sized) {
    struct RetryWait(std::time::Duration);
    impl Drop for RetryWait {
        fn drop(&mut self) {
            tidb_ddl::worker::set_wait_time_when_error_occurred(self.0);
        }
    }
    let wait = RetryWait(tidb_ddl::worker::get_wait_time_when_error_occurred());
    tidb_ddl::worker::set_wait_time_when_error_occurred(retry_wait);
    let state = Arc::new(tidb_goruntime::sync::Mutex::new(RollbackPanics::default()));
    let before = {
        let state = Arc::clone(&state);
        tidb_failpoint::enable_call_for_test(BEFORE_STEP, move |arg| {
            let job = job_arg(arg);
            let mut state = state.lock().unwrap();
            state.in_rollback = job.type_ == action && job.is_rollingback();
            if job.type_ == action {
                state.job_id = job.id;
                state.retried_after_panic |= !state.panic_times.is_empty() && state.in_rollback;
            }
        })
    };
    let after = {
        let state = Arc::clone(&state);
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", move |arg| {
            let job = arg.downcast_mut::<Job>().expect("a job");
            let mut state = state.lock().unwrap();
            if job.type_ == action
                && !state.cancelled
                && job.state == JobState::RUNNING
                && job.schema_state == tidb_model::SchemaState::WRITE_ONLY
            {
                state.cancelled = true;
                job.state = JobState::CANCELLING;
            }
        })
    };
    let panics = {
        let state = Arc::clone(&state);
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", move |_| {
            let mut state = state.lock().unwrap();
            let should_panic = state.in_rollback && (max_panics == 0 || state.panic_times.len() < max_panics);
            if should_panic {
                state.panic_times.push(std::time::Instant::now());
            }
            drop(state);
            assert!(!should_panic, "{message}");
        })
    };
    (state, (wait, before, after, panics))
}

/// Go `TestRollbackPanicRecovery`'s "transient panic during ADD INDEX
/// rollback completes cleanup and allows same-name ADD INDEX".
#[test]
fn test_rollback_panic_recovery_of_add_index() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9411);
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE rollback_probe(a INT, b INT)");
    tk.must_exec("INSERT INTO rollback_probe VALUES (1, 10), (2, 20)");
    let (state, _hooks) = setup_rollback_panic(
        ActionType::ACTION_ADD_INDEX,
        std::time::Duration::from_millis(10),
        1,
        "one transient panic during ADD INDEX rollback",
    );
    assert!(tk.exec_to_err("ALTER TABLE rollback_probe ADD INDEX idx(a)").is_some());
    let job_id = {
        let state = state.lock().unwrap();
        assert_eq!(state.panic_times.len(), 1);
        assert!(state.retried_after_panic);
        state.job_id
    };
    let history = history_job(&mut tk, job_id);
    assert_eq!((history.state, history.schema_state), (JobState::ROLLBACK_DONE, tidb_model::SchemaState::NONE));
    assert!(durable_table(&stack, &mut tk, "rollback_probe").indices.is_empty());

    // Ordinary DML and same-name ADD INDEX must succeed without a manual
    // DROP INDEX.
    tk.must_exec("INSERT INTO rollback_probe VALUES (3, 30)");
    tk.must_exec("UPDATE rollback_probe SET b = 11 WHERE a = 1");
    tk.must_exec("DELETE FROM rollback_probe WHERE a = 2");
    tk.must_query("SELECT a, b FROM rollback_probe ORDER BY a").check(["1 11", "3 30"]);
    tk.must_exec("ALTER TABLE rollback_probe ADD INDEX idx(b)");
    let table = durable_table(&stack, &mut tk, "rollback_probe");
    assert_eq!(table.indices.len(), 1);
    let index = table.indices.handles()[0].as_ref().unwrap().read().clone();
    assert_eq!(index.state, tidb_model::SchemaState::PUBLIC);
    assert_eq!(index.columns.handles()[0].as_ref().unwrap().read().name.original(), "b");
    tk.must_exec("ADMIN CHECK TABLE rollback_probe");
}

/// Go `TestRollbackPanicRecovery`'s "transient panic during ADD PRIMARY KEY
/// rollback clears residual PRIMARY and PreventNullInsertFlag".
#[test]
fn test_rollback_panic_recovery_of_add_primary_key() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 9412);
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE pk_rollback_probe(id INT, k VARCHAR(36) DEFAULT NULL)");
    tk.must_exec("INSERT INTO pk_rollback_probe VALUES (1, 'k1'), (2, 'k2')");
    let (state, _hooks) = setup_rollback_panic(
        ActionType::ACTION_ADD_PRIMARY_KEY,
        std::time::Duration::from_millis(10),
        1,
        "one transient panic during ADD PRIMARY KEY rollback",
    );
    assert!(tk.exec_to_err("ALTER TABLE pk_rollback_probe ADD PRIMARY KEY (k) NONCLUSTERED").is_some());
    let job_id = {
        let state = state.lock().unwrap();
        assert_eq!(state.panic_times.len(), 1);
        state.job_id
    };
    let history = history_job(&mut tk, job_id);
    assert_eq!((history.state, history.schema_state), (JobState::ROLLBACK_DONE, tidb_model::SchemaState::NONE));
    let table = durable_table(&stack, &mut tk, "pk_rollback_probe");
    assert!(table.indices.is_empty());
    assert_eq!(table.columns.handles()[1].as_ref().unwrap().read().get_flag(), 0);

    // Re-adding PRIMARY KEY (k) NONCLUSTERED must succeed without 1068.
    tk.must_exec("ALTER TABLE pk_rollback_probe ADD PRIMARY KEY (k) NONCLUSTERED");
    tk.must_exec("ADMIN CHECK TABLE pk_rollback_probe");
}

/// Go `TestRollbackPanicRecovery`'s "repeated rollback panics sleep between
/// retries and terminate at error limit".
#[test]
fn test_repeated_rollback_panics_end_at_the_error_limit() {
    let retry_wait = std::time::Duration::from_millis(60);
    let (stack, _users) = cop_backed_stack();
    let tk = Arc::new(tidb_goruntime::sync::Mutex::new(testkit(&stack, 9413)));
    tk.lock().unwrap().must_exec("use test");
    let _limit = with_ddl_error_count_limit(&tk, 3);
    let (state, _hooks) = setup_rollback_panic(
        ActionType::ACTION_ADD_INDEX,
        retry_wait,
        0,
        "persistent panic during ADD INDEX rollback",
    );
    let mut kit = tk.lock().unwrap();
    kit.must_exec("CREATE TABLE rollback_limit_probe(a INT)");
    kit.must_exec("INSERT INTO rollback_limit_probe VALUES (1), (2)");
    let error = kit.exec_to_err("ALTER TABLE rollback_limit_probe ADD INDEX idx(a)").expect("cancelled").to_string();
    assert!(
        error.contains("panic in handling DDL logic and error count beyond the limitation 3, cancelled"),
        "{error}"
    );
    // The change from cancel to rollback counts one error; two retries wait,
    // and the third panic ends the job.
    let (job_id, times) = {
        let state = state.lock().unwrap();
        (state.job_id, state.panic_times.clone())
    };
    assert_eq!(times.len(), 3);
    assert!(times.windows(2).all(|pair| pair[1] - pair[0] >= retry_wait), "{times:?}");
    let history = history_job(&mut kit, job_id);
    assert_eq!((history.state, history.error_count), (JobState::CANCELLED, 4));
}

/// Go `TestRollbackPanicRecovery`'s "rollback panic followed by updateDDLJob
/// error still paces retries".
#[test]
fn test_rollback_panic_with_a_failed_job_update_paces_retries() {
    let retry_wait = std::time::Duration::from_millis(60);
    let (stack, _users) = cop_backed_stack();
    let tk = Arc::new(tidb_goruntime::sync::Mutex::new(testkit(&stack, 9414)));
    tk.lock().unwrap().must_exec("use test");
    let _limit = with_ddl_error_count_limit(&tk, 5);
    let (state, _hooks) = setup_rollback_panic(
        ActionType::ACTION_ADD_INDEX,
        retry_wait,
        3,
        "rollback panic with failed job update",
    );
    let _update = {
        let state = Arc::clone(&state);
        let hook: Arc<tidb_ddl::cluster_ddl::AfterUpdateJobToTable> = Arc::new(move |job, error| {
            let mut state = state.lock().unwrap();
            if job.id == state.job_id
                && job.is_rollingback()
                && !state.panic_times.is_empty()
                && state.update_fails < 2
                && error.is_none()
            {
                state.update_fails += 1;
                *error = Some(tidb_ddl_build::plan_error::DdlPlanError::Encode(format!(
                    "injected updateDDLJob failure #{}",
                    state.update_fails
                )));
            }
        });
        tidb_failpoint::enable_call_ref_for_test("github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", hook)
    };
    let mut kit = tk.lock().unwrap();
    kit.must_exec("CREATE TABLE rollback_update_err_probe(a INT)");
    kit.must_exec("INSERT INTO rollback_update_err_probe VALUES (1), (2)");
    assert!(kit.exec_to_err("ALTER TABLE rollback_update_err_probe ADD INDEX idx(a)").is_some());
    let (job_id, times, update_fails) = {
        let state = state.lock().unwrap();
        (state.job_id, state.panic_times.clone(), state.update_fails)
    };
    assert_eq!((update_fails, times.len()), (2, 3));
    // Each failed update after a panic waits too.
    assert!(times.windows(2).all(|pair| pair[1] - pair[0] >= retry_wait), "{times:?}");
    assert_eq!(history_job(&mut kit, job_id).state, JobState::ROLLBACK_DONE);
    assert!(durable_table(&stack, &mut kit, "rollback_update_err_probe").indices.is_empty());
}

/// A sub-job's error counts against `tidb_ddl_error_count_limit` as its own
/// job's does: above the limit the sub-job cancels itself, and the statement
/// answers the error it met. The steps are recorded from Go.
#[test]
fn a_sub_job_error_counts_against_the_error_count_limit() {
    const ERROR: &str = "occur an error before decode args";
    const ROLLBACK: &str = "DDL job rollback, error msg: occur an error before decode args";
    let (stack, _users) = cop_backed_stack();
    let tk = Arc::new(tidb_goruntime::sync::Mutex::new(testkit(&stack, 9404)));
    tk.lock().unwrap().must_exec("use test");
    let steps = Arc::new(std::sync::Mutex::new(Vec::new()));
    let trace = |at: &'static str| {
        let steps = Arc::clone(&steps);
        move |arg: &mut dyn std::any::Any| {
            let job = job_arg(arg);
            if job.type_ == ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                let subs: Vec<String> = sub_states(job).iter().map(ToString::to_string).collect();
                let error = job.error.as_ref().map(|error| error.read().message().to_owned()).unwrap_or_default();
                steps.lock().unwrap().push(format!("{at} {} {} [{}] {error}", job.state, job.error_count, subs.join(" ")));
            }
        }
    };
    let _before = tidb_failpoint::enable_call_for_test(BEFORE_STEP, trace("before"));
    let _finish = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterFinishDDLJob", trace("finish"));
    let _error = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/errorBeforeDecodeArgs", "return(true)");
    let cases = [
        (0, ERROR, vec![
            "before queueing 0 [queueing queueing] ".to_owned(),
            format!("before rollingback 1 [cancelled cancelled] {ERROR}"),
            format!("finish rollback done 1 [cancelled cancelled] {ERROR}"),
        ]),
        (1, ROLLBACK, vec![
            "before queueing 0 [queueing queueing] ".to_owned(),
            format!("before running 1 [queueing queueing] {ERROR}"),
            format!("before cancelling 2 [queueing queueing] {ERROR}"),
            format!("before rollingback 3 [cancelled cancelled] {ROLLBACK}"),
            format!("finish rollback done 3 [cancelled cancelled] {ROLLBACK}"),
        ]),
    ];
    for (limit, answer, want) in cases {
        tk.lock().unwrap().must_exec(&format!("create table s{limit} (id int, c1 int)"));
        let _limit = with_ddl_error_count_limit(&tk, limit);
        steps.lock().unwrap().clear();
        let error = tk
            .lock()
            .unwrap()
            .exec_to_err(&format!("alter table s{limit} add column c2 int, add column c3 int"))
            .expect("the statement fails");
        assert_eq!(*steps.lock().unwrap(), want, "limit {limit}");
        assert!(error.to_string().ends_with(answer), "limit {limit}: {error}");
        assert_eq!(error.to_string().contains("rollback"), answer == ROLLBACK, "limit {limit}: {error}");
    }
}
