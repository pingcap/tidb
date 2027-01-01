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

//! Go master `pkg/ddl/storage_class_transition_history_test.go`,
//! `storage_class_transition_poll_test.go`, and the transition tests of
//! `storage_class_test.go` and `storage_class_admission_test.go`.

use super::job_worker_tests::durable_table;
use super::storage_class_interval::{enable_storage_class, new_tk, set_enable_storage_class};
use super::*;
use crate::testkit::TestKit;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use tidb_ddl::storage_class_transition::StorageClassTransitionManager;
use tidb_domain_infosync::tiflash_manager::{set_mock_tiflash, MockStatusServer, MockTiFlash};
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_goruntime::sync::Mutex;
use tidb_infoschema::mock_info_schema_with_schema_ver;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_model::engine_attribute::STORAGE_CLASS_TIER_IA;
use tidb_model::{GoShared, Job, JobState, PartitionDefinition, PartitionInfo, SchemaState, TableInfo};

const INSERT_ERROR: &str = "github.com/pingcap/tidb/pkg/ddl/mockInsertStorageClassTransitionError";
const BEFORE_RUN_ONE_JOB_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";

/// Go `mockStorageClassTransitionStores`.
fn mock_storage_class_transition_stores(
    handler: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
) -> MockStatusServer {
    let server = MockStatusServer::new(handler).unwrap();
    set_mock_tiflash(Arc::new(MockTiFlash::with_tikv_store(&server.addr())));
    server
}

/// The status of the one store, or a failed request while `fail` is set.
fn status_or_failure(fail: &Arc<AtomicBool>, body: &'static str) -> impl Fn(&str) -> (u16, String) + Send + Sync + 'static {
    let fail = Arc::clone(fail);
    move |_| {
        if fail.load(Ordering::SeqCst) {
            (503, "status unavailable".to_owned())
        } else {
            (200, body.to_owned())
        }
    }
}

/// Go `ddlsess.NewSession(tk.Session())`: a session of the DDL package, on
/// loan from its pool.
fn ddl_session(stack: &UnistoreClusterStack) -> tidb_ddl_session::PooledSession {
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::default();
    pool.bind(&stack.factory);
    tidb_ddl_build::session_pool::pooled_session(&pool).unwrap()
}

fn ddl_of(tk: &mut TestKit) -> Arc<dyn tidb_ddl::Ddl> {
    Arc::clone(&tk.session().domain_services().unwrap().ddl)
}

/// Go `PollStorageClassTransitionsForTest`.
fn poll(manager: &StorageClassTransitionManager, se: &tidb_ddl_session::DdlSession) {
    manager.poll(&tidb_gocontext::Context::background(), se, false).1.unwrap();
}

fn insert(info_cache: &InfoCache, tables: &[&TableInfo], schema_version: i64) {
    info_cache.upsert(mock_info_schema_with_schema_ver(tables, schema_version));
}

fn partition(id: i64, name: &str) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: tidb_ast::CiString::new(name),
        storage_class_tier: STORAGE_CLASS_TIER_IA.to_owned(),
        ..Default::default()
    }
}

fn table_of(id: i64, name: &str, partition: PartitionInfo) -> TableInfo {
    TableInfo {
        id,
        name: tidb_ast::CiString::new(name),
        storage_class_tier: STORAGE_CLASS_TIER_IA.to_owned(),
        partition: Some(GoShared::new(partition)),
        ..Default::default()
    }
}

fn partitions(definitions: Vec<PartitionDefinition>) -> PartitionInfo {
    PartitionInfo { definitions: GoSharedSlice::from_vec(definitions), ..Default::default() }
}

/// A test's own table 500 with partition `p0` of `id`.
fn table_500(id: i64) -> TableInfo {
    table_of(500, "t", partitions(vec![partition(id, "p0")]))
}

/// Go `newStorageClassTransitionPollTest`.
struct PollTest {
    tk: TestKit,
    manager: Arc<StorageClassTransitionManager>,
    info_cache: Arc<InfoCache>,
    stack: UnistoreClusterStack,
    _server: MockStatusServer,
}

fn new_storage_class_transition_poll_test(
    connection_id: u64,
    table: TableInfo,
    handler: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
) -> PollTest {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, connection_id);
    tk.must_exec(tidb_metadef::system_tables_def::CREATE_TI_DBSTORAGE_CLASS_TRANSITION_HISTORY_TABLE);
    // Only explicit polls may reconcile the synthetic table below.
    ddl_of(&mut tk).stop();
    tk.must_exec(
        r#"INSERT INTO mysql.tidb_storage_class_transition_history
        (table_schema, table_name, table_id, direction, state, schema_version,
         start_ts, start_time, physical_targets)
        VALUES ('test', 't', 500, 'TO_IA', 'RUNNING', 1, 100,
         '2020-01-01 00:00:00', '[{"physical_id":501,"partition_id":501,"partition_name":"p0"}]')"#,
    );
    let info_cache = Arc::new(InfoCache::new(mock_info_schema_with_schema_ver(&[&table], 2)));
    PollTest {
        tk,
        manager: Arc::new(StorageClassTransitionManager::new(Some(Arc::clone(&info_cache)))),
        info_cache,
        stack,
        _server: mock_storage_class_transition_stores(handler),
    }
}

/// Go `TestStorageClassTransitionSupersedePreservesLastObservation`.
#[test]
fn test_storage_class_transition_supersede_preserves_last_observation() {
    struct Case {
        name: &'static str,
        initial: Option<(&'static str, (u64, u64))>,
        response: &'static str,
        counters: Option<(u64, u64)>,
        new_owner: bool,
        replace_target: bool,
    }
    let partial = r#"{"ready":3,"total":4}"#;
    let case = |name, response, counters| Case {
        name,
        initial: None,
        response,
        counters,
        new_owner: false,
        replace_target: false,
    };
    let text = |counters: Option<(u64, u64)>| {
        counters.map_or("<nil> <nil>".to_owned(), |(total, completed)| format!("{total} {completed}"))
    };
    for (index, tc) in [
        Case { initial: Some((r#"{"ready":1,"total":4}"#, (4, 1))), ..case("partial progress", partial, Some((4, 3))) },
        case("never observed", "", None),
        case("observed zero replicas", r#"{"ready":0,"total":0}"#, Some((0, 0))),
        Case { new_owner: true, ..case("new owner without cache", partial, Some((4, 3))) },
        Case { replace_target: true, ..case("topology replacement", partial, Some((4, 3))) },
    ]
    .into_iter()
    .enumerate()
    {
        let response = Arc::new(Mutex::new(tc.response));
        let answer = Arc::clone(&response);
        let mut test = new_storage_class_transition_poll_test(3200 + index as u64, table_500(501), move |_| {
            match *answer.lock().unwrap() {
                "" => (503, "status unavailable".to_owned()),
                body => (200, body.to_owned()),
            }
        });
        let se = ddl_session(&test.stack);
        let mut poll_and_check = |counters: Option<(u64, u64)>| {
            poll(&test.manager, &se.session());
            test.tk
                .must_query("SELECT state, total_replicas, completed_replicas, finish_time, duration FROM mysql.tidb_storage_class_transition_history")
                .check(["RUNNING <nil> <nil> <nil> <nil>"]);
            let statuses = test.manager.storage_class_transition_statuses();
            let [status] = statuses.as_slice() else { panic!("{}: {statuses:?}", tc.name) };
            let observed = status.status_valid.then_some((status.total_replicas, status.completed_replicas));
            assert_eq!(observed, counters, "{}", tc.name);
        };
        if let Some((initial, counters)) = tc.initial {
            *response.lock().unwrap() = initial;
            poll_and_check(Some(counters));
            *response.lock().unwrap() = tc.response;
        }
        // Repeated polls only update the cache. Failed requests retain the
        // last successful observation without writing RUNNING history.
        poll_and_check(tc.counters);
        poll_and_check(tc.counters);
        *response.lock().unwrap() = "";
        poll_and_check(tc.counters);

        let replacement = table_500(502);
        insert(&test.info_cache, &[&replacement][..usize::from(tc.replace_target)], 3);
        // Owner failover discards observations that have not reached a
        // terminal history row. Unknown counts must remain NULL.
        let (owner, counters) = if tc.new_owner {
            (Arc::new(StorageClassTransitionManager::new(Some(Arc::clone(&test.info_cache)))), None)
        } else {
            (Arc::clone(&test.manager), tc.counters)
        };
        poll(&owner, &se.session());
        test.tk
            .must_query("SELECT state, total_replicas, completed_replicas, finish_time IS NOT NULL, duration IS NOT NULL FROM mysql.tidb_storage_class_transition_history WHERE start_ts = 100")
            .check([format!("SUPERSEDED {} 1 1", text(counters))]);
        assert_eq!(owner.storage_class_transition_statuses(), [], "{}", tc.name);
        if tc.replace_target {
            test.tk
                .must_query("SELECT total_replicas, completed_replicas, physical_targets FROM mysql.tidb_storage_class_transition_history WHERE state = 'RUNNING'")
                .check([r#"<nil> <nil> [{"physical_id":502,"partition_id":502,"partition_name":"p0"}]"#]);
        }
    }
}

/// Go `TestStorageClassTransitionPollDoesNotOverwriteTerminalHistory`.
#[test]
fn test_storage_class_transition_poll_does_not_overwrite_terminal_history() {
    for (connection_id, state, completed_replicas) in [(3210, "SUPERSEDED", 3), (3212, "COMPLETED", 4)] {
        let block = Arc::new(AtomicBool::new(false));
        let (entered_tx, entered) = tidb_goruntime::chan::unbounded();
        let (release, release_rx) = tidb_goruntime::chan::unbounded::<()>();
        let blocked = Arc::clone(&block);
        let mut test = new_storage_class_transition_poll_test(connection_id, table_500(501), move |_| {
            if blocked.load(Ordering::SeqCst) {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
                return (200, r#"{"ready":4,"total":4}"#.to_owned());
            }
            (200, r#"{"ready":3,"total":4}"#.to_owned())
        });
        let se = ddl_session(&test.stack);
        poll(&test.manager, &se.session());
        test.tk
            .must_query("SELECT total_replicas, completed_replicas FROM mysql.tidb_storage_class_transition_history")
            .check(["<nil> <nil>"]);

        let mut writer = testkit(&test.stack, connection_id + 1);
        block.store(true, Ordering::SeqCst);
        std::thread::scope(|scope| {
            let polling = scope.spawn(|| poll(&test.manager, &se.session()));
            entered.recv_timeout(Duration::from_secs(30)).expect("poll requests a storage class observation");
            writer.must_exec(&format!(
                "UPDATE mysql.tidb_storage_class_transition_history
                SET state = '{state}', total_replicas = 4, completed_replicas = {completed_replicas},
                finish_time = '2020-01-01 00:00:01', duration = 1
                WHERE table_id = 500 AND start_ts = 100"
            ));
            // A new operation for the same table and direction must also be
            // protected from the old operation's in-flight observation.
            writer.must_exec(
                r#"INSERT INTO mysql.tidb_storage_class_transition_history
                (table_schema, table_name, table_id, direction, state, schema_version,
                 start_ts, start_time, physical_targets)
                VALUES ('test', 't', 500, 'TO_IA', 'RUNNING', 3, 200,
                 '2020-01-01 00:00:01', '[{"physical_id":501,"partition_id":501,"partition_name":"p0"}]')"#,
            );
            drop(release);
            polling.join().unwrap();
        });
        test.tk
            .must_query("SELECT start_ts, state, total_replicas, completed_replicas, duration FROM mysql.tidb_storage_class_transition_history ORDER BY start_ts")
            .check([format!("100 {state} 4 {completed_replicas} 1"), "200 RUNNING <nil> <nil> <nil>".to_owned()]);
        // Superseding the new operation must not reuse the old operation's
        // cached observation even though table, direction and targets match.
        insert(&test.info_cache, &[], 3);
        poll(&test.manager, &se.session());
        test.tk
            .must_query("SELECT state, total_replicas, completed_replicas FROM mysql.tidb_storage_class_transition_history WHERE start_ts = 200")
            .check(["SUPERSEDED <nil> <nil>"]);
    }
}

/// Go `TestStorageClassTransitionPollWaitsForTopology`.
#[test]
fn test_storage_class_transition_poll_waits_for_topology() {
    for (connection_id, reconciliation_fails) in [(3220, false), (3221, true)] {
        let reorganized = || partitions(vec![partition(502, "p1")]);
        let mut partition_info = reorganized();
        if !reconciliation_fails {
            // REORGANIZE has switched the public definitions, but retains the
            // old physical range for double writes until the final DDL steps.
            partition_info.ddl_state = SchemaState::DELETE_REORGANIZATION;
            partition_info.adding_definitions = GoSharedSlice::from_vec(vec![partition(502, "p1")]);
            partition_info.dropping_definitions = GoSharedSlice::from_vec(vec![partition(501, "p0")]);
        }
        let old_requests = Arc::new(AtomicUsize::new(0));
        let new_requests = Arc::new(AtomicUsize::new(0));
        let new_target_ready = Arc::new(AtomicBool::new(false));
        let (old, new, ready) = (Arc::clone(&old_requests), Arc::clone(&new_requests), Arc::clone(&new_target_ready));
        let mut test = new_storage_class_transition_poll_test(connection_id, table_of(500, "t", partition_info), move |target| {
            let ready = if target.contains("table_id=501&") {
                old.fetch_add(1, Ordering::SeqCst);
                true
            } else if target.contains("table_id=502&") {
                new.fetch_add(1, Ordering::SeqCst);
                ready.load(Ordering::SeqCst)
            } else {
                return (400, "unexpected physical target".to_owned());
            };
            (200, format!(r#"{{"ready":{},"total":1}}"#, i32::from(ready)))
        });
        // Go's test seeds the transition of partition p0, not of the table.
        test.tk.must_exec("UPDATE mysql.tidb_storage_class_transition_history SET partition_name = 'p0', partition_id = 501");
        let requests = || (old_requests.load(Ordering::SeqCst), new_requests.load(Ordering::SeqCst));
        let failure = reconciliation_fails.then(|| tidb_failpoint::enable_for_test(INSERT_ERROR, "return(true)"));
        let se = ddl_session(&test.stack);
        let mut poll_and_check = |expected: &[&str]| {
            poll(&test.manager, &se.session());
            test.tk
                .must_query("SELECT partition_id, state FROM mysql.tidb_storage_class_transition_history ORDER BY partition_id")
                .check(expected.iter().copied());
        };
        poll_and_check(&["501 RUNNING"]);
        assert_eq!(requests(), (0, 0), "an obsolete physical target must not determine completion");

        drop(failure);
        if !reconciliation_fails {
            insert(&test.info_cache, &[&table_of(500, "t", reorganized())], 3);
        }
        poll_and_check(&["501 SUPERSEDED", "502 RUNNING"]);
        poll_and_check(&["501 SUPERSEDED", "502 RUNNING"]);
        assert_eq!(requests(), (0, 1));

        new_target_ready.store(true, Ordering::SeqCst);
        poll_and_check(&["501 SUPERSEDED", "502 COMPLETED"]);
        assert_eq!(requests(), (0, 2));
    }
}

fn history(tk: &mut TestKit, columns: &str, table: &str) -> crate::testkit::TkResult {
    tk.must_query(&format!(
        "SELECT {columns} FROM mysql.tidb_storage_class_transition_history WHERE table_name = '{table}' ORDER BY start_ts"
    ))
}

/// Go `TestStorageClassTransitionHistoryInsertionRetry`.
#[test]
fn test_storage_class_transition_history_insertion_retry() {
    if !tidb_config_kerneltype::is_next_gen() {
        return; // storage class transition history is NextGen-only
    }
    let _config = enable_storage_class();
    for (connection_id, sql, multi_schema) in [
        (3230, "ALTER TABLE t STORAGE_CLASS STANDARD", false),
        (3232, "ALTER TABLE t ADD COLUMN c INT, STORAGE_CLASS STANDARD", true),
    ] {
        let (stack, _users) = cop_backed_stack();
        let stack = Arc::new(stack);
        let mut tk = new_tk(&stack, connection_id);
        tk.must_exec("CREATE TABLE t (id INT PRIMARY KEY)");
        tk.must_exec("ALTER TABLE t STORAGE_CLASS IA");

        let fail_observation = Arc::new(AtomicBool::new(false));
        let _server =
            mock_storage_class_transition_stores(status_or_failure(&fail_observation, r#"{"ready":3,"total":4}"#));
        poll(ddl_of(&mut tk).storage_class_transition_manager(), &ddl_session(&stack).session());
        fail_observation.store(true, Ordering::SeqCst);

        // Read durable metadata and history before the failed step is retried.
        let check_tk = Mutex::new(testkit(&stack, connection_id + 1));
        check_tk.lock().unwrap().must_exec("use test");
        struct Retry {
            job_state: JobState,
            last_schema_version: i64,
            sub_states: Vec<JobState>,
            table: TableInfo,
            history: Vec<Vec<String>>,
        }
        let retry: Arc<Mutex<Option<Retry>>> = Arc::default();
        let _step = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, {
            let (retry, stack) = (Arc::clone(&retry), Arc::clone(&stack));
            move |job| {
                let job = job.downcast_ref::<Job>().unwrap();
                let mut retry = retry.lock().unwrap();
                if job.query != sql || job.error_count != 1 || retry.is_some() {
                    return;
                }
                let mut check_tk = check_tk.lock().unwrap();
                *retry = Some(Retry {
                    job_state: job.state,
                    last_schema_version: job.last_schema_version,
                    sub_states: job.multi_schema_info.as_ref().map_or_else(Vec::new, |info| {
                        info.read().sub_jobs.iter_deref().map(|sub| sub.read().state).collect()
                    }),
                    table: durable_table(&stack, &mut check_tk, "t"),
                    history: history(&mut check_tk, "direction, state, total_replicas, completed_replicas", "t").rows().to_vec(),
                });
            }
        });
        // Fail after superseding the old operation, then let the DDL retry.
        let _failure = tidb_failpoint::enable_for_test(INSERT_ERROR, "1*return(true)");
        tk.must_exec(sql);
        let retry = retry.lock().unwrap().take().expect("the failed step is retried");
        assert_eq!(retry.job_state, JobState::RUNNING);
        assert_eq!(retry.table.storage_class_tier, STORAGE_CLASS_TIER_IA);
        assert_eq!(retry.last_schema_version, 0);
        assert_eq!(retry.history, [["TO_IA", "RUNNING", "<nil>", "<nil>"]]);
        if multi_schema {
            let states = retry.sub_states;
            assert_eq!(states.len(), 2);
            assert!(states.iter().all(|state| *state != JobState::DONE), "{states:?}");
            let column = retry.table.columns.iter_deref().find(|column| column.read().name.lowercase() == "c").expect("column c");
            assert_eq!(column.read().state, SchemaState::WRITE_REORGANIZATION);
        }
        history(&mut tk, "direction, state, total_replicas, completed_replicas", "t")
            .check(["TO_IA SUPERSEDED 4 3", "TO_STANDARD RUNNING <nil> <nil>"]);
        tk.must_exec("ADMIN CHECK TABLE t");
    }
}

/// Go `TestStorageClassTransitionHistorySecondInsertionRetry`.
#[test]
fn test_storage_class_transition_history_second_insertion_retry() {
    if !tidb_config_kerneltype::is_next_gen() {
        return; // storage class transition history is NextGen-only
    }
    let _config = enable_storage_class();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3240);
    tk.must_exec(
        "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE (id)
        (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE)",
    );
    tk.must_exec("ALTER TABLE t STORAGE_CLASS IA");

    // Splitting the old operation produces one new row for each direction.
    // Fail the second INSERT after the first INSERT and supersession succeeded.
    let sql = r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class":[{"tier":"STANDARD","names_in":["p0"]},{"tier":"IA","names_in":["p1"]}]}'"#;
    let check_tk = Mutex::new(testkit(&stack, 3241));
    let retry_history: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
    let seen = Arc::clone(&retry_history);
    let _step = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, move |job| {
        let job = job.downcast_ref::<Job>().unwrap();
        if job.query == sql && job.error_count == 1 {
            *seen.lock().unwrap() = history(&mut check_tk.lock().unwrap(), "direction, state", "t").rows().to_vec();
        }
    });
    let _failure = tidb_failpoint::enable_for_test(INSERT_ERROR, "1*off->1*return(true)");
    tk.must_exec(sql);
    assert_eq!(*retry_history.lock().unwrap(), [["TO_IA", "RUNNING"]]);
    tk.must_query("SELECT direction, state, COUNT(*) FROM mysql.tidb_storage_class_transition_history WHERE table_name = 't' GROUP BY direction, state ORDER BY direction, state")
        .check(["TO_IA RUNNING 1", "TO_IA SUPERSEDED 1", "TO_STANDARD RUNNING 1"]);
}

/// Go `TestStorageClassTransitionHistoryInsertionCancellation`.
#[test]
fn test_storage_class_transition_history_insertion_cancellation() {
    if !tidb_config_kerneltype::is_next_gen() {
        return; // storage class transition history is NextGen-only
    }
    let _config = enable_storage_class();
    for (connection_id, sql) in [
        (3250, "ALTER TABLE t STORAGE_CLASS STANDARD"),
        (3251, "ALTER TABLE t ADD COLUMN c INT, STORAGE_CLASS STANDARD"),
    ] {
        let (stack, _users) = cop_backed_stack();
        let mut tk = new_tk(&stack, connection_id);
        tk.must_exec("CREATE TABLE t (id INT PRIMARY KEY)");
        tk.must_exec("ALTER TABLE t STORAGE_CLASS IA");
        let limit = tk.must_query("SELECT @@global.tidb_ddl_error_count_limit").rows()[0][0].clone();
        tk.must_exec("SET GLOBAL tidb_ddl_error_count_limit = 2");

        // Repeated failures must preserve error accounting and reach
        // cancellation.
        let cancelling_error_count = Arc::new(AtomicI64::new(0));
        let seen = Arc::clone(&cancelling_error_count);
        let step = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, move |job| {
            let job = job.downcast_ref::<Job>().unwrap();
            if job.query == sql && job.state == JobState::CANCELLING {
                seen.store(job.error_count, Ordering::SeqCst);
            }
        });
        let failure = tidb_failpoint::enable_for_test(INSERT_ERROR, "return(true)");
        tk.must_contain_err_msg(sql, "injected storage class transition history insertion failure");
        drop((step, failure));
        assert_eq!(cancelling_error_count.load(Ordering::SeqCst), 3);
        history(&mut tk, "direction, state", "t").check(["TO_IA RUNNING"]);
        let table = durable_table(&stack, &mut tk, "t");
        assert_eq!(table.storage_class_tier, STORAGE_CLASS_TIER_IA);
        assert_eq!(table.columns.len(), 1);
        tk.must_exec("INSERT INTO t VALUES (1)");
        tk.must_query("SELECT * FROM t").check(["1"]);
        tk.must_exec(&format!("SET GLOBAL tidb_ddl_error_count_limit = {limit}"));
    }
}

/// Go `TestStorageClassTransitionUsesSystemTableState`.
#[test]
fn test_storage_class_transition_uses_system_table_state() {
    let _config = enable_storage_class();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3260);
    tk.must_exec("CREATE TABLE t (id INT PRIMARY KEY)");
    tk.must_exec("ALTER TABLE t STORAGE_CLASS IA");
    if !tidb_config_kerneltype::is_next_gen() {
        tk.must_query("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'mysql' AND table_name = 'tidb_storage_class_transition_history'")
            .check(["0"]);
        return;
    }
    const HISTORY: &str = "mysql.tidb_storage_class_transition_history";
    tk.must_query(&format!("SELECT direction, state, total_replicas, completed_replicas, finish_time, duration, schema_version > 0 FROM {HISTORY}"))
        .check(["TO_IA RUNNING <nil> <nil> <nil> <nil> 1"]);
    tk.must_query(&format!("SHOW COLUMNS FROM {HISTORY} LIKE 'progress'")).check_empty();

    // A replacement DDL reads the owner's last observation and writes its
    // counters together with SUPERSEDED, without periodic history updates.
    let fail_observation = Arc::new(AtomicBool::new(false));
    let _server = mock_storage_class_transition_stores(status_or_failure(&fail_observation, r#"{"ready":3,"total":4}"#));
    let ddl = ddl_of(&mut tk);
    let manager = ddl.storage_class_transition_manager();
    let se = ddl_session(&stack);
    poll(manager, &se.session());
    let statuses = manager.storage_class_transition_statuses();
    assert!(matches!(statuses.as_slice(), [status] if status.status_valid), "{statuses:?}");
    let counters = |tk: &mut TestKit, filter: &str| {
        tk.must_query(&format!("SELECT total_replicas, completed_replicas FROM {HISTORY} WHERE {filter}"))
    };
    counters(&mut tk, "state = 'RUNNING'").check(["<nil> <nil>"]);
    fail_observation.store(true, Ordering::SeqCst);
    tk.must_exec("ALTER TABLE t STORAGE_CLASS STANDARD");
    tk.must_query(&format!("SELECT direction, state, COUNT(*) FROM {HISTORY} GROUP BY direction, state ORDER BY direction, state"))
        .check(["TO_IA SUPERSEDED 1", "TO_STANDARD RUNNING 1"]);
    tk.must_query(&format!("SELECT total_replicas, completed_replicas, finish_time IS NOT NULL, duration IS NOT NULL FROM {HISTORY} WHERE state = 'SUPERSEDED'"))
        .check(["4 3 1 1"]);
    counters(&mut tk, "state = 'RUNNING'").check(["<nil> <nil>"]);
    // Without a successful observation, superseding must keep the counts
    // unknown.
    tk.must_exec("ALTER TABLE t STORAGE_CLASS IA");
    tk.must_query(&format!("SELECT state, total_replicas, completed_replicas FROM {HISTORY} WHERE direction = 'TO_STANDARD'"))
        .check(["SUPERSEDED <nil> <nil>"]);

    // Replacing a physical partition ends the old operation and starts a new
    // one for every current physical target configured for the same tier.
    // `t`'s rows are of later schema versions than this cache's.
    tk.must_exec(&format!(
        r#"INSERT INTO {HISTORY}
        (table_schema, table_name, table_id, partition_name, partition_id, direction,
         state, schema_version, start_ts, start_time, physical_targets)
        VALUES ('test', 'history_t', 500, 'p0', 501, 'TO_IA', 'RUNNING', 1, 100,
         '2020-01-01 00:00:00',
         '[{{"physical_id":501,"partition_id":501,"partition_name":"p0"}}]')"#
    ));
    let replaced =
        mock_info_schema_with_schema_ver(&[&table_of(500, "history_t", partitions(vec![partition(502, "p0")]))], 1);
    poll(&StorageClassTransitionManager::new(Some(Arc::new(InfoCache::new(replaced)))), &se.session());
    tk.must_query(&format!("SELECT state, COUNT(*) FROM {HISTORY} WHERE table_id = 500 GROUP BY state ORDER BY state"))
        .check(["RUNNING 1", "SUPERSEDED 1"]);
    tk.must_query(&format!("SELECT physical_targets FROM {HISTORY} WHERE table_id = 500 AND state = 'RUNNING'"))
        .check([r#"[{"physical_id":502,"partition_id":502,"partition_name":"p0"}]"#]);

    // Pruning by a stable row boundary is idempotent. A repeated prune from a
    // former owner cannot consume another batch from the retained history.
    tk.must_exec("SET GLOBAL tidb_storage_class_transition_history_size = 100");
    for i in 0..102 {
        tk.must_exec(&format!(
            "INSERT INTO {HISTORY}
            (table_schema, table_name, table_id, direction, state, schema_version, start_ts, start_time,
             finish_time, duration, physical_targets)
            VALUES ('test', 'history', {}, 'TO_IA', 'COMPLETED', 1, {},
             '2020-01-01 00:00:00', '2020-01-01 00:00:00', 1, '[]')",
            10000 + i,
            i + 1
        ));
    }
    let (entered_tx, entered) = tidb_goruntime::chan::unbounded();
    let (release_first, first) = tidb_goruntime::chan::unbounded::<()>();
    let (release_second, second) = tidb_goruntime::chan::unbounded::<()>();
    let calls = AtomicUsize::new(0);
    let snapshot = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterStorageClassTransitionHistoryPruneSnapshot",
        move |_| {
            let _ = entered_tx.send(());
            let _ = match calls.fetch_add(1, Ordering::SeqCst) {
                0 => first.recv(),
                _ => second.recv(),
            };
        },
    );
    let (done_tx, done) = tidb_goruntime::chan::unbounded();
    std::thread::scope(|scope| {
        for _ in 0..2 {
            let (done_tx, stack) = (done_tx.clone(), &stack);
            scope.spawn(move || {
                // An empty schema has published none of the operations, so the
                // poll only prunes.
                let manager = StorageClassTransitionManager::new(Some(Arc::new(InfoCache::new(mock_info_schema_with_schema_ver(&[], 0)))));
                done_tx.send(manager.poll(&tidb_gocontext::Context::background(), &ddl_session(stack).session(), true)).unwrap();
            });
        }
        for release in [None, Some(release_first), Some(release_second)] {
            match release {
                None => (0..2).for_each(|_| entered.recv().unwrap()),
                Some(release) => {
                    drop(release);
                    assert_eq!(done.recv().unwrap(), (true, Ok(())));
                }
            }
        }
    });
    drop(snapshot);
    tk.must_query(&format!("SELECT COUNT(*) FROM {HISTORY} WHERE state IN ('COMPLETED', 'SUPERSEDED')")).check(["100"]);

    // A committed history row can become visible before the owner's InfoSchema
    // has published the table change. Such a row must not be reconciled using
    // the stale schema snapshot.
    tk.must_exec(&format!("DELETE FROM {HISTORY}"));
    let schema_version = || stack.factory.catalog.get_latest().schema_meta_version();
    let current = schema_version();
    tk.must_exec(&format!(
        r#"INSERT INTO {HISTORY}
        (table_schema, table_name, table_id, direction, state, schema_version, start_ts,
         start_time, physical_targets)
        VALUES ('test', 'not_published', 90001, 'TO_IA', 'RUNNING', {}, 90001,
         '2020-01-01 00:00:00', '[{{"physical_id":90001}}]')"#,
        current + 1
    ));
    poll(manager, &se.session());
    let state = format!("SELECT state FROM {HISTORY} WHERE table_id = 90001");
    tk.must_query(&state).check(["RUNNING"]);

    // Once that exact schema version is visible, normal orphan reconciliation
    // can safely finish the row without contacting TiKV.
    tk.must_exec(&format!("UPDATE {HISTORY} SET schema_version = {current} WHERE table_id = 90001"));
    poll(manager, &se.session());
    tk.must_query(&state).check(["SUPERSEDED"]);

    // In a multi-schema DDL, the storage-class sub-job may reuse the version
    // generated by an earlier sub-job instead of generating its own.
    tk.must_exec("CREATE TABLE multi_t (id INT PRIMARY KEY)");
    #[derive(Default)]
    struct Seen {
        skipped_version: AtomicBool,
        cancel_after_storage_class: AtomicBool,
        storage_class_ran: AtomicBool,
        cancelled_later: AtomicBool,
    }
    let seen = Arc::new(Seen::default());
    let _batched = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate",
        {
            let seen = Arc::clone(&seen);
            move |jobs| {
                let (_, proxy) = jobs.downcast_mut::<(Job, Job)>().unwrap();
                if let (tidb_model::ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE, Some(info)) = (proxy.type_, &proxy.multi_schema_info) {
                    seen.skipped_version.store(info.read().skip_version, Ordering::SeqCst);
                    seen.storage_class_ran.store(seen.cancel_after_storage_class.load(Ordering::SeqCst), Ordering::SeqCst);
                } else if seen.storage_class_ran.load(Ordering::SeqCst) && !seen.cancelled_later.swap(true, Ordering::SeqCst) {
                    proxy.state = JobState::CANCELLED;
                    proxy.error = Some(GoShared::new(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone()));
                }
            }
        },
    );
    tk.must_exec("ALTER TABLE multi_t ADD COLUMN c INT, STORAGE_CLASS IA");
    assert!(seen.skipped_version.load(Ordering::SeqCst));
    let current = schema_version();
    tk.must_query(&format!("SELECT schema_version = {current} FROM {HISTORY} WHERE table_schema = 'test' AND table_name = 'multi_t' AND state = 'RUNNING'"))
        .check(["1"]);

    // If a later sub-job fails, the storage-class metadata is restored and its
    // deferred history changes must be discarded with the same transaction.
    tk.must_exec("CREATE TABLE multi_fail_t (id INT PRIMARY KEY)");
    tk.must_exec("ALTER TABLE multi_fail_t STORAGE_CLASS IA");
    seen.cancel_after_storage_class.store(true, Ordering::SeqCst);
    tk.must_exec_to_err("ALTER TABLE multi_fail_t STORAGE_CLASS STANDARD, ADD COLUMN c INT");
    assert!(seen.storage_class_ran.load(Ordering::SeqCst));
    assert!(seen.cancelled_later.load(Ordering::SeqCst));
    history(&mut tk, "direction, state", "multi_fail_t").check(["TO_IA RUNNING"]);
    assert_eq!(durable_table(&stack, &mut tk, "multi_fail_t").storage_class_tier, STORAGE_CLASS_TIER_IA);
}

/// Go `TestStorageClassVisibility` and `TestStorageClassTransitionsVisibility`.
#[test]
fn test_storage_class_visibility() {
    let _config = enable_storage_class();
    // Rebuilding after a disabled instance must not lose the global table
    // metadata.
    for (connection_id, enabled) in [(3270, true), (3271, false), (3272, true)] {
        set_enable_storage_class(enabled);
        let (stack, _users) = cop_backed_stack();
        let mut tk = testkit(&stack, connection_id);
        let name: &[&str] = if enabled { &["TIKV_STORAGE_CLASS_TRANSITIONS"] } else { &[] };
        tk.must_query("SHOW TABLES FROM information_schema LIKE 'TIKV_STORAGE_CLASS_TRANSITIONS'").check(name);
        tk.must_query("SELECT table_name FROM information_schema.tables WHERE table_schema='INFORMATION_SCHEMA' AND table_name='TIKV_STORAGE_CLASS_TRANSITIONS'")
            .check(name);
        let columns = tk.must_query("SELECT column_name FROM information_schema.columns WHERE table_schema='INFORMATION_SCHEMA' AND table_name='TIKV_STORAGE_CLASS_TRANSITIONS'");
        assert_eq!(columns.rows().len(), if enabled { 12 } else { 0 });
        if enabled {
            tk.must_query("SELECT * FROM information_schema.tikv_storage_class_transitions LIMIT 0").check_empty();
            tk.must_query("SHOW STORAGE_CLASS TRANSITIONS WHERE 0").check_empty();
        } else {
            tk.must_get_err_code("SELECT * FROM information_schema.tikv_storage_class_transitions", 1146);
            tk.must_get_err_code("SHOW STORAGE_CLASS TRANSITIONS", 8200);
            tk.must_get_err_code("SHOW STORAGE_CLASS TRANSITIONS LIKE 't%'", 8200);
            tk.must_get_err_code("SHOW STORAGE_CLASS TRANSITIONS WHERE DIRECTION='TO_IA'", 8200);
        }
        // Shared metadata columns and durable history remain available.
        tk.must_query("SELECT table_name FROM information_schema.columns WHERE table_schema='INFORMATION_SCHEMA' AND table_name IN ('TABLES','PARTITIONS') AND column_name='TIDB_STORAGE_CLASS' ORDER BY table_name")
            .check(["PARTITIONS", "TABLES"]);
        if tidb_config_kerneltype::is_next_gen() {
            tk.must_query("SELECT * FROM mysql.tidb_storage_class_transition_history LIMIT 0").check_empty();
        }
    }
}

/// A two-part multi-schema change, which the storage-class tests below watch.
fn two_sub_jobs(job: &Job) -> Option<[GoShared<tidb_model::SubJob>; 2]> {
    if job.type_ != tidb_model::ActionType::ACTION_MULTI_SCHEMA_CHANGE {
        return None;
    }
    let subs: Vec<_> = job.multi_schema_info.as_ref()?.read().sub_jobs.handles().into_iter().flatten().collect();
    subs.try_into().ok()
}

/// Go `TestStorageClassMultiSchemaBatchFailureRollbackAndRetry`'s "multi-schema
/// add index recovers from missing reorg element".
#[test]
fn test_storage_class_multi_schema_recovers_from_missing_reorg_element() {
    if !tidb_config_kerneltype::is_next_gen() {
        return; // storage class transition history is NextGen-only
    }
    let _config = enable_storage_class();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3285);
    let helper = Mutex::new(new_tk(&stack, 3286));
    tk.must_exec("CREATE TABLE t_reorg (id INT PRIMARY KEY, c1 INT)");
    tk.must_exec("INSERT INTO t_reorg VALUES (1, 10), (2, 20)");
    tk.must_exec("ALTER TABLE t_reorg STORAGE_CLASS IA");

    let deleted_reorg_once = Arc::new(AtomicBool::new(false));
    let saw_reset_snapshot = Arc::new(AtomicBool::new(false));
    let (deleted, reset) = (Arc::clone(&deleted_reorg_once), Arc::clone(&saw_reset_snapshot));
    let _step = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, move |job| {
        let job = job.downcast_ref::<Job>().unwrap();
        let Some([sub, _]) = two_sub_jobs(job) else { return };
        let (state, snapshot_version) = (sub.read().schema_state, sub.read().snapshot_version);
        if deleted.load(Ordering::SeqCst) && snapshot_version == 0 {
            reset.store(true, Ordering::SeqCst);
        }
        if state == SchemaState::WRITE_REORGANIZATION && snapshot_version != 0 && !deleted.swap(true, Ordering::SeqCst) {
            helper.lock().unwrap().must_exec(&format!("DELETE FROM mysql.tidb_ddl_reorg WHERE job_id = {}", job.id));
        }
    });
    tk.must_exec("ALTER TABLE t_reorg ADD INDEX idx_c1(c1), STORAGE_CLASS STANDARD");
    assert!(deleted_reorg_once.load(Ordering::SeqCst));
    assert!(
        saw_reset_snapshot.load(Ordering::SeqCst),
        "SnapshotVer = 0 recovery must survive step-savepoint restoration"
    );
    tk.must_exec("ADMIN CHECK TABLE t_reorg");
}

/// Go `TestStorageClassMultiSchemaBatchFailureRollbackAndRetry`'s "multi-schema
/// backfill error restores RowCount and preserves Warnings".
#[test]
fn test_storage_class_multi_schema_backfill_error_keeps_warnings() {
    if !tidb_config_kerneltype::is_next_gen() {
        return; // storage class transition history is NextGen-only
    }
    let _config = enable_storage_class();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3287);
    tk.must_exec("CREATE TABLE t_warn (id INT PRIMARY KEY, c1 VARCHAR(20))");
    let values: Vec<String> = (1..=40).map(|id| format!("({id}, 'abc')")).collect();
    tk.must_exec(&format!("INSERT INTO t_warn VALUES {}", values.join(", ")));
    tk.must_exec("SPLIT TABLE t_warn BY (11), (21), (31)");
    tk.must_query("SELECT COUNT(*) FROM t_warn").check(["40"]);
    tk.must_exec("ALTER TABLE t_warn STORAGE_CLASS IA");
    tk.must_exec("SET GLOBAL tidb_ddl_reorg_batch_size = 32");
    tk.must_exec("SET GLOBAL tidb_ddl_reorg_worker_cnt = 1");
    tk.must_exec("SET sql_mode = ''");

    let job_id = Arc::new(AtomicI64::new(0));
    let injected_err: Arc<Mutex<Option<_>>> = Arc::default();
    let saw_preserved_state = Arc::new(AtomicBool::new(false));
    let _meta = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeInitReorgMeta", |meta| {
        meta.downcast_mut::<tidb_model::DDLReorgMeta>().unwrap().set_concurrency(1);
    });
    let (watched, injected) = (Arc::clone(&job_id), Arc::clone(&injected_err));
    let _handled = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterHandleBackfillTask", move |id| {
        if *id.downcast_ref::<i64>().unwrap() == watched.load(Ordering::SeqCst) {
            injected.lock().unwrap().get_or_insert_with(|| {
                tidb_failpoint::enable_for_test(
                    "github.com/pingcap/tidb/pkg/ddl/mockBackfillRunErr",
                    r#"1*return("txnRetryable")"#,
                )
            });
        }
    });
    let (watched, preserved) = (Arc::clone(&job_id), Arc::clone(&saw_preserved_state));
    let _step = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, move |job| {
        let job = job.downcast_ref::<Job>().unwrap();
        let Some([sub, _]) = two_sub_jobs(job) else { return };
        watched.store(job.id, Ordering::SeqCst);
        let warned = job.reorg_meta.as_ref().is_some_and(|meta| meta.read().warnings.as_ref().is_some_and(|warnings| !warnings.read().is_empty()));
        if job.error_count > 0 && sub.read().row_count == 0 && warned {
            preserved.store(true, Ordering::SeqCst);
        }
    });
    tk.must_exec("ALTER TABLE t_warn MODIFY COLUMN c1 INT, STORAGE_CLASS STANDARD");
    assert!(injected_err.lock().unwrap().is_some());
    assert!(
        saw_preserved_state.load(Ordering::SeqCst),
        "retry must keep entry RowCount while preserving Warnings"
    );
    let [sub, _] = two_sub_jobs(&tk.get_history_job_by_id(job_id.load(Ordering::SeqCst))).expect("two sub-jobs");
    let row_count = sub.read().row_count;
    assert!((1..=40).contains(&row_count), "{row_count}");
    tk.must_query("SHOW WARNINGS").rows().first().expect("the conversion warns");
    tk.must_exec("ADMIN CHECK TABLE t_warn");
}

const PAUSE_DDL: &str = "ALTER TABLE t_pause ADD COLUMN c INT, STORAGE_CLASS STANDARD, COMMENT 'paused'";

/// Pauses the comment's sub-job once, as a full TiKV disk does.
fn pause_comment_once() -> (Arc<AtomicBool>, impl Drop) {
    let paused_once = Arc::new(AtomicBool::new(false));
    let paused = Arc::clone(&paused_once);
    let guard = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate",
        move |jobs| {
            let (_, proxy) = jobs.downcast_mut::<(Job, Job)>().unwrap();
            if proxy.type_ == tidb_model::ActionType::ACTION_MODIFY_TABLE_COMMENT && !paused.swap(true, Ordering::SeqCst) {
                proxy.state = JobState::PAUSING;
                proxy.admin_operator = tidb_model::AdminCommandOperator::BY_SYSTEM;
                proxy.set_pause_reason(tidb_model::job::JOB_PAUSE_REASON_KV_DISK_FULL, "mock kv disk full");
            }
        },
    );
    (paused_once, guard)
}

/// Go `TestStorageClassMultiSchemaKVDiskFullPausePrefix`'s "commits prefix
/// history and shared schema diff on KVDiskFull pause".
#[test]
fn test_storage_class_multi_schema_kv_disk_full_pause_commits_prefix() {
    if !tidb_config_kerneltype::is_next_gen() {
        return; // storage class transition history is NextGen-only
    }
    let _config = enable_storage_class();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3288);
    let mut tk_run = new_tk(&stack, 3289);
    tk.must_exec("CREATE TABLE t_pause (id INT PRIMARY KEY)");
    tk.must_exec("ALTER TABLE t_pause STORAGE_CLASS IA");
    let (_, _pause) = pause_comment_once();
    // The statement returns once the system paused its job.
    let error = tk_run.exec_to_err(PAUSE_DDL).expect("the paused job's error");
    assert_eq!(error.code, tidb_errno::errcode::ErrDDLAutoPausedByKVDiskFull, "{error:?}");

    let job = tk
        .must_query("SELECT job_meta FROM mysql.tidb_ddl_job")
        .rows()
        .iter()
        .map(|row| {
            let mut job = Job::default();
            job.decode(row[0].as_bytes()).unwrap();
            job
        })
        .find(|job| job.query == PAUSE_DDL)
        .expect("the paused job");
    assert_eq!(job.state, JobState::PAUSED);
    assert!(job.is_paused_by_system_for_kv_disk_full());
    assert!(job.last_schema_version > 0);
    let info = job.multi_schema_info.as_ref().unwrap().read();
    let states: Vec<JobState> = info.sub_jobs.iter_deref().map(|sub| sub.read().state).collect();
    assert_eq!(states, [JobState::DONE, JobState::DONE, JobState::RUNNING]);
    assert!(!info.revertible);

    // Verify the shared multi-schema diff and committed writes are readable at
    // the job's LastSchemaVersion.
    let mut diff = None;
    let ctx = tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_META);
    tidb_kv::run_in_new_txn(&ctx, &**stack.factory.store.get().unwrap(), false, |_, txn| {
        let meta = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn));
        diff = meta.schema_diff(job.last_schema_version)?;
        Ok(())
    })
    .unwrap();
    let diff = diff.expect("the batch's diff");
    assert_eq!(diff.action_type, tidb_model::ActionType::ACTION_MULTI_SCHEMA_CHANGE);
    assert_eq!(
        (&diff.sub_action_types).into_iter().copied().collect::<Vec<_>>(),
        [tidb_model::ActionType::ACTION_ADD_COLUMN, tidb_model::ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE]
    );

    // The committed prefix is synced without a reload of the domain.
    let table = durable_table(&stack, &mut tk, "t_pause");
    assert_eq!(table.columns.len(), 2);
    assert_eq!(table.storage_class_tier, tidb_model::engine_attribute::STORAGE_CLASS_TIER_STANDARD);
    assert_eq!(table.comment, "paused");
    tk.must_query("SELECT c FROM t_pause").check::<&str>([]);

    // ADMIN CANCEL rejects cancelling the committed prefix.
    let cancelled = tk.must_query(&format!("ADMIN CANCEL DDL JOBS {}", job.id));
    assert!(cancelled.rows()[0][1].contains("is almost finished, can't be cancelled now"), "{:?}", cancelled.rows());
    history(&mut tk, &format!("direction, state, schema_version = {}", job.last_schema_version), "t_pause")
        .check(["TO_IA SUPERSEDED 0", "TO_STANDARD RUNNING 1"]);

    tk.must_exec(&format!("ADMIN RESUME DDL JOBS {}", job.id));
    tidb_goruntime::testify::eventually(
        || tk.must_query("SELECT job_id FROM mysql.tidb_ddl_job").rows().is_empty(),
        Duration::from_secs(60),
        Duration::from_millis(20),
    );
    assert!(tk.get_history_job_by_id(job.id).is_synced());
    assert_eq!(durable_table(&stack, &mut tk, "t_pause").comment, "paused");
    tk.must_exec("ADMIN CHECK TABLE t_pause");
}

/// Go `TestStorageClassMultiSchemaKVDiskFullPausePrefix`'s "discards batch
/// without pausing when prefix history flush fails".
#[test]
fn test_storage_class_multi_schema_discards_batch_when_history_fails() {
    if !tidb_config_kerneltype::is_next_gen() {
        return; // storage class transition history is NextGen-only
    }
    let _config = enable_storage_class();
    let (stack, _users) = cop_backed_stack();
    let stack = Arc::new(stack);
    let mut tk = new_tk(&stack, 3290);
    tk.must_exec("CREATE TABLE t_pause (id INT PRIMARY KEY)");
    tk.must_exec("ALTER TABLE t_pause STORAGE_CLASS IA");
    let (paused_once, _pause) = pause_comment_once();
    let _failure = tidb_failpoint::enable_for_test(INSERT_ERROR, "1*return(true)");

    // The job's sub-jobs are shared with the running one: read them here.
    type Retry = (Job, Vec<JobState>, TableInfo, Vec<Vec<String>>);
    let retry: Arc<Mutex<Option<Retry>>> = Arc::default();
    let inspect = Mutex::new(new_tk(&stack, 3291));
    let _step = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, {
        let (retry, stack) = (Arc::clone(&retry), Arc::clone(&stack));
        move |job| {
            let job = job.downcast_ref::<Job>().unwrap();
            let mut retry = retry.lock().unwrap();
            if job.query != PAUSE_DDL || job.error_count != 1 || retry.is_some() {
                return;
            }
            let mut tk = inspect.lock().unwrap();
            let table = durable_table(&stack, &mut tk, "t_pause");
            let history = history(&mut tk, "direction, state", "t_pause").rows().to_vec();
            let info = job.multi_schema_info.as_ref().unwrap().read();
            let sub_states = info.sub_jobs.iter_deref().map(|sub| sub.read().state).collect();
            *retry = Some((job.clone(), sub_states, table, history));
        }
    });
    tk.must_exec(PAUSE_DDL);
    assert!(paused_once.load(Ordering::SeqCst));
    let (job, sub_states, table, old_history) = retry.lock().unwrap().take().expect("the failed step is retried");
    assert_eq!(job.state, JobState::RUNNING);
    assert_eq!(job.last_schema_version, 0);
    assert_eq!(sub_states.len(), 3);
    assert!(sub_states.iter().all(|state| *state != JobState::DONE), "{sub_states:?}");
    let states: Vec<SchemaState> = table.columns.iter_deref().map(|column| column.read().state).collect();
    assert_eq!(states, [SchemaState::PUBLIC, SchemaState::WRITE_REORGANIZATION]);
    assert_eq!(table.storage_class_tier, STORAGE_CLASS_TIER_IA);
    assert_eq!(table.comment, "");
    assert_eq!(old_history, [["TO_IA", "RUNNING"]]);

    let table = durable_table(&stack, &mut tk, "t_pause");
    assert_eq!(table.columns.len(), 2);
    assert_eq!(table.storage_class_tier, tidb_model::engine_attribute::STORAGE_CLASS_TIER_STANDARD);
    assert_eq!(table.comment, "paused");
    tk.must_exec("ADMIN CHECK TABLE t_pause");
}
