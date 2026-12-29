//! Go `pkg/ddl` delivery tests over the embedded store and real SQL sessions.

use super::*;
use tidb_goruntime::sync::Mutex;
use tidb_model::{Job, JobState, JobW, SchemaState};

/// Go `TestCreateTables` (`pkg/ddl/table_test.go`): a three-table job
/// survives the first GetJobByID error and finishes all three tables.
#[test]
fn test_create_tables() {
    use tidb_model::{
        BatchCreateTableArgs, CreateTableArgs, GoField, GoShared, HistoryInfo, JobArgsValue,
        TableInfo,
    };
    let (stack, _users) = cop_backed_stack_with_config(|config| config.schema_lease = std::time::Duration::from_secs(5));
    let mut tk = stack.factory.open_session(session_context(2900)).unwrap();
    rows(&mut tk, "create database test_table");
    let schema_id = stack
        .factory
        .catalog
        .get_latest()
        .schema_by_name("test_table")
        .unwrap()
        .read()
        .id;
    let args = GoShared::new(BatchCreateTableArgs {
        tables: GoField::new(
            (1..=3)
                .map(|i| CreateTableArgs {
                    table_info: GoField::new(Some(GoShared::new(TableInfo {
                        name: tidb_ast::CiString::new(format!("s{i}")),
                        ..Default::default()
                    }))),
                    ..Default::default()
                })
                .collect::<Vec<_>>()
                .into(),
        ),
    });
    let mut job = Job::default();
    job.schema_id = schema_id;
    job.schema_name = "test_table".into();
    job.type_ = tidb_model::ActionType::ACTION_CREATE_TABLES;
    job.version = tidb_model::JobVersion::V2;
    job.query = "skip".into();
    job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
    let mut spec = tidb_ddl_jobsubmit::JobSpec {
        job,
        args: JobArgsValue::BatchCreateTable(Some(args)),
        id_allocated: false,
    };
    let reads = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&reads);
    let _failure = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockGetJobByIDFail",
        move |arg| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                *arg.downcast_mut::<Option<tidb_ddl_systable::SystemTableManagerError>>()
                    .unwrap() = Some(tidb_ddl_systable::SystemTableManagerError::Sql(
                    "mock get job by ID failed".to_owned(),
                ));
            }
        },
    );
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::default();
    pool.bind(&stack.factory);
    tidb_ddl::real_tikv_ddl::gen_gid_and_insert_jobs_with_retry(
        &Arc::new(stack.opener.clone()),
        &pool,
        std::slice::from_mut(&mut spec),
        |_| Option::<fn()>::None,
    )
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let jobs = rows(
            &mut tk,
            &format!(
                "select job_meta from mysql.tidb_ddl_history where job_id = {}",
                spec.job.id
            ),
        );
        if let Some(row) = jobs.first() {
            let mut job = Job::default();
            job.decode(row[0].go_bytes()).unwrap();
            assert!(job.error.is_none(), "{job:?}");
            assert_eq!(job.state, JobState::SYNCED);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "batch job did not finish"
        );
        tidb_goruntime::proc::sleep(Duration::from_millis(20));
    }
    assert!(
        reads.load(Ordering::SeqCst) >= 2,
        "GetJobByID was not retried"
    );
    let catalog = tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(
        &stack.opener,
        Duration::from_secs(20),
    )
    .unwrap();
    for name in ["s1", "s2", "s3"] {
        assert!(
            catalog.table_info_by_name("test_table", name).is_some(),
            "missing {name}"
        );
    }
}

mod adminpause;
mod adminpause_cases;

/// Go `TestMultiSchemaDeliveredReorg` (`zzprobe/y01_multi_schema`), capturing
/// the column-position case in `ddl/multi_schema_change.test` with no index,
/// one index, and its original five indexes. A later sub-job's row check
/// must not discard an earlier sub-job's column move in the shared step.
#[test]
fn test_multi_schema_delivered_reorg() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2905)).unwrap();
    rows(&mut tk, "use test");
    for indexes in [
        "",
        ", key ib(b)",
        ", key ia(a), key ib(b), key ic(c), key iab(a,b), key iabc(a,b,c)",
    ] {
        rows(&mut tk, &format!("create table t (a int, b int, c int{indexes})"));
        rows(&mut tk, "insert into t values (1,2,3),(11,22,33)");
        rows(&mut tk, "alter table t modify column a tinyint after c, modify column b tinyint, modify column c tinyint first");
        assert_eq!(
            displayed(rows(&mut tk, "select * from t order by b")),
            [["3", "2", "1"], ["33", "22", "11"]],
            "indexes: {indexes}",
        );
        rows(&mut tk, "admin check table t");
        rows(&mut tk, "drop table t");
    }
}

/// Go `TestCancelJobBeforeRun` (`pkg/ddl/cancel_test.go`).
#[test]
fn test_cancel_job_before_run() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2901)).unwrap();
    rows(&mut tk, "use test");
    rows(&mut tk, "create table t (c1 int, c2 int, c3 int)");
    rows(&mut tk, "insert into t values (1, 1, 1)");
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancel = Mutex::new(stack.factory.open_session(session_context(2902)).unwrap());
    let seen = Arc::clone(&cancelled);
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep",
        move |arg| {
            let job_w = arg.downcast_mut::<JobW>().unwrap();
            let job = job_w.job.as_ref().unwrap().read();
            if job.table_name.to_string() == "t" && !seen.swap(true, Ordering::SeqCst) {
                rows(
                    &mut cancel.lock().unwrap(),
                    &format!("admin cancel ddl jobs {}", job.id),
                );
            }
        },
    );
    assert_eq!(query_error(&mut tk, "truncate table t").0, 8214);
    assert!(cancelled.load(Ordering::SeqCst));
    assert_eq!(
        displayed(rows(&mut tk, "select * from t")),
        [["1", "1", "1"]]
    );
}

/// Go `TestUpgradingRelatedJobState` (`pkg/ddl/job_scheduler_testkit_test.go`).
#[test]
fn test_upgrading_related_job_state() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2903)).unwrap();
    rows(&mut tk, "use test");
    rows(&mut tk, "create table e2 (id int not null)");
    let _upgrading = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/serverstate/mockUpgradingState",
        "return(true)",
    );
    for (sql, state, error) in [
        ("alter table e2 add index idx(id)", JobState::DONE, false),
        (
            "alter table e2 add index idx1(id)",
            JobState::CANCELLING,
            true,
        ),
        (
            "alter table e2 add index idx2(id)",
            JobState::ROLLINGBACK,
            true,
        ),
        (
            "alter table e2 add index idx3(id)",
            JobState::ROLLBACK_DONE,
            true,
        ),
    ] {
        let cancel = Mutex::new(stack.factory.open_session(session_context(2904)).unwrap());
        let syncer = stack.factory.ddl.state_syncer().unwrap();
        let seen = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&seen);
        let hook_syncer = Arc::clone(&syncer);
        let _refresh = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeRefreshJob",
            move |arg| {
                let job = arg.downcast_mut::<Job>().unwrap();
                if job.query.to_string() != sql {
                    return;
                }
                observed.store(true, Ordering::SeqCst);
                if error && job.schema_state == SchemaState::WRITE_ONLY {
                    rows(
                        &mut cancel.lock().unwrap(),
                        &format!("admin cancel ddl jobs {}", job.id),
                    );
                }
                if job.state == state {
                    hook_syncer
                        .update_global_state(
                            &tidb_gocontext::Context::background(),
                            &tidb_ddl_serverstate::StateInfo {
                                state: tidb_ddl_serverstate::STATE_UPGRADING.to_owned(),
                            },
                        )
                        .unwrap();
                }
            },
        );
        if error {
            assert_eq!(
                query_error(&mut tk, sql),
                (8214, "Cancelled DDL job".to_owned())
            );
        } else {
            rows(&mut tk, sql);
        }
        assert!(
            seen.load(Ordering::SeqCst),
            "refresh never observed {state:?}"
        );
        syncer
            .update_global_state(
                &tidb_gocontext::Context::background(),
                &tidb_ddl_serverstate::StateInfo {
                    state: tidb_ddl_serverstate::STATE_NORMAL_RUNNING.to_owned(),
                },
            )
            .unwrap();
    }
}

/// Go `TestGenGlobalIDFail` (`ddl/tests/fail`): a job whose global IDs
/// cannot be generated fails, and the next one succeeds.
#[test]
fn test_gen_global_id_fail() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2906)).unwrap();
    rows(&mut tk, "create database if not exists gen_global_id_fail");
    rows(&mut tk, "use gen_global_id_fail");
    let sql1 = "create table t1(a bigint PRIMARY KEY, b int)";
    let sql2 = "create table t2(a bigint PRIMARY KEY, b int) partition by range (a) (
			      partition p0 values less than (3440),
			      partition p1 values less than (61440),
			      partition p2 values less than (122880),
			      partition p3 values less than maxvalue)";
    let sql3 = "truncate table t1";
    let sql4 = "truncate table t2";
    let testcases = [
        (sql1, "t1", true),
        (sql2, "t2", true),
        (sql1, "t1", false),
        (sql2, "t2", false),
        (sql3, "t1", true),
        (sql4, "t2", true),
        (sql3, "t1", false),
        (sql4, "t2", false),
    ];
    for (idx, (sql, table, mock_err)) in testcases.into_iter().enumerate() {
        let _fp = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockGenGlobalIDFail",
            if mock_err { "return(true)" } else { "return(false)" },
        );
        if mock_err {
            assert!(tk.node_conn().execute_write(sql).is_err(), "the {idx}th test case '{sql}' fail");
        } else {
            rows(&mut tk, sql);
            rows(&mut tk, &format!("insert into {table} values ({}, 42)", (idx * 7919) % 65536));
            rows(&mut tk, &format!("admin check table {table}"));
        }
    }
    rows(&mut tk, "admin check table t1");
    rows(&mut tk, "admin check table t2");
}

/// Go `TestAddBatchJobError`: a job whose insert fails reports that error
/// and the submitter does not hang.
#[test]
fn test_add_batch_job_error() {
    let (stack, _users) = cop_backed_stack_with_config(|config| config.schema_lease = std::time::Duration::from_secs(5));
    let mut tk = stack.factory.open_session(session_context(2907)).unwrap();
    rows(&mut tk, "use test");
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockAddBatchDDLJobsErr", "return(true)");
    let error = tk.node_conn().execute_write("create table add_batch_job_error (a int)").unwrap_err();
    assert_eq!(error.to_string(), "mockAddBatchDDLJobsErr");
}

fn create_table_spec(name: &str) -> tidb_ddl_jobsubmit::JobSpec {
    use tidb_model::{CreateTableArgs, GoShared, JobArgsValue, TableInfo};
    let mut job = Job::default();
    job.version = tidb_model::JobVersion::V2;
    job.type_ = tidb_model::ActionType::ACTION_CREATE_TABLE;
    job.schema_name = "test".into();
    job.table_name = name.into();
    job.query = "skip".into();
    tidb_ddl_jobsubmit::JobSpec {
        job,
        args: JobArgsValue::CreateTable(Some(GoShared::new(CreateTableArgs {
            table_info: tidb_model::GoField::new(Some(GoShared::new(TableInfo::default()))),
            ..Default::default()
        }))),
        id_allocated: false,
    }
}

/// Go `TestGenGIDAndInsertJobsWithRetryOnErr`: a retryable error retries the
/// whole attempt (`onGenGIDRetry` runs once per retry) until it succeeds,
/// and each failed attempt cleans up what it registered for its IDs.
#[test]
fn test_gen_gid_and_insert_jobs_with_retry_on_err() {
    let (stack, _users) = cop_backed_stack();
    let mut spec = create_table_spec("t1");
    let counter = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&counter);
    let _retryable =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockGenGIDRetryableError", "3*return(true)");
    let _retry = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/jobsubmit/onGenGIDRetry", move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
    });
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::default();
    pool.bind(&stack.factory);
    let mut registered = Vec::new();
    let cleaned = std::cell::RefCell::new(Vec::new());
    tidb_ddl::real_tikv_ddl::gen_gid_and_insert_jobs_with_retry(
        &Arc::new(stack.opener.clone()),
        &pool,
        std::slice::from_mut(&mut spec),
        |specs| {
            let id = specs[0].job.id;
            registered.push(id);
            let cleaned = &cleaned;
            Some(move || cleaned.borrow_mut().push(id))
        },
    )
    .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 3);
    assert_eq!(registered.len(), 4);
    assert_eq!(cleaned.borrow()[..], registered[..3]);
    assert_eq!(spec.job.id, registered[3]);
}

/// Go `lockGlobalIDKey`: a lost lock of the global ID key is taken again in
/// the same transaction, with no limit on how often.
#[test]
fn a_conflict_on_the_global_id_key_is_not_an_attempt() {
    const CONFLICTS: u64 = 3;
    let (stack, _users) = cop_backed_stack();
    let mut spec = create_table_spec("t1");
    tidb_kv::MAX_RETRY_CNT.store(1, Ordering::SeqCst);
    let id_key = tidb_meta::key::next_global_id_kv_key();
    let conflicts = Arc::new(AtomicU64::new(0));
    let (opener, seen, key) = (stack.opener.clone(), Arc::clone(&conflicts), id_key.clone());
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let Some(lock) = request.as_any().downcast_ref::<tikv_client::proto::kvrpcpb::PessimisticLockRequest>() else {
            return;
        };
        if !lock.mutations.iter().any(|mutation| mutation.key.ends_with(key.as_ref()))
            || seen.load(Ordering::SeqCst) == CONFLICTS
        {
            return;
        }
        seen.fetch_add(1, Ordering::SeqCst);
        // Another node takes an ID after this lock's timestamp was drawn.
        let other = opener.begin().unwrap();
        let ctx = tidb_gocontext::Context::background();
        let value = other.snapshot_get(&key, &ctx).unwrap().value.unwrap();
        let next = std::str::from_utf8(&value).unwrap().parse::<i64>().unwrap() + 1;
        let other = tidb_store_driver_txn::cluster_table_storage::SessionTransaction::begin(
            Arc::new(opener.clone()),
            tidb_store_driver_txn::session_commit_protocol::bootstrap_commit_protocol(),
        )
        .unwrap();
        other
            .commit_with(
                &tidb_store_driver_txn::cluster_storage::MutationBuffer::new(),
                vec![tidb_kv::transaction::BufferMutation::set(key.clone(), next.to_string().into_bytes()).unwrap()],
            )
            .unwrap();
    })));
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::default();
    pool.bind(&stack.factory);
    let submitted = tidb_ddl::real_tikv_ddl::gen_gid_and_insert_jobs_with_retry(
        &Arc::new(stack.opener.clone()),
        &pool,
        std::slice::from_mut(&mut spec),
        |_| Option::<fn()>::None,
    );
    stack.rpc.set_send_hook(None);
    submitted.unwrap();
    assert_eq!(conflicts.load(Ordering::SeqCst), CONFLICTS);
    assert!(spec.job.id > 0, "the job took its ID");
}

/// Go `DoDDLJobWrapper`'s `waitJobSubmitted`: once per statement's job,
/// after its submission succeeded and before the wait.
#[test]
fn wait_job_submitted_runs_once_a_submitted_job() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2908)).unwrap();
    rows(&mut tk, "use test");
    let calls = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&calls);
    let _submitted = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
    });
    rows(&mut tk, "create table wait_job_submitted (a int)");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    rows(&mut tk, "alter table wait_job_submitted add index ia(a)");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    {
        let _failed =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockAddBatchDDLJobsErr", "return(true)");
        assert!(tk.node_conn().execute_write("create table wait_job_never (a int)").is_err());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2, "a job whose submission failed is never waited on");
}

/// Go `finishDDLJob`'s `afterFinishDDLJob`: the finished job, just before
/// it moves to history.
#[test]
fn after_finish_ddl_job_sees_the_finished_job() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2909)).unwrap();
    rows(&mut tk, "use test");
    let finished = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&finished);
    let _finished = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterFinishDDLJob", move |job| {
        let job = job.downcast_mut::<Job>().expect("a DDL job");
        seen.lock().unwrap().push((job.type_, job.table_name.to_string(), job.is_synced()));
    });
    rows(&mut tk, "create table after_finish_ddl_job (a int)");
    let finished = finished.lock().unwrap().clone();
    assert!(
        finished.contains(&(tidb_model::ActionType::ACTION_CREATE_TABLE, "after_finish_ddl_job".to_owned(), true)),
        "{finished:?}"
    );
}

/// Go `processJobs`' `mockFailedCommandOnConcurencyDDL`
/// (`TestPauseOnWriteConflict`): the admin command fails before it reads a
/// job.
#[test]
fn mock_failed_command_on_concurrency_ddl_fails_the_admin_command() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2910)).unwrap();
    let _failed =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockFailedCommandOnConcurencyDDL", "return(true)");
    for stmt in ["admin pause ddl jobs 1", "admin cancel ddl jobs 1", "admin resume ddl jobs 1"] {
        let error = tk.node_conn().execute(stmt).map(drop).unwrap_err();
        assert_eq!(error.to_string(), "mock failed admin command on ddl jobs", "{stmt}");
    }
}

/// Go `onModifyColumn`'s `afterModifyColumnStateDeleteOnly` (with the job
/// ID) and `afterReorgWorkForModifyColumn`, once each per column type
/// change, whether it rewrites the data or only the indexes.
#[test]
fn modify_column_reaches_its_failpoints_once() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2911)).unwrap();
    rows(&mut tk, "use test");
    rows(&mut tk, "create table modify_column_fp (a int, b char(10) collate utf8mb4_bin, index ia(a), index ib(b))");
    rows(&mut tk, "insert into modify_column_fp values (1, 'x'), (2, 'y')");
    let delete_only = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&delete_only);
    let _delete_only = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterModifyColumnStateDeleteOnly",
        move |job_id| seen.lock().unwrap().push(*job_id.downcast_mut::<i64>().expect("the job ID")),
    );
    let reorg = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&reorg);
    let _reorg = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn",
        move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
        },
    );
    for (stmt, n) in [
        ("alter table modify_column_fp modify column a varchar(20)", 1),
        ("alter table modify_column_fp modify column b varchar(10) collate utf8mb4_bin", 2),
    ] {
        rows(&mut tk, stmt);
        let ids = delete_only.lock().unwrap().clone();
        assert_eq!(ids.len(), n, "{stmt}");
        assert!(ids.iter().all(|id| *id > 0), "{ids:?}");
        assert_eq!(reorg.load(Ordering::SeqCst), n as u64, "{stmt}");
    }
    rows(&mut tk, "admin check table modify_column_fp");
}

/// Go `initJobReorgMetaFromVariables`' `beforeInitReorgMeta`
/// (`TestModifyColumnReorgCheckpoint`'s use): the hook sees, and may change,
/// the reorg meta the job then carries.
#[test]
fn before_init_reorg_meta_sets_the_jobs_reorg_meta() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2912)).unwrap();
    rows(&mut tk, "use test");
    rows(&mut tk, "set @@tidb_ddl_reorg_worker_cnt = 4");
    rows(&mut tk, "create table init_reorg_meta (a int)");
    let calls = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&calls);
    let _init = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeInitReorgMeta", move |meta| {
        let meta = meta.downcast_mut::<tidb_model::DDLReorgMeta>().expect("the reorg meta");
        meta.set_concurrency(1);
        seen.fetch_add(1, Ordering::SeqCst);
    });
    rows(&mut tk, "alter table init_reorg_meta add index ia(a)");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let concurrency = rows(
        &mut tk,
        "select json_extract(convert(job_meta using utf8mb4), '$.reorg_meta.concurrency') from mysql.tidb_ddl_history where table_name = 'init_reorg_meta' order by job_id desc limit 1",
    );
    assert_eq!(displayed(concurrency), [["1"]]);
}

/// Go `onCreateView`'s `onDDLCreateView` (Go `TestCreateViewConcurrently`'s
/// counter): once per CREATE VIEW job step, with the job.
#[test]
fn on_ddl_create_view_sees_each_create_view_job() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2913)).unwrap();
    rows(&mut tk, "use test");
    rows(&mut tk, "create table create_view_src (a int)");
    let views = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&views);
    let _view = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onDDLCreateView", move |job| {
        let job = job.downcast_mut::<Job>().expect("a DDL job");
        seen.lock().unwrap().push((job.type_, job.table_name.to_string()));
    });
    rows(&mut tk, "create view v1 as select * from create_view_src");
    rows(&mut tk, "create or replace view v1 as select a from create_view_src");
    assert_eq!(
        *views.lock().unwrap(),
        [
            (tidb_model::ActionType::ACTION_CREATE_VIEW, "v1".to_owned()),
            (tidb_model::ActionType::ACTION_CREATE_VIEW, "v1".to_owned()),
        ]
    );
}
