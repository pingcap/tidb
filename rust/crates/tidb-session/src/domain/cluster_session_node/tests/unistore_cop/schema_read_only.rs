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

//! Go `pkg/ddl/schema_test.go`'s database read-only drain (bf712cf67f6):
//! `ALTER DATABASE ... READ ONLY = 1` waits for the transactions that
//! touched the database before its flag was published.

use super::sql_kit::{answer, error, exec_all, exec_to_err, q, session};
use super::*;
use std::collections::BTreeSet;
use tidb_goruntime::chan::Receiver;

/// Go `TestAlterDBReadOnlyBlockByTxn`: an open transaction that read a table
/// of the database holds the read-only job until it commits.
#[test]
fn test_alter_db_read_only_block_by_txn() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut tk1 = factory.open_session(session_context(140)).expect("session opens");
    for sql in ["create database test_db", "use test_db", "create table t (a int)", "begin", "select * from t"] {
        rows(&mut tk1, sql);
    }
    let txn_id: i64 = displayed(rows(&mut tk1, "select @@tidb_current_ts"))[0][0].parse().unwrap();
    let (scanned, observed) = tidb_goruntime::chan::unbounded();
    let polls = std::sync::atomic::AtomicI32::new(0);
    let _scan = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", move |ids| {
        if let Some(ids) = ids.downcast_ref::<std::collections::BTreeSet<i64>>() {
            // Keep the transaction open until a later poll still sees it
            // (2c5fce8fe09).
            if ids.len() == 1 && ids.contains(&txn_id) && polls.fetch_add(1, Ordering::SeqCst) + 1 >= 2 {
                let _ = scanned.send(());
            }
        }
    });
    tidb_goruntime::thread::scope(|scope| {
        let alter = scope.spawn(|| {
            let mut tk2 = factory.open_session(session_context(141)).expect("session opens");
            rows(&mut tk2, "alter database test_db read only = 1");
        });
        observed
            .recv_timeout(Duration::from_secs(10))
            .expect("the drain observes the open transaction before the deadline");
        assert!(!alter.is_finished(), "ALTER completed before the open transaction ended");
        rows(&mut tk1, "commit");
        alter.join().expect("ALTER finishes after COMMIT");
    });
    let mut tk = factory.open_session(session_context(142)).expect("session opens");
    assert_eq!(
        displayed(rows(&mut tk, "show create database test_db")),
        [["test_db", "CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"]]
    );
}

/// Go `TestAlterDBReadOnlyNotBlockByIrrelevantTxn`: a transaction over
/// another database does not hold the job.
#[test]
fn test_alter_db_read_only_not_block_by_irrelevant_txn() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let mut tk1 = stack.factory.open_session(session_context(143)).expect("session opens");
    let mut tk2 = stack.factory.open_session(session_context(144)).expect("session opens");
    for sql in [
        "create database test_db",
        "create database if not exists test",
        "use test_db",
        "create table t (a int)",
        "begin",
        "select * from t",
    ] {
        rows(&mut tk1, sql);
    }
    rows(&mut tk2, "alter database test read only = 1");
    assert_eq!(
        displayed(rows(&mut tk2, "show create database test")),
        [["test", "CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"]]
    );
    rows(&mut tk1, "commit");
}

/// Go `TestReadWriteDDLNotBlockByTxn`: turning read-only off needs no drain.
#[test]
fn test_read_write_ddl_not_block_by_txn() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let mut tk1 = stack.factory.open_session(session_context(145)).expect("session opens");
    let mut tk2 = stack.factory.open_session(session_context(146)).expect("session opens");
    for sql in [
        "create database test_db",
        "create table test_db.t(a int)",
        "alter schema test_db read only = 1",
        "begin",
        "use test_db",
        "select * from t",
    ] {
        rows(&mut tk1, sql);
    }
    // won't be blocked
    rows(&mut tk2, "alter database test_db read only = 0");
    assert_eq!(
        displayed(rows(&mut tk2, "show create database test_db")),
        [["test_db", "CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"]]
    );
    rows(&mut tk1, "commit");
}

/// Go `TestSchemaReadOnlyReviewFixes/MixedVersion` (8419665a010): creating
/// an existing database answers "exists" before a read-only database's
/// mixed-version check, so `OnExistIgnore` succeeds and `OnExistError`
/// reports the existing database; ALTER still refuses until every node
/// advertises read-only support.
#[test]
fn test_create_existing_read_only_schema_with_mixed_versions() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(143)).expect("session opens");
    rows(&mut tk, "create database ro");
    let mixed = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
        r#"return(`{"new":{"schema_read_only":true},"old":{}}`)"#,
    );
    let ddl = &stack.factory.ddl;
    let info = tidb_model::DBInfo {
        name: tidb_ast::CiString::new("ro"),
        read_only: true,
        ..Default::default()
    };
    ddl.create_schema_with_info(info.clone(), tidb_ddl::OnExist::Ignore, &tk.ddl_statement_context())
        .expect("an existing database is ignored before the read-only check");
    let error = ddl
        .create_schema_with_info(info, tidb_ddl::OnExist::Error, &tk.ddl_statement_context())
        .expect_err("the database exists");
    assert_eq!(error.code, tidb_errno::errcode::ErrDBCreateExists, "{error:?}");
    let (_, message) = query_error(&mut tk, "alter database ro read only = 1");
    assert!(message.contains("do not support database read-only"), "{message}");
    drop(mixed);
    rows(&mut tk, "alter database ro read only = 1");
}

/// Go `TestSchemaReadOnlyRollbackRetries` (2c5fce8fe09): once the read-only
/// flag was published, its rollback retries past the DDL error count limit
/// (after an error or a panic) instead of cancelling the job with the flag
/// left on; a failed rollback attempt publishes neither a writable database
/// nor a new schema version.
#[test]
fn test_schema_read_only_rollback_retries() {
    for panic_on_rollback in [false, true] {
        let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
        let (stack, _users) = cop_backed_stack();
        let factory = &stack.factory;
        let mut tk = factory.open_session(session_context(150)).expect("session opens");
        rows(&mut tk, "create database ro");
        rows(&mut tk, "set global tidb_ddl_error_count_limit = 1");
        let _pending = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStatePendingReadOnly",
            "return(true)",
        );
        let attempts = Arc::new(std::sync::atomic::AtomicI32::new(0));
        let counted = Arc::clone(&attempts);
        let _version = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", move |arg| {
            let (job, error) = arg.downcast_mut::<(tidb_model::Job, Option<String>)>().expect("Go's (job, &err)");
            if job.type_ != tidb_model::ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY || !job.is_cancelling() {
                return;
            }
            if counted.fetch_add(1, Ordering::SeqCst) + 1 > 2 {
                return;
            }
            if panic_on_rollback {
                panic!("transient read-only rollback panic");
            }
            *error = Some("transient read-only rollback error".to_owned());
        });
        let (entry_tx, entry_rx) = tidb_goruntime::chan::unbounded::<i64>();
        let (resume_tx, resume_rx) = tidb_goruntime::chan::unbounded::<()>();
        let resume_rx = tidb_goruntime::sync::Mutex::new(resume_rx);
        let entry_tx = tidb_goruntime::sync::Mutex::new(entry_tx);
        let _transit = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", move |arg| {
            let job_w = arg.downcast_mut::<tidb_model::JobW>().unwrap();
            let job = job_w.job.as_ref().unwrap().read();
            if job.type_ != tidb_model::ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY || !job.is_cancelling() {
                return;
            }
            // The previous step has finished persisting its job accounting.
            // Pause before the next attempt so a fresh transaction can
            // inspect it.
            if entry_tx.lock().unwrap().send(job.schema_id).is_ok() {
                let _ = resume_rx.lock().unwrap().recv_timeout(Duration::from_secs(10));
            }
        });
        tidb_goruntime::thread::scope(|scope| {
            let alter = scope.spawn(|| {
                let mut alter = factory.open_session(session_context(151)).expect("session opens");
                query_error(&mut alter, "alter database ro read only = 1")
            });
            let mut published: Option<(i64, tidb_model::SchemaDiff)> = None;
            for completed_attempts in 0..=2 {
                let schema_id = entry_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("rollback attempt reaches the observation barrier");
                assert_eq!(attempts.load(Ordering::SeqCst), completed_attempts);
                let mut observed = None;
                tidb_kv::run_in_new_txn(&tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL), &**factory.store.get().unwrap(), false, |_, txn| {
                        let meta = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn));
                        let db = meta.database(schema_id)?;
                        let version = meta.get_schema_version()?;
                        let diff = meta.schema_diff(version)?;
                        observed = Some((db, version, diff));
                        Ok(())
                    })
                    .unwrap();
                let (db, version, diff) = observed.unwrap();
                assert!(db.expect("the database").read_only, "failed rollback must not publish a writable database");
                let diff = diff.expect("the published diff");
                match &published {
                    None => {
                        assert_eq!(diff.action_type, tidb_model::ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY);
                        assert_eq!(diff.schema_id, schema_id);
                        published = Some((version, diff));
                    }
                    Some((published_version, published_diff)) => {
                        assert_eq!(version, *published_version, "failed rollback must not advance the schema version");
                        assert_eq!(&diff, published_diff, "failed rollback must retain the published schema diff");
                    }
                }
                resume_tx.send(()).unwrap();
            }
            let _ = alter.join().expect("ALTER finishes after rollback retries");
        });
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert_eq!(
            displayed(rows(&mut tk, "show create database ro")),
            [["ro", "CREATE DATABASE `ro` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"]]
        );
        rows(&mut tk, "create table ro.writable(a int)");
        rows(&mut tk, "set global tidb_ddl_error_count_limit = default");
    }
}

/// Go `TestSchemaReadOnlyIncompleteTransactionScan`: a node whose transactions
/// cannot be read fails the job, on the first scan and while it polls.
#[test]
fn test_schema_read_only_incomplete_transaction_scan() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    for polling in [false, true] {
        let (stack, _users) = cop_backed_stack();
        let mut txn = stack.factory.open_session(session_context(150)).expect("session opens");
        let mut alter = stack.factory.open_session(session_context(151)).expect("session opens");
        for sql in ["create database ro", "create table ro.t(a int)"] {
            rows(&mut txn, sql);
        }
        rows(&mut alter, "set global tidb_ddl_error_count_limit = 1");
        if polling {
            for sql in ["begin optimistic", "insert into ro.t values (1)"] {
                rows(&mut txn, sql);
            }
        }
        let _scan = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterReadOnlyTxnQuery", move |scan| {
            if let Some(scan) = scan.downcast_mut::<tidb_ddl::cluster_ddl::schema::ReadOnlyTxnScan>() {
                if scan.sql.starts_with("SELECT ID ") == polling {
                    scan.rows.clear();
                    scan.warnings.push(tidb_context::SqlWarn::with_code(
                        tidb_context::WarningLevel::Warning,
                        tidb_mysql::errors::errcode::ErrUnknown,
                        "remote TiDB transaction scan unavailable",
                    ));
                }
            }
        });
        let (_, error) = query_error(&mut alter, "alter database ro read only = 1");
        assert!(error.contains("remote TiDB transaction scan unavailable"), "polling={polling}: {error}");
        assert_eq!(
            displayed(rows(&mut alter, "show create database ro")),
            [["ro", "CREATE DATABASE `ro` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"]]
        );
        if polling {
            rows(&mut txn, "rollback");
        }
    }
}

/// Go `TestSchemaReadOnlyReviewFixes`' `BatchTransaction` and
/// `BatchDeleteTransaction`: a batch DML statement's next transaction sees
/// the database turned read-only after its first batch committed. The ALTER
/// does not wait for the batch statement: the committed transaction no longer
/// uses the old schema.
#[test]
fn test_batch_dml_transaction_checks_the_latest_read_only_state() {
    for (failpoint, batch_variable, seed, statement, left) in [
        ("afterBatchInsertNewTxn", "tidb_batch_insert", None, "insert into ro.t values (1), (2)", "1"),
        (
            "afterBatchDeleteNewTxn",
            "tidb_batch_delete",
            Some("insert into ro.t values (1), (2)"),
            "delete from ro.t order by a",
            "2",
        ),
    ] {
        let _fp =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
        let (stack, _users) = cop_backed_stack();
        let mut writer = stack.factory.open_session(session_context(160)).expect("session opens");
        let alter = stack.factory.open_session(session_context(161)).expect("session opens");
        rows(&mut writer, "create database ro");
        rows(&mut writer, "create table ro.t(a int primary key)");
        if let Some(seed) = seed {
            rows(&mut writer, seed);
        }
        rows(&mut writer, "set global tidb_enable_batch_dml = 1");
        rows(&mut writer, &format!("set {batch_variable} = 1"));
        rows(&mut writer, "set tidb_dml_batch_size = 1");
        let alter = std::sync::Mutex::new(Some(alter));
        let hook = tidb_failpoint::enable_call_for_test(
            &format!("github.com/pingcap/tidb/pkg/executor/{failpoint}"),
            move |_| {
                let once = alter.lock().unwrap().take();
                if let Some(mut alter) = once {
                    rows(&mut alter, "alter database ro read only = 1");
                }
            },
        );
        let (code, message) = query_error(&mut writer, statement);
        drop(hook);
        rows(&mut writer, "set global tidb_enable_batch_dml = 0");
        assert_eq!(code, 3989, "{statement}: {message}");
        assert!(message.contains("read only mode"), "{statement}: {message}");
        assert_eq!(displayed(rows(&mut writer, "select * from ro.t")), [[left]], "{statement}");
    }
}

/// Go `enableReadOnlyDDLFp`.
fn enable_read_only_ddl() -> tidb_failpoint::Guard {
    tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)")
}

const READ_ONLY: &str = "alter database ro read only = 1";
const WAIT: Duration = Duration::from_secs(10);

/// A failpoint call whose first matching goroutine stops there until this is
/// dropped.
struct Pause {
    reached: Receiver<()>,
    _resume: tidb_goruntime::chan::Sender<()>,
    _hook: tidb_failpoint::Guard,
}

fn pause_first(failpoint: &str, matches: impl Fn(&mut dyn std::any::Any) -> bool + Send + Sync + 'static) -> Pause {
    let (reached_tx, reached) = tidb_goruntime::chan::unbounded();
    let (resume, resumed) = tidb_goruntime::chan::unbounded::<()>();
    let reached_tx = tidb_goruntime::sync::Mutex::new(Some((reached_tx, resumed)));
    let hook = tidb_failpoint::enable_call_for_test(failpoint, move |arg| {
        if !matches(arg) {
            return;
        }
        let first = reached_tx.lock().unwrap().take();
        if let Some((reached, resumed)) = first {
            let _ = reached.send(());
            let _ = resumed.recv_timeout(WAIT * 2);
        }
    });
    Pause { reached, _resume: resume, _hook: hook }
}

impl Pause {
    fn wait(&self, what: &str) {
        self.reached.recv_timeout(WAIT).unwrap_or_else(|_| panic!("{what} was not reached"));
    }
}

/// Each set of transactions the drain finds open.
fn drain_scans() -> (Receiver<BTreeSet<i64>>, tidb_failpoint::Guard) {
    let (scanned, scans) = tidb_goruntime::chan::unbounded();
    let hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", move |ids| {
        let _ = scanned.send(ids.downcast_ref::<BTreeSet<i64>>().expect("Go's transaction IDs").clone());
    });
    (scans, hook)
}

/// Waits for a scan that finds an open transaction `wanted` accepts.
fn wait_scan(scans: &Receiver<BTreeSet<i64>>, wanted: impl Fn(&BTreeSet<i64>) -> bool) {
    loop {
        if wanted(&scans.recv_timeout(WAIT).expect("the drain sees the open transaction")) {
            return;
        }
    }
}

fn log_in(tk: &mut Session, user: &str) {
    tk.set_user(tidb_parser::auth::UserIdentity::authenticated(user, "%", user, "%"));
}

fn code(tk: &mut Session, sql: &str) -> u16 {
    error(tk, sql).code
}

fn metadata_lock_off(tk: &mut Session) -> bool {
    if tidb_config_kerneltype::is_next_gen() {
        return false; // "MDL is always enabled in nextgen"
    }
    rows(tk, "set global tidb_enable_metadata_lock = 0");
    true
}

/// Go `TestSchemaReadOnlyReviewRegressions/CreateViewDraining`: CREATE VIEW
/// commits the user's transaction, and what it read to resolve its SELECT
/// does not hold a read-only transition; the transition refuses its job
/// unless the account may write a read-only database.
#[test]
fn test_schema_read_only_create_view_draining() {
    for mdl in [true, false] {
        for bypass in [false, true] {
            let _fp = enable_read_only_ddl();
            let (stack, _users) = cop_backed_stack();
            let factory = &stack.factory;
            let mut admin = session(&stack, 200);
            exec_all(&mut admin, &["create database ro", "create table ro.t(a int)", "create user viewer", "grant all on *.* to viewer"]);
            if !mdl && !metadata_lock_off(&mut admin) {
                continue;
            }
            if bypass {
                rows(&mut admin, "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to viewer");
            }
            let pause = pause_first("github.com/pingcap/tidb/pkg/executor/afterCreateViewPreprocess", |_| true);
            tidb_goruntime::thread::scope(|scope| {
                let view = scope.spawn(|| {
                    let mut view = factory.open_session(session_context(201)).expect("session opens");
                    log_in(&mut view, "viewer");
                    exec_all(&mut view, &["set autocommit = 0", "insert into ro.t values (1)"]);
                    exec_to_err(&mut view, "create view ro.v as select * from ro.t").map(|error| error.code)
                });
                pause.wait("CREATE VIEW's preprocessing");
                assert_eq!(q(&mut admin, "select * from ro.t"), [["1"]], "the DDL committed the user's transaction");
                let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(202)).unwrap(), READ_ONLY));
                // This port resolves the SELECT without a transaction, so
                // the transition need not wait for the paused statement.
                alter.join().expect("the transition finishes");
                drop(pause);
                let refused = view.join().expect("CREATE VIEW answers");
                if bypass {
                    assert_eq!(refused, None, "mdl={mdl}");
                    assert_eq!(q(&mut admin, "select * from ro.v"), [["1"]]);
                } else {
                    assert_eq!(refused, Some(3989), "mdl={mdl}");
                    assert_eq!(q(&mut admin, "show full tables from ro"), [["t", "BASE TABLE"]]);
                }
            });
            assert_eq!(code(&mut admin, "insert into ro.t values (2)"), 3989);
            if !mdl {
                rows(&mut admin, "set global tidb_enable_metadata_lock = 1");
            }
        }
    }
}

/// Go `…/ImportModeTransition`: "An already-submitted physical import is not
/// part of read-only draining", and "Completion must still release import
/// mode after the database becomes read-only".
#[test]
fn test_schema_read_only_import_mode_transition() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut admin = session(&stack, 205);
    exec_all(&mut admin, &["create database ro", "create table ro.t(id int primary key)"]);
    let table_mode = |mode| {
        let latest = stack.factory.catalog.get_latest();
        let db = latest.schema_by_name("ro").expect("the database").read().id;
        let table = latest.table_info_by_name("ro", "t").expect("the table").1.read().id;
        stack.factory.ddl.alter_table_mode(mode, db, table, &tidb_sessionctx::StmtContext::for_query()).expect("the mode changes");
    };
    table_mode(tidb_model::TableMode::IMPORT);
    rows(&mut admin, READ_ONLY);
    table_mode(tidb_model::TableMode::NORMAL);
    assert!(rows(&mut admin, "select * from ro.t").is_empty());
    assert_eq!(code(&mut admin, "import into ro.t from ''"), 3989);
    assert_eq!(code(&mut admin, "insert into ro.t values(1)"), 3989);
}

/// Go `…/SequenceWriteDraining`: a sequence write past its read-only check
/// holds the transition until its transaction ends.
#[test]
fn test_schema_read_only_sequence_write_draining() {
    for (sql, next) in [
        ("select nextval(ro.s)", "2"),
        ("select setval(ro.s, 100)", "101"),
        ("select nextval(ro.s) from ro.t where id = 1", "2"),
        ("select setval(ro.s, 100) from ro.t where id = 1", "101"),
    ] {
        let _fp = enable_read_only_ddl();
        let (stack, _users) = cop_backed_stack();
        let factory = &stack.factory;
        let mut tk = session(&stack, 210);
        exec_all(&mut tk, &[
            "create database ro",
            "create sequence ro.s nocache",
            "create table ro.t(id int primary key)",
            "insert into ro.t values (1)",
        ]);
        let pause = pause_first("github.com/pingcap/tidb/pkg/expression/sessionexpr/afterSequenceReadOnlyCheck", |_| true);
        tidb_goruntime::thread::scope(|scope| {
            let write = scope.spawn(|| exec_to_err(&mut factory.open_session(session_context(211)).unwrap(), sql).map(|error| error.message));
            pause.wait("the sequence's read-only check");
            let (scans, _hook) = drain_scans();
            let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(212)).unwrap(), READ_ONLY));
            wait_scan(&scans, |ids| !ids.is_empty());
            assert!(!alter.is_finished(), "{sql}: the transition finished while the sequence write was paused");
            drop(pause);
            assert_eq!(write.join().expect("the write answers"), None, "{sql}");
            alter.join().expect("the transition finishes");
        });
        assert_eq!(code(&mut tk, sql), 3989, "{sql}");
        rows(&mut tk, "alter database ro read only = 0");
        assert_eq!(q(&mut tk, "select nextval(ro.s)"), [[next]], "{sql}");
    }
}

/// Go `…/SequenceParallelProjection`: parallel projection workers activate
/// one transaction.
#[test]
fn test_schema_read_only_sequence_parallel_projection() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 215);
    exec_all(&mut tk, &[
        "create database ro",
        "create sequence ro.s",
        "set tidb_max_chunk_size = 32",
        "set tidb_projection_concurrency = 4",
    ]);
    let inputs: Vec<String> = (0..128).map(|n| format!("select {n} as n")).collect();
    let taken = rows(&mut tk, &format!("select nextval(ro.s) from ({}) d", inputs.join(" union all ")));
    assert_eq!(taken.len(), inputs.len());
    assert_eq!(q(&mut tk, "select nextval(ro.s)"), [["129"]]);
}

/// A statement whose transaction starts only after the transition finished
/// writes nothing. `failpoint` stops the statement of connection 221.
fn assert_late_activation(mdl: bool, failpoint: &str, sql: &str, refusal: &str) {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut tk = session(&stack, 220);
    exec_all(&mut tk, &["create database ro", "create table ro.t(a int)", "create sequence ro.s nocache"]);
    if !mdl && !metadata_lock_off(&mut tk) {
        return;
    }
    let pause = pause_first(failpoint, |arg| {
        arg.downcast_ref::<u64>().is_some_and(|connection| *connection == 221)
            || arg.downcast_ref::<String>().is_some_and(|database| database == "ro")
    });
    tidb_goruntime::thread::scope(|scope| {
        let write = scope.spawn(|| exec_to_err(&mut factory.open_session(session_context(221)).unwrap(), sql).map(|error| error.message));
        pause.wait("the statement's transaction activation");
        let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(222)).unwrap(), READ_ONLY));
        alter.join().expect("the transition does not wait for a transaction that has not started");
        drop(pause);
        let refused = write.join().expect("the write answers").expect("the write is refused");
        assert!(refused.contains(refusal), "{sql}: {refused}");
    });
    assert!(rows(&mut tk, "select * from ro.t").is_empty());
    rows(&mut tk, "alter database ro read only = 0");
    assert_eq!(q(&mut tk, "select nextval(ro.s)"), [["1"]]);
    if !mdl {
        rows(&mut tk, "set global tidb_enable_metadata_lock = 1");
    }
}

const BEFORE_ACTIVATE: &str = "github.com/pingcap/tidb/pkg/sessiontxn/isolation/beforeActivateTxnForSchemaReadOnly";

/// Go `…/SequenceLateActivation`.
#[test]
fn test_schema_read_only_sequence_late_activation() {
    assert_late_activation(true, BEFORE_ACTIVATE, "select nextval(ro.s)", "read only");
}

/// Go `…/MDLOnLazyTransaction`.
#[test]
fn test_schema_read_only_mdl_on_lazy_transaction() {
    assert_late_activation(true, BEFORE_ACTIVATE, "insert into ro.t values (1)", "read only state has changed");
}

/// Go `TestSchemaReadOnlyTransitions/MDLOffLazyTransaction`.
#[test]
fn test_schema_read_only_mdl_off_lazy_transaction() {
    assert_late_activation(
        false,
        "github.com/pingcap/tidb/pkg/planner/core/afterCheckSchemaReadOnlyWithoutMDL",
        "insert into ro.t values (1)",
        "read only state has changed",
    );
}

/// Go `…/LockQueryBlockTargets` and `…/ExplicitLockTargets`: only the tables
/// a query block locks must be writable.
#[test]
fn test_schema_read_only_lock_targets() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 225);
    exec_all(&mut tk, &[
        "create database ro",
        "create database rw",
        "create table ro.t(id int primary key)",
        "create table rw.t(id int primary key)",
        "insert into ro.t values (1)",
        "insert into rw.t values (1)",
        READ_ONLY,
        "begin pessimistic",
    ]);
    for sql in [
        "with c as (select 1 as k) select t.id from ro.t as t cross join c for update of c",
        "select n.id from rw.t n join (select id from ro.t for update) d on n.id = d.id for update",
        "select n.id from ro.t n join (select id from rw.t) d on n.id = d.id for update",
        "select a.id from rw.t a join ro.t b on a.id = b.id for update of b",
    ] {
        assert_eq!(code(&mut tk, sql), 3989, "{sql}");
    }
    rows(&mut tk, "prepare lock_rw from 'select a.id from rw.t a join ro.t b on a.id = b.id for update of a'");
    for sql in [
        "select n.id from rw.t n join (select id from ro.t) d on n.id = d.id for update",
        "select * from (select id from ro.t) d for update",
        "select a.id from rw.t a join ro.t b on a.id = b.id for update of a",
        "execute lock_rw",
    ] {
        assert_eq!(q(&mut tk, sql), [["1"]], "{sql}");
    }
    rows(&mut tk, "rollback");
}

/// Go `…/PreparedWriterPrivilege`: a cached plan does not keep the privilege
/// of the execution that built it.
#[test]
fn test_schema_read_only_prepared_writer_privilege() {
    for cache in ["ON", "OFF"] {
        for role in [false, true] {
            let _fp = enable_read_only_ddl();
            let (stack, _users) = cop_backed_stack();
            let mut admin = session(&stack, 230);
            let mut writer = session(&stack, 231);
            exec_all(&mut admin, &[
                "create database ro",
                "create table ro.t(id int primary key)",
                "create user 'writer'@'%'",
                "grant insert on ro.* to 'writer'@'%'",
            ]);
            let grantee = if role { "'replica_writer'" } else { "'writer'@'%'" };
            if role {
                exec_all(&mut admin, &["create role 'replica_writer'", "grant 'replica_writer' to 'writer'@'%'"]);
            }
            rows(&mut admin, &format!("grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to {grantee}"));
            log_in(&mut writer, "writer");
            if role {
                rows(&mut writer, "set role 'replica_writer'");
            }
            rows(&mut writer, &format!("set tidb_enable_prepared_plan_cache = {cache}"));
            rows(&mut admin, READ_ONLY);
            exec_all(&mut writer, &[
                "prepare ins from 'insert into ro.t values (?)'",
                "prepare explain_write from 'explain insert into ro.t values (99)'",
                "set @id = 1",
                "execute ins using @id",
                "set @id = 2",
                "execute ins using @id",
            ]);
            assert_eq!(q(&mut writer, "select @@last_plan_from_cache"), [[if cache == "ON" { "1" } else { "0" }]]);
            if role {
                rows(&mut writer, "set role none");
            } else {
                rows(&mut admin, &format!("revoke RESTRICTED_REPLICA_WRITER_ADMIN on *.* from {grantee}"));
            }
            rows(&mut writer, "set @id = 3");
            assert_eq!(code(&mut writer, "execute ins using @id"), 3989, "cache={cache} role={role}");
            assert_eq!(code(&mut writer, "execute explain_write"), 3989, "cache={cache} role={role}");
            assert_eq!(q(&mut admin, "select * from ro.t"), [["1"], ["2"]]);
        }
    }
}

/// Go `…/PreparedReadOnlyErrorCode`.
#[test]
fn test_schema_read_only_prepared_error_code() {
    for cache in ["ON", "OFF"] {
        let _fp = enable_read_only_ddl();
        let (stack, _users) = cop_backed_stack();
        let mut tk = session(&stack, 235);
        rows(&mut tk, &format!("set tidb_enable_prepared_plan_cache = {cache}"));
        exec_all(&mut tk, &["create database ro", "create table ro.t(id int primary key, v int)"]);
        let statements = [
            "insert into ro.t values (?, 1)",
            "update ro.t set v = 2 where id = ?",
            "delete from ro.t where id = ?",
            "select * from ro.t where id = ? for update",
            "truncate table ro.t",
            "drop database ro",
            "alter database ro charset gbk",
            "create table ro.new_table(id int)",
            "drop table ro.t",
            "alter table ro.t add column extra int",
        ];
        for (i, sql) in statements.iter().enumerate() {
            rows(&mut tk, &format!("prepare stmt{i} from '{sql}'"));
        }
        for id in [1, 2] {
            rows(&mut tk, &format!("set @id = {id}"));
            rows(&mut tk, "execute stmt0 using @id");
        }
        assert_eq!(q(&mut tk, "select @@last_plan_from_cache"), [[if cache == "ON" { "1" } else { "0" }]]);
        exec_all(&mut tk, &["set @id = 3", READ_ONLY]);
        for (i, sql) in statements.iter().enumerate() {
            let using = if i < 4 { " using @id" } else { "" };
            assert_eq!(code(&mut tk, &format!("execute stmt{i}{using}")), 3989, "cache={cache}: {sql}");
        }
        assert_eq!(q(&mut tk, "select * from ro.t order by id"), [["1", "1"], ["2", "1"]]);
        exec_all(&mut tk, &["alter database ro read only = 0", "execute stmt0 using @id"]);
        assert_eq!(q(&mut tk, "select * from ro.t order by id"), [["1", "1"], ["2", "1"], ["3", "1"]]);
        // Unrelated column and schema errors must retain their original codes.
        exec_all(&mut tk, &["prepare select_stmt from 'select v from ro.t'", "alter table ro.t drop column v"]);
        assert_eq!(code(&mut tk, "execute select_stmt"), 1054);
        rows(&mut tk, "drop table ro.t");
        assert_eq!(code(&mut tk, "execute select_stmt"), 8113);
    }
}

/// Go `…/BatchTransactionPolling`: "one poll must confirm all completed
/// transactions" and "polling must not return unrelated active transactions".
#[test]
fn test_schema_read_only_batch_transaction_polling() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut tk = session(&stack, 240);
    exec_all(&mut tk, &["create database ro", "create table ro.t(id int primary key)", "create table test.unrelated(id int)"]);
    let mut unrelated = session(&stack, 241);
    exec_all(&mut unrelated, &["begin optimistic", "select * from test.unrelated"]);
    let mut txns: Vec<Session> = (0..4_u64)
        .map(|i| {
            let mut txn = session(&stack, 242 + i);
            exec_all(&mut txn, &["begin optimistic", &format!("insert into ro.t values ({i})")]);
            txn
        })
        .collect();
    let (scanned_tx, scanned) = tidb_goruntime::chan::unbounded();
    let (resume, resumed) = tidb_goruntime::chan::unbounded::<()>();
    let first = tidb_goruntime::sync::Mutex::new(Some((scanned_tx, resumed)));
    let polls = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&polls);
    let _scan = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterReadOnlyTxnQuery", move |scan| {
        let scan = scan.downcast_ref::<tidb_ddl::cluster_ddl::schema::ReadOnlyTxnScan>().expect("Go's scan");
        if scan.sql.starts_with("SELECT RELATED_TABLE_IDS") {
            let first = first.lock().unwrap().take();
            if let Some((scanned, resumed)) = first {
                let _ = scanned.send(());
                let _ = resumed.recv_timeout(WAIT);
            }
        } else if scan.sql.starts_with("SELECT ID ") {
            seen.lock().unwrap().push(scan.rows.len());
        }
    });
    tidb_goruntime::thread::scope(|scope| {
        let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(249)).unwrap(), READ_ONLY));
        scanned.recv_timeout(WAIT).expect("the read-only transaction scan runs");
        for txn in &mut txns {
            rows(txn, "commit");
        }
        drop(resume);
        alter.join().expect("the transition finishes");
    });
    assert_eq!(*polls.lock().unwrap(), [0]);
    rows(&mut unrelated, "rollback");
}

/// Go `…/QueuedDDL`: a job queued behind the transition is refused, unless
/// its account may write a read-only database.
#[test]
fn test_schema_read_only_queued_ddl() {
    for bypass in [false, true] {
        let _fp = enable_read_only_ddl();
        let (stack, _users) = cop_backed_stack();
        let factory = &stack.factory;
        let mut admin = session(&stack, 250);
        exec_all(&mut admin, &["create database ro", "create user creator", "grant all on *.* to creator"]);
        if bypass {
            rows(&mut admin, "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to creator");
        }
        let pause = pause_first("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", |job| {
            job.downcast_ref::<tidb_model::Job>().expect("Go's job").type_ == tidb_model::ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY
        });
        tidb_goruntime::thread::scope(|scope| {
            let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(251)).unwrap(), READ_ONLY));
            pause.wait("the read-only job");
            let create = scope.spawn(|| {
                let mut create = factory.open_session(session_context(252)).unwrap();
                log_in(&mut create, "creator");
                exec_to_err(&mut create, "create table ro.late(a int)").map(|error| error.code)
            });
            while q(&mut admin, "admin show ddl jobs where db_name = 'ro' and job_type = 'create table'").is_empty() {
                assert!(!create.is_finished(), "CREATE TABLE did not wait for the read-only job");
                tidb_goruntime::proc::sleep(Duration::from_millis(5));
            }
            drop(pause);
            alter.join().expect("the transition finishes");
            assert_eq!(create.join().expect("CREATE TABLE answers"), (!bypass).then_some(3989));
        });
        let want: &[[&str; 1]] = if bypass { &[["late"]] } else { &[] };
        assert_eq!(q(&mut admin, "show tables from ro"), want);
    }
}

/// Go `…/InternalTTLTransaction`: the drain waits for an internal session's
/// transaction, which `TIDB_TRX` hides from users.
#[test]
fn test_schema_read_only_internal_ttl_transaction() {
    use tidb_datatype::DatumRow as _;
    use tidb_ttl::session::Session as _;
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut admin = session(&stack, 255);
    exec_all(&mut admin, &[
        "set global tidb_ttl_job_enable = off",
        "create database ro",
        "create table ro.t(id int primary key, ts datetime) TTL = ts + interval 1 second",
        "insert into ro.t values (1, now() - interval 1 day)",
    ]);
    let (deleted, wait_deleted) = tidb_goruntime::chan::unbounded::<i64>();
    let (resume, resumed) = tidb_goruntime::chan::unbounded::<()>();
    tidb_goruntime::thread::scope(|scope| {
        let ttl = scope.spawn(move || {
            factory.advanced_sys_session_pool().with_session(|pooled| {
                pooled.with_session_context(|context| {
                    let se = tidb_ttl::session::TtlSession::new(
                        tidb_ttl_ttlworker::SctxRef(tidb_ttl_ttlworker::SysSessionContext::ttl_session_context(context)),
                        Box::new(|| {}),
                    );
                    let ctx = tidb_gocontext::Context::background();
                    se.run_in_txn(
                        &ctx,
                        &mut || {
                            se.execute_sql(&ctx, "delete from ro.t where ts < now() - interval 1 second", &[])?;
                            let start_ts = se.execute_sql(&ctx, "select @@tidb_current_ts", &[])?[0].get_string(0);
                            let _ = deleted.send(start_ts.parse().expect("a timestamp"));
                            let _ = resumed.recv_timeout(WAIT * 2);
                            Ok(())
                        },
                        tidb_ttl::session::TxnMode::OPTIMISTIC,
                        None,
                    )
                    .map_err(|error| tidb_syssession::SysSessionError::new(error.0))
                })
            })
        });
        let txn_id = wait_deleted.recv_timeout(WAIT).expect("the TTL DELETE finishes");
        assert!(rows(&mut admin, &format!("select id from information_schema.tidb_trx where id = {txn_id}")).is_empty());
        let (scans, _hook) = drain_scans();
        let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(256)).unwrap(), READ_ONLY));
        // It stays in the drain set across later polls until COMMIT.
        for _ in 0..2 {
            wait_scan(&scans, |ids| ids.contains(&txn_id));
        }
        assert!(!alter.is_finished(), "the transition finished before the TTL COMMIT");
        drop(resume);
        ttl.join().expect("the TTL session ends").expect("the TTL transaction commits");
        alter.join().expect("the transition finishes");
    });
    assert!(rows(&mut admin, "select * from ro.t").is_empty());
}

/// Go `TestSchemaReadOnlyTransitions/ConcurrentRequestsWait`: a second ALTER
/// waits for the transactions the first one waits for.
#[test]
fn test_schema_read_only_concurrent_requests_wait() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut txn = session(&stack, 260);
    exec_all(&mut txn, &["create database ro", "create table ro.t(a int)", "begin optimistic", "insert into ro.t values (1)"]);
    let (scans, _hook) = drain_scans();
    tidb_goruntime::thread::scope(|scope| {
        let first = scope.spawn(|| rows(&mut factory.open_session(session_context(261)).unwrap(), READ_ONLY));
        wait_scan(&scans, |ids| !ids.is_empty());
        let (submitted, wait_submitted) = tidb_goruntime::chan::unbounded();
        let _submitted = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", move |_| {
            let _ = submitted.send(());
        });
        let second = scope.spawn(|| rows(&mut factory.open_session(session_context(262)).unwrap(), READ_ONLY));
        wait_submitted.recv_timeout(WAIT).expect("the second ALTER is submitted");
        assert!(!second.is_finished() && !first.is_finished(), "an ALTER returned before the transaction finished");
        rows(&mut txn, "commit");
        first.join().expect("the first ALTER finishes");
        second.join().expect("the second ALTER finishes");
    });
}

/// Go `…/MDLOffExistingWrite` and `…/MDLOffLateAccess`.
#[test]
fn test_schema_read_only_without_metadata_lock() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut txn = session(&stack, 265);
    let mut other = session(&stack, 266);
    if !metadata_lock_off(&mut other) {
        return;
    }
    exec_all(&mut txn, &[
        "create database ro",
        "create table ro.t(a int)",
        "create table test.anchor(a int)",
        "begin optimistic",
        "insert into ro.t values (1)",
    ]);
    let txn_id: i64 = q(&mut txn, "select @@tidb_current_ts")[0][0].parse().unwrap();
    let (scans, hook) = drain_scans();
    tidb_goruntime::thread::scope(|scope| {
        let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(267)).unwrap(), READ_ONLY));
        wait_scan(&scans, |ids| ids.contains(&txn_id));
        assert!(!alter.is_finished(), "ALTER returned before the existing write ended");
        rows(&mut txn, "commit");
        alter.join().expect("ALTER finishes after COMMIT");
    });
    drop(hook);
    assert_eq!(q(&mut other, "select * from ro.t"), [["1"]]);

    rows(&mut other, "alter database ro read only = 0");
    exec_all(&mut txn, &["begin optimistic", "select * from test.anchor"]);
    rows(&mut other, READ_ONLY);
    assert_eq!(answer(&mut txn, "insert into ro.t values (2)"), "ERR 8028 public schema ro read only state has changed");
    rows(&mut txn, "rollback");
    assert_eq!(q(&mut other, "select * from ro.t"), [["1"]]);
    rows(&mut other, "set global tidb_enable_metadata_lock = 1");
}

/// Go `TestSchemaReadOnlyReplicaWriterSequence`.
#[test]
fn test_schema_read_only_replica_writer_sequence() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut admin = session(&stack, 270);
    let mut writer = session(&stack, 271);
    exec_all(&mut admin, &[
        "create database ro",
        "create sequence ro.s nocache",
        "create table ro.t(id int primary key)",
        "insert into ro.t values (1)",
        "create user 'repl_writer'@'%'",
        "grant all on ro.* to 'repl_writer'@'%'",
    ]);
    log_in(&mut writer, "repl_writer");
    exec_all(&mut writer, &[
        "prepare seq_stmt from 'select nextval(ro.s)'",
        "prepare seq_point_get from 'select nextval(ro.s) from ro.t where id = 1'",
    ]);
    rows(&mut admin, READ_ONLY);
    for sql in ["select nextval(ro.s)", "execute seq_stmt", "execute seq_point_get"] {
        assert_eq!(code(&mut writer, sql), 3989, "{sql}");
    }
    rows(&mut admin, "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'repl_writer'@'%'");
    for (sql, want) in [
        ("execute seq_stmt", "1"),
        ("execute seq_point_get", "2"),
        ("select setval(ro.s, 100)", "100"),
        ("select nextval(ro.s)", "101"),
    ] {
        assert_eq!(q(&mut writer, sql), [[want]], "{sql}");
    }
}

/// Go `TestSchemaReadOnlyReviewFixes/ReleaseTableLock`: a lock taken while
/// the account might write is released after it may not.
#[test]
fn test_schema_read_only_release_table_lock() {
    for release in ["unlock", "disconnect", "cleanup"] {
        let _fp = enable_read_only_ddl();
        tidb_config::config_tree::config::update_global(|config| config.enable_table_lock = true);
        let (stack, _users) = cop_backed_stack();
        let mut admin = session(&stack, 275);
        let mut writer = session(&stack, 276);
        exec_all(&mut admin, &[
            "create database ro",
            "create table ro.t(a int)",
            "create user locker",
            "grant all on ro.* to locker",
            "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to locker",
        ]);
        log_in(&mut writer, "locker");
        rows(&mut admin, READ_ONLY);
        rows(&mut writer, "lock tables ro.t write");
        rows(&mut admin, "revoke RESTRICTED_REPLICA_WRITER_ADMIN on *.* from locker");
        let _writer = match release {
            "unlock" => {
                rows(&mut writer, "unlock tables");
                Some(writer)
            }
            "disconnect" => {
                drop(writer);
                None
            }
            _ => {
                rows(&mut admin, "admin cleanup table lock ro.t");
                Some(writer)
            }
        };
        crate::testkit::eventually("the table lock is released", || {
            let latest = stack.factory.catalog.get_latest();
            let table = latest.table_info_by_name("ro", "t").expect("the table");
            let locked = table.1.read().lock.is_some();
            !locked
        });
        assert!(rows(&mut admin, "select * from ro.t").is_empty(), "{release}");
    }
}

/// Go `…/LocalTemporaryDDL`: the connection's own temporary tables belong to
/// the database too, and the refusal leaves the open transaction alone.
#[test]
fn test_schema_read_only_local_temporary_ddl() {
    for statement in [
        "create temporary table ro.new_tmp(a int)",
        "drop temporary table ro.tmp",
        "drop table test.other_tmp, ro.tmp",
        "truncate table ro.tmp",
    ] {
        let _fp = enable_read_only_ddl();
        let (stack, _users) = cop_backed_stack();
        let mut writer = session(&stack, 280);
        let mut alter = session(&stack, 281);
        exec_all(&mut writer, &[
            "create database ro",
            "create table test.anchor(a int)",
            "create temporary table ro.tmp(a int)",
            "create temporary table test.other_tmp(a int)",
            "insert into ro.tmp values (1)",
            "begin",
            "select * from test.anchor",
        ]);
        rows(&mut alter, READ_ONLY);
        assert_eq!(code(&mut writer, statement), 3989, "{statement}");
        assert_eq!(q(&mut writer, "select * from ro.tmp"), [["1"]], "{statement}");
        assert!(rows(&mut writer, "select * from test.other_tmp").is_empty(), "{statement}");
        rows(&mut writer, "rollback");
    }
}

/// Go `…/LocalTemporaryTableMDL{true,false}`.
#[test]
fn test_schema_read_only_local_temporary_table_writes() {
    for mdl in [false, true] {
        let _fp = enable_read_only_ddl();
        let (stack, _users) = cop_backed_stack();
        let mut writer = session(&stack, 285);
        let mut alter = session(&stack, 286);
        if !mdl && !metadata_lock_off(&mut alter) {
            continue;
        }
        exec_all(&mut writer, &[
            "create database ro",
            "create table test.anchor(a int)",
            "create temporary table ro.tmp(a int)",
            "insert into ro.tmp values (1)",
            "begin optimistic",
            "select * from test.anchor",
        ]);
        rows(&mut alter, READ_ONLY);
        for sql in [
            "load data local infile 'temporary.csv' into table ro.tmp",
            "insert into ro.tmp values (2)",
            "replace into ro.tmp values (2)",
            "insert into ro.tmp select a from test.anchor",
            "update ro.tmp set a = 2",
            "update ro.tmp x set x.a = 2",
            "update ro.tmp set ro.tmp.a = 2",
            "delete from ro.tmp",
            "delete x from ro.tmp x",
        ] {
            assert_eq!(code(&mut writer, sql), 3989, "mdl={mdl}: {sql}");
        }
        rows(&mut writer, "update test.anchor a join ro.tmp t set a.a = t.a");
        assert_eq!(q(&mut writer, "select * from ro.tmp"), [["1"]]);
        rows(&mut writer, "rollback");
        if !mdl {
            rows(&mut alter, "set global tidb_enable_metadata_lock = 1");
        }
    }
}

/// Go `…/ScopedForeignKey` and `…/InternalAuthorizationScope`: an internal
/// authorization covers the databases it names, cascades included.
#[test]
fn test_schema_read_only_internal_authorization_scope() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 290);
    exec_all(&mut tk, &["create database ro", "create database other", "create table ro.t(a int)", "create table other.t(a int)"]);
    for (i, statement) in [
        "replace into ro.pN values (1)",
        "update ro.pN set id = 2",
        "delete from ro.pN",
        "insert into ro.pN values (1) on duplicate key update id = 2",
    ]
    .iter()
    .enumerate()
    {
        for (n, child) in [(2 * i, "ro"), (2 * i + 1, "other")] {
            let statement = statement.replace("pN", &format!("p{n}"));
            exec_all(&mut tk, &[
                &format!("create table ro.p{n}(id int primary key)"),
                &format!("create table {child}.c{n}(id int, foreign key(id) references ro.p{n}(id) on delete cascade on update cascade)"),
                &format!("insert into ro.p{n} values (1)"),
                &format!("insert into {child}.c{n} values (1)"),
                READ_ONLY,
                "alter database other read only = 1",
            ]);
            tk.vars.schema_read_only_bypass = vec!["ro".to_owned()];
            let refused = exec_to_err(&mut tk, &statement).map(|error| error.code);
            assert_eq!(refused, (child == "other").then_some(3989), "{child}: {statement}");
            if child == "other" {
                assert_eq!(q(&mut tk, &format!("select * from other.c{n}")), [["1"]], "{statement}");
            }
            tk.vars.schema_read_only_bypass.clear();
            exec_all(&mut tk, &["alter database ro read only = 0", "alter database other read only = 0"]);
        }
    }
    exec_all(&mut tk, &[READ_ONLY, "alter database other read only = 1"]);
    for (bypass, refused) in [("ro", ["other"].as_slice()), ("other", &["ro"]), ("", &["ro", "other"])] {
        tk.vars.schema_read_only_bypass = vec![bypass.to_owned()];
        for database in ["ro", "other"] {
            let error = exec_to_err(&mut tk, &format!("insert into {database}.t values (1)")).map(|error| error.code);
            assert_eq!(error, refused.contains(&database).then_some(3989), "bypass {bypass}: {database}");
        }
    }
}

/// Go `…/IndexMaintenance`.
#[test]
fn test_schema_read_only_index_maintenance() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 295);
    exec_all(&mut tk, &[
        "create database ro",
        "create table ro.t(a int, index idx(a))",
        "create table ro.p(a int, index idx(a)) partition by hash(a) partitions 2",
        "insert into ro.t values (1)",
        "insert into ro.p values (1)",
        READ_ONLY,
    ]);
    for table in ["ro.t", "ro.p"] {
        assert_eq!(code(&mut tk, &format!("admin recover index {table} idx")), 3989, "{table}");
        assert_eq!(code(&mut tk, &format!("admin cleanup index {table} idx")), 3989, "{table}");
        rows(&mut tk, &format!("admin check table {table}"));
    }
    rows(&mut tk, "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'root'@'%'");
    for table in ["ro.t", "ro.p"] {
        assert_eq!(q(&mut tk, &format!("admin recover index {table} idx")), [["0", "1"]], "{table}");
        assert_eq!(q(&mut tk, &format!("admin cleanup index {table} idx")), [["0"]], "{table}");
    }
}

/// Go `…/PurgeEntry`, `…/Refresh_*`, `…/NativeMaterializedViewDDL` and
/// `…/MaterializedViewAttributes`: the statement is refused, and with the
/// privilege its internal sessions may write the database too.
#[test]
fn test_schema_read_only_materialized_views() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 300);
    exec_all(&mut tk, &[
        "set tidb_mview_enable = on",
        "create database ro",
        "create table ro.t(a int not null, b int)",
        "create table ro.nolog(a int not null, b int)",
        "insert into ro.t values (1, 1)",
        "create materialized view log on ro.t(a)",
        "create materialized view ro.mv(a, cnt) as select a, count(1) from ro.t group by a",
        "insert into ro.t values (2, 2)",
        READ_ONLY,
    ]);
    let tables = q(&mut tk, "show tables from ro");
    for sql in [
        "create materialized view ro.mv2(a, cnt) as select a, count(1) from ro.t group by a",
        "create materialized view log on ro.nolog(a)",
        "drop materialized view ro.mv",
        "drop materialized view log on ro.t",
        "alter materialized view log on ro.t add column (b)",
    ] {
        assert_eq!(code(&mut tk, &format!("prepare mv_ddl from '{sql}'")), 3989, "prepare {sql}");
        assert_eq!(code(&mut tk, sql), 3989, "{sql}");
    }
    let attributes = "alter materialized view ro.mv attributes='mview_alert_warning=5,mview_alert_overdue=10,mview_alert_refresh_failed=yes'";
    assert_eq!(code(&mut tk, attributes), 3989);
    assert_eq!(q(&mut tk, "show tables from ro"), tables);
    let methods = ["fast", "complete delta apply", "complete out of place"];
    for method in methods {
        assert_eq!(code(&mut tk, &format!("refresh materialized view ro.mv {method}")), 3989, "{method}");
        assert_eq!(q(&mut tk, "select * from ro.mv order by a"), [["1", "1"]], "{method}");
    }
    assert_eq!(code(&mut tk, "purge materialized view log on ro.t"), 3989);

    rows(&mut tk, "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'root'@'%'");
    for (i, method) in methods.iter().enumerate() {
        let refresh = format!("refresh materialized view ro.mv {method}");
        exec_all(&mut tk, &[&format!("insert into ro.t values ({}, 0)", 10 + i), "set autocommit = 0", &refresh]);
        assert_eq!(q(&mut tk, "select @@tidb_current_ts = 0"), [["1"]], "{method}");
        if *method == "fast" {
            rows(&mut tk, &format!("prepare refresh_stmt from '{refresh}'"));
            exec_all(&mut tk, &["execute refresh_stmt", "deallocate prepare refresh_stmt"]);
            assert_eq!(q(&mut tk, "select @@tidb_current_ts = 0"), [["1"]]);
        }
        assert_eq!(q(&mut tk, "select count(*) from ro.mv"), [[(3 + i).to_string()]], "{method}");
        exec_all(&mut tk, &["rollback", "set autocommit = 1"]);
    }
    rows(&mut tk, "purge materialized view log on ro.t");
    assert_eq!(q(&mut tk, "select count(*) from ro.`$mlog$t`"), [["0"]]);
    rows(&mut tk, "drop materialized view ro.mv");
    rows(&mut tk, "revoke RESTRICTED_REPLICA_WRITER_ADMIN on *.* from 'root'@'%'");
    assert_eq!(code(&mut tk, "purge materialized view log on ro.t"), 3989);
}

/// Go `…/RefreshTransitionDraining`: a refresh whose transaction is open
/// holds the transition, then fails.
#[test]
fn test_schema_read_only_refresh_transition_draining() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut tk = session(&stack, 305);
    exec_all(&mut tk, &[
        "set tidb_mview_enable = on",
        "create database ro",
        "create table ro.t(a int not null)",
        "insert into ro.t values (1)",
        "create materialized view log on ro.t(a)",
        "create materialized view ro.mv(a, cnt) as select a, count(1) from ro.t group by a",
        "insert into ro.t values (2)",
    ]);
    let pause = pause_first("github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterAcquireAdvisoryLock", |_| true);
    tidb_goruntime::thread::scope(|scope| {
        let refresh = scope.spawn(|| {
            let mut writer = factory.open_session(session_context(306)).unwrap();
            exec_all(&mut writer, &["set tidb_mview_enable = on", "set autocommit = 0"]);
            let refused = exec_to_err(&mut writer, "refresh materialized view ro.mv fast").is_some();
            (refused, q(&mut writer, "select @@tidb_current_ts = 0"))
        });
        pause.wait("the refresh");
        let (scans, _hook) = drain_scans();
        let alter = scope.spawn(|| rows(&mut factory.open_session(session_context(307)).unwrap(), READ_ONLY));
        wait_scan(&scans, |ids| !ids.is_empty());
        drop(pause);
        assert_eq!(refresh.join().expect("the refresh answers"), (true, vec![vec!["1".to_owned()]]));
        alter.join().expect("the transition finishes");
    });
    assert_eq!(q(&mut tk, "select * from ro.mv order by a"), [["1", "1"]]);
}

/// Go `…/CreateMaterializedViewReplicaWriter`: the build session of the job
/// may write the read-only database for the account that submitted it, which
/// no user variable can claim.
#[test]
fn test_schema_read_only_create_materialized_view_replica_writer() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut admin = session(&stack, 310);
    let mut writer = session(&stack, 311);
    exec_all(&mut admin, &[
        "set tidb_mview_enable = on",
        "create database ro",
        "create table ro.t(a int not null)",
        "insert into ro.t values (1), (1), (2)",
        "create materialized view log on ro.t(a)",
        "create user 'writer'@'%'",
        "grant select, create view on ro.* to 'writer'@'%'",
    ]);
    log_in(&mut writer, "writer");
    rows(&mut writer, "set tidb_mview_enable = on");
    assert_eq!(code(&mut writer, "set @@session.__tidb_mview_build_read_only_schema = 'ro'"), 1193);
    rows(&mut writer, "set @__tidb_mview_build_read_only_schema = 'ro'");
    let checked = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&checked);
    let _step = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |job| {
        let job = job.downcast_ref::<tidb_model::Job>().expect("Go's job");
        if job.type_ == tidb_model::ActionType::ACTION_CREATE_MATERIALIZED_VIEW {
            let vars = job.session_vars.as_ref().expect("the job's variables").read();
            let schema = vars.iter().find(|(name, _)| name.to_string() == "__tidb_mview_build_read_only_schema");
            let entry = (job.table_name.to_string(), schema.map(|(_, schema)| schema.to_string()));
            let mut seen = seen.lock().unwrap();
            if !seen.contains(&entry) {
                seen.push(entry);
            }
        }
    });
    rows(&mut writer, "create materialized view ro.mv_untrusted(a, cnt) as select a, count(1) from ro.t group by a");
    rows(&mut admin, READ_ONLY);
    let sql = "create materialized view ro.mv(a, cnt) as select a, count(1) from ro.t group by a";
    assert_eq!(code(&mut writer, sql), 3989);
    rows(&mut admin, "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'writer'@'%'");
    rows(&mut writer, sql);
    assert_eq!(
        *checked.lock().unwrap(),
        [("mv_untrusted".to_owned(), None), ("mv".to_owned(), Some("ro".to_owned()))]
    );
    assert_eq!(q(&mut writer, "select * from ro.mv order by a"), [["1", "2"], ["2", "1"]]);
    rows(&mut admin, "revoke RESTRICTED_REPLICA_WRITER_ADMIN on *.* from 'writer'@'%'");
    assert_eq!(code(&mut writer, &sql.replace("ro.mv(", "ro.mv_denied(")), 3989);
}

/// Go `…/LegacyImportJob`: an unfinished import job of the database does not
/// change either answer.
#[test]
fn test_schema_read_only_legacy_import_job() {
    let _fp = enable_read_only_ddl();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 315);
    exec_all(&mut tk, &["create database Ro", "create table Ro.t(a int)"]);
    let id = stack.factory.catalog.get_latest().table_info_by_name("ro", "t").expect("the table").1.read().id;
    exec_all(&mut tk, &[
        &format!(
            "insert into mysql.tidb_import_jobs(table_schema,table_name,table_id,created_by,parameters,source_file_size,status,step) \
             values ('ro','t',{id},'root','{{}}',1,'pending','')"
        ),
        READ_ONLY,
    ]);
    assert_eq!(code(&mut tk, "import into ro.t from ''"), 3989);
    exec_all(&mut tk, &[
        "alter database ro read only = 0",
        "update mysql.tidb_import_jobs set status = 'running', step = 'global-sorting'",
        READ_ONLY,
    ]);
}
