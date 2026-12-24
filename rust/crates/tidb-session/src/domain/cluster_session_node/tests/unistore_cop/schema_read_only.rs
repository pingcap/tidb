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

use super::*;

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
                factory
                    .meta_store
                    .get()
                    .unwrap()
                    .run_in_new_txn(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL, false, &mut |txn| {
                        let meta = tidb_meta::transaction::Mutator::new(txn);
                        let db = meta.database(schema_id)?;
                        let version = meta.schema_version()?;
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
            if let Some(scan) = scan.downcast_mut::<tidb_ddl::cluster_ddl::alter_schema::ReadOnlyTxnScan>() {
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
