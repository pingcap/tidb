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
    let (scanned, observed) = std::sync::mpsc::channel();
    let _scan = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", move |ids| {
        if let Some(ids) = ids.downcast_ref::<std::collections::BTreeSet<i64>>() {
            if ids.len() == 1 && ids.contains(&txn_id) {
                let _ = scanned.send(());
            }
        }
    });
    std::thread::scope(|scope| {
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
