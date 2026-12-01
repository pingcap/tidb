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

//! Go `pkg/sessiontxn/txn_context_test.go`, on the mock store through the
//! session, as Go's testkit runs it: each statement's path records
//! (`sessiontxn.RecordAssert`) and the information schema its transaction
//! uses (`AssertTxnManagerInfoSchema`, which panics on a mismatch).

use crate::support::testkit::*;

/// Go `setupTxnContextTest`'s failpoints, disabled when dropped.
struct TxnContextFailpoints(#[allow(dead_code)] Vec<tidb_failpoint::Guard>);

/// Go `setupTxnContextTest`: the failpoints, and `t1`, `t2` and a local
/// temporary table `tmp` in `test`.
fn setup_txn_context_test() -> (TestKit, TxnContextFailpoints) {
    let failpoints = [
        "github.com/pingcap/tidb/pkg/executor/assertTxnManagerInCompile",
        "github.com/pingcap/tidb/pkg/executor/assertTxnManagerAfterBuildExecutor",
        "github.com/pingcap/tidb/pkg/executor/assertTxnManagerAfterPessimisticLockErrorRetry",
        "github.com/pingcap/tidb/pkg/session/assertTxnManagerInRunStmt",
    ]
    .map(|name| tidb_failpoint::enable_for_test(name, "return"))
    .into();
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1,t2");
    tk.must_exec("create table t1 (id int primary key, v int)");
    tk.must_exec("insert into t1 values(1, 10)");
    tk.must_exec("create table t2 (id int)");
    tk.must_exec("create temporary table tmp (id int)");
    tk.must_exec("insert into tmp values(10)");
    (tk, TxnContextFailpoints(failpoints))
}

/// Go `normalPathRecords`.
const NORMAL_PATH_RECORDS: [&str; 3] =
    ["assertTxnManagerInCompile", "assertTxnManagerInRunStmt", "assertTxnManagerAfterBuildExecutor"];

/// Go `doWithCheckPath`: `f` runs with the records cleared, and leaves
/// every name in `names`.
fn do_with_check_path(tk: &mut TestKit, names: &[&str], f: impl FnOnce(&mut TestKit)) {
    tk.session().clear_assert_records();
    f(tk);
    let records = tk.session().assert_records().cloned().expect("txn-manager path records missing");
    for name in names {
        assert!(records.contains(*name), "'{name}' not in record: {records:?}");
    }
}

/// Go `se.SetValue(sessiontxn.AssertTxnInfoSchemaKey, is)`.
fn expect_info_schema(tk: &mut TestKit, version: u64) {
    tk.session().set_assert_txn_info_schema(Some(version as i64));
}

/// Go `TestTxnContextForSimpleCases`.
#[test]
fn test_txn_context_for_simple_cases() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");

    let is1 = setup.schema_version();
    expect_info_schema(&mut tk, is1);
    // test for write
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| tk.must_exec("insert into t2 (id) values(3)"));
    // test for select
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    // test for select for update
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update").check(["1 10"]);
    });

    tk2.must_exec("alter table t2 add column(c1 int)");
    let is2 = setup.schema_version();
    assert!(is2 > is1);

    expect_info_schema(&mut tk, is2);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
}

/// Go `TestTxnContextInExplicitTxn`.
#[test]
fn test_txn_context_in_explicit_txn() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("set global tidb_enable_metadata_lock=0");
    tk.must_exec("use test");
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");

    let is1 = setup.schema_version();
    expect_info_schema(&mut tk, is1);

    tk.must_exec("begin");
    let statements = |tk: &mut TestKit| {
        // test for write
        do_with_check_path(tk, &NORMAL_PATH_RECORDS, |tk| tk.must_exec("insert into t2 (id) values(2)"));
        // test for select
        do_with_check_path(tk, &NORMAL_PATH_RECORDS, |tk| {
            tk.must_query("select * from t1 where id=1").check(["1 10"]);
        });
        // test for select for update
        do_with_check_path(tk, &NORMAL_PATH_RECORDS, |tk| {
            tk.must_query("select * from t1 where id=1 for update").check(["1 10"]);
        });
    };
    statements(&mut tk);

    // info schema changed when txn not finish, the info schema in old txn should not change
    tk2.must_exec("alter table t2 add column(c1 int)");
    let is2 = setup.schema_version();
    assert!(is2 > is1);
    statements(&mut tk);

    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_get_err_code("commit", 8028);
    });

    // the info schema in new txn should use the newest one
    expect_info_schema(&mut tk, is2);
    tk.must_exec("begin");
    statements(&mut tk);
}

/// Go `TestTxnContextBeginInUnfinishedTxn`.
#[test]
fn test_txn_context_begin_in_unfinished_txn() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");

    let is1 = setup.schema_version();
    expect_info_schema(&mut tk, is1);
    tk.must_exec("begin");
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });

    tk2.must_exec("alter table t2 add column(c1 int)");
    let is2 = setup.schema_version();
    assert!(is2 > is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });

    tk.must_exec("begin");
    expect_info_schema(&mut tk, is2);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    tk.must_exec("rollback");
}

/// Go `TestTxnContextWithAutocommitFalse`.
#[test]
fn test_txn_context_with_autocommit_false() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    tk.must_exec("set global tidb_enable_metadata_lock=0");
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");

    let is1 = setup.schema_version();
    expect_info_schema(&mut tk, is1);
    tk.must_exec("begin");

    tk.must_exec("set autocommit=0");
    let latest = setup.schema_version();
    expect_info_schema(&mut tk, latest);
    // test for write
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| tk.must_exec("insert into t2 (id) values(2)"));

    // schema change should not affect because it is in txn
    tk2.must_exec("alter table t2 add column(c1 int)");

    // test for select
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    // test for select for update
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update").check(["1 10"]);
    });
    tk.must_exec("rollback");
}

/// Go `TestTxnContextInRC`.
#[test]
fn test_txn_context_in_rc() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");

    let is1 = setup.schema_version();
    tk.must_exec("set tx_isolation = 'READ-COMMITTED'");
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });

    tk.must_exec("begin pessimistic");

    // schema change should not affect even in rc isolation
    tk.session().set_assert_txn_info_schema(None);
    tk2.must_exec("alter table t2 add column(c1 int)");

    expect_info_schema(&mut tk, is1);
    // test for write
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| tk.must_exec("insert into t2 (id) values(2)"));
    // test for select
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });

    tk2.must_exec("update t1 set v=11 where id=1");

    // test for select
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 11"]);
    });
    // test for select for update
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update").check(["1 11"]);
    });
    tk.must_exec("rollback");
}

/// Go `TestTxnContextInPessimisticKeyConflict`.
#[test]
fn test_txn_context_in_pessimistic_key_conflict() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    let is1 = setup.schema_version();

    tk.must_exec("begin pessimistic");

    // trigger retry
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");
    tk2.must_exec("update t1 set v=11 where id=1");
    tk2.must_exec("alter table t2 add column(c1 int)");

    expect_info_schema(&mut tk, is1);
    let mut path = vec!["assertTxnManagerAfterPessimisticLockErrorRetry"];
    path.extend(NORMAL_PATH_RECORDS);
    do_with_check_path(&mut tk, &path, |tk| tk.must_exec("update t1 set v=12 where id=1"));

    tk.must_exec("rollback");
}
