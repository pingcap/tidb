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
        "github.com/pingcap/tidb/pkg/executor/assertTxnManagerInRebuildPlan",
        "github.com/pingcap/tidb/pkg/executor/assertTxnManagerAfterBuildExecutor",
        "github.com/pingcap/tidb/pkg/executor/assertTxnManagerAfterPessimisticLockErrorRetry",
        "github.com/pingcap/tidb/pkg/executor/assertTxnManagerInShortPointGetPlan",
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
const NORMAL_PATH_RECORDS: [&str; 3] = [
    "assertTxnManagerInCompile",
    "assertTxnManagerInRunStmt",
    "assertTxnManagerAfterBuildExecutor",
];

/// Go `doWithCheckPath`: `f` runs with the records cleared, and leaves
/// every name in `names`.
fn do_with_check_path(tk: &mut TestKit, names: &[&str], f: impl FnOnce(&mut TestKit)) {
    tk.session().clear_assert_records();
    f(tk);
    let records = tk
        .session()
        .assert_records()
        .cloned()
        .expect("txn-manager path records missing");
    for name in names {
        assert!(
            records.contains(*name),
            "'{name}' not in record: {records:?}"
        );
    }
}

/// Go `se.SetValue(sessiontxn.AssertTxnInfoSchemaKey, is)`.
fn expect_info_schema(tk: &mut TestKit, version: u64) {
    tk.session()
        .set_assert_txn_info_schema(Some(version as i64));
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
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("insert into t2 (id) values(3)")
    });
    // test for select
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    // test for select for update
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update")
            .check(["1 10"]);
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
    // Go `TestTxnContextInExplicitTxn` skips on the NextGen kernel (`if kerneltype.IsNextGen() {`).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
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
        do_with_check_path(tk, &NORMAL_PATH_RECORDS, |tk| {
            tk.must_exec("insert into t2 (id) values(2)")
        });
        // test for select
        do_with_check_path(tk, &NORMAL_PATH_RECORDS, |tk| {
            tk.must_query("select * from t1 where id=1").check(["1 10"]);
        });
        // test for select for update
        do_with_check_path(tk, &NORMAL_PATH_RECORDS, |tk| {
            tk.must_query("select * from t1 where id=1 for update")
                .check(["1 10"]);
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
    // Go `TestTxnContextWithAutocommitFalse` skips on the NextGen kernel (`if kerneltype.IsNextGen() {`).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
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
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("insert into t2 (id) values(2)")
    });

    // schema change should not affect because it is in txn
    tk2.must_exec("alter table t2 add column(c1 int)");

    // test for select
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    // test for select for update
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update")
            .check(["1 10"]);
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
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("insert into t2 (id) values(2)")
    });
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
        tk.must_query("select * from t1 where id=1 for update")
            .check(["1 11"]);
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
    do_with_check_path(&mut tk, &path, |tk| {
        tk.must_exec("update t1 set v=12 where id=1")
    });

    tk.must_exec("rollback");
}

/// Go's `INSERT INTO mysql.tidb ... tikv_gc_safe_point` of 2016, so old
/// snapshots stay readable.
fn set_old_gc_safe_point(tk: &mut TestKit) {
    let safe_point = "20160102-15:04:05 -0700";
    tk.must_exec(&format!(
        "INSERT INTO mysql.tidb VALUES ('tikv_gc_safe_point', '{safe_point}', '') ON DUPLICATE KEY UPDATE variable_value = '{safe_point}', comment=''"
    ));
}

/// Go `TestTxnContextForHistoricalRead`.
#[test]
fn test_txn_context_for_historical_read() {
    let (setup, _fp) = setup_txn_context_test();
    let mut set_txn_tk = setup.new_tk();
    set_txn_tk.must_exec("set global tidb_txn_mode=''");
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    set_old_gc_safe_point(&mut tk);

    let is1 = setup.schema_version();
    tk.must_exec("do sleep(0.1)");
    tk.must_exec("set @a=now(6)");
    // change schema
    tk.must_exec("alter table t2 add column(c1 int)");
    tk.must_exec("update t1 set v=11 where id=1");

    tk.must_exec("set @@tidb_snapshot=@a");
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update")
            .check(["1 10"]);
    });

    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tidb_snapshot=''");
    tk.must_exec("begin");

    let latest = setup.schema_version();
    expect_info_schema(&mut tk, latest);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 11"]);
    });
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update")
            .check(["1 11"]);
    });

    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tidb_snapshot=@a");
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update")
            .check(["1 10"]);
    });
    tk.must_exec("rollback");
}

/// Go `TestTxnContextForStaleRead`.
#[test]
fn test_txn_context_for_stale_read() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    set_old_gc_safe_point(&mut tk);

    let is1 = setup.schema_version();
    tk.must_exec("do sleep(0.1)");
    tk.must_exec("set @a=now(6)");
    std::thread::sleep(std::time::Duration::from_millis(1200));

    // change schema
    tk.must_exec("alter table t2 add column(c1 int)");
    tk.must_exec("update t1 set v=11 where id=1");

    // @@tidb_read_staleness
    tk.must_exec("set @@tidb_read_staleness=-1");
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 as of timestamp @a")
            .check(["1 10"]);
    });
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tidb_read_staleness=''");

    // select ... as of ...
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 as of timestamp @a")
            .check(["1 10"]);
    });

    // @@tx_read_ts
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tx_read_ts=@a");
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    let latest = setup.schema_version();
    expect_info_schema(&mut tk, latest);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 11"]);
    });

    // txn begin with @tx_read_ts
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tx_read_ts=@a");
    tk.must_exec("begin");
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    tk.must_exec("rollback");
    expect_info_schema(&mut tk, latest);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 11"]);
    });

    // txn begin ... as of ...
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("start transaction read only as of timestamp @a");
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 10"]);
    });
    tk.must_exec("rollback");
    expect_info_schema(&mut tk, latest);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1").check(["1 11"]);
    });
}

/// Go `se.ExecutePreparedStmt(ctx, stmtID, nil)` checked against `rows`.
fn execute_prepared(tk: &mut TestKit, stmt_id: u32, rows: &[&str]) {
    let (result, error) = tk.execute_prepared_stmt(stmt_id, &[]);
    assert!(error.is_none(), "{error:?}");
    result.check(rows.iter().copied());
}

/// Go `TestTxnContextForPrepareExecute`.
#[test]
fn test_txn_context_for_prepare_execute() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    tk.must_exec("set tidb_enable_prepared_plan_cache=ON");

    let (stmt_id, _, _, error) = tk.prepare_stmt("select * from t1 where id=1");
    assert!(error.is_none(), "{error:?}");

    let is1 = setup.schema_version();
    expect_info_schema(&mut tk, is1);

    // Test prepare/execute in SQL
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("prepare s from 'select * from t1 where id=1'")
    });
    let short_path = [
        "assertTxnManagerInCompile",
        "assertTxnManagerInShortPointGetPlan",
    ];
    do_with_check_path(&mut tk, &short_path, |tk| {
        tk.must_query("execute s").check(["1 10"]);
    });

    // Test ExecutePreparedStmt
    do_with_check_path(&mut tk, &short_path, |tk| {
        execute_prepared(tk, stmt_id, &["1 10"])
    });

    // Test PlanCache
    do_with_check_path(&mut tk, &[], |tk| execute_prepared(tk, stmt_id, &["1 10"]));

    // In txn
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("begin");

    // change schema
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");
    tk2.must_exec("alter table t2 add column(c1 int)");
    tk2.must_exec("update t1 set v=11 where id=1");

    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("prepare s from 'select * from t1 where id=1'")
    });
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("execute s").check(["1 10"]);
    });
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        execute_prepared(tk, stmt_id, &["1 10"])
    });

    tk.must_exec("rollback");
}

/// Go `TestStaleReadInPrepare`.
#[test]
fn test_stale_read_in_prepare() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");

    tk.must_exec("create table tt (id int primary key, v int)");
    tk.must_exec("insert into tt values(1, 10)");
    tk.must_exec("do sleep(0.1)");
    tk.must_exec("set @a=now(6)");
    tk.must_exec("do sleep(0.1)");

    let (st, _, _, error) = tk.prepare_stmt("select v from tt where id=1");
    assert!(error.is_none(), "{error:?}");

    tk.must_exec("update tt set v=11 where id=1");
    execute_prepared(&mut tk, st, &["11"]);

    tk.must_exec("set @@tx_read_ts=@a");
    execute_prepared(&mut tk, st, &["10"]);

    tk.must_exec("update tt set v=12 where id=1");
    tk.must_exec("set @@tx_read_ts=''");
    execute_prepared(&mut tk, st, &["12"]);
    execute_prepared(&mut tk, st, &["12"]);
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
}

/// Go `requireSnapshotInfoSchemaVersion`: the session's snapshot
/// information schema has `version`.
fn require_snapshot_info_schema_version(tk: &mut TestKit, version: u64) {
    assert!(
        tk.session().has_snapshot_info_schema(),
        "no snapshot information schema"
    );
    assert_eq!(tk.session().info_schema_version().unwrap(), version as i64);
}

/// Go `checkPreparedStmtSnapshotState`'s evaluator half. Its
/// `SchemaVersion` half reads Go's `SchemaMetaVersion`, where this port's
/// prepared statement keeps the catalog's mutation counter (the plan cache's
/// key); PREPARE's stale schema is checked by its effect in
/// `test_prepare_resolves_names_at_the_stale_read`.
fn check_prepared_stmt_snapshot_state(
    (evaluator, _): (
        Option<tidb_planner::plan_cache_utils::SnapshotTsEvaluator>,
        u64,
    ),
    _expected_schema_version: u64,
    expect_snapshot_evaluator: bool,
) {
    assert_eq!(
        expect_snapshot_evaluator,
        evaluator.is_some(),
        "{evaluator:?}"
    );
}

/// Go `TestTxnContextForStaleReadInPrepare`.
#[test]
fn test_txn_context_for_stale_read_in_prepare() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");

    let is1 = setup.schema_version();
    // Use a PD-backed TS so the stale-read prepare path doesn't depend on wall clock staying behind currentTS.
    tk.must_exec("begin");
    tk.must_exec("set @a=tidb_parse_tso(@@tidb_current_ts)");
    tk.must_exec("commit");
    tk.must_exec("prepare s1 from 'select * from t1 where id=1'");
    tk.must_exec("prepare s2 from 'select * from t1 as of timestamp @a where id=1 '");

    let (stmt_id1, _, _, error) = tk.prepare_stmt("select * from t1 where id=1");
    assert!(error.is_none(), "{error:?}");
    let (stmt_id2, _, _, error) =
        tk.prepare_stmt("select * from t1 as of timestamp @a where id=1 ");
    assert!(error.is_none(), "{error:?}");
    check_prepared_stmt_snapshot_state(tk.prepared_stmt_snapshot_state(stmt_id1), 0, false);
    check_prepared_stmt_snapshot_state(tk.prepared_stmt_snapshot_state(stmt_id2), is1, true);
    check_prepared_stmt_snapshot_state(tk.prepared_name_snapshot_state("s1"), 0, false);
    check_prepared_stmt_snapshot_state(tk.prepared_name_snapshot_state("s2"), is1, true);

    // change schema
    tk.must_exec("use test");
    tk.must_exec("alter table t2 add column(c1 int)");
    tk.must_exec("update t1 set v=11 where id=1");

    tk.must_exec("set @@tx_read_ts=@a");
    let (stmt_id3, _, _, error) = tk.prepare_stmt("select * from t1 where id=1 ");
    assert!(error.is_none(), "{error:?}");
    tk.must_exec("set @@tx_read_ts=''");

    tk.must_exec("set @@tx_read_ts=@a");
    tk.must_exec("prepare s3 from 'select * from t1 where id=1 '");
    tk.must_exec("set @@tx_read_ts=''");
    check_prepared_stmt_snapshot_state(tk.prepared_stmt_snapshot_state(stmt_id3), is1, true);
    check_prepared_stmt_snapshot_state(tk.prepared_name_snapshot_state("s3"), is1, true);

    // tx_read_ts
    tk.must_exec("set @@tx_read_ts=@a");
    require_snapshot_info_schema_version(&mut tk, is1);
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        execute_prepared(tk, stmt_id1, &["1 10"])
    });
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tx_read_ts=''");

    tk.must_exec("set @@tx_read_ts=@a");
    require_snapshot_info_schema_version(&mut tk, is1);
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("execute s1")
    });
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tx_read_ts=''");

    // select ... as of ...
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        execute_prepared(tk, stmt_id2, &["1 10"])
    });
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("execute s2")
    });

    // tx_read_ts in prepare
    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        execute_prepared(tk, stmt_id3, &["1 10"])
    });
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_exec("execute s3")
    });
    tk.session().set_assert_txn_info_schema(None);

    // stale read should not use plan cache
    let is2 = setup.schema_version();
    tk.must_exec("set @@tx_read_ts=''");
    tk.must_exec("begin");
    tk.must_exec("set @b=tidb_parse_tso(@@tidb_current_ts)");
    tk.must_exec("commit");
    tk.must_exec("update t1 set v=v+1 where id=1");
    expect_info_schema(&mut tk, is2);
    do_with_check_path(
        &mut tk,
        &[
            "assertTxnManagerInCompile",
            "assertTxnManagerInShortPointGetPlan",
        ],
        |tk| {
            // stale-read is not used since `tx_read_ts` is empty, so the plan cache should be used in this case.
            execute_prepared(tk, stmt_id1, &["1 12"]);
        },
    );
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tx_read_ts=@b");
    expect_info_schema(&mut tk, is2);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        execute_prepared(tk, stmt_id1, &["1 11"])
    });
    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("set @@tx_read_ts=''");
}

/// Go `TestTxnContextPreparedStmtWithForUpdate` (classic kernel: Go skips it
/// under next-gen, where MDL is always on).
#[test]
fn test_txn_context_prepared_stmt_with_for_update() {
    // Go `TestTxnContextPreparedStmtWithForUpdate` skips on the NextGen kernel (`if kerneltype.IsNextGen() {`).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("set global tidb_enable_metadata_lock=0");
    tk.must_exec("use test");

    let is1 = setup.schema_version();

    let (stmt_id1, _, _, error) = tk.prepare_stmt("select * from t1 where id=1 for update");
    assert!(error.is_none(), "{error:?}");
    tk.must_exec("prepare s from 'select * from t1 where id=1 for update'");
    tk.must_exec("begin pessimistic");

    // change schema
    let mut tk2 = setup.new_tk();
    tk2.must_exec("use test");
    tk2.must_exec("alter table t1 add column(c int default 100)");
    tk2.must_exec("update t1 set v=11 where id=1");

    expect_info_schema(&mut tk, is1);
    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("select * from t1 where id=1 for update")
            .check(["1 11"]);
    });

    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        execute_prepared(tk, stmt_id1, &["1 11"])
    });

    do_with_check_path(&mut tk, &NORMAL_PATH_RECORDS, |tk| {
        tk.must_query("execute s").check(["1 11"]);
    });

    tk.session().set_assert_txn_info_schema(None);
    tk.must_exec("rollback");
}

/// Go `TestStillWriteConflictAfterRetry` (issue 35459), every
/// `testfork` pick.
#[test]
fn test_still_write_conflict_after_retry() {
    use tidb_sessiontxn::failpoint::{
        BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN, BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR,
    };
    let (setup, _fp) = setup_txn_context_test();

    let queries = [
        "select * from t1 for update",
        "select * from t1 where id=1 for update",
        "select * from t1 where id in (1, 2, 3) for update",
        "select * from t1 where id=1 and v>0 for update",
        "select * from t1 where id=1 for update union select * from t1 where id=1 for update",
        "update t1 set v=v+1",
        "update t1 set v=v+1 where id=1",
        "update t1 set v=v+1 where id=1 and v>0",
        "update t1 set v=v+1 where id in (1, 2, 3)",
        "update t1 set v=v+1 where id in (1, 2, 3) and v>0",
    ];

    for isolation in ["REPEATABLE-READ", "READ-COMMITTED"] {
        for autocommit in [0, 1] {
            for query in queries {
                let mut tk = setup.new_tk();
                tk.must_exec("use test");
                tk.must_exec("truncate table t1");
                tk.must_exec("insert into t1 values(1, 10)");
                // Fair locking avoids conflicting again after retry in this case. Disable it for this test.
                tk.must_exec("set @@tidb_pessimistic_txn_fair_locking = 0");
                let mut tk2 = SteppedTestKit::new(setup.new_tk());

                tk2.must_exec("use test");
                tk2.must_exec("set @@tidb_txn_mode = 'pessimistic'");
                tk2.must_exec("set @@tidb_pessimistic_txn_fair_locking = 0");
                tk2.must_exec(&format!("set tx_isolation = '{isolation}'"));
                tk2.must_exec(&format!("set autocommit={autocommit}"));
                if autocommit == 1 {
                    tk2.must_exec("begin");
                }

                tk2.set_break_points(&[
                    BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN,
                    BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR,
                ]);

                let is_select = query.starts_with("select");
                if is_select {
                    tk2.stepped_must_query(query);
                } else {
                    tk2.stepped_must_exec(query);
                }

                // Pause the session before the executor first run and then update the record in another session
                tk2.expect_stop_on_break_point(BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN);
                tk.must_exec("update t1 set v=v+1");

                // Session continues, it should get a lock error and retry, we pause the session before the executor's next run
                // and then update the record in another session again.
                tk2.continue_()
                    .expect_stop_on_break_point(BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR);
                tk.must_exec("update t1 set v=v+1");

                // Because the record is updated by another session again, when this session continues, it will get a lock error again.
                tk2.continue_()
                    .expect_stop_on_break_point(BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR);
                tk2.continue_().expect_idle();
                if is_select {
                    tk2.get_query_result().check(["1 12"]);
                } else {
                    tk2.must_exec("commit");
                    tk2.must_query("select * from t1").check(["1 13"]);
                }
                tk2.must_exec("rollback");
            }
        }
    }
}

/// Go `TestOptimisticTxnRetryInPessimisticMode` (pessimistic-auto-commit
/// off, the default), every `testfork` pick.
#[test]
fn test_optimistic_txn_retry_in_pessimistic_mode() {
    use tidb_config::config_tree::config;
    use tidb_sessiontxn::failpoint::{
        BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN, BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR,
    };
    // Go `defer config.RestoreFunc()()`.
    struct Restore<F: Fn()>(F);
    impl<F: Fn()> Drop for Restore<F> {
        fn drop(&mut self) {
            (self.0)();
        }
    }
    let _restore = Restore(config::restore_func());
    config::update_global(|conf| {
        conf.pessimistic_txn.pessimistic_auto_commit.0 = false;
    });
    let (setup, _fp) = setup_txn_context_test();

    let queries = [
        "update t1 set v=v+1",
        "update t1 set v=v+1 where id=1",
        "update t1 set v=v+1 where id=1 and v>0",
        "update t1 set v=v+1 where id in (1, 2, 3)",
        "update t1 set v=v+1 where id in (1, 2, 3) and v>0",
    ];

    for conflict_after_transfer in [true, false] {
        for double_conflict_after_transfer in [true, false] {
            // Only conflictAfterTransfer being true allows doubleConflictAfterTransfer being true.
            if !conflict_after_transfer && double_conflict_after_transfer {
                continue;
            }
            for query in queries {
                let mut tk = setup.new_tk();
                tk.must_exec("use test");
                tk.must_exec("truncate table t1");
                tk.must_exec("insert into t1 values(1, 10)");
                let mut tk2 = SteppedTestKit::new(setup.new_tk());

                tk2.must_exec("use test");
                tk2.must_exec("set @@tidb_txn_mode = 'pessimistic'");
                tk2.must_exec("set autocommit = 1");

                // If `tidb_pessimistic_txn_fair_locking` is enabled, the double conflict case is
                // avoided. Disable it to run this test.
                if double_conflict_after_transfer {
                    tk2.must_exec("set @@tidb_pessimistic_txn_fair_locking = 0");
                }

                tk2.set_break_points(&[
                    BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN,
                    BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR,
                ]);

                tk2.stepped_must_exec(query);

                // Pause the session before the executor first run and then update the record in another session
                tk2.expect_stop_on_break_point(BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN);
                // After this update, tk2's statement will encounter write conflict. As it's an autocommit transaction,
                // it will transfer to pessimistic transaction mode.
                tk.must_exec("update t1 set v=v+1");

                if conflict_after_transfer {
                    tk2.continue_()
                        .expect_stop_on_break_point(BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN);
                    tk.must_exec("update t1 set v=v+1");

                    if double_conflict_after_transfer {
                        // Session continues, it should get a lock error and retry, we pause the session before the executor's next run
                        // and then update the record in another session again.
                        tk2.continue_()
                            .expect_stop_on_break_point(BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR);
                        tk.must_exec("update t1 set v=v+1");
                    }

                    // Because the record is updated by another session again, when this session continues, it will get a lock error again.
                    tk2.continue_()
                        .expect_stop_on_break_point(BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR);
                    tk2.continue_().expect_idle();

                    if double_conflict_after_transfer {
                        tk2.must_query("select * from t1").check(["1 14"]);
                    } else {
                        tk2.must_query("select * from t1").check(["1 13"]);
                    }
                } else {
                    tk2.continue_()
                        .expect_stop_on_break_point(BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN);
                    tk2.continue_().expect_idle();

                    tk2.must_query("select * from t1").check(["1 12"]);
                }
                tk2.must_exec("rollback");
            }
        }
    }
}

/// Go `Preprocess(..., InPrepare)`'s stale read processor: PREPARE resolves
/// its names against the stale read's information schema, and refuses an
/// `AS OF` where the processor does. `./gorun-master` answers each of these
/// the same way (a table created after `@a` does not exist to a PREPARE
/// under `@@tx_read_ts=@a`).
#[test]
fn test_prepare_resolves_names_at_the_stale_read() {
    let (setup, _fp) = setup_txn_context_test();
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    tk.must_exec("begin");
    tk.must_exec("set @a=tidb_parse_tso(@@tidb_current_ts)");
    tk.must_exec("commit");
    tk.must_exec("create table t9 (id int)");

    tk.must_exec("set @@tx_read_ts=@a");
    let error = tk
        .exec_to_err("prepare p9 from 'select * from t9'")
        .expect("t9 is not in the stale schema");
    assert_eq!(error.code, 1146, "{error:?}");
    tk.must_exec("set @@tx_read_ts=@a");
    let (_, _, _, error) = tk.prepare_stmt("select * from t9");
    assert_eq!(error.expect("t9 is not in the stale schema").code, 1146);
    tk.must_exec("set @@tx_read_ts=''");
    tk.must_exec("prepare p9 from 'select * from t9'");
    let (_, _, _, error) = tk.prepare_stmt("select * from t9");
    assert!(error.is_none(), "{error:?}");
    // A protocol PREPARE builds its plan as `PREPARE ... FROM` does.
    let (_, _, _, error) = tk.prepare_stmt("select * from no_such_table");
    assert_eq!(
        error.expect("refused at PREPARE").message,
        "Table 'test.no_such_table' doesn't exist"
    );

    tk.must_exec("set @@tx_read_ts=@a");
    let error = tk
        .exec_to_err("prepare p1 from 'select * from t1 as of timestamp @a'")
        .expect("refused");
    assert_eq!(
        error.message,
        "invalid as of timestamp: can't use select as of while already set transaction as of"
    );
    tk.must_exec("set @@tx_read_ts=''");

    tk.must_exec("begin");
    let error = tk
        .exec_to_err("prepare p1 from 'select * from t1 as of timestamp @a'")
        .expect("refused");
    assert_eq!(
        error.message,
        "invalid as of timestamp: as of timestamp can't be set in transaction."
    );
    tk.must_exec("rollback");

    tk.must_exec("prepare p1 from 'select * from t1 as of timestamp @a'");
}

/// Go `expression.Args2Expressions4Test` over integers.
fn int_args(args: &[i64]) -> Vec<tidb_param::PreparedValue> {
    args.iter()
        .map(|&value| tidb_param::PreparedValue::SignedLongLong(value))
        .collect()
}

/// Go `TestTSOCmdCountForPrepareExecute`: the typical requests of a
/// prepared pessimistic workload, recorded so a regression that adds TSO
/// requests is caught.
#[test]
fn test_tso_cmd_count_for_prepare_execute() {
    let _request = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/sessiontxn/isolation/requestTsoFromPD",
        "return",
    );
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("drop table if exists t2");
    tk.must_exec("drop table if exists t3");

    tk.must_exec("create table t1(id int, v int, v2 int, primary key (id), unique key uk (v))");
    tk.must_exec("create table t2(id int, v int, unique key i1(v))");
    tk.must_exec("create table t3(id int, v int, key i1(v))");

    let sql_select_id = tk
        .prepare_stmt("select * from t1 where id = ? for update")
        .0;
    let sql_update_id = tk.prepare_stmt("update t1 set v = v + 10 where id = ?").0;
    let sql_insert_id1 = tk.prepare_stmt("insert into t2 values(?, ?)").0;
    let sql_insert_id2 = tk.prepare_stmt("insert into t3 values(?, ?)").0;

    tk.must_exec("insert into t1 values (1, 1, 1)");
    tk.session().tso_counters().reset();

    for i in 1..100 {
        tk.must_exec("begin pessimistic");
        for (stmt_id, args) in [
            (sql_select_id, vec![1]),
            (sql_update_id, vec![1]),
            (sql_insert_id1, vec![i * 10, i * 10]),
            (sql_insert_id2, vec![i * 10, i * 10]),
        ] {
            let (_, error) = tk.execute_prepared_stmt(stmt_id, &int_args(&args));
            assert!(error.is_none(), "{error:?}");
        }
        tk.must_exec("commit");
    }
    assert_eq!(tk.session().tso_counters().tso_request_count(), 99);
}

/// Go `TestTSOCmdCountForTextSql`.
#[test]
fn test_tso_cmd_count_for_text_sql() {
    let _request = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/sessiontxn/isolation/requestTsoFromPD",
        "return",
    );
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("drop table if exists t2");
    tk.must_exec("drop table if exists t3");

    tk.must_exec("create table t1(id int, v int, v2 int, primary key (id), unique key uk (v))");
    tk.must_exec("create table t2(id int, v int, unique key i1(v))");
    tk.must_exec("create table t3(id int, v int, key i1(v))");

    tk.must_exec("insert into t1 values (1, 1, 1)");
    tk.session().tso_counters().reset();
    for i in 1..100 {
        tk.must_exec("begin pessimistic");
        tk.must_query("select * from t1 where id = 1 for update");
        tk.must_exec("update t1 set v = v + 10 where id = 1");
        let val = i * 10;
        tk.must_exec(&format!("insert into t2 values({val}, {val})"));
        tk.must_exec(&format!("insert into t3 values({val}, {val})"));
        tk.must_exec("commit");
    }
    assert_eq!(tk.session().tso_counters().tso_request_count(), 99);
}

/// Go `TxnCtx.StartTS`, as `@@tidb_current_ts` reports it.
fn txn_start_ts(tk: &mut TestKit) -> u64 {
    let result = tk.must_query("select @@tidb_current_ts");
    result.rows()[0][0].parse().expect("a timestamp")
}

/// Go `TestStaleReadTxnWithAutocommitOff`.
#[test]
fn test_stale_read_txn_with_autocommit_off() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t (id int primary key, v int)");
    tk.must_exec("insert into t values (1, 10)");

    std::thread::sleep(std::time::Duration::from_millis(1200));

    // Test 1: autocommit=0 should activate a stale-read txn with snapshot isolation
    tk.must_exec("set @@tidb_read_staleness = -1");
    tk.must_exec("set @@autocommit = 0");

    // First SELECT should activate a stale-read transaction
    assert!(
        !tk.session().server_status_in_trans(),
        "should not be in txn before first SELECT"
    );
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    assert!(
        tk.session().server_status_in_trans(),
        "should be in txn after first SELECT with autocommit=0"
    );
    assert!(tk.session().is_staleness_txn(), "txn should be staleness");
    let start_ts1 = txn_start_ts(&mut tk);
    assert!(start_ts1 > 0, "StartTS should be set");

    // Second SELECT should reuse the same snapshot
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    assert_eq!(
        start_ts1,
        txn_start_ts(&mut tk),
        "second SELECT should reuse the same StartTS"
    );

    // Update data in another session while stale-read txn is active
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    tk2.must_exec("update t set v = 99 where id = 1");

    // Current stale-read txn should still see the same value as before
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    assert_eq!(
        start_ts1,
        txn_start_ts(&mut tk),
        "StartTS should remain unchanged after external update"
    );

    // COMMIT should end the transaction
    tk.must_exec("commit");
    assert!(
        !tk.session().server_status_in_trans(),
        "should not be in txn after COMMIT"
    );

    // Test 2: Write statements are rejected in stale-read txn
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    assert!(tk.session().server_status_in_trans(), "should be in txn");

    for sql in [
        "insert into t values (2, 20)",
        "update t set v = 11 where id = 1",
        "delete from t where id = 1",
    ] {
        tk.must_get_err_msg(
            sql,
            "only support read-only statement during read-only staleness transactions",
        );
    }

    // Txn should still be valid after failed write
    assert!(
        tk.session().server_status_in_trans(),
        "should still be in txn after failed write"
    );
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    tk.must_exec("rollback");

    // Test 3: tidb_read_staleness should be ignored when txn is started by a write
    tk.must_exec("update t set v = 200 where id = 1");
    assert!(
        tk.session().server_status_in_trans(),
        "should be in txn after UPDATE"
    );
    assert!(
        !tk.session().is_staleness_txn(),
        "txn started by write should not be staleness"
    );
    tk.must_query("select * from t where id = 1")
        .check(["1 200"]);
    tk.must_exec("rollback");
    // Verify rollback worked
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);

    // Test 4: SELECT ... FOR UPDATE is also rejected
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    tk.must_get_err_msg(
        "select * from t where id = 1 for update",
        "select lock hasn't been supported in stale read yet",
    );
    tk.must_exec("rollback");

    // Test 5: Prepared statement in stale-read txn should NOT use plan cache
    tk.must_exec("set tidb_enable_prepared_plan_cache=ON");
    tk.must_exec("set @@tidb_read_staleness = ''");
    tk.must_exec("set @@autocommit = 1");
    let (stmt_id, _, _, error) = tk.prepare_stmt("select * from t where id = ?");
    assert!(error.is_none(), "{error:?}");

    // Verify plan cache works in normal mode (need two executions: first generates plan, second uses cache)
    for _ in 0..2 {
        let (_, error) = tk.execute_prepared_stmt(stmt_id, &int_args(&[1]));
        assert!(error.is_none(), "{error:?}");
    }
    tk.must_query("select @@last_plan_from_cache").check(["1"]);

    // Enter stale-read mode with autocommit=0
    tk.must_exec("set @@tidb_read_staleness = -1");
    tk.must_exec("set @@autocommit = 0");

    // Activate stale-read transaction
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    assert!(tk.session().server_status_in_trans());
    assert!(tk.session().is_staleness_txn());

    // Execute prepared statement in stale-read txn
    let (result, error) = tk.execute_prepared_stmt(stmt_id, &int_args(&[1]));
    assert!(error.is_none(), "{error:?}");
    result.check(["1 10"]);
    tk.must_query("select @@last_plan_from_cache").check(["0"]);

    tk.must_exec("commit");

    // Test 5b: PreparedStmt can activate stale-read transaction directly
    tk.must_exec("set @@tidb_read_staleness = -1");
    tk.must_exec("set @@autocommit = 0");
    assert!(
        !tk.session().server_status_in_trans(),
        "should not be in txn before PreparedStmt"
    );

    // ExecutePreparedStmt should activate the stale-read transaction
    let (result, error) = tk.execute_prepared_stmt(stmt_id, &int_args(&[1]));
    assert!(error.is_none(), "{error:?}");
    result.check(["1 10"]);

    // Verify stale-read transaction is now active
    assert!(
        tk.session().server_status_in_trans(),
        "PreparedStmt should activate stale-read txn"
    );
    assert!(tk.session().is_staleness_txn(), "txn should be staleness");

    tk.must_exec("commit");

    // Test 6: After exiting stale-read txn, plan cache should work normally
    tk.must_exec("set @@tidb_read_staleness = ''");
    tk.must_exec("set @@autocommit = 1");
    for _ in 0..2 {
        let (_, error) = tk.execute_prepared_stmt(stmt_id, &int_args(&[1]));
        assert!(error.is_none(), "{error:?}");
    }
    tk.must_query("select @@last_plan_from_cache").check(["1"]);

    tk.must_exec("set @@tidb_read_staleness = -1");
    tk.must_exec("set @@autocommit = 0");

    // Test 7: DDL implicitly ends the current stale read transaction
    tk.must_query("select * from t where id = 1")
        .check(["1 10"]);
    assert!(
        tk.session().server_status_in_trans(),
        "should be in stale-read txn"
    );
    assert!(tk.session().is_staleness_txn(), "txn should be staleness");
    tk.must_exec("create table t2 (id int)");
    assert!(
        !tk.session().server_status_in_trans(),
        "DDL should implicitly end the stale-read txn"
    );
    tk.must_exec("drop table t2");
}

/// Go `txntest.TestStaleReadNoExtraTSORequest` (a realtikv test) on the mock
/// store: no stale read requests a timestamp (`assertTSONotRequest`) -- not
/// its `AS OF` expression's evaluation, nor the warm-up of the statement it
/// turns stale.
#[test]
fn test_stale_read_no_extra_tso_request() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int)");
    std::thread::sleep(std::time::Duration::from_secs(3));
    let no_tso = || {
        tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/session/assertTSONotRequest",
            "return(true)",
        )
    };
    {
        let _guard = no_tso();
        tk.must_exec("select * from t as of timestamp NOW() - INTERVAL 2 SECOND");
    }
    tk.must_exec("set transaction read only as of timestamp NOW() - INTERVAL 2 SECOND");
    {
        let _guard = no_tso();
        tk.must_exec("select * from t");
    }
    {
        let _guard = no_tso();
        tk.must_exec("start transaction read only as of timestamp NOW() - INTERVAL 2 SECOND");
        tk.must_exec("select * from t");
        tk.must_exec("commit");
    }
    tk.must_exec("set transaction read only as of timestamp NOW() - INTERVAL 2 SECOND");
    {
        let _guard = no_tso();
        tk.must_exec("begin");
        tk.must_exec("select * from t");
        tk.must_exec("commit");
    }
    tk.must_exec("set @@tidb_read_staleness='-1'");
    let _guard = no_tso();
    tk.must_exec("select * from t");
}
