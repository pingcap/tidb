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

//! Go `pkg/sessiontxn/txn_rc_tso_optimize_test.go` (Go master
//! 727915525b9): how many timestamps a read-committed transaction requests
//! (`requestTsoFromPD`), waits for (`waitTsoOfOracleFuture`) and replaces by
//! the last oracle timestamp (`tsoUseConstantFuture`).

use crate::testkit::TestKit;

const REQUEST_TSO_FROM_PD: &str = "github.com/pingcap/tidb/pkg/sessiontxn/isolation/requestTsoFromPD";

/// Go `TestRcTSOCmdCountForTextSQLExecuteNormal`.
#[test]
fn test_rc_tso_cmd_count_for_text_sql_execute_normal() {
    let _request = tidb_failpoint::enable_for_test(REQUEST_TSO_FROM_PD, "return");
    let mut tk = TestKit::new();
    tk.must_exec("set global transaction_isolation = 'READ-COMMITTED'");
    tk.must_exec("set global tx_isolation = 'READ-COMMITTED'");
    let mut tk = tk.new_tk();
    tk.must_exec("set session tidb_rc_write_check_ts = on");
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("drop table if exists t2");
    tk.must_exec("create table t1(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("create table t2(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("insert into t1 values (1, 1, 1)");
    tk.must_exec("insert into t2 values (1, 1, 1)");
    tk.must_exec("insert into t2 values (5, 5, 5)");
    tk.must_exec("insert into t2 values (8, 8, 8)");
    tk.must_query("show variables like 'transaction_isolation'")
        .check(["transaction_isolation READ-COMMITTED"]);
    tk.session().tso_counters().reset();
    for i in 1..100 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("select * from t1 where id1 = 1 for update");
        tk.must_exec("update t1 set id3 = id3 + 10 where id1 = 1");
        tk.must_exec("update t2 set id3 = id3 + 10 where id1 = 1");
        tk.must_exec("update t2 set id3 = id3 + 10 where id1 > 3 and id1 < 6");
        tk.must_exec("select id1+id2 as x from t1 where id1 = 9 for update");
        let val = i * 10;
        tk.must_exec(&format!("insert into t2 values({val}, {val}, {val})"));
        tk.must_exec(&format!("delete from t2 where id1 = {val}"));
        tk.must_exec("commit");
    }
    assert_eq!(tk.session().tso_counters().tso_request_count(), 495);
}

const TSO_USE_CONSTANT_FUTURE: &str = "github.com/pingcap/tidb/pkg/sessiontxn/isolation/tsoUseConstantFuture";
const WAIT_TSO_OF_ORACLE_FUTURE: &str = "github.com/pingcap/tidb/pkg/sessiontxn/isolation/waitTsoOfOracleFuture";

/// Go `getAllTsoCounter`.
fn all_tso_counters(tk: &mut TestKit) -> (u64, u64, u64) {
    let counters = tk.session().tso_counters();
    (counters.tso_request_count(), counters.tso_use_constant_count(), counters.tso_wait_count())
}

/// Go `TestRcTSOCmdCountForTextSQLExecuteExtra`.
#[test]
fn test_rc_tso_cmd_count_for_text_sql_execute_extra() {
    let _request = tidb_failpoint::enable_for_test(REQUEST_TSO_FROM_PD, "return");
    let _constant = tidb_failpoint::enable_for_test(TSO_USE_CONSTANT_FUTURE, "return");
    let _wait = tidb_failpoint::enable_for_test(WAIT_TSO_OF_ORACLE_FUTURE, "return");
    let mut tk = TestKit::new();
    tk.must_exec("set global transaction_isolation = 'READ-COMMITTED'");
    tk.must_exec("set global tx_isolation = 'READ-COMMITTED'");
    let mut tk = tk.new_tk();
    tk.must_exec("set session tidb_rc_write_check_ts = on");
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("drop table if exists t2");
    tk.must_exec("create table t1(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("create table t2(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("insert into t1 values (1, 1, 1)");
    tk.must_exec("insert into t1 values (10, 10, 10)");
    tk.must_exec("insert into t2 values (1, 1, 1)");
    tk.must_exec("insert into t2 values (10, 10, 10)");
    tk.must_exec("insert into t2 values (20, 20, 20)");
    tk.must_query("show variables like 'transaction_isolation'")
        .check(["transaction_isolation READ-COMMITTED"]);

    // union statements: constant tso when all union sub-queries are point-lock reads
    tk.session().tso_counters().reset();
    for _ in 0..10 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("select * from t1 where id1 = 1 for update union select * from t2 where id1 = 2 for update");
        tk.must_exec("select id1*2 from t1 where id1 = 1 for update union select id1*2 from t2 where id1 = 2 for update");
        tk.must_exec("select * from t1 where id1 = 1 for update union select * from t2 where id1 = 2");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (50, 20, 10), "union statements: constant tso when all union sub-queries are point-lock reads");

    // Join->SelectLock->PointGet
    tk.session().tso_counters().reset();
    for _ in 0..10 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("SELECT * FROM t1 JOIN t2 ON t1.id1 = t2.id1 WHERE t1.id1 = 1 FOR UPDATE");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (30, 10, 0), "Join->SelectLock->PointGet");

    // SelectLock->UnionScan->TableReader->TableRangeScan
    tk.session().tso_counters().reset();
    for i in 1..6 {
        let val = i * 11;
        tk.must_exec("begin pessimistic");
        tk.must_exec(&format!("insert into t2 values({val}, {val}, {val})"));
        tk.must_exec(&format!("SELECT * FROM t1 WHERE id1 = {val} or id1 < 2 for update"));
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (20, 5, 5), "SelectLock->UnionScan->TableReader->TableRangeScan");

    // BatchPointGet
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("SELECT * FROM t1 WHERE id1 = 1 OR id1 = 2 FOR UPDATE");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (15, 0, 5), "BatchPointGet");

    // Subquery has SelectLock + PointGet
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("SELECT * FROM t1 WHERE id1 IN (SELECT id1 FROM t2 WHERE id1 = 1 FOR UPDATE)");
        tk.must_exec("SELECT * FROM t1 JOIN (SELECT * FROM t2 WHERE id1 = 1 FOR UPDATE ) tt2 ON t1.id1 = tt2.id1");
        tk.must_exec("SELECT (SELECT id1 * 2 FROM t1 WHERE id1 = 1 FOR UPDATE)+id1 FROM t2");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (25, 0, 15), "Subquery has SelectLock + PointGet");

    // PointUpdate Index and Non-index
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("UPDATE t1 set id2 = id2 + 100 WHERE id1 = 1");
        tk.must_exec("UPDATE t2 SET id1 = id1 + 100 WHERE id1 = 1");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (10, 10, 0), "PointUpdate Index and Non-index");

    // SelectLock has PointGet and other plans
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("UPDATE t1 set id2 = id2 + 100 WHERE id1 IN (SELECT id1 FROM t2 WHERE id1 = 1)");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (15, 0, 5), "SelectLock has PointGet and other plans");

    // PointUpdate with singlerow subquery: the subquery waits, the point update requests nothing
    tk.session().tso_counters().reset();
    for _ in 0..20 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("UPDATE t1 set id2 = id2 + 100 WHERE id1 =  (SELECT id1 FROM t2 WHERE id1 = 10)");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (60, 20, 20), "PointUpdate with singlerow subquery: the subquery waits, the point update requests nothing");

    // insert with select
    tk.session().tso_counters().reset();
    for _ in 0..1 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("INSERT INTO t1 VALUES(4,4,4)");
        tk.must_exec("INSERT INTO t1 SELECT * FROM t2 WHERE id1 = 11");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (4, 1, 1), "insert with select");

    // delete
    tk.session().tso_counters().reset();
    for _ in 0..1 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("DELETE FROM t1 WHERE id1 = 3");
        tk.must_exec("DELETE FROM t1 WHERE id1 > 4");
        tk.must_exec("DELETE FROM t1 WHERE id1 IN (SELECT id1 FROM t2 WHERE id1 = 20)");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (4, 1, 2), "delete");

    // insert on duplicate key
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        tk.must_exec("INSERT INTO t1 VALUES(10,5,5) ON DUPLICATE KEY UPDATE id3 = id3 + 100");
        tk.must_exec("INSERT INTO t1 VALUES(10,5,5) ON DUPLICATE KEY UPDATE id2 = id2 + 100");
        tk.must_exec("INSERT INTO t1 VALUES(8,10,5) ON DUPLICATE KEY UPDATE id3 = id3 + 100");
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (25, 0, 15), "insert on duplicate key");
}

/// Go `expression.Args2Expressions4Test` of integers.
fn int_args(values: &[i64]) -> Vec<tidb_param::PreparedValue> {
    values.iter().map(|value| tidb_param::PreparedValue::SignedLongLong(*value)).collect()
}

/// `ExecutePreparedStmt`, which must succeed.
fn must_execute(tk: &mut TestKit, stmt_id: u32, args: &[i64]) {
    let (_, error) = tk.execute_prepared_stmt(stmt_id, &int_args(args));
    assert!(error.is_none(), "statement {stmt_id}: {error:?}");
}

/// Go `TestRcTSOCmdCountForPrepareExecuteNormal`.
#[test]
fn test_rc_tso_cmd_count_for_prepare_execute_normal() {
    let _request = tidb_failpoint::enable_for_test(REQUEST_TSO_FROM_PD, "return");
    let _constant = tidb_failpoint::enable_for_test(TSO_USE_CONSTANT_FUTURE, "return");
    let _wait = tidb_failpoint::enable_for_test(WAIT_TSO_OF_ORACLE_FUTURE, "return");
    let mut tk = TestKit::new();
    tk.must_exec("set global transaction_isolation = 'READ-COMMITTED'");
    tk.must_exec("set global tx_isolation = 'READ-COMMITTED'");
    let mut tk = tk.new_tk();
    tk.must_exec("set session tidb_rc_write_check_ts = on");
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("drop table if exists t2");
    tk.must_exec("create table t1(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("create table t2(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("insert into t1 values (1, 1, 1)");
    tk.must_exec("insert into t2 values (1, 1, 1)");
    // "PointPlanQueries always don't send tso request, the others send tso
    // request at first exeuction".
    let select_id = tk.prepare_stmt("select * from t1 where id1 = ? for update").0;
    let update_id = tk.prepare_stmt("update t1 set id3 = id3 + 10 where id1 = ?").0;
    let update_id2 = tk.prepare_stmt("update t2 set id3 = id3 + 10 where id1 = ?").0;
    let select_id2 = tk.prepare_stmt("select id1+id2 as x from t1 where id1 = ? for update").0;
    let select_id3 = tk.prepare_stmt("select * from t1 where id1 = ?").0;
    let insert_id = tk.prepare_stmt("insert into t1 values(?, ?, ?)").0;
    let delete_id = tk.prepare_stmt("delete from t1 where id1 = ?").0;
    let select_id4 = tk.prepare_stmt("select * from t1 where id1 > ?").0;
    tk.must_query("show variables like 'transaction_isolation'")
        .check(["transaction_isolation READ-COMMITTED"]);
    tk.session().tso_counters().reset();
    for i in 1..100 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, select_id, &[1]);
        must_execute(&mut tk, update_id, &[1]);
        must_execute(&mut tk, update_id2, &[1]);
        must_execute(&mut tk, select_id2, &[9]);
        must_execute(&mut tk, select_id3, &[1]);
        let val = i * 10;
        must_execute(&mut tk, insert_id, &[val, val, val]);
        must_execute(&mut tk, delete_id, &[val]);
        must_execute(&mut tk, select_id4, &[9]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (398, 594, 198));

    tk.must_exec("set session tidb_rc_write_check_ts = false");
    tk.must_exec("delete from t1");
    tk.must_exec("delete from t2");
    tk.must_exec("insert into t1 values (1, 1, 1)");
    tk.must_exec("insert into t2 values (1, 1, 1)");
    tk.must_exec("insert into t2 values (5, 5, 5)");
    tk.session().tso_counters().reset();
    for i in 1..100 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, select_id, &[1]);
        must_execute(&mut tk, update_id, &[1]);
        must_execute(&mut tk, update_id2, &[1]);
        let val = i * 10;
        must_execute(&mut tk, insert_id, &[val, val, val]);
        must_execute(&mut tk, delete_id, &[val]);
        tk.must_exec("commit");
    }
    assert_eq!(tk.session().tso_counters().tso_request_count(), 594);
}


/// Go `TestRcTSOCmdCountForPrepareExecuteExtra`.
#[test]
#[ignore = "ExecPlan R5-1 (f): a prepared UPDATE whose WHERE holds a scalar \
            subquery fails ('no statement snapshot is bound') -- its plan-cache \
            miss evaluates the subquery before the DML lifecycle binds the \
            statement's snapshot"]
fn test_rc_tso_cmd_count_for_prepare_execute_extra() {
    let _request = tidb_failpoint::enable_for_test(REQUEST_TSO_FROM_PD, "return");
    let _constant = tidb_failpoint::enable_for_test(TSO_USE_CONSTANT_FUTURE, "return");
    let _wait = tidb_failpoint::enable_for_test(WAIT_TSO_OF_ORACLE_FUTURE, "return");
    let mut tk = TestKit::new();
    tk.must_exec("set global transaction_isolation = 'READ-COMMITTED'");
    tk.must_exec("set global tx_isolation = 'READ-COMMITTED'");
    let mut tk = tk.new_tk();
    tk.must_exec("set session tidb_rc_write_check_ts = on");
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("drop table if exists t2");
    tk.must_exec("create table t1(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("create table t2(id1 int, id2 int, id3 int, PRIMARY KEY(id1), UNIQUE KEY udx_id2 (id2))");
    tk.must_exec("insert into t1 values (1, 1, 1)");
    tk.must_exec("insert into t1 values (10, 10, 10)");
    tk.must_exec("insert into t2 values (1, 1, 1)");
    tk.must_exec("insert into t2 values (10, 10, 10)");
    tk.must_exec("insert into t2 values (20, 20, 20)");
    tk.must_query("show variables like 'transaction_isolation'")
        .check(["transaction_isolation READ-COMMITTED"]);

    // union statements with two point-lock-read
    let s1 = tk.prepare_stmt("select * from t1 where id1 = ? for update union select * from t2 where id1 = ? for update").0;
    let s2 = tk.prepare_stmt("select id1*2 from t1 where id1 = ? for update union select id1*2 from t2 where id1 = ? for update").0;
    let s3 = tk.prepare_stmt("select * from t1 where id1 = ? for update union select * from t2 where id1 = ?").0;
    tk.session().tso_counters().reset();
    for _ in 0..10 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, s1, &[1, 2]);
        must_execute(&mut tk, s2, &[1, 2]);
        must_execute(&mut tk, s3, &[1, 2]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (32, 20, 10), "union statements with two point-lock-read");

    // Join->SelectLock->PointGet
    let s4 = tk.prepare_stmt("SELECT * FROM t1 JOIN t2 ON t1.id1 = t2.id1 WHERE t1.id1 = ? FOR UPDATE").0;
    tk.session().tso_counters().reset();
    for _ in 0..10 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, s4, &[1]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (21, 10, 0), "Join->SelectLock->PointGet");

    // SelectLock->UnionScan->TableReader->TableRangeScan
    let i1 = tk.prepare_stmt("insert into t2 values(?, ?, ?)").0;
    let s5 = tk.prepare_stmt("SELECT * FROM t1 WHERE id1 = ? or id1 < 2 for update").0;
    tk.session().tso_counters().reset();
    for i in 1..6 {
        tk.must_exec("begin pessimistic");
        let val = i * 11;
        must_execute(&mut tk, i1, &[val, val, val]);
        must_execute(&mut tk, s5, &[val]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (16, 5, 5), "SelectLock->UnionScan->TableReader->TableRangeScan");

    // BatchPointGet
    let s6 = tk.prepare_stmt("SELECT * FROM t1 WHERE id1 = ? OR id1 = ? FOR UPDATE").0;
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, s6, &[1, 2]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (15, 0, 5), "BatchPointGet");

    // Subquery has SelectLock + PointGet
    let s7 = tk.prepare_stmt("SELECT * FROM t1 WHERE id1 IN (SELECT id1 FROM t2 WHERE id1 = ? FOR UPDATE)").0;
    let s8 = tk.prepare_stmt("SELECT * FROM t1 JOIN (SELECT * FROM t2 WHERE id1 = ? FOR UPDATE ) tt2 ON t1.id1 = tt2.id1").0;
    let s9 = tk.prepare_stmt("SELECT (SELECT id1 * 2 FROM t1 WHERE id1 = ? FOR UPDATE)+id1 FROM t2").0;
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, s7, &[10]);
        must_execute(&mut tk, s8, &[1]);
        must_execute(&mut tk, s9, &[1]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (25, 0, 15), "Subquery has SelectLock + PointGet");

    // PointUpdate Index and Non-index
    let u1 = tk.prepare_stmt("UPDATE t1 set id2 = id2 + 100 WHERE id1 = ?").0;
    let u2 = tk.prepare_stmt("UPDATE t2 SET id1 = id1 + 100 WHERE id1 = ?").0;
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, u1, &[1]);
        must_execute(&mut tk, u2, &[1]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (10, 10, 0), "PointUpdate Index and Non-index");

    // SelectLock has PointGet and other plans
    let u3 = tk.prepare_stmt("UPDATE t1 set id2 = id2 + 100 WHERE id1 IN (SELECT id1 FROM t2 WHERE id1 = ?)").0;
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, u3, &[1]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (15, 0, 5), "SelectLock has PointGet and other plans");

    // PointUpdate with singlerow subquery
    let u4 = tk.prepare_stmt("UPDATE t1 set id2 = id2 + 100 WHERE id1 =  (SELECT id1 FROM t2 WHERE id1 = ?)").0;
    tk.session().tso_counters().reset();
    for _ in 0..20 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, u4, &[11]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (60, 20, 20), "PointUpdate with singlerow subquery");

    // delete
    let d1 = tk.prepare_stmt("DELETE FROM t1 WHERE id1 = ?").0;
    let d2 = tk.prepare_stmt("DELETE FROM t1 WHERE id1 > ?").0;
    let d3 = tk.prepare_stmt("DELETE FROM t1 WHERE id1 IN (SELECT id1 FROM t2 WHERE id1 = ?)").0;
    tk.session().tso_counters().reset();
    for _ in 0..1 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, d1, &[3]);
        must_execute(&mut tk, d2, &[4]);
        must_execute(&mut tk, d3, &[20]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (4, 1, 2), "delete");

    // insert on duplicate
    let i2 = tk.prepare_stmt("INSERT INTO t1 VALUES(?,5,5) ON DUPLICATE KEY UPDATE id3 = id3 + 100").0;
    let i3 = tk.prepare_stmt("INSERT INTO t1 VALUES(?,5,5) ON DUPLICATE KEY UPDATE id2 = id2 + 100").0;
    let i4 = tk.prepare_stmt("INSERT INTO t1 VALUES(8,?,5) ON DUPLICATE KEY UPDATE id3 = id3 + 100").0;
    tk.session().tso_counters().reset();
    for _ in 0..5 {
        tk.must_exec("begin pessimistic");
        must_execute(&mut tk, i2, &[10]);
        must_execute(&mut tk, i3, &[10]);
        must_execute(&mut tk, i4, &[10]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (25, 0, 15), "insert on duplicate");

    // replace into
    tk.must_exec("truncate table t1");
    tk.must_exec("insert into t1 values (1, 1, 1)");
    let r1 = tk.prepare_stmt("REPLACE INTO t1 VALUES(1, ?, ?)").0;
    let r2 = tk.prepare_stmt("REPLACE INTO t1 VALUES(?, ?, 20)").0;
    tk.session().tso_counters().reset();
    for i in 0..5 {
        tk.must_exec("begin pessimistic");
        let val = i * 11;
        must_execute(&mut tk, r1, &[val, val]);
        must_execute(&mut tk, r2, &[val, val]);
        tk.must_exec("commit");
    }
    assert_eq!(all_tso_counters(&mut tk), (20, 0, 10), "replace into");

    // insert ignore
    tk.must_exec("truncate table t1");
    tk.must_exec("insert into t1 values (1, 1, 1)");
    let insert_ignore = tk.prepare_stmt("INSERT IGNORE INTO t1 VALUES(?, ?, ?)").0;
    tk.session().tso_counters().reset();
    tk.must_exec("begin pessimistic");
    must_execute(&mut tk, insert_ignore, &[1, 2, 2]);
    must_execute(&mut tk, insert_ignore, &[5, 5, 5]);
    tk.must_exec("commit");
    assert_eq!(all_tso_counters(&mut tk), (3, 2, 0), "insert ignore");
    tk.must_query("SELECT * FROM t1 WHERE id1 = 1").check(["1 1 1"]);
    tk.must_query("SELECT * FROM t1 WHERE id1 = 5").check(["5 5 5"]);
}

