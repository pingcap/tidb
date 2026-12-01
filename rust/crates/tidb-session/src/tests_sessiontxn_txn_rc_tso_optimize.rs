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
#[ignore = "ExecPlan R5-1 (b): 198 requests where Go makes 495 -- Go warms up \
            in the planner (optimize.go:361) and read committed's warm-up \
            requests the statement timestamp at once (prepareStmtTS)"]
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
