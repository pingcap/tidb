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

//! Go `pkg/executor/test/cte/cte_test.go` (`TestCTEPanic`,
//! `TestCTEIterationMemTracker`, `TestCTEIssue49096`), on the mock
//! store through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestCTEPanic`.
#[test]
fn test_cte_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("use test;");
    tk.must_exec("create table t1(c1 int)");
    tk.must_exec("insert into t1 values(1), (2), (3)");

    let fp_path_prefix = "github.com/pingcap/tidb/pkg/executor/";
    for fp in ["testCTESeedPanic", "testCTERecursivePanic"] {
        let _fp = tidb_failpoint::enable_for_test(
            &format!("{fp_path_prefix}{fp}"),
            &format!(r#"panic("{fp}")"#),
        );
        let err = tk
            .must_exec_to_err("with recursive cte1 as (select c1 from t1 union all select c1 + 1 from cte1 where c1 < 5) select t_alias_1.c1 from cte1 as t_alias_1 inner join cte1 as t_alias_2 on t_alias_1.c1 = t_alias_2.c1 order by c1")
            .to_string();
        assert!(err.contains(fp), "{err}");
    }
}

/// Go `TestCTEIterationMemTracker`: under a 10-byte quota with the `log`
/// OOM action, every recursive iteration finds a CTE storage spilled
/// (`assertIterTableSpillToDisk`). Go draws the rows from `rand.Intn(100)`;
/// any values in that range serve.
#[test]
fn test_cte_iteration_mem_tracker() {
    let mut tk = TestKit::new();
    let mut insert = "insert into t1 values(0)".to_owned();
    let row_num = 1000;
    for i in 1..row_num {
        insert.push_str(&format!(", ({})", (i * 37) % 100));
    }
    tk.must_exec("use test;");
    tk.must_exec("drop table if exists t1;");
    tk.must_exec("create table t1(c1 int);");
    tk.must_exec(&insert);

    tk.must_exec("set @@cte_max_recursion_depth=1000000");
    tk.must_exec("set global tidb_mem_oom_action = 'log';");
    tk.must_exec("set @@tidb_mem_quota_query=10;");
    let max_iter = 5000;
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/assertIterTableSpillToDisk",
        &format!("return({max_iter})"),
    );
    tk.must_query(&format!(
        "explain analyze with recursive cte1 as (select c1 from t1 union all select c1 + 1 c1 from cte1 where c1 < {max_iter}) select * from cte1"
    ));
    tk.must_exec("set global tidb_mem_oom_action = default;");
}

/// Go `TestCTEIssue49096`: a panic in a CTE reader's Close
/// (`mock_cte_exec_panic_avoid_deadlock`, holding the producer) neither
/// deadlocks the statement's other reader of that CTE nor fails the INSERT
/// (Go's `exec.Close` recovers it and `handleNoDelay` only logs it).
#[test]
fn test_cte_issue49096() {
    let mut tk = TestKit::new();
    tk.must_exec("use test;");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/mock_cte_exec_panic_avoid_deadlock",
        "return(true)",
    );
    let mut insert = "insert into t1 values(0)".to_owned();
    for i in 1..10 {
        insert.push_str(&format!(", ({})", (i * 37) % 100));
    }
    tk.must_exec("drop table if exists t1, t2;");
    tk.must_exec("create table t1(c1 int);");
    tk.must_exec("create table t2(c1 int);");
    tk.must_exec(&insert);
    // should be insert statement, otherwise it couldn't step int
    // resetCTEStorageMap in handleNoDelay func.
    tk.must_exec(
        "insert into t2 with cte1 as ( select c1 from t1) select c1 from cte1 natural join (select * from cte1 where c1 > 0) cte2 order by c1;",
    ); // No deadlock
}
