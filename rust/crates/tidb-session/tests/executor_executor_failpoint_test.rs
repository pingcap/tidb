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

//! Go `pkg/executor/executor_failpoint_test.go` (`TestIssue21441`, `TestShuffleExit`,
//! `TestHandleForeignKeyCascadePanic`, `TestBuildProjectionForIndexJoinPanic`), on the
//! mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestIssue21441`: no more children are in flight than the union's
/// concurrency. Go enables the pre-move path `executor/union/issue21441`,
/// which no site reads; this enables the site's own path. Go's
/// `InitChunkSize = MaxChunkSize = 1` is the chunk-size failpoints here
/// (the variables' minimums are higher).
#[test]
fn test_issue21441() {
    let _issue = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/unionexec/issue21441", "return");
    let _init_cap = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/internal/exec/initCap", "return(1)");
    let _max_chunk_size =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/internal/exec/maxChunkSize", "return(1)");
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int)");
    tk.must_exec("insert into t values(1),(2),(3)");
    let sql = "select a from t union all select a from t union all select a from t union all select a from t \
               union all select a from t union all select a from t union all select a from t union all select a from t";
    let mut expected = Vec::new();
    for value in ["1", "2", "3"] {
        expected.extend(std::iter::repeat_n(value, 8));
    }
    tk.must_query(sql).sort().check(expected);
}

/// Go `TestShuffleExit`.
#[test]
fn test_shuffle_exit() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1;");
    tk.must_exec("create table t1(i int, j int, k int);");
    tk.must_exec("insert into t1 VALUES (1,1,1),(2,2,2),(3,3,3),(4,4,4);");
    let _error = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/shuffleError", "return(true)");
    let _split =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/shuffleExecFetchDataAndSplit", "return(true)");
    let _run =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/shuffleWorkerRun", r#"panic("ShufflePanic")"#);
    let err = tk
        .must_exec_to_err("SELECT SUM(i) OVER W FROM t1 WINDOW w AS (PARTITION BY j ORDER BY i) ORDER BY 1+SUM(i) OVER w;")
        .to_string();
    assert!(err.contains("ShuffleExec.Next error"), "{err}");
}

/// Go `TestHandleForeignKeyCascadePanic`.
#[test]
fn test_handle_foreign_key_cascade_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1, t2;");
    tk.must_exec("create table t1 (id int key, a int, index (a));");
    tk.must_exec("create table t2 (id int key, a int, index (a), constraint fk_1 foreign key (a) references t1(a));");
    tk.must_exec("alter table t2 drop foreign key fk_1;");
    tk.must_exec("alter table t2 add constraint fk_1 foreign key (a) references t1(a) on delete set null;");
    tk.must_exec("replace into t1 values (1, 1);");
    let _fp =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/handleForeignKeyCascadeError", "return(true)");
    let err = tk.must_exec_to_err("replace into t1 values (1, 2);").to_string();
    assert!(err.contains("handleForeignKeyCascadeError"), "{err}");
}

/// Go `TestBuildProjectionForIndexJoinPanic`.
#[test]
fn test_build_projection_for_index_join_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1, t2;");
    tk.must_exec("create table t1(a int, b varchar(8));");
    tk.must_exec("insert into t1 values(1,'1');");
    tk.must_exec("create table t2(a int , b varchar(8) GENERATED ALWAYS AS (c) VIRTUAL, c varchar(8), PRIMARY KEY (a));");
    tk.must_exec("insert into t2(a) values(1);");
    let _fp =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/buildProjectionForIndexJoinPanic", "return(true)");
    let err = tk.must_exec_to_err("select /*+ tidb_inlj(t2) */ t2.b, t1.b from t1 join t2 ON t2.a=t1.a;").to_string();
    assert!(err.contains("buildProjectionForIndexJoinPanic"), "{err}");
}
