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

//! Go `pkg/executor/test/seqtest/seq_executor_test.go` (`TestParallelHashAggClose`, `TestUnparallelHashAggClose`, `TestIndexMergeReaderClose`, `TestAnalyzeNextRawErrorNoLeak`), on the mock store through the session, as Go's testkit
//! runs them.

use crate::support::testkit::*;

/// Go `TestParallelHashAggClose`.
#[test]
fn test_parallel_hash_agg_close() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int, b int)");
    tk.must_exec("insert into t values(1,1),(2,2)");
    // desc select sum(a) from (select cast(t.a as signed) as a, b from t) t group by b
    // HashAgg_8                | 2.40  | root       | group by:t.b, funcs:sum(t.a)
    // └─Projection_9           | 3.00  | root       | cast(test.t.a), test.t.b
    //   └─TableReader_11       | 3.00  | root       | data:TableFullScan_10
    //     └─TableFullScan_10   | 3.00  | cop[tikv]  | table:t, keep order:fa$se, stats:pseudo |

    // Goroutine should not leak when error happen.
    let _error = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/aggregate/parallelHashAggError",
        "return(true)",
    );
    let err = tk
        .exec_to_err("select sum(a) from (select cast(t.a as signed) as a, b from t) t group by b;")
        .expect("the parallel aggregation fails");
    assert_eq!(err.message, "HashAggExec.parallelExec error");
}

/// Go `TestUnparallelHashAggClose`.
#[test]
fn test_unparallel_hash_agg_close() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int, b int)");
    tk.must_exec("insert into t values(1,1),(2,2)");

    // Goroutine should not leak when error happen.
    let _error = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/aggregate/unparallelHashAggError",
        "return(true)",
    );
    tk.must_exec("set tidb_executor_concurrency=1;");
    let err = tk
        .exec_to_err(
            "select sum(distinct a) from (select cast(t.a as signed) as a, b from t) t group by b;",
        )
        .expect("the unparallel aggregation fails");
    assert_eq!(err.message, "HashAggExec.unparallelExec error");
}

/// Go `TestIndexMergeReaderClose`: a partial index worker that fails
/// to start fails the read (Go also checks no worker goroutine is left).
#[test]
fn test_index_merge_reader_close() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t (a int, b int)");
    tk.must_exec("create index idx1 on t(a)");
    tk.must_exec("create index idx2 on t(b)");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/startPartialIndexWorkerErr",
        "return",
    );
    let err = tk
        .must_exec_to_err(
            "select /*+ USE_INDEX_MERGE(t, idx1, idx2) */ * from t where a > 10 or b < 100",
        )
        .to_string();
    assert!(
        err.contains("inject an error before start partialIndexWorker"),
        "{err}"
    );
}

/// Go `TestAnalyzeNextRawErrorNoLeak`.
#[test]
fn test_analyze_next_raw_error_no_leak() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("create table t1(id int, c varchar(32))");
    tk.must_exec("set @@session.tidb_analyze_version = 2");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/distsql/mockNextRawError",
        "return(true)",
    );
    tk.must_get_err_msg("analyze table t1", "mockNextRawError");
}
