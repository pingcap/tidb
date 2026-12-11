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

//! Go `pkg/executor/join/test/indexjoin/index_lookup_merge_join_test.go`.
//! Go master's planner no longer builds `IndexLookUpMergeJoin` (the
//! `INL_MERGE_JOIN` hint is deprecated with a 1815 warning and the join is a
//! MergeJoin), so `testIssue18068`'s batch-size site has no executor here;
//! the statements still run as Go's do.

use crate::support::testkit::TestKit;

/// Go `TestIssue18068` (its `testIssue18068` failpoint shrinks the outer
/// merge worker's batch, an executor Go master no longer plans).
#[test]
fn test_issue_18068() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t, s");
    tk.must_exec("create table t (a int, index idx(a))");
    tk.must_exec("create table s (a int, index idx(a))");
    tk.must_exec(
        "insert into t values(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1);",
    );
    tk.must_exec(
        "insert into s values(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1),(1);",
    );
    tk.must_exec("set @@tidb_index_join_batch_size=1");
    tk.must_exec("set @@tidb_max_chunk_size=32");
    tk.must_exec("set @@tidb_init_chunk_size=1");
    tk.must_exec("set @@tidb_index_lookup_join_concurrency=2");

    tk.must_exec("select  /*+ inl_merge_join(s)*/ 1 from t join s on t.a = s.a limit 1");
    // Do not hang in index merge join when the second and third execute.
    tk.must_exec("select  /*+ inl_merge_join(s)*/ 1 from t join s on t.a = s.a limit 1");
    tk.must_exec("select  /*+ inl_merge_join(s)*/ 1 from t join s on t.a = s.a limit 1");
    // Oracle (Go master): the hint is deprecated and the join is a MergeJoin.
    tk.must_query("show warnings").check([
        "Warning 1815 The INDEX MERGE JOIN hint is deprecated for usage, try other hints.",
    ]);
    let plan = tk.must_query("explain format='brief' select  /*+ inl_merge_join(s)*/ 1 from t join s on t.a = s.a limit 1");
    assert!(
        plan.rows().iter().any(|row| row[0].contains("MergeJoin")),
        "{:?}",
        plan.rows()
    );
}
