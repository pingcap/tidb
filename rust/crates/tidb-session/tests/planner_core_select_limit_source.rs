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

//! `sql_select_limit` under EXPLAIN (Go `TryAddExtraLimit`'s `ExplainStmt`
//! arm, applied after the binding match): Go master's
//! `planner/core/issuetest/planner_issue.test` `TestIssue29221` and
//! `planner/core/integration.test` `TestIssue27949`.

use crate::support::testkit::*;

/// Go `TestIssue29221`: the cap is a LIMIT the union IndexMerge embeds.
#[test]
fn test_issue_29221() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set tidb_enable_index_merge=on");
    tk.must_exec("create table t(a int, b int, index idx_a(a), index idx_b(b))");
    tk.must_exec("set @@session.sql_select_limit=3");
    let embedded = [
        "IndexMerge root  type: union, limit embedded(offset:0, count:3)",
        "├─Limit(Build) cop[tikv]  offset:0, count:3",
        "│ └─IndexRangeScan cop[tikv] table:t, index:idx_a(a) range:[1,1], keep order:false, stats:pseudo",
        "├─Limit(Build) cop[tikv]  offset:0, count:3",
        "│ └─IndexRangeScan cop[tikv] table:t, index:idx_b(b) range:[1,1], keep order:false, stats:pseudo",
        "└─TableRowIDScan(Probe) cop[tikv] table:t keep order:false, stats:pseudo",
    ];
    tk.must_query("explain format = 'plan_tree' select * from t where a = 1 or b = 1")
        .check(embedded);
    tk.must_query("explain format = 'plan_tree' select /*+ use_index_merge(t) */ * from t where a = 1 or b = 1")
        .check(embedded);
}

/// Go `TestIssue27949`: a matched binding's plan still takes the cap.
#[test]
fn test_issue_27949() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t27949 (a int, b int, key(b))");
    tk.must_exec(
        "create global binding for select * from t27949 where b=1 using select * from t27949 ignore index(b) where b=1",
    );
    tk.must_exec("set @@sql_select_limit=100");
    tk.must_query("explain format='plan_tree' select * from t27949 where b=1")
        .check([
            "Limit root  offset:0, count:100",
            "└─TableReader root  data:Limit",
            "  └─Limit cop[tikv]  offset:0, count:100",
            "    └─Selection cop[tikv]  eq(test.t27949.b, 1)",
            "      └─TableFullScan cop[tikv] table:t27949 keep order:false, stats:pseudo",
        ]);
}
