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

//! Go `tests/integrationtest/t/planner/core/point_get_plan.test`.

use crate::support::testkit::*;

/// A clustered composite primary key's point get on a hash-partitioned
/// table prints no `handle:` (Go `PointGetPlan.OperatorInfo` prints it only
/// for an `IntHandle`), also under static pruning, where the plan names the
/// partition's physical id.
#[test]
fn test_clustered_partition_point_get_prints_no_handle() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@tidb_partition_prune_mode = 'static'");
    tk.must_exec("set tidb_enable_clustered_index = 'ON'");
    tk.must_exec("create table t(a int, b int, c int, primary key (a, b)) PARTITION BY HASH(a) PARTITIONS 4");
    tk.must_exec("insert into t values (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4)");
    tk.must_query("explain format='plan_tree' select * from t where a = 1 and b = 1")
        .check(["Point_Get root table:t, partition:p1, clustered index:PRIMARY(a, b) "]);
}

/// Go `getNameValuePairs` keys only a literal or a parameter written without
/// parentheses: any other constant is the ordinary planner's. The warning
/// `sql_select_limit` raises when it discards a fast plan tells the two apart
/// (captured from Go master).
#[test]
fn test_fast_point_plan_keys_only_literals() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, a int, unique key(a))");
    tk.must_exec("insert into t values (1, 1), (2, 2), (-1, -1)");
    tk.must_exec("create table t2(a int, b int, c int, primary key(a, b) clustered)");
    tk.must_exec("insert into t2 values (1, 2, 3)");
    tk.must_exec("set sql_select_limit = 1");
    for (query, row, fast) in [
        ("select * from t where id = 2", "2 2", true),
        ("select * from t where 2 = id", "2 2", true),
        ("select * from t where id = true", "1 1", true),
        ("select * from t where id = 1+1", "2 2", false),
        ("select * from t where id = -1", "-1 -1", false),
        ("select * from t where id = (2)", "2 2", false),
        ("select * from t where (id) = 2", "2 2", false),
        ("select * from t where (id = 2)", "2 2", false),
        ("select * from t where a = (2)", "2 2", false),
        ("select * from t2 where (a = 1) and (b = 2)", "1 2 3", false),
    ] {
        tk.must_query(query).check([row]);
        let warnings = tk.must_query("show warnings");
        assert_eq!(!warnings.rows().is_empty(), fast, "{query}: {:?}", warnings.rows());
    }
}

/// Go `newBatchPointGetPlan` looks through one pair of parentheses around the
/// column and around each item; every spelling reads the same rows.
#[test]
fn test_batch_point_get_parentheses() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, a int, unique key(a))");
    tk.must_exec("insert into t values (1, 1), (2, 2), (-1, -1)");
    tk.must_exec("create table t2(a int, b int, c int, primary key(a, b) clustered)");
    tk.must_exec("insert into t2 values (1, 2, 3)");
    for (query, row) in [
        ("select * from t where (id) in (1, 5)", "1 1"),
        ("select * from t where id in ((1), 5)", "1 1"),
        ("select * from t where id in (((1)), 5)", "1 1"),
        ("select * from t where a in ((1), 5)", "1 1"),
        ("select * from t where (id in (1, 5))", "1 1"),
        ("select * from t where id in (0+1, 5)", "1 1"),
        ("select * from t where id in (-1, 5)", "-1 -1"),
        ("select * from t2 where (a, b) in ((1, (2)), (3, 4))", "1 2 3"),
        ("select * from t2 where (a, b) in ((1, 2), (3, -4))", "1 2 3"),
    ] {
        tk.must_query(query).check([row]);
    }
    tk.must_query("explain format='plan_tree' select * from t where (id) in (1, 5)")
        .check(["Batch_Point_Get root table:t handle:[1 5], keep order:false, desc:false"]);
}
