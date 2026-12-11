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
    tk.must_exec(
        "create table t(a int, b int, c int, primary key (a, b)) PARTITION BY HASH(a) PARTITIONS 4",
    );
    tk.must_exec("insert into t values (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4)");
    tk.must_query("explain format='plan_tree' select * from t where a = 1 and b = 1")
        .check(["Point_Get root table:t, partition:p1, clustered index:PRIMARY(a, b) "]);
}
