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

//! Go `tests/integrationtest/t/planner/core/casetest/physicalplantest/physical_plan.test`.

use crate::support::testkit::*;

/// `TestPushdownDistinctEnableAggPushDownDisable`'s DISTINCT over a static
/// partition union: the aggregation merges through the projection and is
/// then pushed below the PartitionUnion (Go `aggPushDown`'s
/// "Aggregation->Projection->Union All" path), into each partition's cop task.
#[test]
fn test_distinct_crosses_projection_then_partition_union() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE `tc`(`timestamp` timestamp NULL DEFAULT NULL, KEY `idx_timestamp` (`timestamp`)) PARTITION BY RANGE ( UNIX_TIMESTAMP(`timestamp`) ) (PARTITION `p2020072312` VALUES LESS THAN (1595480400),PARTITION `p2020072313` VALUES LESS THAN (1595484000))");
    tk.must_exec("set session sql_mode=''");
    tk.must_exec("set session tidb_hashagg_partial_concurrency=1");
    tk.must_exec("set session tidb_hashagg_final_concurrency=1");
    tk.must_exec("set @@tidb_partition_prune_mode='static'");
    tk.must_exec("set @@session.tidb_opt_distinct_agg_push_down = 1");
    tk.must_exec("set session tidb_opt_agg_push_down = 0");
    tk.must_query("explain format = 'plan_tree' select distinct DATE_FORMAT(timestamp, '%Y-%m-%d %H') as tt from tc").check([
        "HashAgg root  group by:Column, funcs:firstrow(Column)->Column",
        "└─PartitionUnion root  ",
        "  ├─HashAgg root  group by:Column, funcs:firstrow(Column)->Column, funcs:firstrow(Column)->Column",
        "  │ └─IndexReader root  index:HashAgg",
        "  │   └─HashAgg cop[tikv]  group by:date_format(test.tc.timestamp, \"%Y-%m-%d %H\"), ",
        "  │     └─IndexFullScan cop[tikv] table:tc, partition:p2020072312, index:idx_timestamp(timestamp) keep order:false, stats:pseudo",
        "  └─HashAgg root  group by:Column, funcs:firstrow(Column)->Column, funcs:firstrow(Column)->Column",
        "    └─IndexReader root  index:HashAgg",
        "      └─HashAgg cop[tikv]  group by:date_format(test.tc.timestamp, \"%Y-%m-%d %H\"), ",
        "        └─IndexFullScan cop[tikv] table:tc, partition:p2020072313, index:idx_timestamp(timestamp) keep order:false, stats:pseudo",
    ]);
}
