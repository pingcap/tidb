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

//! Go `tests/integrationtest/t/planner/core/casetest/predicate_simplification.test`.

use crate::support::testkit::*;

/// "Test removing redundant branches from OR list": `t5.c1 = null` is a
/// false OR branch (constant propagation's `tryToUpdateEQList` makes a CNF
/// with `col = NULL` false), so the remaining branch's conjuncts push to both
/// sides of the join.
#[test]
fn test_or_branch_with_null_equality_is_dropped() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t5 (c0 int, c1 int)");
    tk.must_exec("create table t6 (c0 int, c1 int)");
    tk.must_query(
        "explain format='plan_tree'  select * from t5 join t6 on t5.c0 = t6.c0
	where t5.c1 = null or t5.c1 > 0 and t6.c1 > 0",
    )
    .check([
        "HashJoin root  inner join, equal:[eq(test.t5.c0, test.t6.c0)]",
        "├─TableReader(Build) root  data:Selection",
        "│ └─Selection cop[tikv]  gt(test.t6.c1, 0), not(isnull(test.t6.c0))",
        "│   └─TableFullScan cop[tikv] table:t6 keep order:false, stats:pseudo",
        "└─TableReader(Probe) root  data:Selection",
        "  └─Selection cop[tikv]  gt(test.t5.c1, 0), not(isnull(test.t5.c0))",
        "    └─TableFullScan cop[tikv] table:t5 keep order:false, stats:pseudo",
    ]);
}
