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

//! Go master `tests/integrationtest/t/planner/core/integration.test` cases.

use crate::support::testkit::*;

/// Go `TestLimitPushDown`: a TopN goes to the coprocessor within
/// `tidb_opt_limit_push_down_threshold`, and `LIMIT_TO_COP` pushes it past the
/// threshold (`buildLimit` takes `PreferLimitToCop` from the table hints).
#[test]
fn test_limit_push_down() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    tk.must_exec("insert into t values (1)");
    tk.must_exec("analyze table t all columns");
    tk.must_query("select @@tidb_opt_limit_push_down_threshold")
        .check(["5000"]);
    let root = |count: u64| {
        vec![
            format!("TopN root  test.t.a:desc, offset:0, count:{count}"),
            "└─TableReader root  data:TableFullScan".to_owned(),
            "  └─TableFullScan cop[tikv] table:t keep order:false".to_owned(),
        ]
    };
    let pushed = |count: u64| {
        vec![
            format!("TopN root  test.t.a:desc, offset:0, count:{count}"),
            "└─TableReader root  data:TopN".to_owned(),
            format!("  └─TopN cop[tikv]  test.t.a:desc, offset:0, count:{count}"),
            "    └─TableFullScan cop[tikv] table:t keep order:false".to_owned(),
        ]
    };
    tk.must_exec("set tidb_opt_limit_push_down_threshold=0");
    tk.must_query("explain format='plan_tree' select a from t order by a desc limit 10")
        .check(root(10));
    tk.must_exec("set tidb_opt_limit_push_down_threshold=10");
    tk.must_query("explain format='plan_tree' select a from t order by a desc limit 10")
        .check(pushed(10));
    tk.must_query("explain format='plan_tree' select a from t order by a desc limit 11")
        .check(root(11));
    tk.must_query(
        "explain format='plan_tree' select /*+ limit_to_cop() */ a from t order by a desc limit 11",
    )
    .check(pushed(11));
}
