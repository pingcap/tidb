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

//! Go `optimize`'s `ast.Walk(node, hintProcessor)` stamps every
//! SelectStmt's `QueryBlockOffset` in visit order -- the select list before
//! FROM -- and `buildSelect` pushes the stamped offset. A select-list
//! subquery beside a derived table is block 2 and the derived table block
//! 3; numbering them in build order (FROM first) handed the subquery the
//! derived table's hints, losing its NO_DECORRELATE. Plan from gorun-master.

use crate::support::testkit::TestKit;

#[test]
fn a_select_list_subquery_keeps_its_hints_beside_a_derived_table() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t1 (g int, n int, key idx(g, n))");
    tk.must_exec("create table t2 (g int, n int)");
    let rows = tk.must_query(
        "explain select q.g, (select /*+ no_decorrelate() */ count(*) from t2 where n = q.n) \
         from (select g, min(n) as n from t1 group by g) q",
    );
    let ids: Vec<&str> = rows.rows().iter().map(|row| row[0].as_str()).collect();
    assert_eq!(
        ids[..3],
        ["Projection_12", "└─Apply_15", "  ├─HashAgg_16(Build)"],
        "{ids:?}"
    );
    assert_eq!(
        rows.rows()[1][4],
        "CARTESIAN left outer join, left side:HashAgg_16"
    );
    assert!(tk.must_query("show warnings").rows().is_empty());
}
