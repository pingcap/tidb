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

//! Go `tests/integrationtest/t/planner/core/indexmerge_path.test`'s
//! `TestMVIndexRangeOnTrailingColumn` case at Go master 727915525b9.

use crate::support::testkit::*;

/// A finished union IndexMerge over a multi-valued partial path keeps order
/// as Go `getIndexMergeCandidate` matches it (`isMatchPropForIndexMerge`):
/// the array value is a point, so ORDER BY the trailing `id` is the partial
/// scan's order and the LIMIT is embedded in the merge.
#[test]
fn test_mv_index_merge_keep_order_embeds_limit() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(
        "create table t(id bigint primary key, a int, b int, c int, d int, s varchar(100), j json, \
         index idx_j_id((cast(j as signed array)), id))",
    );
    tk.must_query("explain format='plan_tree' select /*+ use_index_merge(t, idx_j_id) */ * from t where (1 member of (j)) and id > 100 order by id limit 10").check([
        "IndexMerge root  type: union, limit embedded(offset:0, count:10)",
        "├─Limit(Build) cop[tikv]  offset:0, count:10",
        "│ └─IndexRangeScan cop[tikv] table:t, index:idx_j_id(cast(`j` as signed array), id) range:(1 100,1 +inf], keep order:true, stats:pseudo",
        "└─TableRowIDScan(Probe) cop[tikv] table:t keep order:false, stats:pseudo",
    ]);
}
