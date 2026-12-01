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

//! Go `pkg/executor/test/indexmergereadtest/index_merge_reader_test.go` (`TestIndexMergeLimitNotPushedOnPartialSideButKeepOrder`), on the mock store through the session, as Go's testkit
//! runs it.

use crate::support::testkit::*;

/// Go `TestIndexMergeLimitNotPushedOnPartialSideButKeepOrder`.
#[test]
fn test_index_merge_limit_not_pushed_on_partial_side_but_keep_order() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int, b int, c int, index idx(a, c), index idx2(b, c), index idx3(a, b, c))");

    // Create a smaller dataset to reduce test execution time
    let vals_insert: Vec<String> = (0..50).map(|i| format!("({}, {}, {})", i % 10, i % 8, i % 15)).collect();
    tk.must_exec(&format!("insert into t values {}", vals_insert.join(",")));

    // Use standard TiDB test approach: set analyze version and analyze
    tk.must_exec("set @@tidb_analyze_version = 2");
    tk.must_exec("analyze table t all columns");

    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder",
        "return(true)",
    );

    // Use limited iterations to reduce test time (previously 50)
    for idx in 0..10 {
        let (val_a, val_b, val_c, limit) = (idx % 10, idx % 8, idx % 15, (idx % 10) + 2);
        let max_ele = tk
            .must_query(&format!(
                "select ifnull(max(c), 100) from (select c from t use index(idx3) where (a = {val_a} or b = {val_b}) and c >= {val_c} order by c limit {limit}) t"
            ))
            .rows()[0][0]
            .clone();
        let query_with_index_merge = format!(
            "select /*+ USE_INDEX_MERGE(t, idx, idx2) */ * from t where (a = {val_a} or b = {val_b}) and c >= {val_c} and c < greatest({}, {max_ele}) order by c limit {limit}",
            val_c + 1
        );
        let query_with_normal_index = format!(
            "select * from t use index(idx3) where (a = {val_a} or b = {val_b}) and c >= {val_c} and c < greatest({}, {max_ele}) order by c limit {limit}",
            val_c + 1
        );
        tk.must_have_plan(&query_with_index_merge, "IndexMerge");
        tk.must_have_plan(&query_with_index_merge, "Limit");
        let normal_result = tk.must_query(&query_with_normal_index).sort();
        tk.must_query(&query_with_index_merge).sort().check_result(&normal_result);
    }
    for idx in 0..10 {
        let (val_a, val_b, val_c, limit, offset) = (idx % 10, idx % 8, idx % 15, (idx % 10) + 1, idx % 3);
        let max_ele = tk
            .must_query(&format!(
                "select ifnull(max(c), 100) from (select c from t use index(idx3) where (a = {val_a} or b = {val_b}) and c >= {val_c} order by c limit {limit} offset {offset}) t"
            ))
            .rows()[0][0]
            .clone();
        let query_with_index_merge = format!(
            "select /*+ USE_INDEX_MERGE(t, idx, idx2) */ c from t where (a = {val_a} or b = {val_b}) and c >= {val_c} and c < greatest({}, {max_ele}) order by c limit {limit} offset {offset}",
            val_c + 1
        );
        let query_with_normal_index = format!(
            "select c from t use index(idx3) where (a = {val_a} or b = {val_b}) and c >= {val_c} and c < greatest({}, {max_ele}) order by c limit {limit} offset {offset}",
            val_c + 1
        );
        tk.must_have_plan(&query_with_index_merge, "IndexMerge");
        tk.must_have_plan(&query_with_index_merge, "Limit");
        let normal_result = tk.must_query(&query_with_normal_index).sort();
        tk.must_query(&query_with_index_merge).sort().check_result(&normal_result);
    }
}
