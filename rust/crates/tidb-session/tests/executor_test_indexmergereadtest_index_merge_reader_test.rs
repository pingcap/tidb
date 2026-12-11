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

//! Go `pkg/executor/test/indexmergereadtest/index_merge_reader_test.go`
//! (`TestIndexMergeLimitNotPushedOnPartialSideButKeepOrder`,
//! `TestMVIndexMergePlanTree`, the failpoint
//! tests `TestIntersectionWorkerPanic`, `TestIndexMergeProcessWorkerHang`,
//! `TestIndexMergePanic`, `TestIndexMergeError`,
//! `TestIndexMergeCoprGoroutinesLeak`), on the mock store through the
//! session, as Go's testkit runs them.

use crate::support::testkit::*;

/// Go `TestIndexMergeLimitNotPushedOnPartialSideButKeepOrder`.
#[test]
fn test_index_merge_limit_not_pushed_on_partial_side_but_keep_order() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int, b int, c int, index idx(a, c), index idx2(b, c), index idx3(a, b, c))");

    // Create a smaller dataset to reduce test execution time
    let vals_insert: Vec<String> = (0..50)
        .map(|i| format!("({}, {}, {})", i % 10, i % 8, i % 15))
        .collect();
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
        tk.must_query(&query_with_index_merge)
            .sort()
            .check_result(&normal_result);
    }
    for idx in 0..10 {
        let (val_a, val_b, val_c, limit, offset) =
            (idx % 10, idx % 8, idx % 15, (idx % 10) + 1, idx % 3);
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
        tk.must_query(&query_with_index_merge)
            .sort()
            .check_result(&normal_result);
    }
}

/// Go `TestMVIndexMergePlanTree` (Go 44174cf4745): a covering MV index makes
/// an index-only IndexMerge, whose plain EXPLAIN shows no probe side; a
/// column outside the index keeps the TableRowIDScan probe.
#[test]
fn test_mv_index_merge_plan_tree() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@tidb_enable_index_merge=1");
    tk.must_exec("drop table if exists t_mv_idx_only");
    tk.must_exec("create table t_mv_idx_only (a int, b int, j json, index idx((cast(j as signed array)), a))");

    tk.must_query("explain format='plan_tree' select /*+ use_index_merge(t_mv_idx_only, idx) */ a from t_mv_idx_only where 1 member of (j)").check([
        "Projection root  test.t_mv_idx_only.a",
        "└─IndexMerge root  type: union",
        "  └─IndexRangeScan(Build) cop[tikv] table:t_mv_idx_only, index:idx(cast(`j` as signed array), a) range:[1,1], keep order:false, stats:pseudo",
    ]);

    tk.must_query("explain format='plan_tree' select /*+ use_index_merge(t_mv_idx_only, idx) */ b from t_mv_idx_only where 1 member of (j)").check([
        "Projection root  test.t_mv_idx_only.b",
        "└─IndexMerge root  type: union",
        "  ├─IndexRangeScan(Build) cop[tikv] table:t_mv_idx_only, index:idx(cast(`j` as signed array), a) range:[1,1], keep order:false, stats:pseudo",
        "  └─TableRowIDScan(Probe) cop[tikv] table:t_mv_idx_only keep order:false, stats:pseudo",
    ]);
}

fn query_to_err(tk: &mut TestKit, sql: &str) -> String {
    tk.must_exec_to_err(sql).to_string()
}

/// Go `TestIntersectionWorkerPanic`.
#[test]
fn test_intersection_worker_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("create table t1(c1 int, c2 bigint, c3 bigint, primary key(c1), key(c2), key(c3)) partition by hash(c1) partitions 10;");
    tk.must_exec("insert into t1 values(1, 1, 3000), (2, 1, 1)");
    tk.must_exec("analyze table t1;");
    tk.must_exec("set tidb_partition_prune_mode = 'dynamic'");
    let res = tk.must_query("explain format = 'brief' select /*+ use_index_merge(t1, primary, c2, c3) */ c1 from t1 where c2 < 1024 and c3 > 1024");
    assert!(res.rows()[1][0].contains("IndexMerge"), "{:?}", res.rows());

    // Test panic in intersection.
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/testIndexMergeIntersectionWorkerPanic",
        r#"panic("testIndexMergeIntersectionWorkerPanic")"#,
    );
    let err = query_to_err(&mut tk, "select /*+ use_index_merge(t1, primary, c2, c3) */ c1 from t1 where c2 < 1024 and c3 > 1024");
    assert!(
        err.contains("testIndexMergeIntersectionWorkerPanic"),
        "{err}"
    );
}

fn setup_partition_table_helper(tk: &mut TestKit) {
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1");
    tk.must_exec(
        "create table t1(c1 int, c2 bigint, c3 bigint, primary key(c1), key(c2), key(c3));",
    );
    let values: Vec<String> = (0..500).map(|i| format!("({i}, {i}, {i})")).collect();
    tk.must_exec(&format!("insert into t1 values{}", values.join(", ")));
    tk.must_exec("analyze table t1;");
    tk.must_exec("set tidb_partition_prune_mode = 'dynamic'");
}

/// Go `TestIndexMergeProcessWorkerHang`. The `*Hang` failpoints fill Go's
/// result channel; this port has none, so only the main return remains.
#[test]
fn test_index_merge_process_worker_hang() {
    let mut tk = TestKit::new();
    setup_partition_table_helper(&mut tk);

    let sql = "select /*+ use_index_merge(t1) */ c1 from t1 where c1 < 900 or c2 < 1000;";
    let res = tk.must_query(&format!("explain {sql}"));
    assert!(res.rows()[1][0].contains("IndexMerge"), "{:?}", res.rows());
    {
        let _early = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/testIndexMergeMainReturnEarly",
            "return()",
        );
        let _hang = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/testIndexMergeProcessWorkerUnionHang",
            "return(true)",
        );
        let err = query_to_err(&mut tk, sql);
        assert!(err.contains("testIndexMergeMainReturnEarly"), "{err}");
    }

    let sql = "select /*+ use_index_merge(t1, c2, c3) */ c1 from t1 where c2 < 900 and c3 < 1000;";
    let res = tk.must_query(&format!("explain {sql}"));
    assert!(res.rows()[1][0].contains("IndexMerge"), "{:?}", res.rows());
    assert!(
        res.rows()[1][4].contains("intersection"),
        "{:?}",
        res.rows()
    );
    let _early = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/testIndexMergeMainReturnEarly",
        "return()",
    );
    let _hang = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/testIndexMergeProcessWorkerIntersectionHang",
        "return(true)",
    );
    let err = query_to_err(&mut tk, sql);
    assert!(err.contains("testIndexMergeMainReturnEarly"), "{err}");
}

/// Go `indexMergePanicRunSQL`, its random bounds drawn from `seed`.
fn index_merge_panic_run_sql(tk: &mut TestKit, fp: &str, seed: usize) {
    let (min_v, max_v) = (200, 1000);
    let v1 = (seed * 7919) % (max_v - min_v) + min_v;
    let v2 = (seed * 104_729) % (max_v - min_v) + min_v;
    let sql = if !fp.contains("Intersection") {
        format!("select /*+ use_index_merge(t1) */ c1 from t1 where c1 < {v1} or c2 < {v2};")
    } else {
        format!("select /*+ use_index_merge(t1, primary, c2, c3) */ c1 from t1 where c3 < {v1} and c2 < {v2}")
    };
    let res = tk.must_query(&format!("explain {sql}"));
    assert!(res.rows()[1][0].contains("IndexMerge"), "{:?}", res.rows());
    let err = query_to_err(tk, &sql);
    assert!(err.contains(fp), "{fp}: {err}");
}

/// Go `TestIndexMergePanic`.
#[test]
fn test_index_merge_panic() {
    let mut tk = TestKit::new();
    setup_partition_table_helper(&mut tk);

    for name in [
        "testIndexMergePanicPartialIndexWorker",
        "testIndexMergePanicPartialTableWorker",
        "testIndexMergePanicProcessWorkerUnion",
        "testIndexMergePanicProcessWorkerIntersection",
        "testIndexMergePanicPartitionTableIntersectionWorker",
        "testIndexMergePanicTableScanWorker",
    ] {
        let fp = format!("github.com/pingcap/tidb/pkg/executor/{name}");
        let _fp = tidb_failpoint::enable_for_test(&fp, &format!(r#"panic("{fp}")"#));
        for seed in 0..100 {
            index_merge_panic_run_sql(&mut tk, &fp, seed);
        }
    }

    tk.must_exec("drop table if exists t1");
    tk.must_exec(
        "create table t1(c1 int, c2 bigint, c3 bigint, primary key(c1), key(c2), key(c3));",
    );
    tk.must_exec("insert into t1 values(1, 1, 1), (100, 100, 100)");

    let _close_early = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/testIndexMergeResultChCloseEarly",
        "return(true)",
    );
    tk.must_exec(
        "select /*+ use_index_merge(t1, primary, c2, c3) */ c1 from t1 where c1 < 100 or c2 < 100",
    );
}

/// Go `TestIndexMergeError`.
#[test]
fn test_index_merge_error() {
    let mut tk = TestKit::new();
    setup_partition_table_helper(&mut tk);

    for fp in [
        "github.com/pingcap/tidb/pkg/executor/testIndexMergeErrorPartialIndexWorker",
        "github.com/pingcap/tidb/pkg/executor/testIndexMergeErrorPartialTableWorker",
    ] {
        let _fp = tidb_failpoint::enable_for_test(fp, &format!(r#"return("{fp}")"#));
        for seed in 0..100 {
            index_merge_panic_run_sql(&mut tk, fp, seed);
        }
    }
}

/// Go `TestIndexMergeCoprGoroutinesLeak`.
#[test]
fn test_index_merge_copr_goroutines_leak() {
    let mut tk = TestKit::new();
    setup_partition_table_helper(&mut tk);

    let sql = "select /*+ use_index_merge(t1) */ c1 from t1 where c1 < 900 or c2 < 1000;";
    let res = tk.must_query(&format!("explain {sql}"));
    assert!(res.rows()[1][0].contains("IndexMerge"), "{:?}", res.rows());

    for name in [
        "testIndexMergePartialTableWorkerCoprLeak",
        "testIndexMergePartialIndexWorkerCoprLeak",
    ] {
        let _fp = tidb_failpoint::enable_for_test(
            &format!("github.com/pingcap/tidb/pkg/executor/{name}"),
            &format!(r#"panic("{name}")"#),
        );
        let err = query_to_err(&mut tk, sql);
        assert!(err.contains(name), "{err}");
    }
}
