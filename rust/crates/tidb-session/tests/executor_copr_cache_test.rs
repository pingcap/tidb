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

//! Go `pkg/executor/copr_cache_test.go`.

use crate::support::testkit::*;

/// Go `TestIntegrationCopCache`. Go's `cluster.SplitKeys(tableStart,
/// tableStartPrefixNext, 6)` splits the twelve rows evenly by their keys,
/// two rows a region: the split points are handles 3, 5, 7, 9 and 11.
#[test]
fn test_integration_cop_cache() {
    use tidb_config::config_tree::config;
    let restore = config::restore_func();
    config::store_global_config(std::sync::Arc::new(config::new_config()));
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int primary key)");
    tk.must_exec("insert into t values(1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12)");
    tk.must_exec("split table t by (3), (5), (7), (9), (11)");

    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/mockstore/unistore/cophandler/mockCopCacheInUnistore",
        "return(123)",
    );

    let result = tk.must_query("explain analyze select * from t where t.a < 10");
    let rows = result.rows();
    assert_eq!(rows[0][2], "9");
    assert!(rows[0][5].contains("cop_task: {num: 5"), "{}", rows[0][5]);
    assert!(
        rows[0][5].contains("copr_cache_hit_ratio: 0.00"),
        "{}",
        rows[0][5]
    );

    let result = tk.must_query("explain analyze select * from t");
    let rows = result.rows();
    assert_eq!(rows[0][2], "12");
    assert!(rows[0][5].contains("cop_task: {num: 6"), "{}", rows[0][5]);
    let execution_info = &rows[0][5];
    let at = execution_info
        .find("copr_cache_hit_ratio: ")
        .expect("copr_cache_hit_ratio")
        + "copr_cache_hit_ratio: ".len();
    let hit_ratio: f64 = execution_info[at..at + 4].parse().expect("a ratio");
    assert!(hit_ratio > 0.0, "{execution_info}");

    // Test for cop cache disabled.
    let mut cfg = config::new_config();
    cfg.tikv_client.copr_cache.capacity_mb = 0.0;
    config::store_global_config(std::sync::Arc::new(cfg));
    let result = tk.must_query("explain analyze select * from t where t.a < 10");
    let rows = result.rows();
    assert_eq!(rows[0][2], "9");
    assert!(
        rows[0][5].contains("copr_cache: disabled"),
        "{}",
        rows[0][5]
    );
    restore();
}
