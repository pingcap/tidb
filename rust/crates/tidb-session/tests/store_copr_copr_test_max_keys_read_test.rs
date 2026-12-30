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

//! Go `pkg/store/copr/copr_test/max_keys_read_test.go`.

use crate::support::testkit::*;

/// Go `TestRunawayScalarSubqueryCacheHit`: a coprocessor cache hit scans no
/// keys, so it is not charged to the write's processed keys.
#[test]
fn test_runaway_scalar_subquery_cache_hit() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _config = update_global_config(|config| config.tikv_client.copr_cache.admission_min_process_ms = 0);
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@session.tidb_distsql_scan_concurrency = 1");
    tk.must_exec("set @@session.tidb_store_batch_size = 0");
    tk.must_exec("create table src (id bigint primary key clustered, v bigint not null)");
    tk.must_exec("insert into src with recursive s(n) as (select 1 union all select n+1 from s where n < 120) select n, n from s");
    tk.must_exec("create table dst(v int)");
    tk.must_exec("create resource group scalar_rg ru_per_sec=10000 query_limit=(processed_keys=100 action=kill)");
    tk.must_exec("set resource group scalar_rg");
    let _cache = enable_failpoint(
        "github.com/pingcap/tidb/pkg/store/mockstore/unistore/cophandler/mockCopCacheInUnistore",
        "return(123)",
    );

    // The optimizer finishes the scan and populates the cache before the
    // write checker rejects the first INSERT. The cache hit scans no new keys.
    let sql = "insert into dst values ((select sum(id) from src))";
    tk.must_get_err_code(sql, tidb_errno::errcode::ErrResourceGroupQueryRunawayInterrupted);
    // The cache admits an entry in the background: until it has, the INSERT
    // scans the keys again and is rejected again.
    tidb_goruntime::testify::eventuallyf(|| match tk.exec(sql) {
        Ok(_) => true,
        Err(error) => {
            assert_eq!(error.code, tidb_errno::errcode::ErrResourceGroupQueryRunawayInterrupted, "{error}");
            false
        }
    }, std::time::Duration::from_secs(5), std::time::Duration::from_millis(10), "the INSERT reads the cached scan");
    tk.must_query("select * from dst").check(["7260"]);
}
