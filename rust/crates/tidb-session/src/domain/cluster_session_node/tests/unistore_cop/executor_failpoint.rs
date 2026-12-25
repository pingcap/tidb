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

//! Go `pkg/executor/executor_failpoint_test.go`.

use std::sync::atomic::Ordering;

use super::sql_kit::{exec_all, q, session};
use super::*;

/// Go `TestSplitRegionTimeout`: a split and its scatter are bounded by
/// `tidb_wait_split_region_timeout`, and so are a new table's.
#[test]
fn test_split_region_timeout() {
    tikv_client::tikv::enable_failpoints();
    let (stack, _users) = cop_backed_stack();
    let split_timeout = tidb_failpoint::enable_for_test("tikvclient/mockSplitRegionTimeout", "return(true)");
    let mut tk = session(&stack, 880);
    exec_all(&mut tk, &[
        "create table t(a varchar(100),b int, index idx1(b,a))",
        "set @@tidb_wait_split_region_timeout=1",
    ]);
    // Go runs this one before the timeout is lowered, and never reads its
    // result, so it splits nothing there.
    assert_eq!(q(&mut tk, "split table t index idx1 by (10000,\"abcd\"),(10000000)"), [["0", "0"]]);
    // result 0 0 means split 0 region and 0 region finish scatter regions before timeout.
    assert_eq!(q(&mut tk, "split table t between (0) and (10000) regions 10"), [["0", "0"]]);
    drop(split_timeout);

    // Test scatter regions timeout.
    let scatter_timeout = tidb_failpoint::enable_for_test("tikvclient/mockScatterRegionTimeout", "return(true)");
    assert_eq!(q(&mut tk, "split table t between (0) and (10000) regions 10"), [["10", "1"]]);

    // Test pre-split with timeout.
    exec_all(&mut tk, &["drop table if exists t", "set @@session.tidb_scatter_region='table'"]);
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(1, Ordering::Relaxed);
    let start = std::time::Instant::now();
    exec_all(&mut tk, &["create table t (a int, b int) partition by hash(a) partitions 5"]);
    let elapsed = start.elapsed();
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(0, Ordering::Relaxed);
    drop(scatter_timeout);
    assert!(elapsed.as_secs_f64() < 10.0, "{elapsed:?}");
}
