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

//! Go `pkg/statistics/handle/globalstats/global_stats_test.go`'s failpoint
//! tests (`TestGlobalStatsPanicInIOWorker`, `TestGlobalStatsWithCMSketchErr`,
//! `TestGlobalStatsWithHistogramAndTopNErr`, `TestGlobalStatsPanicInCPUWorker`,
//! `TestGlobalStatsPanicSametime`, `TestGlobalStatsErrorSametime`), on the
//! mock store through the session, as Go's testkit runs them.

use crate::support::testkit::*;

/// Go `simpleTest`: a merge that fails or panics leaves ANALYZE itself
/// successful.
fn simple_test() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, key(a)) partition by hash(a) partitions 10");
    tk.must_exec("insert into t values (1), (2), (3), (4), (5), (6), (8), (10), (20), (30)");
    tk.must_exec("analyze table t with 0 topn, 1 buckets");
}

fn with_failpoint(name: &str, terms: &str) {
    let _fp = tidb_failpoint::enable_for_test(
        &format!("github.com/pingcap/tidb/pkg/statistics/handle/globalstats/{name}"),
        terms,
    );
    simple_test();
}

/// Go `TestGlobalStatsPanicInIOWorker`.
#[test]
fn test_global_stats_panic_in_io_worker() {
    with_failpoint("PanicInIOWorker", "panic(\"inject panic\")");
}

/// Go `TestGlobalStatsWithCMSketchErr`.
#[test]
fn test_global_stats_with_cm_sketch_err() {
    with_failpoint("dealCMSketchErr", "return(true)");
}

/// Go `TestGlobalStatsWithHistogramAndTopNErr`.
#[test]
fn test_global_stats_with_histogram_and_top_n_err() {
    with_failpoint("dealHistogramAndTopNErr", "return(true)");
}

/// Go `TestGlobalStatsPanicInCPUWorker`.
#[test]
fn test_global_stats_panic_in_cpu_worker() {
    with_failpoint("PanicInCPUWorker", "panic(\"inject panic\")");
}

/// Go `TestGlobalStatsPanicSametime`.
#[test]
fn test_global_stats_panic_sametime() {
    with_failpoint("PanicSameTime", "return(true)");
}

/// Go `TestGlobalStatsErrorSametime`.
#[test]
fn test_global_stats_error_sametime() {
    with_failpoint("ErrorSameTime", "return(true)");
}
