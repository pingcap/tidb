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

//! Go `pkg/executor/analyze_test.go`, on the mock store through the session.

use crate::support::testkit::*;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// Go `TestAnalyzeV2ReleaseColumnCollectorMemoryImmediately`: a column's
/// sample collector is charged to the analyze tracker while its histogram
/// builds and released right after, by exactly the collector's size.
#[test]
fn test_analyze_v2_release_column_collector_memory_immediately() {
    const VALUE_LEN: usize = 8 * 1024;
    // Ensure sample values are small enough to be retained in the collector;
    // values exceeding MaxSampleValueLength are truncated, which would make
    // the memory-release assertions unreliable.
    assert!(tidb_stats::sample_bytes::MAX_SAMPLE_VALUE_LENGTH > VALUE_LEN);

    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@tidb_analyze_version=2");
    tk.must_exec("set @@tidb_build_sampling_stats_concurrency=1");
    tk.must_exec("set @@tidb_analyze_skip_column_types = ''");
    tk.must_exec("drop table if exists t_mem_release");
    tk.must_exec("create table t_mem_release(a text collate utf8mb4_general_ci)");
    tk.must_exec(&format!(
        "insert into t_mem_release values (repeat('a', {VALUE_LEN}))"
    ));
    for _ in 0..6 {
        tk.must_exec("insert into t_mem_release select a from t_mem_release");
    }

    let before_bytes = Arc::new(AtomicI64::new(0));
    let after_bytes = Arc::new(AtomicI64::new(0));
    let before_collector_mem = Arc::new(AtomicI64::new(0));
    let after_collector_mem = Arc::new(AtomicI64::new(0));
    let (bytes, mem) = (Arc::clone(&before_bytes), Arc::clone(&before_collector_mem));
    let _before = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/executor/analyzeSamplingBuildBeforeReleaseCollectorMemory",
        move |arg| {
            let (collector_mem_size, bytes_consumed) = *arg.downcast_mut::<(i64, i64)>().unwrap();
            if bytes
                .compare_exchange(0, bytes_consumed, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                mem.store(collector_mem_size, Ordering::SeqCst);
            }
        },
    );
    let (bytes, mem) = (Arc::clone(&after_bytes), Arc::clone(&after_collector_mem));
    let _after = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/executor/analyzeSamplingBuildAfterReleaseCollectorMemory",
        move |arg| {
            let (collector_mem_size, bytes_consumed) = *arg.downcast_mut::<(i64, i64)>().unwrap();
            if bytes
                .compare_exchange(0, bytes_consumed, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                mem.store(collector_mem_size, Ordering::SeqCst);
            }
        },
    );

    tk.must_exec("analyze table t_mem_release with 1.0 samplerate");

    assert_ne!(before_bytes.load(Ordering::SeqCst), 0);
    assert_ne!(after_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(
        before_collector_mem.load(Ordering::SeqCst),
        after_collector_mem.load(Ordering::SeqCst)
    );
    assert_eq!(
        before_collector_mem.load(Ordering::SeqCst),
        before_bytes.load(Ordering::SeqCst) - after_bytes.load(Ordering::SeqCst)
    );
}
