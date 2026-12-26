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

//! Go `pkg/ddl/index_modify_test.go` (`TestAnalyzeOwnerResignNoReRun`,
//! `TestDDLWaitsForAnalyze`, `TestCancelDDLStopsAnalyze`), on
//! the mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;
use std::sync::atomic::{AtomicI32, AtomicI64, AtomicI8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tidb_goruntime::sync::Mutex;

/// Go `TestAnalyzeOwnerResignNoReRun`: a write conflict on the job row after
/// the ADD INDEX's analyze finished does not run the analyze again.
#[test]
fn test_analyze_owner_resign_no_re_run() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_millis(600));
    tk.must_exec("use test");
    tk.must_exec("set @@tidb_stats_update_during_ddl = 1");
    tk.must_exec("drop table if exists t_analyze_owner_resign");
    tk.must_exec("create table t_analyze_owner_resign (c1 int, c2 int, key(c2))");
    for i in 0..10 {
        tk.must_exec(&format!("insert into t_analyze_owner_resign values ({i}, {i})"));
    }

    let call_count = Arc::new(AtomicI32::new(0));
    let calls = call_count.clone();
    let _before = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeAnalyzeTable", move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
    });
    let resigned_flag = Arc::new(AtomicI32::new(0));
    let resigned = resigned_flag.clone();
    let tk2 = Mutex::new(tk.new_tk());
    let done: Arc<tidb_ddl::cluster_ddl::AnalyzeTableDone> = Arc::new(move |job: &tidb_model::Job| {
        if resigned_flag.compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
            let mut tk2 = tk2.lock().unwrap();
            tk2.must_exec("use test");
            // Simulate write-conflict on ddl job table.
            tk2.must_exec(&format!("update mysql.tidb_ddl_job set processing = 0 where job_id = {}", job.id));
            tk2.must_exec(&format!("update mysql.tidb_ddl_job set processing = 1 where job_id = {}", job.id));
        }
    });
    let _done = tidb_failpoint::enable_call_ref_for_test("github.com/pingcap/tidb/pkg/ddl/analyzeTableDone", done);

    tk.must_exec("alter table t_analyze_owner_resign add index idx_c2(c2)");
    assert_eq!(1, call_count.load(Ordering::SeqCst), "analyze should not be re-run after owner resigns");
    // The write conflict was simulated (Go's test would pass without it).
    assert_eq!(1, resigned.load(Ordering::SeqCst));
}

/// Go `oldCheckInterval := ddl.DefaultAnalyzeCheckInterval`, set to 50 ms and
/// put back when the test ends.
struct CheckInterval(u64);

impl CheckInterval {
    fn of_50ms() -> Self {
        Self(tidb_ddl::DEFAULT_ANALYZE_CHECK_INTERVAL_MILLIS.swap(50, Ordering::AcqRel))
    }
}

impl Drop for CheckInterval {
    fn drop(&mut self) {
        tidb_ddl::DEFAULT_ANALYZE_CHECK_INTERVAL_MILLIS.store(self.0, Ordering::Release);
    }
}

/// Go `TestDDLWaitsForAnalyze`: a DDL waits for a slow ANALYZE over many
/// status checks, and the job then records a finished ANALYZE.
#[test]
fn test_ddl_waits_for_analyze() {
    let mut tk = TestKit::new_with_schema_lease(Duration::from_millis(600));
    tk.must_exec("set @@tidb_stats_update_during_ddl = 1");
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, b int, key idx_b(b))");
    tk.must_exec("insert into t values (1, 1)");
    let _interval = CheckInterval::of_50ms();

    let (started, starts) = tidb_goruntime::chan::unbounded::<()>();
    // A dropped sender also releases the ANALYZE, when the test fails.
    let (release, released) = tidb_goruntime::chan::unbounded::<()>();
    let _before = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeAnalyzeTable", move |_| {
        let _ = started.send(());
        let _ = released.recv();
    });
    let state = Arc::new(AtomicI8::new(0));
    let recorded = Arc::clone(&state);
    let done: Arc<tidb_ddl::cluster_ddl::AnalyzeTableDone> = Arc::new(move |job: &tidb_model::Job| {
        let analyze_state = job.reorg_meta.as_ref().map_or(0, |meta| meta.read().analyze_state);
        recorded.store(analyze_state, Ordering::SeqCst);
    });
    let _done = tidb_failpoint::enable_call_ref_for_test("github.com/pingcap/tidb/pkg/ddl/analyzeTableDone", done);

    for sql in [
        "alter table t add index idx_a(a)",
        "alter table t modify column b varchar(16)", // rebuilds idx_b
    ] {
        // A job takes an ANALYZE recorded in the second it was created for its
        // own (`queryAnalyzeStatusSince`).
        tk.must_exec("delete from mysql.analyze_jobs");
        let mut ddl_tk = tk.new_tk();
        ddl_tk.must_exec("use test");
        ddl_tk.must_exec("set @@tidb_stats_update_during_ddl = 1");
        let ddl = std::thread::spawn(move || ddl_tk.must_exec(sql));
        starts.recv_timeout(Duration::from_secs(60)).expect("the ANALYZE starts");
        std::thread::sleep(Duration::from_secs(1));
        assert!(!ddl.is_finished(), "{sql} did not wait for its ANALYZE");
        assert_eq!(state.load(Ordering::SeqCst), tidb_model::reorg::analyze_state::RUNNING, "{sql}");
        release.send(()).expect("the ANALYZE waits");
        ddl.join().expect("the DDL succeeds");
        assert_eq!(state.load(Ordering::SeqCst), tidb_model::reorg::analyze_state::DONE, "{sql}");
    }
}

/// Go `TestCancelDDLStopsAnalyze`: cancelling a DDL that waits for its
/// ANALYZE also stops the ANALYZE. Go's `mockSlowAnalyzeV2` runs until its
/// context is cancelled; here the ANALYZE starts when the DDL has ended.
#[test]
fn test_cancel_ddl_stops_analyze() {
    let mut tk = TestKit::new_with_schema_lease(Duration::from_millis(600));
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    tk.must_exec("insert into t values (1)");
    tk.must_exec("set @@tidb_stats_update_during_ddl = 1");
    let _interval = CheckInterval::of_50ms();

    let (release, released) = tidb_goruntime::chan::unbounded::<()>();
    let _before = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeAnalyzeTable", move |_| {
        let _ = released.recv();
    });
    let job_id = Arc::new(AtomicI64::new(0));
    let seen = Arc::clone(&job_id);
    let done: Arc<tidb_ddl::cluster_ddl::AnalyzeTableDone> = Arc::new(move |job: &tidb_model::Job| {
        seen.store(job.id, Ordering::SeqCst);
    });
    let _done = tidb_failpoint::enable_call_ref_for_test("github.com/pingcap/tidb/pkg/ddl/analyzeTableDone", done);
    let (ended, ends) = tidb_goruntime::chan::unbounded::<bool>();
    let _after = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterAnalyzeTable", move |error| {
        let error = error.downcast_ref::<Option<tidb_terror::MysqlError>>().expect("the ANALYZE's error");
        let _ = ended.send(error.is_some());
    });

    let mut other = tk.new_tk();
    let ddl = std::thread::spawn(move || tk.must_exec_to_err("alter table t add index idx_a(a)"));
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while job_id.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "the ANALYZE did not start");
        std::thread::sleep(Duration::from_millis(10));
    }
    other.must_exec(&format!("admin cancel ddl jobs {}", job_id.load(Ordering::SeqCst)));
    let error = ddl.join().expect("the DDL answers an error");
    assert!(error.message.contains("Cancelled DDL job"), "{}", error.message);
    release.send(()).expect("the ANALYZE waits");
    let failed = ends.recv_timeout(Duration::from_secs(30)).expect("the ANALYZE ends");
    assert!(failed, "the ANALYZE did not stop after its DDL was cancelled");
}
