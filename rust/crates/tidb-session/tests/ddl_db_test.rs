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


//! Go `pkg/ddl/db_test.go`.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use crate::support::testkit::*;

/// Go `TestDDLJobErrEntrySizeTooLarge`: a job whose update is too large
/// (`mockErrEntrySizeTooLarge`) is cancelled, and later DDLs do not block.
#[test]
fn test_ddl_job_err_entry_size_too_large() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int);");
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockErrEntrySizeTooLarge", "1*return(true)");
    tk.must_get_err_code("rename table t to t1;", tidb_errno::errcode::ErrEntryTooLarge);
    tk.must_exec("create table t1 (a int);");
    tk.must_exec("alter table t add column b int;"); // Should not block.
}

/// Go `TestDDLJobErrorCount`: the cancelled job reaches history with the
/// error counted once.
#[test]
fn test_ddl_job_error_count() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_millis(600));
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddl_error_table, new_ddl_error_table");
    tk.must_exec("create table ddl_error_table(a int)");
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockErrEntrySizeTooLarge", "return(true)");
    let job_id = Arc::new(AtomicI64::new(0));
    let seen = Arc::clone(&job_id);
    let _synced = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", move |job| {
        let job = job.downcast_mut::<tidb_model::Job>().expect("a DDL job");
        seen.store(job.id, Ordering::SeqCst);
    });

    tk.must_get_err_code("rename table ddl_error_table to new_ddl_error_table", tidb_errno::errcode::ErrEntryTooLarge);

    let job_id = job_id.load(Ordering::SeqCst);
    tk.must_query(&format!(
        "select json_extract(convert(job_meta using utf8mb4), '$.err_count'), json_extract(convert(job_meta using utf8mb4), '$.err.code'), json_extract(convert(job_meta using utf8mb4), '$.state') from mysql.tidb_ddl_history where job_id = {job_id}"
    ))
    .check(["1 8025 5"]);
    tk.must_query("select * from ddl_error_table;").check_empty();
}

/// Go `TestTiDBDownBeforeUpdateGlobalVersion`: the owner goes down once
/// right after a step committed; its recovery waits for exactly that
/// version.
#[test]
fn test_tidb_down_before_update_global_version() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int)");

    let _down = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockDownBeforeUpdateGlobalVersion", "return(true)");
    let _check = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/checkDownBeforeUpdateGlobalVersion", "return(true)");
    tk.must_exec("alter table t add column b int");
}

/// Go `jobScheduler.deliveryJob` recovers a panic outside the job's steps,
/// frees the worker and lets the scheduler deliver the unfinished job again.
#[test]
fn a_panic_in_the_delivery_of_a_job_does_not_lose_it() {
    use tidb_metrics::ddl::{DDL_HANDLE_JOB_DURATION, DDL_RUNNING_JOB_COUNT, DDL_WORKER_OPERATION_DURATION, JOBS_GAUGE};
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let panics = Arc::new(AtomicI64::new(0));
    let hook = {
        let panics = Arc::clone(&panics);
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRefreshJob", move |_| {
            if panics.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("scripted delivery panic");
            }
        })
    };
    let deliveries = DDL_WORKER_OPERATION_DURATION.with_label_values(&["run_job", "*", "*"]);
    let before = deliveries.get_sample_count();
    // An add-column job has more than one step.
    tk.must_exec("create table t (a int)");
    tk.must_exec("alter table t add column b int");
    drop(hook);
    assert!(panics.load(Ordering::SeqCst) > 1);
    tk.must_query("select column_name from information_schema.columns where table_name = 't'").check(["a", "b"]);

    let handled = DDL_HANDLE_JOB_DURATION.with_label_values(&["add column", "ok"]);
    assert_eq!(handled.get_sample_count(), 1);
    assert_eq!(JOBS_GAUGE.with_label_values(&["add column"]).get(), 0.0);
    // The last worker answers the statement before it returns to its pool.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let running = DDL_RUNNING_JOB_COUNT.with_label_values(&["general"]);
    while deliveries.get_sample_count() < before + 3 || running.get() != 0.0 {
        assert!(std::time::Instant::now() < deadline, "{} deliveries, {} running", deliveries.get_sample_count(), running.get());
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Go `TestDropTableOnTiKVDiskFull`: dropping a table frees space, so an
/// almost full store still takes its transactions.
#[test]
fn test_drop_table_on_tikv_disk_full() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table test_disk_full_drop_table(a int);");
    let _full = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/mockstore/unistore/rpcTiKVAllowedOnAlmostFull",
        "return(true)",
    );
    tk.must_exec("drop table test_disk_full_drop_table;");
}
