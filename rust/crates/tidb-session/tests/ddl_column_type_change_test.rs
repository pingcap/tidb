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

//! Go `pkg/ddl/column_type_change_test.go` (`TestDDLExitWhenCancelMeetPanic`),
//! on the mock store through the session, as Go's testkit runs it.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use crate::support::testkit::*;

/// Go `TestDDLExitWhenCancelMeetPanic` (issue #23202): a DDL step that
/// panics past `tidb_ddl_error_count_limit` is cancelled instead of
/// retried forever.
#[test]
fn test_ddl_exit_when_cancel_meet_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("set global tidb_enable_row_level_checksum = 1");
    tk.must_exec("use test");

    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int, b int)");
    tk.must_exec("insert into t values(1,1),(2,2)");
    tk.must_exec("alter table t add index(b)");
    tk.must_exec("set @@global.tidb_ddl_error_count_limit=3");

    let _limit = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockExceedErrorLimit", "return(true)");

    let job_id = Arc::new(AtomicI64::new(0));
    let seen = Arc::clone(&job_id);
    let _step = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |job| {
        let job = job.downcast_mut::<tidb_model::Job>().expect("a DDL job");
        if seen.load(Ordering::SeqCst) != 0 {
            return;
        }
        if job.type_ == tidb_model::ActionType::ACTION_DROP_INDEX {
            seen.store(job.id, Ordering::SeqCst);
        }
    });

    // when it panics in write-reorg state, the job will be pulled up as a cancelling job. Since drop-index with
    // write-reorg can't be cancelled, so it will be converted to running state and try again (dead loop).
    // Go compares `err.Error()`, its terror's "[ddl:-1]" class prefix
    // included; the client receives the message without it.
    let err = tk.must_exec_to_err("alter table t drop index b").to_string();
    assert_eq!(err, "panic in handling DDL logic and error count beyond the limitation 3, cancelled");
    let job_id = job_id.load(Ordering::SeqCst);
    assert!(job_id > 0);

    // Verification of the history job state.
    let job = tk.must_query(&format!(
        "select json_extract(convert(job_meta using utf8mb4), '$.err_count'), json_unquote(json_extract(convert(job_meta using utf8mb4), '$.err.rfccode')), json_unquote(json_extract(convert(job_meta using utf8mb4), '$.err.message')) from mysql.tidb_ddl_history where job_id = {job_id}"
    ));
    job.check(["4 ddl:-1 panic in handling DDL logic and error count beyond the limitation 3, cancelled"]);
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = default");
    tk.must_exec("set global tidb_enable_row_level_checksum = default");
}

/// Go `onCreateTable`'s `mockExceedErrorLimit`: a CREATE TABLE step that
/// keeps failing is cancelled once its errors pass
/// `tidb_ddl_error_count_limit`.
#[test]
fn mock_exceed_error_limit_cancels_a_create_table() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@global.tidb_ddl_error_count_limit=3");
    {
        let _limit = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockExceedErrorLimit", "return(true)");
        let err = tk.must_exec_to_err("create table exceed_error_limit (a int)").to_string();
        assert_eq!(err, "DDL job rollback, error msg: mock do job error");
    }
    tk.must_exec("create table exceed_error_limit (a int)");
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = default");
}
