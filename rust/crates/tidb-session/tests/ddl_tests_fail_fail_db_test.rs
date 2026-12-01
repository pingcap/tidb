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

//! Go `pkg/ddl/tests/fail/fail_db_test.go` (`TestRunDDLJobPanic`,
//! `TestRunDDLJobPanicEnableFastCreateTable`), on the mock store through the
//! session, as Go's testkit runs them; and `runOneJobStep`'s
//! `onRunOneJobStep` (Go `TestMultiSchemaChangePollJobCount`'s counter).

use crate::support::testkit::*;

/// Go compares `err.Error()`, "[ddl:8214]Cancelled DDL job"; the client
/// receives the message without the class prefix.
fn run_ddl_job_panic(fast_create_table: bool) {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    if fast_create_table {
        tk.must_exec("set global tidb_enable_fast_create_table=ON");
    }
    let _panic = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", r#"1*panic("panic test")"#);
    let err = tk.must_exec_to_err("create table t(c1 int, c2 int)");
    assert_eq!(err.to_string(), "Cancelled DDL job");
    assert_eq!(err.code, 8214);
    if fast_create_table {
        tk.must_exec("set global tidb_enable_fast_create_table=default");
    }
}

/// Go `TestRunDDLJobPanicEnableFastCreateTable`.
#[test]
fn test_run_ddl_job_panic_enable_fast_create_table() {
    run_ddl_job_panic(true);
}

/// Go `TestRunDDLJobPanic`: a panic in a job step is recovered and the job
/// cancelled.
#[test]
fn test_run_ddl_job_panic() {
    run_ddl_job_panic(false);
}

/// Go `runOneJobStep`'s `onRunOneJobStep`: twice per step of a job that is
/// not a multi-schema change, once per multi-schema step plus twice per
/// sub-job step it runs.
#[test]
fn on_run_one_job_step_counts_job_steps() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    let steps = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&steps);
    let _steps = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
    });
    // ADD COLUMN: none -> delete only -> write only -> write reorg -> public.
    tk.must_exec("alter table t add column b int");
    assert_eq!(steps.swap(0, Ordering::SeqCst), 8);
    // Go master testkit probe: 25 (the parent's steps once each, its
    // sub-jobs' steps twice each).
    tk.must_exec("alter table t add column c int, add column d int");
    assert_eq!(steps.load(Ordering::SeqCst), 25);
}
