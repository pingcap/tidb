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

//! Go `pkg/ddl/multi_schema_change_test.go` (`TestMultiSchemaChangeAddColumnsParallel`,
//! `TestMultiSchemaChangeDropColumnsParallel`, `TestMultiSchemaChangeDropIndexesParallel`),
//! on the mock store through the session, as Go's testkit runs it: the same
//! multi-schema job is queued twice, and the second answers what its
//! subjobs find.

use crate::support::testkit::*;

/// Go `putTheSameDDLJobTwice`.
fn put_the_same_ddl_job_twice(f: impl FnOnce()) {
    let _twice = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockParallelSameDDLJobTwice",
        "return(true)",
    );
    f();
}

/// Go `TestMultiSchemaChangeAddColumnsParallel`.
#[test]
fn test_multi_schema_change_add_columns_parallel() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int default 1);");
    tk.must_exec("insert into t values ();");
    put_the_same_ddl_job_twice(|| {
        tk.must_exec("alter table t add column if not exists b int default 2, add column if not exists c int default 3;");
        tk.must_query("show warnings").check([
            "Note 1060 Duplicate column name 'b'",
            "Note 1060 Duplicate column name 'c'",
        ]);
    });
    tk.must_query("select * from t;").check(["1 2 3"]);
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a int);");
    put_the_same_ddl_job_twice(|| {
        tk.must_get_err_code("alter table t add column b int, add column c int;", 1060);
    });
}

/// Go `TestMultiSchemaChangeDropColumnsParallel`.
#[test]
fn test_multi_schema_change_drop_columns_parallel() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, b int, c int);");
    put_the_same_ddl_job_twice(|| {
        tk.must_exec("alter table t drop column if exists b, drop column if exists c;");
        tk.must_query("show warnings").check([
            "Note 1091 column b doesn't exist",
            "Note 1091 column c doesn't exist",
        ]);
    });
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a int, b int, c int);");
    put_the_same_ddl_job_twice(|| {
        tk.must_get_err_code("alter table t drop column b, drop column a;", 1091);
    });
}

/// Go `TestMultiSchemaChangeDropIndexesParallel`.
#[test]
fn test_multi_schema_change_drop_indexes_parallel() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, b int, c int, index(a), index(b), index(c));");
    put_the_same_ddl_job_twice(|| {
        tk.must_exec("alter table t drop index if exists b, drop index if exists c;");
        tk.must_query("show warnings").check([
            "Note 1091 index b doesn't exist",
            "Note 1091 index c doesn't exist",
        ]);
    });
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a int, b int, c int, index (a), index(b), index(c));");
    put_the_same_ddl_job_twice(|| {
        tk.must_get_err_code("alter table t drop index b, drop index a;", 1091);
    });
}

/// Go `TestMultiSchemaChangePollJobCount`: every step of the job and its
/// sub-jobs runs `runOneJobStep` (`onRunOneJobStep`), and only the outermost
/// steps start the job-cancelled checker (`beforePollDDLJob`).
#[test]
fn test_multi_schema_change_poll_job_count() {
    // Go `TestMultiSchemaChangePollJobCount` skips on the NextGen kernel (`if kerneltype.IsNextGen() {`).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    tk.must_exec("insert into t values (1);");
    tk.must_exec("set global tidb_ddl_enable_fast_reorg = 0;");
    tk.must_exec("set global tidb_enable_dist_task = 0;");
    let run_one_job_counter = Arc::new(AtomicU64::new(0));
    let poll_job_counter = Arc::new(AtomicU64::new(0));
    let runs = Arc::clone(&run_one_job_counter);
    let _run = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep",
        move |_| {
            runs.fetch_add(1, Ordering::SeqCst);
        },
    );
    let polls = Arc::clone(&poll_job_counter);
    let _poll = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforePollDDLJob",
        move |_| {
            polls.fetch_add(1, Ordering::SeqCst);
        },
    );
    // Should not test reorg DDL because the result can be unstable.
    tk.must_exec("alter table t add column b int,  modify column a bigint, add column c char(10);");
    assert_eq!(run_one_job_counter.load(Ordering::SeqCst), 30);
    assert_eq!(poll_job_counter.load(Ordering::SeqCst), 10);
}
