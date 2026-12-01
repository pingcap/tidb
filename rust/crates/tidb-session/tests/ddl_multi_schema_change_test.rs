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
    let _twice = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockParallelSameDDLJobTwice", "return(true)");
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
        tk.must_query("show warnings")
            .check(["Note 1060 Duplicate column name 'b'", "Note 1060 Duplicate column name 'c'"]);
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
        tk.must_query("show warnings")
            .check(["Note 1091 column b doesn't exist", "Note 1091 column c doesn't exist"]);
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
        tk.must_query("show warnings")
            .check(["Note 1091 index b doesn't exist", "Note 1091 index c doesn't exist"]);
    });
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a int, b int, c int, index (a), index(b), index(c));");
    put_the_same_ddl_job_twice(|| {
        tk.must_get_err_code("alter table t drop index b, drop index a;", 1091);
    });
}
