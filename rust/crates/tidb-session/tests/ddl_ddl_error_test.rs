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

//! Go `pkg/ddl/ddl_error_test.go` (`TestTableError`, `TestForeignKeyError`,
//! `TestIndexError`, `TestColumnError`, `TestCreateDatabaseError`),
//! on the mock store through the session, as Go's testkit runs them.

use crate::support::testkit::*;

const SCHEMA_ID: &str = "github.com/pingcap/tidb/pkg/ddl/mockModifyJobSchemaId";
const TABLE_ID: &str = "github.com/pingcap/tidb/pkg/ddl/MockModifyJobTableId";

/// Go `TestTableError`.
#[test]
fn test_table_error() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_secs(5));
    tk.must_exec("use test");

    tk.must_exec("create table testDrop(a int)");
    // Schema ID is wrong, so dropping table is failed.
    {
        let _fp = tidb_failpoint::enable_for_test(SCHEMA_ID, "return(-1)");
        tk.must_exec_to_err("drop table testDrop");
    }

    // Table ID is wrong, so dropping table is failed.
    {
        let _fp = tidb_failpoint::enable_for_test(TABLE_ID, "return(-1)");
        tk.must_exec_to_err("drop table testDrop");
    }

    // Table exists, so creating table is failed.
    {
        let _fp = tidb_failpoint::enable_for_test(SCHEMA_ID, "return(-1)");
        tk.must_exec_to_err("create table test.t1(a int)");
    }
    // Table exists, so creating table is failed.
    tk.must_exec("create table test.t2(a int)");
    tk.must_get_err_code(
        "create table test.t2(a int)",
        tidb_errno::errcode::ErrTableExists,
    );
}

/// Go `TestForeignKeyError`.
#[test]
fn test_foreign_key_error() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, index(a))");
    tk.must_exec("create table t1 (a int, FOREIGN KEY fk(a) REFERENCES t(a))");

    let _fp = tidb_failpoint::enable_for_test(SCHEMA_ID, "return(-1)");
    tk.must_exec_to_err("alter table t1 add foreign key idx(a) REFERENCES t(a)");
    tk.must_exec_to_err("alter table t1 drop index fk");
}

/// Go `TestIndexError`.
#[test]
fn test_index_error() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_secs(5));
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    tk.must_exec("alter table t add index a(a)");

    // Schema ID is wrong.
    let _fp = tidb_failpoint::enable_for_test(SCHEMA_ID, "return(-1)");
    tk.must_exec_to_err("alter table t add index idx(a)");
    tk.must_exec_to_err("alter table t1 drop a");
}

/// Go `TestColumnError`.
#[test]
fn test_column_error() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, aa int, ab int)");
    tk.must_exec("alter table t add index a(a)");

    // Invalid schema ID, then invalid table ID.
    for fp in [SCHEMA_ID, TABLE_ID] {
        let _fp = tidb_failpoint::enable_for_test(fp, "return(-1)");
        tk.must_exec_to_err("alter table t add column ta int");
        tk.must_exec_to_err("alter table t drop column aa");
        tk.must_exec_to_err("alter table t drop column aa");
        tk.must_exec_to_err("alter table t add column ta int, add column tb int");
        tk.must_exec_to_err("alter table t drop column aa, drop column ab");
    }

    tk.must_get_err_code(
        "alter table t add column c int after c5",
        tidb_errno::errcode::ErrBadField,
    );
    tk.must_get_err_code(
        "alter table t drop column c5",
        tidb_errno::errcode::ErrCantDropFieldOrKey,
    );
    tk.must_get_err_code(
        "alter table t add column c int after c5, add column d int",
        tidb_errno::errcode::ErrBadField,
    );
    tk.must_get_err_code(
        "alter table t drop column ab, drop column c5",
        tidb_errno::errcode::ErrCantDropFieldOrKey,
    );
}

/// Go `TestCreateDatabaseError`: CREATE DATABASE takes no schema ID from
/// its job, so the mock does not fail it.
#[test]
fn test_create_database_error() {
    let mut tk = TestKit::new();
    let _fp = tidb_failpoint::enable_for_test(SCHEMA_ID, "return(-1)");
    tk.must_exec("create database db1;");
}
