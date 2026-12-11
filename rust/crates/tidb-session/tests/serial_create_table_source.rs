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

//! Go `pkg/ddl/tests/serial/serial_test.go` `TestCreateTableNoBlock`: a
//! CREATE TABLE whose step keeps failing ends at the error count limit.
//! The tests hold the serial lock: `tidb_ddl_error_count_limit` is global.

use crate::support::testkit::{serial, TestKit};

/// Go `TestCreateTableNoBlock`.
#[test]
fn test_create_table_no_block() {
    let _serial = serial();
    let mut tk = TestKit::new();
    let _fail = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/checkOwnerCheckAllVersionsWaitTime",
        "return(true)",
    );
    let save = tk
        .must_query("select @@global.tidb_ddl_error_count_limit")
        .rows()[0][0]
        .clone();
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = 1");

    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    assert!(tk.exec_to_err("create table t(a int)").is_some());
    tk.must_exec(&format!("set @@global.tidb_ddl_error_count_limit = {save}"));
}

/// Go `createTable` cancels the job only for placement, TiFlash and affinity
/// failures: an error after the table key is written
/// (`checkOwnerCheckAllVersionsWaitTime` once) is the step's, counted and
/// retried, and the table is created. Not a Go test.
#[test]
fn a_create_table_step_error_is_retried() {
    let _serial = serial();
    let mut tk = TestKit::new();
    tk.must_exec("drop table if exists t");
    {
        let _fail = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/checkOwnerCheckAllVersionsWaitTime",
            "1*return(true)",
        );
        tk.must_exec("create table t(a int)");
    }
    tk.must_exec("insert into t values (1)");
    tk.must_query("select a from t").check(["1"]);
}
