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

//! Go `tests/integrationtest/t/executor/delete.test`.

use crate::support::testkit::*;

fn exchanged(tk: &mut TestKit, rows: &str, tx_rows: &str) {
    tk.must_exec("drop table if exists t, tx");
    tk.must_exec("create table t (a int, b int) partition by range (a) (partition p0 values less than (10), partition p1 values less than maxvalue)");
    tk.must_exec(&format!("insert into t values {rows}"));
    tk.must_exec("create table tx (a int, b int)");
    tk.must_exec(&format!("insert into tx values {tx_rows}"));
    tk.must_exec("alter table t exchange partition p1 with table tx");
}

/// Go issue 71946 (7d3bb12190c): after EXCHANGE PARTITION, rows of a
/// nonclustered partitioned table can share a `_tidb_rowid` across
/// partitions, and a multi-table DELETE must delete each of them.
#[test]
fn test_issue_71946_multi_table_delete_shared_rowid() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    exchanged(&mut tk, "(1, 1)", "(11, 1)");
    tk.must_query("select *, _tidb_rowid from t order by a")
        .check(["1 1 1", "11 1 1"]);
    tk.must_exec("create table t2 (b int)");
    tk.must_exec("insert into t2 values (1)");
    tk.must_exec("delete t from t join t2 on t.b = t2.b");
    tk.check_exec_result(2, 0);
    tk.must_query("select * from t").check_empty();
    tk.must_query("select * from t2").check(["1"]);

    exchanged(&mut tk, "(1, 1)", "(11, 1)");
    tk.must_exec("delete t, t2 from t join t2 on t.b = t2.b");
    tk.check_exec_result(3, 0);
    tk.must_query("select * from t").check_empty();
    tk.must_query("select * from t2").check_empty();

    exchanged(&mut tk, "(1, 1)", "(11, 1)");
    tk.must_exec("delete t from t, (select 1) s where t.b = 1");
    tk.check_exec_result(2, 0);
    tk.must_query("select * from t").check_empty();

    // Each deleted row matches two t2 rows and must be deleted once.
    exchanged(&mut tk, "(1, 1), (2, 2)", "(11, 1), (12, 2)");
    tk.must_exec("insert into t2 values (1), (1)");
    tk.must_exec("delete t from t join t2 on t.b = t2.b");
    tk.check_exec_result(2, 0);
    tk.must_query("select *, _tidb_rowid from t order by a")
        .check(["2 2 2", "12 2 2"]);
    tk.must_exec("insert into t2 values (2), (2)");
    tk.must_exec("delete t, t2 from t join t2 on t.b = t2.b");
    tk.check_exec_result(4, 0);
    tk.must_query("select * from t").check_empty();
    tk.must_query("select * from t2").check(["1", "1"]);
}
