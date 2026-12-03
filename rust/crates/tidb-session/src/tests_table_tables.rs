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

//! Go `pkg/table/tables/tables_test.go` (Go master 727915525b9), the tests
//! on `tidb_session::testkit`.

use crate::testkit::TestKit;

const FP_ADD: &str = "github.com/pingcap/tidb/pkg/table/tables/addRecordForceAssertExist";
const FP_UPDATE: &str = "github.com/pingcap/tidb/pkg/table/tables/updateRecordForceAssertNotExist";
const FP_REMOVE: &str = "github.com/pingcap/tidb/pkg/table/tables/removeRecordForceAssertNotExist";

fn run_stmt_in_txn(tk: &mut TestKit, pessimistic: bool, stmts: &[String]) -> Option<tidb_terror::MysqlError> {
    tk.must_exec(if pessimistic { "begin pessimistic" } else { "begin optimistic" });
    for stmt in stmts {
        tk.must_exec(stmt);
    }
    tk.exec_to_err("commit")
}

fn with_failpoint<T>(fp: &str, f: impl FnOnce() -> T) -> T {
    let _guard = tidb_failpoint::enable_for_test(fp, "return");
    f()
}

#[track_caller]
fn expect_assertion_err(level: &str, error: Option<tidb_terror::MysqlError>) {
    if level == "STRICT" {
        let error = error.expect("an assertion error");
        assert!(error.message.contains("assertion failed"), "{}", error.message);
    } else {
        assert!(error.is_none(), "{error:?}");
    }
}

fn test_assertion_basic_impl(tk: &mut TestKit, level: &str, lock: bool, lock_idx: bool, use_common_handle: bool) {
    tk.must_exec(&format!("set @@tidb_txn_assertion_level = {level}"));
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    if use_common_handle {
        tk.must_exec("create table t(id varchar(64) primary key clustered, v int, v2 int, v3 int, v4 varchar(64), index(v2), unique index(v3), index(v4))");
    } else {
        tk.must_exec("create table t(id int primary key, v int, v2 int, v3 int, v4 varchar(64), index(v2), unique index(v3), index(v4))");
    }
    // Go binds `?` to 1/2/3 or "1"/"2"/"3"; `%#v` prints the same literals.
    let (id1, id2, id3) = if use_common_handle { ("\"1\"", "\"2\"", "\"3\"") } else { ("1", "2", "3") };

    // Auto commit
    tk.must_exec(&format!("insert into t values ({id1}, 10, 100, 1000, '10000')"));
    tk.must_exec(&format!("update t set v = v + 1 where id = {id1}"));
    tk.must_exec("delete from t where id = 1");

    // Optimistic and pessimistic
    for pessimistic in [false, true] {
        if pessimistic {
            tk.must_exec("delete from t");
        }
        tk.must_exec(&format!("insert into t values ({id2}, 20, 200, 2000, '20000'), ({id3}, 30, 300, 3000, '30000')"));
        tk.must_exec(if pessimistic { "begin pessimistic" } else { "begin optimistic" });
        if lock {
            tk.must_exec(&format!("select * from t where id in ({id1}, {id2}, {id3}) for update"));
        }
        if lock_idx {
            tk.must_exec("select * from t where v3 in (1000, 2000, 3000) for update");
        }
        tk.must_exec(&format!("insert into t values ({id1}, 10, 100, 1000, '10000')"));
        tk.must_exec(&format!("update t set v = v + 1 where id = {id2}"));
        tk.must_exec(&format!("delete from t where id = {id3}"));
        tk.must_exec("commit");
    }

    // Inject incorrect assertion so that it must fail.

    // Auto commit
    tk.must_exec("delete from t");
    tk.must_exec(&format!("insert into t values ({id2}, 20, 200, 2000, '20000'), ({id3}, 30, 300, 3000, '30000')"));
    let error = with_failpoint(FP_ADD, || tk.exec_to_err(&format!("insert into t values ({id1}, 10, 100, 1000, '10000')")));
    expect_assertion_err(level, error);

    tk.must_exec("set @@global.tidb_redact_log=MARKER");
    let error = with_failpoint(FP_ADD, || tk.exec_to_err(&format!("insert into t values ({id1}, 10, 100, 1000, '10000')")));
    let error = error.expect("an error");
    assert!(error.message.contains('‹'), "{}", error.message);
    tk.must_exec("set @@global.tidb_redact_log=0");

    let error = with_failpoint(FP_UPDATE, || tk.exec_to_err(&format!("update t set v = v + 1 where id = {id2}")));
    expect_assertion_err(level, error);
    let error = with_failpoint(FP_REMOVE, || tk.exec_to_err(&format!("delete from t where id = {id3}")));
    expect_assertion_err(level, error);

    let mut lock_stmts = Vec::new();
    if lock {
        lock_stmts.push(format!("select * from t where id in ({id1}, {id2}, {id3}) for update"));
    }
    if lock_idx {
        lock_stmts.push("select * from t where v3 in (1000, 2000, 3000) for update".to_owned());
    }
    let with = |stmt: String| -> Vec<String> {
        let mut stmts = lock_stmts.clone();
        stmts.push(stmt);
        stmts
    };

    // Optimistic and pessimistic
    for pessimistic in [false, true] {
        tk.must_exec("delete from t");
        tk.must_exec(&format!("insert into t values ({id2}, 20, 200, 2000, '20000'), ({id3}, 30, 300, 3000, '30000')"));
        let error = with_failpoint(FP_ADD, || {
            run_stmt_in_txn(tk, pessimistic, &with(format!("insert into t values ({id1}, 10, 100, 1000, '10000')")))
        });
        expect_assertion_err(level, error);
        let error = with_failpoint(FP_UPDATE, || {
            run_stmt_in_txn(tk, pessimistic, &with(format!("update t set v = v + 1 where id = {id2}")))
        });
        expect_assertion_err(level, error);
        let error = with_failpoint(FP_REMOVE, || {
            run_stmt_in_txn(tk, pessimistic, &with(format!("delete from t where id = {id3}")))
        });
        expect_assertion_err(level, error);
    }
}

fn test_untouched_index_impl(tk: &mut TestKit, level: &str, pessimistic: bool) {
    tk.must_exec(&format!("set @@tidb_txn_assertion_level = {level}"));
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(id int primary key, v int, v2 int, v3 int, index(v2), unique index(v3))");
    tk.must_exec("insert into t values (1, 10, 100, 1000)");
    tk.must_exec(if pessimistic { "begin pessimistic" } else { "begin optimistic" });
    tk.must_exec("update t set v = v + 1 where id = 1");
    tk.must_exec("delete from t where id = 1");
    tk.must_exec("insert into t values (1, 11, 101, 1001)");
    tk.must_exec("commit");
}

/// Go `TestTxnAssertion`.
#[test]
fn test_txn_assertion() {
    let mut tk = TestKit::new();
    for level in ["STRICT", "OFF"] {
        for lock in [false, true] {
            for lock_idx in [false, true] {
                for use_common_handle in [false, true] {
                    test_assertion_basic_impl(&mut tk, level, lock, lock_idx, use_common_handle);
                }
            }
        }
    }
    test_untouched_index_impl(&mut tk, "STRICT", false);
    test_untouched_index_impl(&mut tk, "STRICT", true);
    test_untouched_index_impl(&mut tk, "OFF", false);
    test_untouched_index_impl(&mut tk, "OFF", true);
}
