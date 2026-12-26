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

//! Go `pkg/autoid_service` behind an `AUTO_ID_CACHE 1` table on the mock
//! store: Go's testkit serves the AutoID service in-process (`MockForTest`),
//! so the table's IDs, `SHOW TABLE ... NEXT_ROW_ID` and a rebase are the
//! service's. Expected rows: a Go testkit probe (`zzprobe/autoidsvc`), with
//! integer types printed as tidb-server prints them (`main.go` applies
//! `deprecate-integer-display-length`, which Go's testkit never runs).

use crate::support::testkit::*;

#[test]
fn an_auto_id_cache_1_table_allocates_from_the_autoid_service() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int key auto_increment, v int) auto_id_cache 1");
    tk.must_exec("insert into t (v) values (1),(2),(3)");
    tk.must_query("select id from t order by id").check(["1", "2", "3"]);
    tk.must_query("show table t next_row_id").check(["test t id 4 AUTO_INCREMENT"]);
    tk.must_exec("alter table t auto_increment = 100");
    tk.must_exec("insert into t (v) values (4)");
    tk.must_query("select max(id) from t").check(["100"]);
    tk.must_query("show table t next_row_id").check(["test t id 101 AUTO_INCREMENT"]);
    tk.must_query("show create table t").check_with_sep(
        "|",
        ["t|CREATE TABLE `t` (\n  `id` int NOT NULL AUTO_INCREMENT,\n  `v` int DEFAULT NULL,\n  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=101 /*T![auto_id_cache] AUTO_ID_CACHE=1 */"],
    );
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    tk2.must_exec("insert into t (v) values (5)");
    tk2.must_query("select id from t order by id").check(["1", "2", "3", "100", "101"]);
}

/// Go `executor/test/autoidtest.TestMockAutoIDServiceError`: the service's
/// `mockErr` fails the allocation, and the client returns it rather than
/// retrying a non-retryable error forever.
#[test]
fn test_mock_auto_id_service_error() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t_mock_err (id int key auto_increment) auto_id_cache 1");
    let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/autoid_service/mockErr", "return(true)");
    tk.exec_to_err("insert into t_mock_err values (),()").expect("the mock error, not a retry loop");
}

/// Go `InsertValues.handleErr`: INSERT IGNORE turns a failed allocation into
/// a warning and goes on with ID 0; a rebase to an explicit ID is untouched.
/// Expected: a Go testkit probe.
#[test]
fn insert_ignore_warns_about_a_failed_allocation() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int key auto_increment, v int) auto_id_cache 1");
    let guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/autoid_service/mockErr", "return(true)");
    assert_eq!(tk.exec_to_err("insert into t (v) values (1)").unwrap().to_string(), "mock reload failed");
    const FAILED: &str = "Warning 1105 mock reload failed";
    const DUPLICATE: &str = "Warning 1062 Duplicate entry '0' for key 't.PRIMARY'";
    tk.must_exec("insert ignore into t (v) values (1)");
    tk.must_query("show warnings").check([FAILED]);
    tk.must_exec("insert ignore into t (v) values (1),(2)");
    tk.must_query("show warnings").check([FAILED, DUPLICATE, DUPLICATE]);
    tk.must_exec("insert ignore into t values (5,1)");
    tk.must_query("show warnings").check_empty();
    tk.must_exec("insert ignore into t values (null,1),(7,2)");
    tk.must_query("show warnings").check([FAILED, DUPLICATE]);
    drop(guard);
    tk.must_query("select * from t").check(["0 1", "5 1", "7 2"]);
}

/// A failed commit of the ID's own transaction is reported as the store's
/// error, not as an exhausted counter; INSERT IGNORE also warns about it.
/// Expected: a Go testkit probe with a failing commit RPC.
#[test]
fn a_failed_id_transaction_reports_the_stores_error() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int key auto_increment, v int)");
    tk.must_exec("create table r (id bigint key auto_random, v int)");
    tk.must_exec("create sequence s");
    // The DDL notifier's own commits would fail too and leave their locks.
    tk.must_exec("delete from mysql.tidb_ddl_notifier");
    let (key_error, undetermined) = ((1105, "unexpected KeyError: "), (2, "execution result undetermined"));
    // An undetermined commit leaves its lock, so it comes last for each ID.
    for (result, (code, message), sql, warnings) in [
        ("keyError", key_error, "insert into t (v) values (1)", &["Error"][..]),
        ("keyError", key_error, "insert ignore into t (v) values (1)", &["Warning", "Error"]),
        ("keyError", key_error, "insert into r (v) values (1)", &["Error"]),
        ("keyError", key_error, "insert ignore into r (v) values (1)", &["Error"]),
        ("keyError", key_error, "select nextval(s)", &[]),
        ("keyError", key_error, "select setval(s, 5)", &[]),
        ("undeterminedResult", undetermined, "insert ignore into t (v) values (1)", &["Warning", "Error"]),
        ("undeterminedResult", undetermined, "insert into r (v) values (1)", &["Error"]),
        ("undeterminedResult", undetermined, "select nextval(s)", &[]),
    ] {
        let guard = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/store/mockstore/unistore/rpcCommitResult",
            &format!("return(\"{result}\")"),
        );
        let error = tk.exec_to_err(sql).expect("the store's error");
        drop(guard);
        assert!(error.to_string().ends_with(message), "{sql}: {error}");
        let warnings: Vec<String> = warnings.iter().map(|level| format!("{level} {code} {message}")).collect();
        tk.must_query("show warnings").check(&warnings);
    }
    tk.must_query("select * from t").check_empty();
    tk.must_query("select * from r").check_empty();
}
