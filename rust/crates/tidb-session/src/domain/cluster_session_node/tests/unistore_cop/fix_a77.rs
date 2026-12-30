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
//! Under `autocommit = 0`, a statement that needs no transaction leaves none:
//! Go `finishStmt` disposes of one still pending. The answers are Go master's.

use super::sql_kit::{exec_all, exec_to_err, q, session};
use super::*;

/// The next statement enters its own transaction, at the isolation level the
/// session has by then.
#[test]
fn a_set_under_autocommit_off_leaves_no_isolation_level_behind() {
    let (stack, ..) = cop_backed_stack();
    let mut tk = session(&stack, 2265);
    let mut other = session(&stack, 2266);
    exec_all(&mut other, &["create table t(id int primary key, v int)", "insert into t values(1,10)"]);
    exec_all(&mut tk, &["set autocommit = 0", "set transaction_isolation = 'READ-COMMITTED'"]);
    assert_eq!(q(&mut tk, "select v from t"), [["10"]]);
    exec_all(&mut other, &["update t set v = 99"]);
    assert_eq!(q(&mut tk, "select v from t"), [["99"]]);
    exec_all(&mut tk, &["rollback"]);
}

/// ... and in the mode the session has by then.
#[test]
fn a_set_under_autocommit_off_leaves_no_transaction_mode_behind() {
    let (stack, ..) = cop_backed_stack();
    let mut tk = session(&stack, 2267);
    let mut other = session(&stack, 2268);
    exec_all(&mut other, &["create table t(id int primary key, v int)", "insert into t values(1,10)"]);
    exec_all(&mut other, &["set innodb_lock_wait_timeout = 1"]);
    exec_all(&mut tk, &["set autocommit = 0", "set tidb_txn_mode = 'optimistic'", "update t set v = v + 1"]);
    assert!(exec_to_err(&mut other, "update t set v = 50").is_none(), "an optimistic UPDATE locks no row");
    assert_eq!(exec_to_err(&mut tk, "commit").expect("the row changed").code, 9007);
    assert_eq!(q(&mut other, "select v from t"), [["50"]]);
}

/// ... and with the schema and the timestamp of that moment.
#[test]
fn a_statement_without_a_table_under_autocommit_off_leaves_no_schema_nor_timestamp() {
    let (stack, ..) = cop_backed_stack();
    let mut tk = session(&stack, 2269);
    let mut other = session(&stack, 2270);
    exec_all(&mut tk, &["set autocommit = 0"]);
    for before in ["set @a = 1", "do 1", "prepare p from 'select v from t'", "select 1", "select * from nosuch"] {
        exec_all(&mut other, &["drop table if exists t", "create table t(id int primary key, v int)", "insert into t values(1,10)"]);
        let failed = exec_to_err(&mut tk, before).is_some();
        assert_eq!(failed, before.contains("nosuch"), "{before}");
        exec_all(&mut other, &["alter table t add column c int default 5", "update t set v = 99"]);
        assert_eq!(q(&mut tk, "select * from t"), [["1", "99", "5"]], "{before}");
        exec_all(&mut tk, &["rollback"]);
    }
}

/// A timestamp such a statement asked for goes with its transaction: the
/// EXECUTE after a binary PREPARE reads what was committed in between.
#[test]
fn a_binary_prepare_under_autocommit_off_leaves_no_timestamp_behind() {
    let (stack, ..) = cop_backed_stack();
    let mut tk = session(&stack, 2271);
    let mut other = session(&stack, 2272);
    exec_all(&mut other, &["create table t(id int primary key, v int)", "insert into t values(1,10)"]);
    exec_all(&mut tk, &["set autocommit = 0"]);
    drop(tk.node_conn().prepare_general("select v from t").unwrap());
    exec_all(&mut other, &["update t set v = 99"]);
    assert_eq!(q(&mut tk, "select v from t"), [["99"]]);
    exec_all(&mut tk, &["rollback"]);
}

/// Go `TestGetTSFailDirtyState` under `autocommit = 0`: a transaction whose
/// timestamp failed is the failed statement's alone.
#[test]
fn a_failed_timestamp_under_autocommit_off_fails_one_statement() {
    let (stack, ..) = cop_backed_stack();
    let mut tk = session(&stack, 2273);
    exec_all(&mut tk, &["create table t(id int primary key, v int)", "insert into t values(1,10)", "set autocommit = 0"]);
    for (failing, next) in [("select * from t", "select v from t"), ("update t set v = 11", "select v from t")] {
        {
            let _fail = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/session/mockGetTSFail", "return");
            assert!(exec_to_err(&mut tk, failing).is_some(), "{failing}");
        }
        assert_eq!(q(&mut tk, next), [["10"]], "{failing}");
        exec_all(&mut tk, &["rollback"]);
    }
}
