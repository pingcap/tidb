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

//! Which statements lock their rows, and how an autocommit write meets
//! another transaction's lock.

use super::sql_kit::*;
use super::*;

/// Go `ExecStmt.isSelectForUpdate` (`b.hasLock`) and `handleNoDelay`: in a
/// pessimistic transaction a statement locks the rows of a locking clause
/// anywhere in it, and an `EXPLAIN ANALYZE` locks what its statement does
/// (Go master answers 3572 for every row here).
#[test]
fn every_locking_statement_of_a_pessimistic_transaction_locks_its_rows() {
    let (stack, _users) = cop_backed_stack();
    let mut writer = session(&stack, 960);
    let mut other = session(&stack, 961);
    exec_all(&mut writer, &[
        "CREATE TABLE t (id INT PRIMARY KEY, v INT, KEY(v))",
        "CREATE TABLE pa (id INT PRIMARY KEY)",
        "CREATE TABLE ch (id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES pa(id) ON DELETE CASCADE)",
        "INSERT INTO t VALUES (1,1),(2,2),(3,3)",
        "INSERT INTO pa VALUES (1),(2)",
        "INSERT INTO ch VALUES (1,1)",
        "SET @a = 1",
        "PREPARE analyzed FROM 'EXPLAIN ANALYZE UPDATE t SET v = v + 10 WHERE id = ?'",
        "PREPARE nested FROM 'SELECT * FROM pa WHERE id IN (SELECT id FROM t WHERE id = ? FOR UPDATE)'",
    ]);
    let mut free = Vec::new();
    for (sql, row) in [
        ("UPDATE t SET v = v + 10 WHERE id = 1", "t WHERE id = 1"),
        ("EXPLAIN ANALYZE UPDATE t SET v = v + 10 WHERE id = 1", "t WHERE id = 1"),
        ("EXPLAIN ANALYZE DELETE FROM t WHERE v = 2", "t WHERE id = 2"),
        ("EXPLAIN ANALYZE INSERT INTO t VALUES (9, 9)", "t WHERE id = 9"),
        ("EXPLAIN ANALYZE REPLACE INTO t VALUES (1, 9)", "t WHERE id = 1"),
        ("EXPLAIN ANALYZE DELETE FROM pa WHERE id = 1", "ch WHERE id = 1"),
        ("EXPLAIN ANALYZE SELECT * FROM t WHERE id = 1 FOR UPDATE", "t WHERE id = 1"),
        ("EXECUTE analyzed USING @a", "t WHERE id = 1"),
        ("SELECT * FROM pa WHERE id IN (SELECT id FROM t WHERE id = 1 FOR UPDATE)", "t WHERE id = 1"),
        ("EXECUTE nested USING @a", "t WHERE id = 1"),
        ("WITH c AS (SELECT * FROM t WHERE id = 1 FOR UPDATE) SELECT * FROM c", "t WHERE id = 1"),
        ("SELECT * FROM (SELECT * FROM t WHERE id = 1 FOR UPDATE) x", "t WHERE id = 1"),
    ] {
        exec_all(&mut writer, &["BEGIN PESSIMISTIC", sql]);
        exec_all(&mut other, &["BEGIN PESSIMISTIC"]);
        let probe = format!("SELECT * FROM {row} FOR UPDATE NOWAIT");
        if !answer(&mut other, &probe).starts_with("ERR 3572 ") {
            free.push(sql);
        }
        exec_all(&mut other, &["ROLLBACK"]);
        exec_all(&mut writer, &["ROLLBACK"]);
    }
    assert!(free.is_empty(), "took no lock: {free:#?}");
}

/// Go `SetOptionsBeforeCommit`'s `NoResolvePolicy`: an autocommit write that
/// meets another transaction's lock does not wait for it in prewrite; its
/// pessimistic retry does, within `innodb_lock_wait_timeout`.
#[test]
fn an_autocommit_write_on_a_locked_row_times_out() {
    let (stack, _users) = cop_backed_stack();
    let mut holder = session(&stack, 962);
    let mut writer = session(&stack, 963);
    exec_all(&mut holder, &["CREATE TABLE held (id INT PRIMARY KEY, v INT)", "INSERT INTO held VALUES (1, 1)"]);
    exec_all(&mut writer, &["SET innodb_lock_wait_timeout = 1", "SET @a = 1", "PREPARE p FROM 'UPDATE held SET v = v + 100 WHERE id = ?'"]);
    exec_all(&mut holder, &["BEGIN PESSIMISTIC", "UPDATE held SET v = v + 10 WHERE id = 1"]);
    for sql in [
        "UPDATE held SET v = v + 100 WHERE id = 1",
        "INSERT INTO held VALUES (1, 100) ON DUPLICATE KEY UPDATE v = v + 100",
        "EXECUTE p USING @a",
        "EXPLAIN ANALYZE UPDATE held SET v = v + 100 WHERE id = 1",
    ] {
        assert_eq!(
            answer(&mut writer, sql),
            "ERR 1205 Lock wait timeout exceeded; try restarting transaction",
            "{sql}"
        );
    }
    exec_all(&mut holder, &["COMMIT"]);
    assert_eq!(q(&mut writer, "SELECT v FROM held"), [["11"]]);
}
