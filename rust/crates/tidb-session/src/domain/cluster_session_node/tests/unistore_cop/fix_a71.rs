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

//! `tidb_pessimistic_txn_fair_locking`: a statement's fair-locking scope opens
//! in `OnPessimisticStmtStart` and ends with the statement, however it ends.

use super::sql_kit::*;
use super::*;

/// Go `KVTxn.StartAggressiveLocking` panics when the scope of an earlier
/// statement is still open, and `Commit` refuses a transaction that has one:
/// each statement here follows one that ended in its own way.
#[test]
fn a_statement_ends_its_fair_locking() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2252);
    let mut peer = session(&stack, 2253);
    q(
        &mut tk,
        "CREATE TABLE test.fair (id INT PRIMARY KEY, u INT UNIQUE, v INT)",
    );
    for conn in [&mut tk, &mut peer] {
        q(conn, "SET tidb_pessimistic_txn_fair_locking = ON");
        q(conn, "SET innodb_lock_wait_timeout = 1");
    }
    let code = |tk: &mut Session, sql: &str| error(tk, sql).code;
    for isolation in ["REPEATABLE-READ", "READ-COMMITTED"] {
        q(
            &mut tk,
            &format!("SET transaction_isolation = '{isolation}'"),
        );
        q(&mut tk, "DELETE FROM test.fair");
        q(
            &mut tk,
            "INSERT INTO test.fair VALUES (1, 10, 0), (2, 20, 0), (3, 30, 0)",
        );
        q(&mut peer, "BEGIN PESSIMISTIC");
        q(&mut peer, "UPDATE test.fair SET v = 5 WHERE id = 3");

        q(&mut tk, "BEGIN PESSIMISTIC");
        // Activates the transaction the scope was opened in.
        q(&mut tk, "UPDATE test.fair SET v = v + 1 WHERE id = 1");
        // Fails before its lock step, at it, and while it waits.
        assert_eq!(
            code(&mut tk, "INSERT INTO test.fair VALUES (2, 40, 0)"),
            1062
        );
        assert_eq!(
            code(&mut tk, "UPDATE test.fair SET u = 10 WHERE id = 2"),
            1062
        );
        assert_eq!(
            code(&mut tk, "UPDATE test.fair SET v = v + 1 WHERE id = 3"),
            1205
        );
        assert_eq!(
            code(
                &mut tk,
                "SELECT * FROM test.fair WHERE id = 3 FOR UPDATE NOWAIT"
            ),
            3572
        );
        // Locks nothing, one row, several rows.
        q(&mut tk, "UPDATE test.fair SET v = v + 1 WHERE id = 9");
        q(&mut tk, "SELECT * FROM test.fair WHERE id = 2 FOR UPDATE");
        q(&mut tk, "UPDATE test.fair SET v = v + 1 WHERE id < 3");
        q(&mut peer, "COMMIT");
        // The row has a newer version than the transaction's start.
        q(&mut tk, "UPDATE test.fair SET v = v + 1 WHERE id = 3");
        q(&mut tk, "COMMIT");
        assert_eq!(
            q(&mut tk, "SELECT id, v FROM test.fair"),
            [["1", "2"], ["2", "1"], ["3", "6"]]
        );

        // A statement that never activates its transaction.
        q(&mut tk, "BEGIN PESSIMISTIC");
        assert_eq!(
            code(
                &mut tk,
                "UPDATE test.fair SET v = 1 WHERE no_such_column = 1"
            ),
            1054
        );
        q(&mut tk, "UPDATE test.fair SET v = 0 WHERE id = 1");
        q(&mut tk, "ROLLBACK");
        // Autocommit statements lock, fail and end alone.
        assert_eq!(
            code(&mut tk, "INSERT INTO test.fair VALUES (1, 40, 0)"),
            1062
        );
        q(&mut tk, "UPDATE test.fair SET v = 7 WHERE id = 1");
        assert_eq!(q(&mut tk, "SELECT v FROM test.fair WHERE id = 1"), [["7"]]);
    }
}
