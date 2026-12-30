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

//! `FOR UPDATE OF p` locks the rows of the partitioned table `p` it names.
//! Go keeps the logical table's ID in `StmtCtx.LockTableIDs` and looks the
//! partitions' keys up in it (`filterLockTableKeys`), so that it locks them
//! only for a point get; see `docs/differences-from-go.md`.

use super::sql_kit::*;
use super::*;

#[test]
fn for_update_of_a_partitioned_table_locks_its_rows() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2257);
    let mut peer = session(&stack, 2258);
    q(&mut tk, "CREATE TABLE p (id INT PRIMARY KEY, v INT) PARTITION BY HASH(id) PARTITIONS 3");
    q(&mut tk, "CREATE TABLE n (id INT PRIMARY KEY, v INT)");
    q(&mut tk, "INSERT INTO p VALUES (1, 1), (2, 2)");
    q(&mut tk, "INSERT INTO n VALUES (1, 1), (2, 2)");
    q(&mut peer, "SET innodb_lock_wait_timeout = 1");
    for (read, locks_p, locks_n) in [
        ("p JOIN n ON p.id = n.id FOR UPDATE", true, true),
        ("p JOIN n ON p.id = n.id FOR UPDATE OF p", true, false),
        ("p JOIN n ON p.id = n.id FOR UPDATE OF n", false, true),
        ("p WHERE v > 0 FOR UPDATE OF p", true, false),
        ("p WHERE id = 1 FOR UPDATE OF p", true, false),
        ("p WHERE id IN (1, 2) FOR UPDATE OF p", true, false),
    ] {
        q(&mut tk, "BEGIN PESSIMISTIC");
        q(&mut tk, &format!("SELECT * FROM {read}"));
        for (table, locked) in [("p", locks_p), ("n", locks_n)] {
            let update = format!("UPDATE {table} SET v = v + 1 WHERE id = 1");
            if locked {
                assert_eq!(error(&mut peer, &update).code, 1205, "{read}: {table}");
            } else {
                q(&mut peer, &update);
            }
        }
        q(&mut tk, "ROLLBACK");
    }
}

/// Go `session.retry` replays no autocommit statement that locked the rows it
/// selected (`TxnCtx.ForUpdate`, which `doLockKeys` sets outside UPDATE and
/// DELETE). Answers of Go master.
#[test]
fn a_statement_that_locked_its_selected_rows_is_not_retried() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2259);
    q(&mut tk, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    q(&mut tk, "CREATE TABLE s (id INT PRIMARY KEY, v INT)");
    q(&mut tk, "INSERT INTO t VALUES (1, 1), (2, 2)");
    q(&mut tk, "SET tidb_txn_mode = 'optimistic'");
    let _restored = OptimisticAutoCommit::new();
    for (sql, retried) in [
        ("INSERT INTO s SELECT * FROM t", true),
        ("INSERT INTO s SELECT * FROM t WHERE v > 0 FOR UPDATE", false),
        ("INSERT INTO s SELECT * FROM t WHERE id = 1 FOR UPDATE", false),
        ("INSERT INTO s SELECT * FROM t WHERE id IN (1, 2) FOR UPDATE", false),
        ("REPLACE INTO s SELECT * FROM t FOR UPDATE", false),
        ("UPDATE t SET v = v + (SELECT v FROM t t1 WHERE id = 1 FOR UPDATE) WHERE id = 2", true),
    ] {
        q(&mut tk, "DELETE FROM s");
        let commit_error = [
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/session/mockCommitError", "return(true)"),
            tidb_failpoint::enable_for_test("tikvclient/mockCommitErrorOpt", "1*return(true)"),
        ];
        if retried {
            q(&mut tk, sql);
        } else {
            let error = error(&mut tk, sql);
            assert_eq!(
                (error.code, error.message.as_str()),
                (8002, "[2259] can not retry select for update statement"),
                "{sql}"
            );
            assert!(q(&mut tk, "SELECT * FROM s").is_empty(), "{sql}");
        }
        drop(commit_error);
    }
}

/// Go `PessimisticLockEligible`: an autocommit write's locking read locks
/// too. In an optimistic transaction that flags the rows, so the commit
/// carries them as `Op_Lock` mutations and conflicts with a later change.
#[test]
fn an_optimistic_autocommit_write_locks_the_rows_it_selects() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2260);
    q(&mut tk, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    q(&mut tk, "CREATE TABLE s (id INT PRIMARY KEY, v INT)");
    q(&mut tk, "INSERT INTO t VALUES (1, 1), (2, 2)");
    q(&mut tk, "SET tidb_txn_mode = 'optimistic'");
    let _restored = OptimisticAutoCommit::new();
    let locked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = std::sync::Arc::clone(&locked);
    stack.rpc.set_send_hook(Some(std::sync::Arc::new(move |request| {
        if let Some(prewrite) = request.as_any().downcast_ref::<tikv_client::proto::kvrpcpb::PrewriteRequest>() {
            let locks = prewrite.mutations.iter().filter(|m| m.op == tikv_client::proto::kvrpcpb::Op::Lock as i32);
            seen.fetch_add(locks.count(), std::sync::atomic::Ordering::SeqCst);
        }
    })));
    for (sql, rows) in [
        ("INSERT INTO s SELECT * FROM t", 0),
        ("INSERT INTO s SELECT * FROM t WHERE v > 0 FOR UPDATE", 2),
        ("INSERT INTO s SELECT * FROM t WHERE id = 1 FOR UPDATE", 1),
        ("INSERT INTO s SELECT * FROM t WHERE id IN (1, 2) FOR UPDATE", 2),
        ("REPLACE INTO s SELECT * FROM t FOR UPDATE", 2),
    ] {
        q(&mut tk, "DELETE FROM s");
        locked.store(0, std::sync::atomic::Ordering::SeqCst);
        q(&mut tk, sql);
        assert_eq!(locked.load(std::sync::atomic::Ordering::SeqCst), rows, "{sql}");
    }
    stack.rpc.set_send_hook(None);
}
