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

//! A locking SELECT that is retried after a write conflict reads the tables
//! outside its lock as it read them first: at the transaction's start
//! timestamp under repeatable read (Go `GetStmtReadTS`, which no retry
//! moves). Answers of Go master.

use super::sql_kit::*;
use super::*;

#[test]
fn a_retried_locking_read_keeps_its_read_timestamp() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2261);
    let mut peer = session(&stack, 2262);
    q(&mut tk, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    q(&mut tk, "CREATE TABLE u (id INT PRIMARY KEY, v INT)");
    for (sql, repeatable_read, read_committed) in [
        (
            "select x.v, u.v from (select * from t where v > 0 for update) x join u on u.id = x.id",
            ["2", "1"],
            ["2", "2"],
        ),
        (
            "select x.v, u.v from (select * from t where id = 1 for update) x join u on u.id = x.id",
            ["2", "1"],
            ["2", "2"],
        ),
        (
            "select x.v, u.v from (select * from t where v > 0 for update) x join u on u.id = x.id where u.v > 0",
            ["2", "1"],
            ["2", "2"],
        ),
        (
            "select t.v, u.v from t join u on u.id = t.id for update",
            ["2", "2"],
            ["2", "2"],
        ),
        (
            "select t.v, u.v from t join u on u.id = t.id for update of t",
            ["2", "2"],
            ["2", "2"],
        ),
        (
            "select v, (select v from u where u.id = t.id) from t for update",
            ["2", "1"],
            ["2", "2"],
        ),
        (
            "select v, (select max(v) from u) from t for update",
            ["2", "1"],
            ["2", "1"],
        ),
        (
            "select x.v, u.v from (select /*+ no_merge() */ * from t for update) x, u",
            ["2", "1"],
            ["2", "2"],
        ),
    ] {
        for (isolation, expected) in [("REPEATABLE-READ", repeatable_read), ("READ-COMMITTED", read_committed)] {
            q(&mut tk, &format!("SET transaction_isolation = '{isolation}'"));
            q(&mut tk, "REPLACE INTO t VALUES (1, 1)");
            q(&mut tk, "REPLACE INTO u VALUES (1, 1)");
            q(&mut tk, "BEGIN PESSIMISTIC");
            q(&mut tk, "SELECT * FROM t");
            q(&mut peer, "BEGIN PESSIMISTIC");
            q(&mut peer, "UPDATE t SET v = 2");
            q(&mut peer, "UPDATE u SET v = 2");
            // The peer commits once the statement asks for its lock, so that
            // the lock meets a newer row.
            let (asked, asks) = std::sync::mpsc::channel();
            stack.rpc.set_send_hook(Some(std::sync::Arc::new(move |request| {
                if request.as_any().is::<tikv_client::proto::kvrpcpb::PessimisticLockRequest>() {
                    let _ = asked.send(());
                }
            })));
            tidb_goruntime::thread::scope(|scope| {
                let tk = &mut tk;
                let read = scope.spawn(move || q(tk, sql));
                asks.recv_timeout(std::time::Duration::from_secs(20)).expect("the statement locks its rows");
                stack.rpc.set_send_hook(None);
                q(&mut peer, "COMMIT");
                assert_eq!(read.join().unwrap(), [expected], "{isolation}: {sql}");
            });
            q(&mut tk, "ROLLBACK");
        }
    }
}
