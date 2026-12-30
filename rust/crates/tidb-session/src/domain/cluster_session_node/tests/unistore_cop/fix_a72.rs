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

//! A batched DELETE goes on in another transaction, in which its source locks
//! the rows it read: Go's `doLockKeys` asks `sctx.Txn` for the transaction the
//! statement is in then. Answers recorded on Go master.

use super::sql_kit::*;
use super::*;

/// A peer writes a row while the statement is in its last transaction. A
/// pessimistic auto-commit DELETE locks every row it selected in that
/// transaction, the ones earlier batches removed too, so its commit meets the
/// peer's write; a source of point gets locked them in the first one.
#[test]
fn a_batched_delete_locks_its_rows_in_its_last_transaction() {
    let _restored = OptimisticAutoCommit::new();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2254);
    q(&mut tk, "SET GLOBAL tidb_enable_batch_dml = ON");
    q(&mut tk, "SET tidb_batch_delete = 1");
    q(&mut tk, "SET tidb_dml_batch_size = 2");
    let peer = Arc::new(std::sync::Mutex::new(session(&stack, 2255)));
    let (scan, points) = ("v < 10", "id IN (1, 2, 3, 4, 5)");
    for (pessimistic, id, filter, conflict, left) in [
        (false, 1, scan, false, "1"),
        (false, 1, points, false, "1"),
        (false, 3, scan, false, "3"),
        (false, 3, points, false, "3"),
        (false, 5, scan, true, "5"),
        (false, 5, points, true, "5"),
        (false, 9, scan, false, "9"),
        (false, 9, points, false, "9"),
        (true, 1, scan, true, "1 5"),
        (true, 1, points, false, "1"),
        (true, 3, scan, true, "3 5"),
        (true, 3, points, false, "3"),
        (true, 5, scan, true, "5"),
        (true, 5, points, true, "5"),
        (true, 9, scan, false, "9"),
        (true, 9, points, false, "9"),
    ] {
        q(&mut tk, "DROP TABLE IF EXISTS test.batched");
        q(&mut tk, "CREATE TABLE test.batched (id INT PRIMARY KEY, v INT)");
        q(&mut tk, "INSERT INTO test.batched VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
        let batches = std::sync::atomic::AtomicUsize::new(0);
        let writer = Arc::clone(&peer);
        let hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/executor/afterBatchDeleteNewTxn",
            move |_| {
                if batches.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                    set_pessimistic_auto_commit(false);
                    q(&mut writer.lock().unwrap(), &format!("REPLACE INTO test.batched VALUES ({id}, 100)"));
                    set_pessimistic_auto_commit(pessimistic);
                }
            },
        );
        set_pessimistic_auto_commit(pessimistic);
        let case = format!("pessimistic {pessimistic}, row {id}, {filter}");
        let delete = format!("DELETE FROM test.batched WHERE {filter}");
        if conflict {
            assert_eq!(error(&mut tk, &delete).code, 9007, "{case}");
        } else {
            q(&mut tk, &delete);
        }
        set_pessimistic_auto_commit(false);
        drop(hook);
        let ids: Vec<String> = q(&mut tk, "SELECT id FROM test.batched").concat();
        assert_eq!(ids.join(" "), left, "{case}");
    }
    q(&mut tk, "SET GLOBAL tidb_enable_batch_dml = OFF");
}
