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

//! Go `pkg/executor/union_scan_test.go`, the tests that read a transaction's
//! own rows, their answers recorded from Go into `testdata/fix_a87_go.txt`.

use super::sql_kit::{exec_all, go_answers, q, session};
use super::*;

go_answers! { "fix_a87_go.txt":
    test_union_scan_for_mem_buffer_reader,
    test_union_scan_for_mem_buffer_reader_partitioned,
    test_issue53951,
}

/// Go `TestSnapshotWithConcurrentWrite`: a statement that writes to the table
/// it reads sees only the rows from before it began. Go doubles 16 times; 11
/// already give a read of many chunks.
#[test]
fn test_snapshot_with_concurrent_write() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2284);
    exec_all(
        &mut tk,
        &[
            "create table t1 (id int auto_increment key, b int, index(b))",
            "begin",
            "insert into t1 (b) values (1),(2),(3),(4),(5),(6),(7),(8)",
        ],
    );
    for _ in 0..11 {
        exec_all(&mut tk, &["insert into t1 (b) select /*+ use_index(t1, b) */ id from t1"]);
    }
    assert_eq!(q(&mut tk, "select count(1) from t1"), [["16384"]]);
    exec_all(&mut tk, &["rollback"]);
}
