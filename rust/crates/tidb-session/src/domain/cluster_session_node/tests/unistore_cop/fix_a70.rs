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

//! A locking point read takes its locks itself, before it reads (Go
//! `PointGetExecutor.lock`), and every lock step first looks at the
//! statement's deadline, recorded from Go into `testdata/fix_a70_go.txt`.

use super::sql_kit::*;
use super::*;

go_answers! {
    "fix_a70_go.txt":
    a_deadline_passed_before_the_locks,
    a_locking_point_read,
}

/// Go `PointGetExecutor.lockKeyIfNeeded` in an optimistic transaction:
/// `LockKeys` only flags the keys, a missing row's too, and COMMIT meets the
/// write a peer committed to any of them.
#[test]
fn an_optimistic_point_read_for_update_conflicts_at_commit() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2248)).unwrap();
    let mut peer = stack.factory.open_session(session_context(2249)).unwrap();
    rows(
        &mut session,
        "CREATE TABLE test.opt_point (id INT PRIMARY KEY, u INT UNIQUE, v INT)",
    );
    for isolation in ["REPEATABLE-READ", "READ-COMMITTED"] {
        rows(
            &mut session,
            &format!("SET transaction_isolation = '{isolation}'"),
        );
        for (read, write) in [
            ("id = 1", "UPDATE test.opt_point SET v = v + 1 WHERE id = 1"),
            (
                "id IN (1, 2)",
                "UPDATE test.opt_point SET v = v + 1 WHERE id = 2",
            ),
            ("u = 10", "UPDATE test.opt_point SET v = v + 1 WHERE id = 1"),
            ("id = 7", "INSERT INTO test.opt_point VALUES (7, 70, 0)"),
            (
                "id IN (1, 8)",
                "INSERT INTO test.opt_point VALUES (8, 80, 0)",
            ),
            ("u = 90", "INSERT INTO test.opt_point VALUES (9, 90, 0)"),
            ("v = 0", "UPDATE test.opt_point SET v = v + 1 WHERE id = 2"),
        ] {
            rows(&mut session, "DELETE FROM test.opt_point");
            rows(
                &mut session,
                "INSERT INTO test.opt_point VALUES (1, 10, 0), (2, 20, 0)",
            );
            for (peer_writes, code) in [(false, None), (true, Some(9007))] {
                session
                    .node_conn()
                    .control_transaction("BEGIN OPTIMISTIC")
                    .unwrap();
                rows(
                    &mut session,
                    &format!("SELECT v FROM test.opt_point WHERE {read} FOR UPDATE"),
                );
                if peer_writes {
                    rows(&mut peer, write);
                }
                let committed = session.node_conn().control_transaction("COMMIT");
                assert_eq!(
                    committed.err().map(|error| error.code),
                    code,
                    "{isolation}: {read}, then {write}"
                );
            }
        }
    }
}

/// Which rows and index keys a locking point read leaves locked, by
/// partition pruning mode and isolation, as a peer's `FOR UPDATE NOWAIT`
/// finds them on Go (`mode|isolation|table|read|rows|held`).
#[test]
fn a_point_read_locks_the_keys_it_names() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2250)).unwrap();
    let mut peer = stack.factory.open_session(session_context(2251)).unwrap();
    for sql in [
        "CREATE TABLE test.t (id INT PRIMARY KEY, u INT UNIQUE, v INT)",
        "INSERT INTO test.t VALUES (1, 10, 1), (2, 20, 2)",
        "CREATE TABLE test.p (id INT PRIMARY KEY, u INT, v INT, UNIQUE KEY uid (id, u)) PARTITION BY RANGE (id) \
         (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))",
        "INSERT INTO test.p VALUES (1, 10, 1), (11, 20, 2)",
        "CREATE TABLE test.g (id INT PRIMARY KEY, u INT, v INT, UNIQUE KEY gu (u) GLOBAL) PARTITION BY HASH (id) \
         PARTITIONS 3",
        "INSERT INTO test.g VALUES (1, 10, 1), (2, 20, 2)",
        "CREATE TABLE test.c (a VARCHAR(10), b INT, v INT, PRIMARY KEY (a, b) CLUSTERED)",
        "INSERT INTO test.c VALUES ('x', 1, 1), ('y', 2, 2)",
    ] {
        rows(&mut session, sql);
    }
    let probes = |table: &str| -> &[&str] {
        match table {
            "t" => &["id = 1", "id = 2", "id = 7", "u = 10", "u = 70"],
            "p" => &[
                "id = 1",
                "id = 11",
                "id = 7",
                "id = 11 and u = 70",
                "id = 1 and u = 70",
            ],
            "g" => &["id = 1", "id = 2", "id = 7", "u = 20", "u = 70"],
            _ => &[
                "a = 'x' and b = 1",
                "a = 'y' and b = 2",
                "a = 'x' and b = 7",
                "a = 'y' and b = 7",
            ],
        }
    };
    let recorded = include_str!("../../../../../testdata/fix_a70_point_locks_go.txt");
    let mut differences = Vec::new();
    for line in recorded.lines() {
        let [mode, isolation, table, read, _, _] = line.split('|').collect::<Vec<_>>()[..] else {
            panic!("{line}")
        };
        for conn in [&mut session, &mut peer] {
            rows(conn, &format!("SET tidb_partition_prune_mode = '{mode}'"));
        }
        rows(
            &mut session,
            &format!("SET transaction_isolation = '{isolation}'"),
        );
        session
            .node_conn()
            .control_transaction("BEGIN PESSIMISTIC")
            .unwrap();
        let found = displayed(rows(
            &mut session,
            &format!("SELECT v FROM test.{table} WHERE {read} FOR UPDATE"),
        ));
        let mut held = Vec::new();
        for probe in probes(table) {
            peer.node_conn()
                .control_transaction("BEGIN PESSIMISTIC")
                .unwrap();
            let sql = format!("SELECT v FROM test.{table} WHERE {probe} FOR UPDATE NOWAIT");
            if let Err(error) = peer.node_conn().execute(&sql) {
                assert_eq!(error.code, 3572, "{sql}: {}", error.message);
                held.push(*probe);
            }
            peer.node_conn().control_transaction("ROLLBACK").unwrap();
        }
        session.node_conn().control_transaction("ROLLBACK").unwrap();
        let found = found.concat().join(" ");
        let answer = format!(
            "{mode}|{isolation}|{table}|{read}|{found}|{}",
            held.join("; ")
        );
        if answer != line {
            differences.push(format!("go:   {line}\nrust: {answer}"));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences\n{}",
        differences.len(),
        differences.join("\n")
    );
}
