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


//! INSERT, UPDATE and DELETE through Go's statement paths: set-operation
//! sources, batch point deletes, IGNORE's warnings, duplicate keys in a
//! batch, the readers a ranged write plans, positional ORDER BY, LIMIT 0
//! validation, affected rows and write diagnostics, over the cop-backed
//! TestKit stack (X11).

use super::sql_kit::*;
use super::*;

#[test]
fn insert_set_operation_source_uses_the_common_query_plan() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 690);
    exec_all(&mut tk, &[
        "CREATE TABLE insert_union_src (v BIGINT)",
        "CREATE TABLE insert_union_dst (v BIGINT)",
        "INSERT INTO insert_union_src VALUES (2), (1)",
    ]);
    assert_eq!(affected(&mut tk, "INSERT INTO insert_union_dst SELECT v FROM insert_union_src UNION ALL SELECT 3"), 3);
    assert_eq!(q(&mut tk, "SELECT v FROM insert_union_dst ORDER BY v"), [["1"], ["2"], ["3"]]);
}

/// Go plans `DELETE ... WHERE pk IN (...)` over a Batch_Point_Get.
#[test]
fn batch_point_delete_reads_records_with_one_batch_get() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 691);
    exec_all(&mut tk, &[
        "CREATE TABLE batch_delete (id BIGINT PRIMARY KEY, value INT)",
        "INSERT INTO batch_delete VALUES (1, 10), (2, 20), (3, 30)",
    ]);
    let plan = plan_lines(&mut tk, "DELETE FROM batch_delete WHERE id IN (1, 3, 9)");
    assert!(plan[0].starts_with("Delete") && plan[1].contains("Batch_Point_Get"), "{plan:?}");
    assert_eq!(affected(&mut tk, "DELETE FROM batch_delete WHERE id IN (1, 3, 9)"), 2);
    assert_eq!(q(&mut tk, "SELECT id FROM batch_delete"), [["2"]]);
}

/// INSERT IGNORE / UPDATE IGNORE turn a unique conflict into one 1062
/// warning naming the original conflict.
#[test]
fn ignore_uses_the_original_unique_conflict_without_reading_it_again() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 692);
    exec_all(&mut tk, &[
        "CREATE TABLE conflict_identity (id INT PRIMARY KEY, v INT, UNIQUE KEY unique_v(v))",
        "INSERT INTO conflict_identity VALUES (1, 10), (2, 20)",
    ]);
    let duplicate = ["Warning".to_owned(), "1062".to_owned(), "Duplicate entry '20' for key 'conflict_identity.unique_v'".to_owned()];
    assert_eq!(affected(&mut tk, "INSERT IGNORE INTO conflict_identity VALUES (3, 20)"), 0);
    assert_eq!(q(&mut tk, "SHOW WARNINGS"), [duplicate.clone()]);
    rows(&mut tk, "UPDATE IGNORE conflict_identity SET v = 20 WHERE id = 1");
    assert_eq!(q(&mut tk, "SHOW WARNINGS"), [duplicate]);
    assert_eq!(q(&mut tk, "SELECT id, v FROM conflict_identity ORDER BY id"), [["1", "10"], ["2", "20"]]);
}

/// An existing clustered key, and a key repeated inside one VALUES list, are
/// both 1062.
#[test]
fn clustered_batch_insert_keeps_primary_duplicate_errors() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 693);
    exec_all(&mut tk, &[
        "CREATE TABLE batch_insert (id BIGINT PRIMARY KEY, value INT)",
        "INSERT INTO batch_insert VALUES (1, 10), (2, 20), (3, 30)",
    ]);
    assert_eq!(error(&mut tk, "INSERT INTO batch_insert VALUES (2, 200)").code, 1062);
    assert_eq!(error(&mut tk, "INSERT INTO batch_insert VALUES (5, 50), (5, 500)").code, 1062);
    assert!(q(&mut tk, "SELECT id FROM batch_insert WHERE id = 5").is_empty());
}

#[test]
fn a_consumed_handle_range_update_keeps_its_table_reader() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 694);
    rows(&mut tk, "CREATE TABLE target (id INT PRIMARY KEY, value INT)");
    let plan = explain_brief(&mut tk, "UPDATE target SET value = 1 WHERE id BETWEEN 10 AND 20");
    assert_eq!(plan.len(), 3, "{plan:#?}");
    assert_eq!(plan[0][0], "Update");
    assert_eq!((plan[1][0].as_str(), plan[1][2].as_str(), plan[1][4].as_str()), ("└─TableReader", "root", "data:TableRangeScan"));
    assert_eq!((plan[2][0].as_str(), plan[2][2].as_str(), plan[2][3].as_str()), ("  └─TableRangeScan", "cop[tikv]", "table:target"));
    assert!(plan[2][4].contains("range:[10,20]"), "{plan:#?}");
}

#[test]
fn a_delete_on_a_secondary_index_reads_through_it() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 695);
    exec_all(&mut tk, &[
        "CREATE TABLE t1 (c1 INT PRIMARY KEY, c2 INT, c3 INT, INDEX c2 (c2))",
        "INSERT INTO t1 VALUES (1, 10, 100), (2, 20, 200), (3, 10, 300)",
    ]);
    let plan = plan_lines(&mut tk, "DELETE FROM t1 WHERE c2 = 10");
    assert!(plan.iter().any(|line| line.contains("IndexRangeScan") && line.contains("index:c2(c2)")), "{plan:?}");
    assert!(!plan.iter().any(|line| line.contains("TableFullScan")), "{plan:?}");
    assert_eq!(affected(&mut tk, "DELETE FROM t1 WHERE c2 = 10"), 2);
    assert_eq!(q(&mut tk, "SELECT c1 FROM t1 ORDER BY c1"), [["2"]]);
}

#[test]
fn dml_positional_order_by_resolves_to_column() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 696);
    exec_all(&mut tk, &[
        "CREATE TABLE t (a BIGINT, b BIGINT)",
        "INSERT INTO t VALUES (1, 30), (2, 20), (3, 10)",
        "CREATE TABLE t2 (a BIGINT, b BIGINT)",
        "INSERT INTO t2 VALUES (1, 30), (2, 20), (3, 10)",
    ]);
    assert_eq!(affected(&mut tk, "UPDATE t SET a = a + 100 ORDER BY 2 LIMIT 1"), 1);
    assert_eq!(q(&mut tk, "SELECT a, b FROM t ORDER BY b"), [["103", "10"], ["2", "20"], ["1", "30"]]);
    assert_eq!(affected(&mut tk, "DELETE FROM t2 ORDER BY 2 LIMIT 1"), 1);
    assert_eq!(q(&mut tk, "SELECT a, b FROM t2 ORDER BY b"), [["2", "20"], ["1", "30"]]);
}

/// LIMIT 0 still resolves ORDER BY columns and partition selections.
#[test]
fn limit_zero_dml_still_validates_the_statement() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 697);
    exec_all(&mut tk, &["CREATE TABLE lz (a BIGINT, b BIGINT)", "INSERT INTO lz VALUES (1, 10), (2, 20)"]);
    assert_eq!(affected(&mut tk, "UPDATE lz SET b = 1 LIMIT 0"), 0);
    assert_eq!(affected(&mut tk, "DELETE FROM lz LIMIT 0"), 0);
    for sql in [
        "UPDATE lz SET b = 1 ORDER BY nope LIMIT 0",
        "DELETE FROM lz ORDER BY nope LIMIT 0",
        "UPDATE lz PARTITION (p0) SET b = 1 LIMIT 0",
        "DELETE FROM lz PARTITION (p0) LIMIT 0",
    ] {
        error(&mut tk, sql);
    }
    assert_eq!(q(&mut tk, "SELECT a, b FROM lz"), [["1", "10"], ["2", "20"]]);
}

#[test]
fn update_and_delete_rows() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 698);
    exec_all(&mut tk, &["CREATE TABLE w (a BIGINT, b BIGINT)", "INSERT INTO w VALUES (1, 10), (2, 20), (3, 30)"]);
    assert_eq!(affected(&mut tk, "UPDATE w SET b = b + 1 WHERE a >= 2"), 2);
    assert_eq!(q(&mut tk, "SELECT a, b FROM w"), [["1", "10"], ["2", "21"], ["3", "31"]]);
    assert_eq!(affected(&mut tk, "UPDATE w SET b = b WHERE a = 1"), 0);
    assert_eq!(affected(&mut tk, "UPDATE w SET a = 7, b = a WHERE a = 1"), 1);
    assert_eq!(q(&mut tk, "SELECT a, b FROM w WHERE a = 7"), [["7", "1"]]);
    assert_eq!(affected(&mut tk, "UPDATE w SET b = 0"), 3);
    assert_eq!(affected(&mut tk, "DELETE FROM w WHERE a >= 3"), 2);
    assert_eq!(q(&mut tk, "SELECT a FROM w"), [["2"]]);
    assert_eq!(affected(&mut tk, "DELETE FROM w"), 1);
    assert!(q(&mut tk, "SELECT a FROM w").is_empty());
    rows(&mut tk, "INSERT INTO w VALUES (9, 9)");
    assert_eq!(q(&mut tk, "SELECT a FROM w"), [["9"]]);
    assert_eq!(error(&mut tk, "UPDATE w SET zzz = 1").code, 1054);
    assert_eq!(affected(&mut tk, "UPDATE IGNORE w SET a = 1"), 1);
    assert_eq!(q(&mut tk, "SELECT a, b FROM w"), [["1", "9"]]);
}

/// Go reports a write's out-of-range value at the source row it came from.
#[test]
fn write_diagnostics_batch_single_update_reports_source_row() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 699);
    exec_all(&mut tk, &["CREATE TABLE wr (id INT PRIMARY KEY, v TINYINT)", "INSERT INTO wr VALUES (1, 1), (2, 2)"]);
    let refused = error(&mut tk, "UPDATE wr SET v = id * 100 ORDER BY id");
    assert_eq!((refused.code, refused.message.as_str()), (1264, "Out of range value for column 'v' at row 2"));
}

#[test]
fn write_diagnostics_batch_join_update_reports_source_row() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 700);
    exec_all(&mut tk, &[
        "CREATE TABLE wr (id INT PRIMARY KEY, v TINYINT)",
        "CREATE TABLE ws (id INT PRIMARY KEY)",
        "INSERT INTO wr VALUES (1, 1), (2, 2)",
        "INSERT INTO ws VALUES (1), (2)",
    ]);
    let refused = error(&mut tk, "UPDATE wr JOIN ws ON wr.id = ws.id SET wr.v = ws.id * 100 ORDER BY wr.id");
    assert_eq!((refused.code, refused.message.as_str()), (1264, "Out of range value for column 'v' at row 2"));
}

/// Go `commontest`'s `rpcCommitResult` `undeterminedResult`: the store's
/// `UndeterminedResult` region error on the primary commit leaves the
/// transaction's verdict unknown, which closes the connection without an
/// ERR packet.
#[test]
fn an_undetermined_commit_result_closes_the_connection() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(421)).unwrap();
    rows(&mut session, "create table test.undetermined (a int)");
    rows(&mut session, "begin");
    rows(&mut session, "insert into test.undetermined values (1)");
    let _guard = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/mockstore/unistore/rpcCommitResult",
        r#"return("undeterminedResult")"#,
    );
    let error = session.node_conn().execute("commit").err().expect("the commit's verdict is unknown");
    crate::domain::cluster_session_node::tests::node_fixture::assert_undetermined_closes_without_packet(&error);
}

/// Go `copIteratorWorker.handleTaskOnce`'s `handleTaskOnceError`: the
/// coprocessor task fails, and so does the read.
#[test]
fn handle_task_once_error_fails_the_coprocessor_read() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(422)).unwrap();
    rows(&mut session, "create table test.cop_err (a int)");
    rows(&mut session, "insert into test.cop_err values (1), (2)");
    let _guard =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/copr/handleTaskOnceError", "return(true)");
    let error: String = match session.node_conn().execute("select * from test.cop_err") {
        Err(error) => error.to_string(),
        Ok(mut result) => {
            use crate::domain::resultset_source::ResultSetSource as _;
            let source = result.source();
            loop {
                match source.next_batch(8) {
                    Ok(batch) if batch.is_empty() => panic!("the read succeeded"),
                    Ok(_) => {}
                    Err(error) => break error.to_string(),
                }
            }
        }
    };
    assert!(error.to_string().contains("mock handleTaskOnce error"), "{error}");
}

/// client-go counts a `Rollback` or `Commit` call by its caller: a session
/// drops a transaction that only read (Go `doCommit`) without either.
#[test]
fn a_transaction_that_only_read_ends_without_a_rollback() {
    fn counted() -> (u64, u64) {
        let count = |command: &str| {
            tikv_client::metrics::global_metrics()
                .histogram_vec("TiKVTxnCmdHistogram")
                .expect("client-go's histogram")
                .with_label_values(&[command, "general"])
                .get_sample_count()
        };
        (count("rollback"), count("commit"))
    }
    let _mode = OptimisticAutoCommit::new();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1061);
    exec_all(&mut tk, &["create table rb(a int primary key, b int)", "insert into rb values (1,1)"]);
    let mut differences = Vec::new();
    // Go master's counts, read from its `/metrics`.
    for (statements, expected) in [
        ("select * from rb", (0, 0)),
        ("select * from rb where a=1", (0, 0)),
        ("update rb set b=2 where a=9", (0, 0)),
        ("insert into rb values(1,1)", (0, 1)),
        ("begin;select * from rb;commit", (0, 0)),
        ("begin;select * from rb;rollback", (1, 0)),
        ("begin;rollback", (1, 0)),
        ("begin;select * from rb where a=1 for update;commit", (0, 1)),
        ("begin;insert into rb values(3,3);rollback", (1, 0)),
        ("begin;update rb set b=5 where a=77;commit", (0, 1)),
        ("select * from rb for update", (0, 0)),
        ("update rb set b=b where a=1", (0, 0)),
        ("begin optimistic;select * from rb;commit", (0, 0)),
        ("set autocommit=0;select * from rb;commit;set autocommit=1", (0, 0)),
        ("begin;select * from rb;begin;commit", (0, 0)),
    ] {
        let before = counted();
        for statement in statements.split(';') {
            let _ = tk.run(statement);
        }
        let after = counted();
        let counts = (after.0 - before.0, after.1 - before.1);
        if counts != expected {
            differences.push(format!("{statements}: {counts:?}, in Go {expected:?}"));
        }
    }
    assert!(differences.is_empty(), "{differences:#?}");
}

/// What the line about a transaction that holds a DDL job back says of it
/// (Go `RemoveLockDDLJobs`: `TxnCtx.StartTS` and `mdlRequestSource`).
#[test]
fn a_connections_transaction_is_known_to_the_schema_syncer() {
    let (stack, _users) = cop_backed_stack();
    let transaction = |id: u64| {
        let coordinator = stack.factory.catalog.coordinator().expect("the node's process list");
        coordinator.connection_transaction(id)
    };
    let mut tk = session(&stack, 1062);
    assert_eq!(transaction(1062), Default::default());
    exec_all(&mut tk, &["create table held (a int)", "begin", "select * from held"]);
    let start_ts: u64 = q(&mut tk, "select @@tidb_current_ts")[0][0].parse().unwrap();
    let held = transaction(1062);
    assert_eq!((held.start_ts, held.internal, held.request_source.as_str()), (start_ts, false, ""));
    exec_all(&mut tk, &["commit"]);
    assert_eq!(transaction(1062).start_ts, 0);
}
