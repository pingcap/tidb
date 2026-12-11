//! Transaction control issued through the PREPARED statement path.
//!
//! The contract is a capture, taken 2026-08-01 from a real TiDB over
//! `mockstore` driving `PrepareStmt`/`ExecutePreparedStmt` on one session while
//! a second session commits underneath it:
//!
//! ```text
//! == A: prepared BEGIN snapshot consistency ==
//! prepared BEGIN -> OK   s1 count #1 -> 1   s2 insert -> OK
//! s1 count #2 -> 1       prepared COMMIT -> OK   s1 count after -> 2
//! == B: control, autocommit (no BEGIN) ==
//! s1 count #1 -> 2       s2 insert -> OK    s1 count #2 -> 3
//! == C: racing writer through prepared BEGIN ==
//! prepared COMMIT -> ERR: [kv:9007]Write conflict, txnStartTS=..., key=...
//! == D: prepared ROLLBACK discards ==
//! s1 sees 9 -> 90        prepared ROLLBACK -> OK   s1 sees 9 after -> (none)
//! == E: mixed prepared/text control ==
//! prepared BEGIN + text COMMIT -> durable; text BEGIN + prepared COMMIT -> durable
//! ```
//!
//! So a prepared `BEGIN` is indistinguishable from a text one, and B is the
//! control that keeps A honest: without it, putting every statement on one
//! snapshot would look like success.
//!
//! These assert the observable transaction behaviour, not the call graph: a
//! `start_ts` that is wrong reads the wrong snapshot, which is far worse than
//! a slow read.

use super::super::*;
use super::node_fixture::*;
use crate::domain::resultset_source::ResultSetSource;
use std::sync::atomic::Ordering;
use tidb_datatype::Datum;
use tidb_store_driver_error::pessimistic_lock_error::ERR_WRITE_CONFLICT;

/// Runs one statement through PREPARE + EXECUTE with no parameters, the way
/// `COM_STMT_PREPARE`/`COM_STMT_EXECUTE` do for a statement neither the point
/// read nor the write planner claims.
fn prepared(session: &mut Session, sql: &str) {
    let statement = session.node_conn().prepare_general(sql).expect("prepare");
    session
        .node_conn()
        .execute_general(&statement, &[])
        .expect("execute");
}

/// Binary prepared DML must retain its parsed tree.  Dropping it at PREPARE
/// sends every YCSB UPDATE back through SQL-text parse/bind on EXECUTE.
#[test]
fn prepared_dml_retains_the_parse_tree_for_execute() {
    let (mut session, _) = open_session();
    let statement = session
        .node_conn()
        .prepare_general("UPDATE t SET v = ? WHERE id = ?")
        .expect("prepare");
    assert!(statement.template().is_some());
}

/// COM_STMT_EXECUTE uses the original savepoint identifier even if the
/// connection stops treating double quotes as identifier quotes after PREPARE.
#[test]
fn prepared_savepoint_keeps_its_identifier_after_sql_mode_changes() {
    let (mut session, _) = open_session();
    session
        .node_conn()
        .execute_write("SET sql_mode = 'ANSI_QUOTES'")
        .unwrap();
    let save = session
        .node_conn()
        .prepare_general(r#"SAVEPOINT "hold""#)
        .unwrap();
    let undo = session
        .node_conn()
        .prepare_general(r#"ROLLBACK TO SAVEPOINT "hold""#)
        .unwrap();
    session
        .node_conn()
        .execute_write("SET sql_mode = ''")
        .unwrap();

    prepared(&mut session, "BEGIN");
    session
        .node_conn()
        .execute_general(&save, &[])
        .expect("execute the PREPARE-time savepoint");
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
        .unwrap();
    session
        .node_conn()
        .execute_general(&undo, &[])
        .expect("roll back to the PREPARE-time savepoint");
    prepared(&mut session, "COMMIT");
    assert!(rows(&mut session, "SELECT id FROM t WHERE id = 1").is_empty());
}

/// Go retains the resolved INSERT plan and only rebuilds its parameter values
/// on later EXECUTEs. The retired Rust fast-DML arm rediscovered the table and
/// column layout each time and therefore never produced a plan-cache hit.
#[test]
fn prepared_insert_reuses_the_planned_dml() {
    use tidb_param::PreparedValue;

    let (mut session, _) = open_session();
    let statement = session
        .node_conn()
        .prepare_general("INSERT INTO t (id, v) VALUES (?, ?)")
        .expect("prepare");

    for (id, expected_cache) in [(101, 0), (102, 1)] {
        let outcome = session
            .node_conn()
            .execute_general(
                &statement,
                &[
                    PreparedValue::SignedLongLong(id),
                    PreparedValue::SignedLongLong(id * 10),
                ],
            )
            .expect("execute");
        assert!(matches!(outcome, GeneralExecuteOutcome::Write(_)));
        drop(outcome);
        assert_eq!(
            rows(&mut session, "SELECT @@last_plan_from_cache"),
            vec![vec![Datum::Int(expected_cache)]],
        );
    }
    assert_eq!(
        rows(
            &mut session,
            "SELECT id, v FROM t WHERE id BETWEEN 101 AND 102 ORDER BY id"
        ),
        vec![
            vec![Datum::Int(101), Datum::Int(1010)],
            vec![Datum::Int(102), Datum::Int(1020)]
        ],
    );
}

/// Go caches the ordinary `Insert` root, not a one-row/all-columns fast shape.
/// Omitting a column must therefore use the same default/NULL row builder on
/// both the first execution and the cache hit.
#[test]
fn prepared_insert_with_omitted_column_reuses_common_dml() {
    use tidb_param::PreparedValue;

    let (mut session, _) = open_session();
    let statement = session
        .node_conn()
        .prepare_general("INSERT INTO t (id) VALUES (?)")
        .expect("prepare");

    for (id, expected_cache) in [(111, 0), (112, 1)] {
        let outcome = session
            .node_conn()
            .execute_general(&statement, &[PreparedValue::SignedLongLong(id)])
            .expect("execute");
        assert!(matches!(outcome, GeneralExecuteOutcome::Write(_)));
        drop(outcome);
        assert_eq!(
            rows(&mut session, "SELECT @@last_plan_from_cache"),
            vec![vec![Datum::Int(expected_cache)]],
        );
    }
    assert_eq!(
        rows(
            &mut session,
            "SELECT id, v FROM t WHERE id BETWEEN 111 AND 112 ORDER BY id"
        ),
        vec![
            vec![Datum::Int(111), Datum::Null],
            vec![Datum::Int(112), Datum::Null]
        ],
    );
}

/// Go caches the point-update plan produced by `tryUpdatePointPlan`: the first
/// EXECUTE plans and the second rebuilds that same DML plan with new values.
/// The old Rust fast-DML arm re-matched the AST and catalog on every EXECUTE,
/// so it could never report or realize a plan-cache hit.
#[test]
fn prepared_point_update_reuses_the_planned_dml() {
    use tidb_param::PreparedValue;

    let (mut session, _) = open_session();
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
        .expect("seed");
    let statement = session
        .node_conn()
        .prepare_general("UPDATE t SET v = v + ? WHERE id = ?")
        .expect("prepare");

    for (delta, expected_cache) in [(1, 0), (2, 1)] {
        let outcome = session
            .node_conn()
            .execute_general(
                &statement,
                &[
                    PreparedValue::SignedLongLong(delta),
                    PreparedValue::SignedLongLong(1),
                ],
            )
            .expect("execute");
        assert!(matches!(outcome, GeneralExecuteOutcome::Write(_)));
        drop(outcome);
        assert_eq!(
            rows(&mut session, "SELECT @@last_plan_from_cache"),
            vec![vec![Datum::Int(expected_cache)]],
        );
    }
    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(13)]],
    );
}

/// Go's `tryDeletePointPlan` retains the point child and only rebuilds its
/// handle value. Stock sysbench executes exactly this prepared shape.
#[test]
fn prepared_point_delete_reuses_the_planned_dml() {
    use tidb_param::PreparedValue;

    let (mut session, _) = open_session();
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10), (2, 20)")
        .expect("seed");
    let statement = session
        .node_conn()
        .prepare_general("DELETE FROM t WHERE id = ?")
        .expect("prepare");

    for (id, expected_cache) in [(1, 0), (2, 1)] {
        let outcome = session
            .node_conn()
            .execute_general(&statement, &[PreparedValue::SignedLongLong(id)])
            .expect("execute");
        assert!(matches!(outcome, GeneralExecuteOutcome::Write(_)));
        drop(outcome);
        assert_eq!(
            rows(&mut session, "SELECT @@last_plan_from_cache"),
            vec![vec![Datum::Int(expected_cache)]],
        );
    }
    assert!(rows(&mut session, "SELECT id FROM t").is_empty());
}

#[test]
fn prepared_point_update_preserves_typed_handle_coercion() {
    use tidb_param::PreparedValue;

    let (mut session, _) = open_session();
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
        .expect("seed");
    let statement = session
        .node_conn()
        .prepare_general("UPDATE t SET v = ? WHERE id = ?")
        .expect("prepare");
    let outcome = session
        .node_conn()
        .execute_general(
            &statement,
            &[
                PreparedValue::SignedLongLong(20),
                PreparedValue::String(b"1".to_vec()),
            ],
        )
        .expect("the full typed UPDATE handles the string-to-integer comparison");
    assert!(matches!(outcome, GeneralExecuteOutcome::Write(_)));
    drop(outcome);
    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(20)]],
    );
}

/// Reads through the prepared path, so the snapshot under test is the one an
/// EXECUTE takes.
fn prepared_rows(session: &mut Session, sql: &str) -> Vec<Vec<Datum>> {
    let statement = session.node_conn().prepare_general(sql).expect("prepare");
    let outcome = session
        .node_conn()
        .execute_general(&statement, &[])
        .expect("execute");
    let GeneralExecuteOutcome::Rows(mut result) = outcome else {
        panic!("a query must answer with rows");
    };
    let source = result.source();
    let mut rows = Vec::new();
    loop {
        let batch = source.next_batch(8).expect("batch");
        if batch.is_empty() {
            break;
        }
        rows.extend(batch);
    }
    source.finish().expect("finish");
    source.close().expect("close");
    rows
}

/// Go capture `== A ==`: the count taken before and after another session's
/// commit is the SAME inside a prepared `BEGIN`.
#[test]
fn a_prepared_begin_holds_one_snapshot_for_every_statement() {
    let (mut reader, cluster) = open_session();
    reader
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
        .expect("seed");

    prepared(&mut reader, "BEGIN");
    assert_eq!(
        cluster.begun.load(Ordering::Acquire),
        1,
        "a prepared BEGIN must open the connection's transaction"
    );
    assert_eq!(
        prepared_rows(&mut reader, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(10)]]
    );

    let mut writer = open_session_on(&cluster);
    writer
        .node_conn()
        .execute_write("UPDATE t SET v = 99 WHERE id = 1")
        .expect("the outside writer commits");

    assert_eq!(
        prepared_rows(&mut reader, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(10)]],
        "a statement inside a prepared BEGIN must not see a commit made after it"
    );
    prepared(&mut reader, "COMMIT");
    assert_eq!(
        prepared_rows(&mut reader, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(99)]],
        "and once the transaction is over the session is back at the newest state"
    );
}

/// Go capture `== B ==`, the control: without a `BEGIN` the two counts
/// DIFFER. Without this a fix that put every statement on one snapshot would
/// look like success.
#[test]
fn prepared_autocommit_statements_do_not_share_a_snapshot() {
    let (mut reader, cluster) = open_session();
    reader
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
        .expect("seed");

    assert_eq!(
        prepared_rows(&mut reader, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(10)]]
    );
    let mut writer = open_session_on(&cluster);
    writer
        .node_conn()
        .execute_write("UPDATE t SET v = 99 WHERE id = 1")
        .expect("the outside writer commits");
    assert_eq!(
        prepared_rows(&mut reader, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(99)]],
        "an autocommit statement reads at a FRESH timestamp"
    );
    assert_eq!(
        cluster.begun.load(Ordering::Acquire),
        0,
        "no explicit transaction was opened"
    );
}

/// Go capture `== C ==`: `[kv:9007]Write conflict` at the prepared COMMIT.
/// The single `start_ts` a prepared BEGIN takes is what detects the race.
#[test]
fn a_prepared_transaction_that_lost_the_race_fails_at_commit() {
    let (mut loser, cluster) = open_session();
    // A commit-time write conflict is an optimistic transaction contract.
    loser
        .node_conn()
        .execute_write("SET SESSION tidb_txn_mode = 'optimistic'")
        .expect("select optimistic conflict semantics");
    loser
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
        .expect("seed");

    prepared(&mut loser, "BEGIN");
    assert_eq!(
        prepared_rows(&mut loser, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(10)]]
    );

    let mut winner = open_session_on(&cluster);
    winner
        .node_conn()
        .execute_write("UPDATE t SET v = 99 WHERE id = 1")
        .expect("the racing writer commits first");

    loser
        .node_conn()
        .execute_write("UPDATE t SET v = 50 WHERE id = 1")
        .expect("the statement itself succeeds; nothing is published yet");
    let statement = loser
        .node_conn()
        .prepare_general("COMMIT")
        .expect("prepare commit");
    let error = loser
        .node_conn()
        .execute_general(&statement, &[])
        .err()
        .expect("a prewrite at the BEGIN timestamp must lose to a newer commit");
    assert_eq!(error.code, ERR_WRITE_CONFLICT, "{}", error.message);

    // The winner's row stands.
    assert_eq!(
        rows(&mut loser, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(99)]]
    );
}

/// Go capture `== D ==`: after a prepared `ROLLBACK` the row is gone, and
/// nothing was published.
#[test]
fn a_prepared_rollback_discards_the_transactions_writes() {
    let (mut session, cluster) = open_session();
    prepared(&mut session, "BEGIN");
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
        .expect("insert");
    prepared(&mut session, "ROLLBACK");
    assert_eq!(
        cluster.rows(),
        0,
        "a prepared ROLLBACK must publish nothing"
    );
    assert_eq!(cluster.publications.load(Ordering::Acquire), 0);
    assert!(rows(&mut session, "SELECT id FROM t").is_empty());
}

/// Go capture `== E ==`: prepared and text transaction control describe the
/// same transaction, so the two may be mixed inside one.
#[test]
fn prepared_and_text_transaction_control_describe_the_same_transaction() {
    let (mut session, cluster) = open_session();
    prepared(&mut session, "BEGIN");
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (11, 110)")
        .expect("insert");
    session
        .node_conn()
        .control_transaction("COMMIT")
        .expect("text commit");
    assert_eq!(cluster.rows(), 1);

    session
        .node_conn()
        .control_transaction("BEGIN")
        .expect("text begin");
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (12, 120)")
        .expect("insert");
    assert_eq!(cluster.rows(), 1, "staged, not published");
    prepared(&mut session, "COMMIT");
    assert_eq!(cluster.rows(), 2);
    assert_eq!(cluster.live.load(Ordering::Acquire), 0);
}

/// The explicit transaction is OPTIMISTIC, which `FOR UPDATE` and locking
/// DML both make visible. Go takes a pessimistic lock in both cases, so a
/// second connection WAITS and the first transaction wins; here the second
/// connection commits immediately and the first loses its own row at
/// `COMMIT`.
///
/// This pins the measured behaviour and names the Go behaviour it must
/// become, so wiring the explicit transaction onto the pessimistic
/// machinery turns this red at the right place -- see this module's parent
/// (`transactions.rs`) for why that wiring, not an executor-level lock
/// step alone, is the unit of work.
#[test]
fn an_explicit_transaction_does_not_lock_what_go_would_lock() {
    for (locking_statement, returns_rows) in [
        ("SELECT v FROM t WHERE id = 1 FOR UPDATE", true),
        ("UPDATE t SET v = 50 WHERE id = 1", false),
    ] {
        let (mut holder, cluster) = open_session();
        holder
            .node_conn()
            .execute_write("INSERT INTO t (id, v) VALUES (1, 10)")
            .expect("seed");
        prepared(&mut holder, "BEGIN");
        // Go locks the row here; this tier reads it under the snapshot.
        if returns_rows {
            let _ = prepared_rows(&mut holder, locking_statement);
        } else {
            holder
                .node_conn()
                .execute_write(locking_statement)
                .expect("the locking DML itself succeeds");
        }

        // Go would BLOCK this contender until the holder commits.
        let mut contender = open_session_on(&cluster);
        contender
            .node_conn()
            .execute_write("UPDATE t SET v = 99 WHERE id = 1")
            .expect("the contender is not blocked, where Go blocks it");

        holder
            .node_conn()
            .execute_write("UPDATE t SET v = 51 WHERE id = 1")
            .expect("the statement itself succeeds; nothing is published yet");
        let statement = holder
            .node_conn()
            .prepare_general("COMMIT")
            .expect("prepare commit");
        let error = holder
            .node_conn()
            .execute_general(&statement, &[])
            .err()
            .expect("the holder loses its own row, where Go's holder wins");
        assert_eq!(
            error.code, ERR_WRITE_CONFLICT,
            "`{locking_statement}`: {}",
            error.message
        );
    }
}

/// A prepared UPDATE whose table the point-write planner declines falls back
/// to the ordinary bound execution, and that fallback must apply its
/// parameters.
///
/// The regression: the fallback reparsed the PREPARE-time SQL text on every
/// EXECUTE, resurrecting raw `?` markers into the expression rewriter (1105
/// "expression form is not yet supported by the rewriter"). Go binds the
/// execute values onto the retained `*ast.UpdateStmt` (`ExecStmt.exec` ->
/// `UpdateExec`) and never reparses, so TPC-C's payment-style
/// `SET d_ytd = d_ytd + ?` answers 1 affected row; here it answered an error
/// and every prepared payment failed.
#[test]
fn a_prepared_update_the_cached_executor_declines_binds_its_parameters() {
    use tidb_param::PreparedValue;

    let (mut session, _node) = open_session_with_tables(&[
        "CREATE TABLE dist (w INT NOT NULL, d INT NOT NULL, ytd DECIMAL(10,2) NOT NULL DEFAULT 0, PRIMARY KEY (w, d))",
    ]);
    session
        .node_conn()
        .execute_write("INSERT INTO dist (w, d, ytd) VALUES (1, 1, 100.00)")
        .expect("seed");

    let statement = session
        .node_conn()
        .prepare_general("UPDATE dist SET ytd = ytd + ? WHERE w = ? AND d = ?")
        .expect("prepare");
    let affected = {
        let outcome = session
            .node_conn()
            .execute_general(
                &statement,
                &[
                    PreparedValue::Double(25.5),
                    PreparedValue::SignedLongLong(1),
                    PreparedValue::SignedLongLong(1),
                ],
            )
            .expect("execute");
        let GeneralExecuteOutcome::Write(outcome) = outcome else {
            panic!("a prepared UPDATE answers OK with an affected count");
        };
        outcome.affected_rows
    };
    assert_eq!(affected, 1, "the matched row is updated");

    let rows = prepared_rows(&mut session, "SELECT ytd FROM dist WHERE w = 1 AND d = 1");
    assert_eq!(rows.len(), 1);
    let applied = match &rows[0][0] {
        Datum::Decimal(value) => value.to_string(),
        other => panic!("a DECIMAL column answers a decimal, found {other:?}"),
    };
    assert!(
        applied.contains("125.5"),
        "ytd must hold 100.00 + 25.50, found {applied}"
    );

    // And inside an explicit transaction, where the statement runs through
    // the pessimistic loop rather than autocommit publication.
    prepared(&mut session, "BEGIN");
    let affected = {
        let outcome = session
            .node_conn()
            .execute_general(
                &statement,
                &[
                    PreparedValue::Double(0.5),
                    PreparedValue::SignedLongLong(1),
                    PreparedValue::SignedLongLong(1),
                ],
            )
            .expect("execute inside a transaction");
        let GeneralExecuteOutcome::Write(outcome) = outcome else {
            panic!("a prepared UPDATE answers OK with an affected count");
        };
        outcome.affected_rows
    };
    assert_eq!(affected, 1);
    prepared(&mut session, "COMMIT");

    let rows = prepared_rows(&mut session, "SELECT ytd FROM dist WHERE w = 1 AND d = 1");
    let applied = match &rows[0][0] {
        Datum::Decimal(value) => value.to_string(),
        other => panic!("a DECIMAL column answers a decimal, found {other:?}"),
    };
    assert!(
        applied.contains("126"),
        "the committed row must hold 126.00, found {applied}"
    );
}
