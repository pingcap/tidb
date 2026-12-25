//! The statement that reads at `u64::MAX` and pays no timestamp, and every
//! statement that must not.
//!
//! Go serves an autocommit point get on the primary key at `math.MaxUint64` --
//! the latest committed version -- instead of spending a PD timestamp
//! (`OptimisticTxnContextProvider.AdviseOptimizeWithPlan`, guarded by
//! `IsPointGetWithPKOrUniqueKeyByAutoCommit`). This node does the same: the
//! implicit read transaction is entered unprepared, and the plan's advice
//! replaces its timestamp future by the constant before the first read.
//!
//! # Why almost every pin here is a refusal
//!
//! `MaxUint64` ignores snapshot isolation: each read at it sees whatever is
//! committed at the moment of that read. That is harmless for a statement that
//! reads one row once and has nothing to stay consistent with, and it is a
//! silent wrong answer for anything else -- no error, wrong rows.
//!
//! The dangerous part is that at the storage seam the safe case and the unsafe
//! ones are INDISTINGUISHABLE. An autocommit `SELECT ... WHERE id = 1`, an
//! `UPDATE ... WHERE id = 1` reading the row it is about to write, and one row
//! lookup of an index double read all arrive as the same `ClusterSnapshot::get`
//! on the same key. So the refusals are not defensive padding; they are the
//! only thing standing between the shortcut and the wrong rows, and each one is
//! pinned in the direction that would fail if the decision ever moved from the
//! statement to the read.
//!
//! Two counters carry the evidence, and they say different things:
//! `opened` counts read transactions that spent a timestamp, `opened_at_max_ts`
//! counts the ones that spent none. A pin that watched only "did it read"
//! would pass for every wrong answer here.

use super::super::*;
use super::node_fixture::*;
use crate::domain::resultset_source::ResultSetSource;
use std::sync::atomic::Ordering;
use tidb_datatype::Datum;

/// What one statement cost: how many timestamped read transactions it opened,
/// and how many `MaxUint64` ones.
#[derive(Debug, PartialEq, Eq)]
struct Opens {
    timestamped: usize,
    max_ts: usize,
}

fn opens_of(node: &MockNode, run: impl FnOnce()) -> Opens {
    let timestamped = node.opened.load(Ordering::Acquire);
    let max_ts = node.opened_at_max_ts.load(Ordering::Acquire);
    run();
    Opens {
        timestamped: node.opened.load(Ordering::Acquire) - timestamped,
        max_ts: node.opened_at_max_ts.load(Ordering::Acquire) - max_ts,
    }
}

const FREE: Opens = Opens {
    timestamped: 0,
    max_ts: 1,
};
const PAID: Opens = Opens {
    timestamped: 1,
    max_ts: 0,
};

/// The mock catalog has no `mysql.tidb_masking_policy`, so the startup
/// preload (Go `Loader.preloadMaskingPolicies`) skips it and the first query
/// over a table loads the policy cache through internal SQL, as Go's
/// `loadMaskingPoliciesIfNeeded` does. A cluster always has the table after
/// bootstrap; tests that count a statement's timestamps run that load first.
pub(super) fn warm_masking_policy_cache(session: &mut Session) {
    rows(session, "SELECT id FROM t WHERE id < 0");
}

fn seed(session: &mut Session) {
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10), (2, 20)")
        .expect("seed");
}

#[test]
fn cached_prepared_index_lookup_uses_one_timestamp() {
    use tidb_param::PreparedValue;

    let (mut session, node) = open_session_with_tables(&[
        "CREATE TABLE indexed_read (id BIGINT PRIMARY KEY, a BIGINT, v BIGINT, INDEX ia(a))",
    ]);
    session
        .node_conn()
        .execute_write("INSERT INTO indexed_read VALUES (1, 7, 10), (2, 7, 20), (3, 8, 30)")
        .unwrap();
    let statement = session
        .node_conn().prepare_general("SELECT id, v FROM indexed_read WHERE a = ?")
        .unwrap();
    assert!(
        statement.prepared_ast().unwrap().select_plan().is_some(),
        "a non-unique index read retains the general SELECT descriptor"
    );
    for (value, expected) in [
        (
            7,
            vec![
                vec![Datum::Int(1), Datum::Int(10)],
                vec![Datum::Int(2), Datum::Int(20)],
            ],
        ),
        (8, vec![vec![Datum::Int(3), Datum::Int(30)]]),
        (9, Vec::new()),
    ] {
        let observed = opens_of(&node, || {
            let GeneralExecuteOutcome::Rows(mut result) = session
                .node_conn().execute_general(&statement, &[PreparedValue::SignedLongLong(value)])
                .unwrap()
            else {
                panic!("expected rows");
            };
            let source = result.source();
            assert!(
                source.new_chunk().is_some(),
                "prepared SELECT retains chunks"
            );
            assert_eq!(source.next_batch(8).unwrap(), expected);
            assert_eq!(node.live.load(Ordering::Acquire), 1);
            assert!(source.next_batch(8).unwrap().is_empty());
            source.finish().unwrap();
            assert_eq!(node.live.load(Ordering::Acquire), 0);
            source.close().unwrap();
        });
        assert_eq!(observed, PAID, "index and record reads need one snapshot");
        assert_eq!(node.live.load(Ordering::Acquire), 0);
    }
    assert_eq!(
        rows(&mut session, "SELECT @@last_plan_from_cache"),
        vec![vec![Datum::Int(1)]],
        "timestamped prefix reads must retain cache reuse",
    );
}

#[test]
fn prepared_cursor_retains_its_statement_overlay() {
    let (mut session, node) = open_session();
    seed(&mut session);
    session
        .node_conn()
        .execute_write("SET tidb_init_chunk_size = 32, tidb_max_chunk_size = 1024")
        .unwrap();
    let prepared = session.node_conn().prepare_general(
        "SELECT /*+ SET_VAR(tidb_init_chunk_size=8) SET_VAR(tidb_max_chunk_size=128) */ v FROM t WHERE id=?",
    ).unwrap();
    let GeneralExecuteOutcome::Rows(mut result) = session
        .node_conn().execute_general(
            &prepared,
            &[tidb_param::PreparedValue::SignedLongLong(1)],
        )
        .unwrap()
    else {
        panic!("expected rows")
    };
    let point_chunk = result
        .source()
        .new_chunk()
        .expect("cached point get returns a native executor");
    assert_eq!(
        point_chunk.required_rows(),
        1,
        "Go point executor uses one-row chunks"
    );
    let authority = result.take_cursor_materialization().unwrap();
    assert_eq!(authority.init_chunk_size, 8);
    assert_eq!(authority.max_chunk_size, 128);
    assert_eq!(
        result.source().next_batch(8).unwrap(),
        vec![vec![Datum::Int(10)]]
    );
    // The first read activated the transaction (Go `ActivateTxn` at the
    // point get's `getSnapshot`); the result retains its snapshot.
    assert_eq!(
        node.live.load(Ordering::Acquire),
        1,
        "result retains its snapshot"
    );
    drop(result);
    assert_eq!(node.live.load(Ordering::Acquire), 0);
    assert_eq!(
        rows(
            &mut session,
            "SELECT @@tidb_init_chunk_size, @@tidb_max_chunk_size"
        ),
        vec![vec![Datum::UInt(32), Datum::UInt(1024)]]
    );
}

// -- #140's pins, re-run against this path ---------------------------------

/// The shortcut itself: an autocommit point get on the primary key opens a
/// `MaxUint64` read transaction and spends no timestamp -- and still answers
/// the row.
#[test]
fn autocommit_point_get_on_the_primary_key_takes_no_timestamp() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(&mut session, "SELECT v FROM t WHERE id = 1");
    });
    assert_eq!(answer, vec![vec![Datum::Int(10)]]);
    assert_eq!(opens, FREE);
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// Go's MaxTS guard admits a proven full-key point range, not a LIMIT bound.
/// A range reader still needs one statement timestamp when it returns one row.
#[test]
fn a_bounded_single_row_cluster_scan_keeps_its_statement_timestamp() {
    use tidb_param::PreparedValue;

    let (mut session, node) = open_session();
    seed(&mut session);

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(&mut session, "SELECT v FROM t WHERE id >= 1 LIMIT 1");
    });
    assert_eq!(answer, vec![vec![Datum::Int(10)]]);
    assert_eq!(opens, PAID);
    assert_eq!(node.live.load(Ordering::Acquire), 0);

    for (sql, expected) in [
        ("SELECT v FROM t WHERE id >= ? LIMIT 1", PAID),
        ("SELECT v FROM t WHERE id = ? LIMIT 1", FREE),
    ] {
        let prepared = session.node_conn().prepare_general(sql).unwrap();
        for value in [1, 2] {
            let opens = opens_of(&node, || {
                let GeneralExecuteOutcome::Rows(mut result) = session
                    .node_conn().execute_general(&prepared, &[PreparedValue::SignedLongLong(value)])
                    .unwrap()
                else {
                    panic!("expected rows");
                };
                let source = result.source();
                assert_eq!(
                    source.next_batch(8).unwrap(),
                    vec![vec![Datum::Int(value * 10)]]
                );
                assert!(source.next_batch(8).unwrap().is_empty());
                source.finish().unwrap();
                source.close().unwrap();
            });
            assert_eq!(opens, expected, "{sql}");
        }
    }
}

/// The same statement through PREPARE + EXECUTE with a `?` for the handle,
/// which is the shape a benchmark driver actually sends.
///
/// A `?` is not a value a point get can be planned from, so the shape is
/// decided from the text the execute-time values were bound INTO -- the same
/// text the statement then runs. Without this the whole saving would apply
/// only to the text protocol, which is the protocol nothing measures.
#[test]
fn a_prepared_point_get_takes_no_timestamp_either() {
    use tidb_param::PreparedValue;

    let (mut session, node) = open_session();
    seed(&mut session);
    let statement = session
        .node_conn().prepare_general("SELECT v FROM t WHERE id = ?")
        .expect("prepare");
    let prepared = node.prepared.load(Ordering::Acquire);

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        let outcome = session
            .node_conn().execute_general(&statement, &[PreparedValue::SignedLongLong(2)])
            .expect("execute");
        let GeneralExecuteOutcome::Rows(mut result) = outcome else {
            panic!("a query must answer with rows");
        };
        let source = result.source();
        while let Ok(batch) = source.next_batch(8) {
            if batch.is_empty() {
                break;
            }
            answer.extend(batch);
        }
    });
    assert_eq!(answer, vec![vec![Datum::Int(20)]]);
    assert_eq!(opens, FREE);
    assert_eq!(node.prepared.load(Ordering::Acquire), prepared);
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// Go builds a prepared point plan on the first EXECUTE and reuses its
/// `PointGetExecutor` on later MaxTS executions. `Recreated` installs the new
/// parameter-derived handle before every reuse, so the cache hit must return
/// row 2 here rather than the row 1 selected while the entry was populated.
#[test]
fn a_prepared_point_get_reuses_the_plan_with_each_executions_handle() {
    use tidb_param::PreparedValue;

    let (mut session, _) = open_session();
    seed(&mut session);
    let statement = session
        .node_conn().prepare_general("SELECT id, v, v FROM t WHERE id = ?")
        .expect("prepare");

    let execute = |session: &mut Session, id| {
        let outcome = session
            .node_conn().execute_general(&statement, &[PreparedValue::SignedLongLong(id)])
            .expect("execute");
        let GeneralExecuteOutcome::Rows(mut result) = outcome else {
            panic!("a query must answer with rows");
        };
        let source = result.source();
        let mut answer = Vec::new();
        loop {
            let batch = source.next_batch(8).expect("batch");
            if batch.is_empty() {
                break;
            }
            answer.extend(batch);
        }
        source.finish().expect("finish");
        source.close().expect("close");
        answer
    };

    assert_eq!(
        execute(&mut session, 1),
        vec![vec![Datum::Int(1), Datum::Int(10), Datum::Int(10)]]
    );
    assert_eq!(
        rows(&mut session, "SELECT @@last_plan_from_cache"),
        vec![vec![Datum::Int(0)]]
    );

    assert_eq!(
        execute(&mut session, 2),
        vec![vec![Datum::Int(2), Datum::Int(20), Datum::Int(20)]]
    );
    assert_eq!(
        rows(&mut session, "SELECT @@last_plan_from_cache"),
        vec![vec![Datum::Int(1)]]
    );
}

/// A non-point prepared read must take the general cached physical tree and
/// finish the ordinary timestamped snapshot. This is the first range shape in
/// sysbench's prepared `oltp_read_only` transaction.
#[test]
fn a_prepared_range_executes_the_general_cached_plan() {
    use tidb_param::PreparedValue;

    let (mut session, node) = open_session();
    seed(&mut session);
    let statement = session
        .node_conn().prepare_general("SELECT v FROM t WHERE id BETWEEN ? AND ? ORDER BY id")
        .expect("prepare");

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        let outcome = session
            .node_conn().execute_general(
                &statement,
                &[
                    PreparedValue::SignedLongLong(1),
                    PreparedValue::SignedLongLong(2),
                ],
            )
            .expect("execute");
        let GeneralExecuteOutcome::Rows(mut result) = outcome else {
            panic!("a query must answer with rows");
        };
        let source = result.source();
        loop {
            let batch = source.next_batch(8).expect("batch");
            if batch.is_empty() {
                break;
            }
            answer.extend(batch);
        }
        source.finish().expect("finish");
        source.close().expect("close");
    });

    assert_eq!(answer, vec![vec![Datum::Int(10)], vec![Datum::Int(20)]]);
    assert_eq!(opens, PAID);
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// Go's `PrepareExec` takes result columns from the plan schema and does not
/// execute the prepared query with NULL marker values. In particular, a
/// range over a large table must not open a snapshot or scan rows during
/// `COM_STMT_PREPARE` (`pkg/executor/prepared.go`, `PrepareExec.Next`).
#[test]
fn preparing_a_range_only_plans_metadata() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let opens = opens_of(&node, || {
        let statement = session
            .node_conn().prepare_general("SELECT v FROM t WHERE id BETWEEN ? AND ? ORDER BY id")
            .expect("prepare");
        assert_eq!(statement.result_fields().len(), 1);
    });
    assert_eq!(
        opens,
        Opens {
            timestamped: 0,
            max_ts: 0,
        }
    );
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// The benchmark's aggregate root is not eligible for MaxTS. Go nevertheless
/// starts its ordinary TSO future after planning and waits for that same future
/// at the PointGet below StreamAgg.
#[test]
fn an_aggregate_point_get_prepares_and_waits_for_one_ordinary_snapshot() {
    let (mut session, node) = open_session();
    seed(&mut session);
    warm_masking_policy_cache(&mut session);
    let prepared = node.prepared.load(Ordering::Acquire);

    let opens = opens_of(&node, || {
        assert_eq!(
            rows(&mut session, "SELECT COUNT(*) FROM t WHERE id = 1"),
            vec![vec![Datum::Int(1)]]
        );
    });

    assert_eq!(node.prepared.load(Ordering::Acquire), prepared + 1);
    assert_eq!(opens, PAID);
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// Fix 52592 changes the physical operator, not the one-key snapshot proof.
/// Go `IsPointGetWithPKOrUniqueKeyByAutoCommit` admits a TableReader whose
/// only range pins the complete non-NULL clustered key. Its optimistic
/// provider then returns MaxTS without activating TxnCtx (so LastQueryInfo
/// can report start_ts=0 even though the read used MaxTS).
#[test]
fn fix_52592_preserves_max_ts_for_a_complete_clustered_key() {
    use tidb_param::PreparedValue;

    let (mut session, node) = open_session();
    seed(&mut session);

    session
        .node_conn()
        .execute_write("SET tidb_opt_fix_control = '52592:OFF'")
        .expect("fix off");
    let opens = opens_of(&node, || {
        assert_eq!(
            rows(
                &mut session,
                "SELECT /*+ SET_VAR(tidb_opt_fix_control='52592:ON') */ v \
                 FROM t WHERE id=1",
            ),
            vec![vec![Datum::Int(10)]]
        );
    });
    assert_eq!(
        opens, FREE,
        "the ON overlay still reads one complete clustered key"
    );

    session
        .node_conn()
        .execute_write("SET tidb_opt_fix_control = '52592:ON'")
        .expect("persistent fix on");
    let opens = opens_of(&node, || {
        assert_eq!(
            rows(&mut session, "SELECT v FROM t WHERE id=1"),
            vec![vec![Datum::Int(10)]]
        );
    });
    assert_eq!(opens, FREE, "a full-key TableReader is eligible for MaxTS");

    let opens = opens_of(&node, || {
        assert_eq!(
            rows(
                &mut session,
                "SELECT /*+ SET_VAR(tidb_opt_fix_control='52592:OFF') */ v \
                 FROM t WHERE id=1",
            ),
            vec![vec![Datum::Int(10)]]
        );
    });
    assert_eq!(
        opens, FREE,
        "a direct OFF overlay did not restore point MaxTS"
    );

    session
        .node_conn()
        .execute_write("SET tidb_opt_fix_control = '52592:OFF'")
        .expect("persistent fix off");
    let opens = opens_of(&node, || {
        assert_eq!(
            rows(
                &mut session,
                "SELECT /*+ SET_VAR(tidb_opt_fix_control='invalid') \
                 SET_VAR(tidb_opt_fix_control='52592:ON') */ v FROM t WHERE id=1",
            ),
            vec![vec![Datum::Int(10)]]
        );
    });
    assert_eq!(
        opens, FREE,
        "an invalid first value did not occupy the classifier's first-wins slot"
    );

    let statement = session
        .node_conn().prepare_general(
            "SELECT /*+ SET_VAR(tidb_opt_fix_control='52592:ON') */ v FROM t WHERE id=?",
        )
        .expect("prepare hinted point");
    let opens = opens_of(&node, || {
        let outcome = session
            .node_conn().execute_general(&statement, &[PreparedValue::SignedLongLong(2)])
            .expect("execute hinted point");
        let GeneralExecuteOutcome::Rows(mut result) = outcome else {
            panic!("a query must answer with rows");
        };
        let source = result.source();
        let mut answer = Vec::new();
        while let Ok(batch) = source.next_batch(8) {
            if batch.is_empty() {
                break;
            }
            answer.extend(batch);
        }
        assert_eq!(answer, vec![vec![Datum::Int(20)]]);
    });
    assert_eq!(
        opens, FREE,
        "a prepared full-key TableReader is eligible for MaxTS"
    );
}

/// A second equality beside the handle is NOT this tier's point get: the
/// handle arm requires exactly one name/value pair (Go's `len(pairs) == 1`),
/// so the statement plans as a scan with a filter and must pay.
///
/// Go's `PhysicalTableReader` arm admits a residual `Selection` because it
/// rides inside the reader, leaving one point range at the root. This tier has
/// no such reader -- the residual condition is a real operator above a real
/// scan, which is several reads -- so the same SQL is a refusal here. Refusing
/// costs one timestamp; admitting it would cost correctness.
#[test]
fn a_second_equality_beside_the_handle_still_takes_a_timestamp() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(&mut session, "SELECT v FROM t WHERE id = 1 AND v = 10");
    });
    assert_eq!(answer, vec![vec![Datum::Int(10)]]);
    assert_eq!(opens, PAID);
}

/// `IN (...)` is Go's `BatchPointGetPlan`, which its `switch` does not list
/// and so refuses through `default`. Several rows is several reads.
#[test]
fn a_batch_point_get_still_takes_a_timestamp() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(
            &mut session,
            "SELECT v FROM t WHERE id IN (1, 2) ORDER BY v",
        );
    });
    assert_eq!(answer, vec![vec![Datum::Int(10)], vec![Datum::Int(20)]]);
    assert_eq!(opens, PAID);
}

/// A full scan reads the whole relation, so it has every consistency
/// obligation the shortcut discards.
#[test]
fn a_full_scan_still_takes_a_timestamp() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let opens = opens_of(&node, || {
        assert_eq!(rows(&mut session, "SELECT v FROM t").len(), 2);
    });
    assert_eq!(opens, PAID);
}

/// A point predicate on a non-handle column pins no handle: Go's handle arm
/// requires the pair to be the primary key.
#[test]
fn a_point_predicate_on_a_non_handle_column_still_takes_a_timestamp() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(&mut session, "SELECT id FROM t WHERE v = 10");
    });
    assert_eq!(answer, vec![vec![Datum::Int(1)]]);
    assert_eq!(opens, PAID);
}

/// An autocommit `SELECT ... FOR UPDATE` locks nothing (Go
/// `getLockWaitTime`: `PessimisticLockEligible` is false outside a
/// transaction), so its point get is the plain `PointGetPlan` Go reads at
/// `MaxUint64`.
#[test]
fn an_autocommit_locking_read_takes_the_shortcut_as_go_does() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(&mut session, "SELECT v FROM t WHERE id = 1 FOR UPDATE");
    });
    assert_eq!(answer, vec![vec![Datum::Int(10)]]);
    assert_eq!(opens, FREE);
}

/// The same point get inside `BEGIN` reads at the transaction's snapshot.
///
/// This is `IsAutoCommitTxn`'s `!InTxn` half, and here it is structural rather
/// than re-asked: inside a transaction the bound snapshot is the transaction's
/// own read handle, which refuses the declaration by inheriting the trait's
/// fail-closed default. There is nothing to declare to.
#[test]
fn the_same_point_get_inside_a_transaction_reads_at_the_transaction_snapshot() {
    let (mut session, node) = open_session();
    let mut writer = open_session_on(&node);
    seed(&mut session);

    session
        .node_conn()
        .control_transaction("BEGIN")
        .expect("begin");
    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(10)]]
    );
    writer
        .node_conn()
        .execute_write("UPDATE t SET v = 99 WHERE id = 1")
        .expect("a racing commit lands after BEGIN");

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(&mut session, "SELECT v FROM t WHERE id = 1");
    });
    assert_eq!(
        answer,
        vec![vec![Datum::Int(10)]],
        "a point get inside BEGIN saw a commit made after BEGIN"
    );
    assert_eq!(
        opens,
        Opens {
            timestamped: 0,
            max_ts: 0
        },
        "a point get inside BEGIN opened a snapshot of its own"
    );
    session
        .node_conn()
        .control_transaction("COMMIT")
        .expect("commit");
}

/// `SET autocommit = 0` is the third door onto transaction state and carries
/// no keyword, so it is the one most likely to be missed: the statement that
/// follows it joins a transaction, and must not take the shortcut.
#[test]
fn a_point_get_under_autocommit_zero_takes_no_shortcut() {
    let (mut session, node) = open_session();
    seed(&mut session);
    session
        .node_conn()
        .execute_write("SET autocommit = 0")
        .expect("autocommit off");

    let opens = opens_of(&node, || {
        assert_eq!(
            rows(&mut session, "SELECT v FROM t WHERE id = 1"),
            vec![vec![Datum::Int(10)]]
        );
    });
    assert_eq!(
        opens.max_ts, 0,
        "a statement inside a transaction opened at MaxUint64"
    );
    session
        .node_conn()
        .control_transaction("COMMIT")
        .expect("commit");
}

/// Both visibility directions, which is the pin that says `MaxUint64` means
/// what the name claims.
///
/// A row committed between two autocommit point gets IS visible to the second,
/// because each reads the latest committed version. The same pair inside
/// `BEGIN` is NOT, because the transaction holds one timestamp. Either half
/// alone would pass for a wrong implementation: without the first, never
/// taking the shortcut looks correct; without the second, always taking it
/// does.
#[test]
fn a_concurrent_commit_is_visible_between_autocommit_point_gets_but_not_inside_a_transaction() {
    let (mut session, node) = open_session();
    let mut writer = open_session_on(&node);
    seed(&mut session);

    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(10)]]
    );
    writer
        .node_conn()
        .execute_write("UPDATE t SET v = 99 WHERE id = 1")
        .expect("racing commit");
    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(99)]],
        "an autocommit point get did not see a commit that preceded it"
    );

    session
        .node_conn()
        .control_transaction("BEGIN")
        .expect("begin");
    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(99)]]
    );
    writer
        .node_conn()
        .execute_write("UPDATE t SET v = 42 WHERE id = 1")
        .expect("racing commit inside the transaction");
    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(99)]],
        "a point get inside BEGIN saw a commit made after BEGIN"
    );
    session
        .node_conn()
        .control_transaction("COMMIT")
        .expect("commit");
}

/// Go `IsPointGetWithPKOrUniqueKeyByAutoCommit` over each statement's plan,
/// observed as what the statement opened: a `MaxUint64` read and no
/// timestamp.
#[test]
fn the_plan_predicate_admits_only_a_single_read_point_get() {
    let (mut session, node) = open_session();
    seed(&mut session);
    let mut takes = |sql: &str| {
        let opens = opens_of(&node, || {
            let is_query = tidb_parser::parse(sql)
                .is_ok_and(|stmt| matches!(stmt, tidb_ast::Stmt::Query(_)));
            if is_query {
                rows(&mut session, sql);
            } else {
                session.node_conn().execute_write(sql).expect("the statement runs");
            }
        });
        opens == FREE
    };

    assert!(takes("SELECT v FROM t WHERE id = 7"));
    assert!(takes("SELECT v FROM t WHERE 7 = id"));
    assert!(takes("SELECT * FROM t WHERE id = 7"));
    assert!(takes("SELECT v FROM app.t WHERE id = 7"));
    // Go folds a positive, zero-offset LIMIT into a proven Point_Get.
    assert!(takes("SELECT v FROM t WHERE id = 7 LIMIT 1"));
    assert!(takes("SELECT v FROM t WHERE id = 7 LIMIT 2"));
    assert!(takes("SELECT v FROM t WHERE id = 7 LIMIT 1 OFFSET 0"));

    // Not a query at all: an UPDATE's read-before-write reads the very same
    // row by the very same key, and is refused on the statement, which is the
    // only place the two differ.
    assert!(!takes("UPDATE t SET v = 1 WHERE id = 7"));
    assert!(!takes("DELETE FROM t WHERE id = 7"));
    assert!(!takes("INSERT INTO t (id, v) VALUES (7, 1)"));
    // Not a point on the handle.
    assert!(!takes("SELECT v FROM t WHERE id != 7"));
    assert!(!takes("SELECT v FROM t WHERE id > 1 AND id < 9"));
    assert!(!takes("SELECT v FROM t"));
    assert!(!takes("SELECT v FROM t WHERE v = 7"));
    assert!(!takes("SELECT v FROM t WHERE id IN (7, 8)"));
    assert!(!takes("SELECT v FROM t WHERE id = 7 AND v = 1"));
    // A second read of any kind above or beside the point get.
    assert!(!takes(
        "SELECT v FROM t WHERE id = 7 UNION SELECT v FROM t WHERE id = 8"
    ));
    assert!(!takes("SELECT COUNT(*) FROM t WHERE id = 7"));
    assert!(!takes(
        "SELECT (SELECT v FROM t WHERE id = 8) FROM t WHERE id = 7"
    ));
    assert!(!takes(
        "SELECT a.v FROM t AS a JOIN t AS b ON a.id = b.id WHERE a.id = 7"
    ));
    // Go plans these as a bare `Point_Get` (the unused CTE and the
    // one-row DISTINCT / GROUP BY are eliminated), so its switch admits them.
    assert!(takes("WITH c AS (SELECT 1) SELECT v FROM t WHERE id = 7"));
    assert!(takes("SELECT DISTINCT v FROM t WHERE id = 7"));
    assert!(takes("SELECT v FROM t WHERE id = 7 GROUP BY v"));
    // An autocommit FOR UPDATE locks nothing (Go `getLockWaitTime`:
    // `PessimisticLockEligible` is false), so its plan is the same
    // `Point_Get`.
    assert!(takes("SELECT v FROM t WHERE id = 7 FOR UPDATE"));
    // Operators Go's switch would find above the reader.
    assert!(!takes("SELECT v FROM t WHERE id = 7 ORDER BY v"));
    assert!(!takes("SELECT v FROM t WHERE id = 7 LIMIT 0"));
    assert!(!takes("SELECT v FROM t WHERE id = 7 LIMIT 1 OFFSET 1"));
    assert!(!takes("SELECT v FROM t WHERE id >= 7 LIMIT 1"));
    assert!(!takes("SELECT v FROM t WHERE v = 7 LIMIT 1"));
    assert!(!takes("SELECT v FROM t LIMIT 1"));
    // A table with no clustered handle column has no handle to pin.
    assert!(!takes("SELECT v FROM hnd WHERE v = 7"));
    // No WHERE, no table, and a statement that is not a read at all.
    assert!(!takes("SELECT 1"));
    assert!(!takes("SET autocommit = 0"));
}

// -- The two new negative pins ---------------------------------------------

/// An `UPDATE` whose `WHERE` pins the handle reads that row before writing it,
/// and that read must NOT take the shortcut.
///
/// This is the trap in its exact form: the read arrives at the seam as the
/// same `ClusterSnapshot::get` on the same key that the safe `SELECT` above
/// issues. Only the statement tells them apart, which is why the declaration
/// is made from the statement. Reading the row at `MaxUint64` and writing at
/// the transaction's own timestamp would publish a row computed from a version
/// the write never conflicts with -- a lost update with no error anywhere.
#[test]
fn an_updates_read_before_write_does_not_take_the_shortcut() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let opens = opens_of(&node, || {
        session
            .node_conn()
            .execute_write("UPDATE t SET v = v + 5 WHERE id = 1")
            .expect("update");
    });
    assert_eq!(
        opens.max_ts, 0,
        "an UPDATE's read-before-write opened at MaxUint64"
    );
    assert_eq!(
        rows(&mut session, "SELECT v FROM t WHERE id = 1"),
        vec![vec![Datum::Int(15)]]
    );

    // The control, in the other direction: the same `WHERE` in a `SELECT` is
    // the one shape that DOES take it, so the refusal above is about the
    // statement and not about the predicate.
    let opens = opens_of(&node, || {
        assert_eq!(
            rows(&mut session, "SELECT v FROM t WHERE id = 1"),
            vec![vec![Datum::Int(15)]]
        );
    });
    assert_eq!(opens, FREE);

    // And a DELETE, whose read-before-write is the same shape.
    let opens = opens_of(&node, || {
        session
            .node_conn()
            .execute_write("DELETE FROM t WHERE id = 1")
            .expect("delete");
    });
    assert_eq!(
        opens.max_ts, 0,
        "a DELETE's read-before-write opened at MaxUint64"
    );
}

/// A point get through a unique SECONDARY index is a double read -- one read
/// of the index entry, one of the row -- and must NOT take the shortcut.
///
/// Go refuses it by name: `noSecondRead` is `IndexInfo == nil ||
/// (Primary && IsCommonHandle)`, because at `MaxUint64` the index entry and
/// the row are read at two different moments and can come from two different
/// versions. `app.hnd(v BIGINT UNIQUE)` has no clustered handle column, so its
/// only point get is exactly that double read.
#[test]
fn a_double_reads_row_lookup_does_not_take_the_shortcut() {
    let (mut session, node) = open_session();
    session
        .node_conn()
        .execute_write("INSERT INTO hnd (v) VALUES (10), (20)")
        .expect("seed");

    let mut answer = Vec::new();
    let opens = opens_of(&node, || {
        answer = rows(&mut session, "SELECT v FROM hnd WHERE v = 10");
    });
    assert_eq!(answer, vec![vec![Datum::Int(10)]]);
    assert_eq!(
        opens, PAID,
        "a unique-index double read opened at MaxUint64"
    );
}

/// The binary prepared protocol retains a reusable point plan for a complete
/// unique-secondary key, but that plan still performs two reads. Reusing the
/// plan must not turn it into the single-read MaxTS case.
#[test]
fn a_prepared_unique_index_point_get_does_not_take_the_shortcut() {
    use tidb_param::PreparedValue;

    let (mut session, node) = open_session_with_tables(&[
        "CREATE TABLE u (id BIGINT PRIMARY KEY, uk BIGINT UNIQUE, v BIGINT)",
    ]);
    session
        .node_conn()
        .execute_write("INSERT INTO u (id, uk, v) VALUES (1, 10, 100), (2, 20, 200)")
        .expect("seed");
    let statement = session
        .node_conn().prepare_general("SELECT v FROM u WHERE uk = ?")
        .expect("prepare");

    for (key, expected) in [(10, 100), (20, 200)] {
        let mut answer = Vec::new();
        let opens = opens_of(&node, || {
            let outcome = session
                .node_conn().execute_general(&statement, &[PreparedValue::SignedLongLong(key)])
                .expect("execute");
            let GeneralExecuteOutcome::Rows(mut result) = outcome else {
                panic!("a query must answer with rows");
            };
            let source = result.source();
            while let Ok(batch) = source.next_batch(8) {
                if batch.is_empty() {
                    break;
                }
                answer.extend(batch);
            }
        });

        assert_eq!(answer, vec![vec![Datum::Int(expected)]]);
        assert_eq!(
            opens, PAID,
            "a prepared unique-index double read opened at MaxUint64"
        );
    }
}

// -- #146's pins, re-run against this path ---------------------------------

/// Go starts the ordinary TSO future after planning, even when execution never
/// needs a cluster row. Such a statement never waits for or exposes a snapshot.
#[test]
fn a_statement_that_reads_no_cluster_row_prepares_but_never_opens_a_snapshot() {
    let (mut session, node) = open_session();
    let prepared = node.prepared.load(Ordering::Acquire);
    let timestamp = node.clock.load(Ordering::Acquire);

    let opens = opens_of(&node, || {
        assert_eq!(rows(&mut session, "SELECT 1").len(), 1);
    });
    assert_eq!(
        node.prepared.load(Ordering::Acquire),
        prepared + 1,
        "the statement did not start Go's post-plan TSO future"
    );
    assert_eq!(
        node.clock.load(Ordering::Acquire),
        timestamp + 1,
        "preparing the future must request exactly one timestamp"
    );
    assert_eq!(
        opens,
        Opens {
            timestamped: 0,
            max_ts: 0
        }
    );
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// Preparing a future is not activating a transaction. When a read asks
/// `Txn()` to wait and that future fails, Go logs the failure and calls
/// `store.Begin` without `WithStartTS`, synchronously taking one replacement
/// timestamp for the statement.
#[test]
fn a_failed_prepared_snapshot_falls_back_only_if_the_statement_reads() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let opened = node.opened.load(Ordering::Acquire);
    node.fail_next_prepared_snapshot
        .store(true, Ordering::Release);
    assert_eq!(rows(&mut session, "SELECT 1"), vec![vec![Datum::Int(1)]]);
    assert_eq!(
        node.opened.load(Ordering::Acquire),
        opened,
        "an unread failed future must not open its synchronous fallback"
    );

    node.fail_next_prepared_snapshot
        .store(true, Ordering::Release);
    assert_eq!(
        rows(&mut session, "SELECT COUNT(*) FROM t WHERE id = 1"),
        vec![vec![Datum::Int(1)]],
        "the replacement snapshot must serve the statement"
    );
    assert_eq!(
        node.opened.load(Ordering::Acquire),
        opened + 1,
        "the reading statement must open exactly one replacement snapshot"
    );
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// Every read of one statement goes through the one transaction its FIRST read
/// opened -- the pin a shape declaration that fired per read rather than per
/// statement would break.
///
/// A per-read declaration would split one statement across two timestamps and
/// would still look like a saving in any counter that watches only single-read
/// statements, which is why this is asserted for both branches: the join opens
/// exactly one timestamped transaction and no `MaxUint64` one, and the point
/// get opens exactly one `MaxUint64` transaction and no timestamped one.
#[test]
fn every_read_of_one_statement_shares_the_transaction_the_first_read_opened() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let mut joined = Vec::new();
    let opens = opens_of(&node, || {
        joined = rows(
            &mut session,
            "SELECT a.id FROM t AS a JOIN t AS b ON a.id = b.id ORDER BY a.id",
        );
    });
    assert_eq!(joined.len(), 2);
    assert_eq!(
        opens, PAID,
        "a statement reading two relations opened more than one snapshot"
    );
    assert_eq!(node.live.load(Ordering::Acquire), 0);

    let opens = opens_of(&node, || {
        assert_eq!(rows(&mut session, "SELECT v FROM t WHERE id = 1").len(), 1);
    });
    assert_eq!(opens, FREE);
    assert_eq!(node.live.load(Ordering::Acquire), 0);
}

/// Inside `BEGIN` neither the deferral nor the declaration reaches the
/// statement: it reads through the transaction's handle at the timestamp
/// `BEGIN` took, and repeatable read survives both changes.
#[test]
fn neither_the_deferral_nor_the_declaration_reaches_a_statement_inside_a_transaction() {
    let (mut session, node) = open_session();
    let mut writer = open_session_on(&node);
    seed(&mut session);

    session
        .node_conn()
        .control_transaction("BEGIN")
        .expect("begin");
    assert_eq!(rows(&mut session, "SELECT v FROM t").len(), 2);
    writer
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (3, 30)")
        .expect("a racing commit lands after BEGIN");

    let opens = opens_of(&node, || {
        // A point get and a scan, both inside the transaction.
        assert_eq!(rows(&mut session, "SELECT v FROM t WHERE id = 1").len(), 1);
        assert_eq!(rows(&mut session, "SELECT v FROM t").len(), 2);
    });
    assert_eq!(
        opens,
        Opens {
            timestamped: 0,
            max_ts: 0
        }
    );
    session
        .node_conn()
        .control_transaction("COMMIT")
        .expect("commit");
    assert_eq!(rows(&mut session, "SELECT v FROM t").len(), 3);
}

#[test]
fn snapshot_read_policy_follows_deferred_max_ts_batch_and_explicit_execution() {
    // Sets `tidb_replica_read` off the leader, which Go's NextGen kernel refuses.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (mut session, node) = open_session();
    seed(&mut session);
    for explicit in [false, true] {
        if explicit {
            session.node_conn().execute_write("BEGIN").unwrap();
        }
        for (mode, timeout) in [("follower", 731), ("closest-adaptive", 233), ("leader", 0)] {
            session
                .node_conn()
                .execute_write(&format!(
                    "SET tidb_replica_read='{mode}', tikv_client_read_timeout={timeout}"
                ))
                .unwrap();
            for sql in [
                "SELECT v FROM t WHERE id=1",
                "SELECT v FROM t WHERE id IN (1,2) ORDER BY id",
            ] {
                node.read_options.lock().unwrap().clear();
                assert!(!rows(&mut session, sql).is_empty());
                let options = node.read_options.lock().unwrap();
                let option = options
                    .last()
                    .expect("deferred snapshot retains options until open");
                assert_eq!(option.read_timeout_ms, timeout);
                assert_eq!(
                    option.replica_read,
                    match mode {
                        "follower" => tidb_kv::ReplicaReadType::Follower,
                        "closest-adaptive" => tidb_kv::ReplicaReadType::ClosestAdaptive,
                        _ => tidb_kv::ReplicaReadType::Leader,
                    }
                );
            }
        }
        if explicit {
            session.node_conn().execute_write("ROLLBACK").unwrap();
        }
    }
}

/// Go `SessionVars.GetReplicaRead`: replica read only serves a read-only
/// statement (`StmtCtx.IsReadOnly`), and a statement under `RCCheckTS` or
/// `tidb_rc_write_check_ts` reads the leader. A replica-read hint on any other
/// statement is ignored with a warning.
#[test]
fn replica_read_serves_only_read_only_statements_off_check_ts() {
    // Sets `tidb_replica_read` off the leader, which Go's NextGen kernel refuses.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (mut session, node) = open_session();
    seed(&mut session);
    let last_replica_read = |session: &mut Session, sql: &str| {
        node.read_options.lock().unwrap().clear();
        let _ = rows(session, sql);
        node.read_options
            .lock()
            .unwrap()
            .last()
            .expect("the statement read")
            .replica_read
    };
    session
        .node_conn()
        .execute_write("SET tidb_replica_read = 'follower'")
        .unwrap();
    session.node_conn().execute_write("BEGIN PESSIMISTIC").unwrap();
    assert_eq!(
        last_replica_read(&mut session, "SELECT v FROM t WHERE id IN (1, 2)"),
        tidb_kv::ReplicaReadType::Follower
    );
    assert_eq!(
        last_replica_read(&mut session, "SELECT v FROM t WHERE id IN (1, 2) FOR UPDATE"),
        tidb_kv::ReplicaReadType::Leader
    );
    session.node_conn().execute_write("ROLLBACK").unwrap();

    session
        .node_conn()
        .execute_write("SET transaction_isolation = 'READ-COMMITTED'")
        .unwrap();
    session
        .node_conn()
        .execute_write("SET tidb_rc_write_check_ts = ON")
        .unwrap();
    assert_eq!(
        last_replica_read(&mut session, "SELECT v FROM t WHERE id IN (1, 2)"),
        tidb_kv::ReplicaReadType::Leader
    );
    session
        .node_conn()
        .execute_write("SET tidb_rc_write_check_ts = OFF")
        .unwrap();
    session
        .node_conn()
        .execute_write("SET transaction_isolation = 'REPEATABLE-READ'")
        .unwrap();

    session
        .node_conn()
        .execute_write("UPDATE /*+ read_consistent_replica() */ t SET v = 11 WHERE v = 10")
        .unwrap();
    assert_eq!(
        rows(&mut session, "SHOW WARNINGS"),
        vec![vec![
            Datum::new_string_datum("Warning"),
            Datum::UInt(1105),
            Datum::new_string_datum("Ignore replica read hint for non-read-only statement"),
        ]]
    );
    let _ = rows(&mut session, "SELECT /*+ read_consistent_replica() */ v FROM t WHERE v > 0");
    assert!(rows(&mut session, "SHOW WARNINGS").is_empty());
}

/// Go activates an autocommit write's transaction in the executor builder
/// (`updateForUpdateTS`), after the statement compiled: a statement the
/// planner refuses never takes a timestamp.
#[test]
fn an_autocommit_write_refused_while_planning_takes_no_timestamp() {
    let (mut session, node) = open_session();
    seed(&mut session);

    let opens = opens_of(&node, || {
        let error = session
            .node_conn()
            .execute_write("UPDATE t SET nosuch = 1 WHERE id = 1")
            .expect_err("unknown column");
        assert!(format!("{error:?}").contains("1054"), "{error:?}");
    });
    assert_eq!(opens, Opens { timestamped: 0, max_ts: 0 });
}
