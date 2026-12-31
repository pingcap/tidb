//! The wide-SQL surface this node exists for, over cluster storage: joins,
//! subqueries, aggregates and window functions, plus the two boundaries of
//! what a loaded catalog can answer -- a stored `ENUM`/`SET` column, and a
//! table the storage tier refuses to lay out.

use super::super::*;
use super::node_fixture::*;
use crate::domain::resultset_source::ResultSetSource;
use tidb_datatype::Datum;
use tidb_param::PreparedValue;

fn execute_prepared_rows(
    session: &mut Session,
    statement: &PreparedGeneral,
    values: &[PreparedValue],
) -> Vec<Vec<Datum>> {
    let outcome = session
        .node_conn().execute_general(statement, values)
        .expect("execute prepared statement");
    let GeneralExecuteOutcome::Rows(mut result) = outcome else {
        panic!("a prepared query must answer with rows");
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

/// The statement's resource group reaches its snapshot and its open
/// transaction's requests. The mock catalog holds no resource group, so a
/// `RESOURCE_GROUP` hint names an unknown one, which Go's `ExecuteStmt`
/// replaces with the session's group before the statement runs.
#[test]
fn statement_resource_group_reaches_snapshot_and_open_transaction_requests() {
    let (mut session, node) = open_session();
    node.root("CREATE RESOURCE GROUP batch RU_PER_SEC = 100000");
    let last_group = |node: &MockNode| {
        let context = node.sent.lock().unwrap().last()?.context.resource_control_context.clone()?;
        Some(context.resource_group_name)
    };

    let _ = rows(
        &mut session,
        "SELECT /*+ RESOURCE_GROUP(analytics) */ id FROM t WHERE id = 1",
    );
    assert_eq!(
        last_group(&node).as_deref(),
        Some("default")
    );

    session
        .node_conn()
        .execute_write("SET RESOURCE GROUP batch")
        .expect("select persistent resource group");
    let _ = rows(&mut session, "SELECT id FROM t WHERE id = 1");
    assert_eq!(
        last_group(&node).as_deref(),
        Some("batch")
    );

    session
        .node_conn()
        .control_transaction("BEGIN")
        .expect("begin");
    let _ = rows(
        &mut session,
        "SELECT /*+ RESOURCE_GROUP(interactive) */ id FROM t WHERE id = 1",
    );
    assert_eq!(
        last_group(&node).as_deref(),
        Some("batch")
    );
    session
        .node_conn()
        .control_transaction("ROLLBACK")
        .expect("rollback");
}

/// Go retains `PlanCacheStmt.PreparedAst`, so changing `sql_mode` after
/// PREPARE cannot re-lex the prepared text. Captured from Go TiDB:
///
/// ```sql
/// set sql_mode='';
/// prepare s from 'select "literal", ?';
/// set sql_mode='ANSI_QUOTES';
/// execute s using @p; -- literal, 7
/// ```
///
/// Re-parsing at EXECUTE would instead treat `"literal"` as an identifier.
#[test]
fn prepared_execution_uses_the_ast_parsed_at_prepare_time() {
    let (mut session, _) = open_session();
    session
        .node_conn()
        .execute_write("SET sql_mode = ''")
        .expect("default quote mode");
    let statement = session
        .node_conn().prepare_general("SELECT \"literal\", ?")
        .expect("prepare");

    session
        .node_conn()
        .execute_write("SET sql_mode = 'ANSI_QUOTES'")
        .expect("change scanner mode after prepare");

    assert_eq!(
        execute_prepared_rows(
            &mut session,
            &statement,
            &[PreparedValue::SignedLongLong(7)],
        ),
        vec![vec![Datum::new_string_datum("literal"), Datum::Int(7)]]
    );
}

/// A `SELECT` over a stored `ENUM`/`SET` column answers with the element
/// NAME, the way MySQL prints it.
///
/// This is the shape that used to abort the SQL worker: the scan decoded
/// the row into an `Enum` datum and then panicked appending it to the
/// output chunk, so `SELECT ... FROM mysql.user` crashed the node rather
/// than answering. The row here is seeded the way a Go bootstrap seeds
/// `mysql.user`'s -- written into the committed store, never through this
/// node's own INSERT -- because that is the case that crashed.
#[test]
fn a_select_over_stored_enum_and_set_columns_answers_with_their_names() {
    let (mut session, cluster) = open_session();
    cluster.root("INSERT INTO app.acct VALUES (1, 'Y', 'Select,Grant')");

    let selected = rows(&mut session, "SELECT id, select_priv, table_priv FROM acct");
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0][0], Datum::Int(1));
    match (&selected[0][1], &selected[0][2]) {
        (Datum::Enum(member, _), Datum::Set(members, _)) => {
            assert_eq!(member.name_bytes(), b"Y");
            assert_eq!(member.value(), 2);
            assert_eq!(members.name_bytes(), b"Select,Grant");
            assert_eq!(members.value(), 9);
        }
        other => panic!("the ENUM/SET columns came back as {other:?}"),
    }
}

/// The wide-SQL surface this node exists for: a join, a subquery, an
/// aggregate with GROUP BY, and a window function, all over cluster
/// storage.
#[test]
fn wide_sql_runs_over_cluster_storage() {
    let (mut session, _) = open_session();
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10), (2, 20), (3, 30)")
        .expect("seed t");
    session
        .node_conn()
        .execute_write("INSERT INTO g (id, grp) VALUES (1, 100), (2, 100), (3, 200)")
        .expect("seed g");

    let joined = rows(
        &mut session,
        "SELECT t.id, g.grp FROM t JOIN g ON t.id = g.id ORDER BY t.id",
    );
    assert_eq!(joined.len(), 3);
    assert_eq!(joined[2], vec![Datum::Int(3), Datum::Int(200)]);

    let grouped = rows(
        &mut session,
        "SELECT g.grp, SUM(t.v) FROM t JOIN g ON t.id = g.id GROUP BY g.grp ORDER BY g.grp",
    );
    assert_eq!(grouped.len(), 2);

    let subquery = rows(
        &mut session,
        "SELECT id FROM t WHERE id IN (SELECT id FROM g WHERE grp = 200)",
    );
    assert_eq!(subquery, vec![vec![Datum::Int(3)]]);

    let windowed = rows(
        &mut session,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM t ORDER BY id",
    );
    assert_eq!(windowed.len(), 3);
    assert_eq!(windowed[0][1], Datum::Int(1));
}

/// Probe round 33's wrong-results bug, cluster path: a derived table
/// wrapping a GROUP BY over cluster storage must answer the DERIVED
/// output. The live server returned the aggregate's INPUT stage (the raw
/// `v` values with zeroed sums), and the `count(*)` variant panicked a
/// chunk column read.
#[test]
fn a_derived_aggregate_answers_its_output_over_cluster_storage() {
    let (mut session, _) = open_session_with_tables(&[
        "CREATE TABLE p33 (id BIGINT PRIMARY KEY, gg BIGINT, vv BIGINT)",
    ]);
    session
        .node_conn()
        .execute_write("INSERT INTO t (id, v) VALUES (1, 10), (2, 20), (3, 30)")
        .expect("seed t");
    session
        .node_conn()
        .execute_write("INSERT INTO g (id, grp) VALUES (1, 100), (2, 100), (3, 200)")
        .expect("seed g");

    let derived = rows(
        &mut session,
        "SELECT * FROM (SELECT grp, SUM(id) AS s FROM g GROUP BY grp) d ORDER BY grp",
    );
    assert_eq!(
        derived,
        vec![
            vec![
                Datum::Int(100),
                Datum::Decimal(tidb_datatype::Decimal::from_int(3))
            ],
            vec![
                Datum::Int(200),
                Datum::Decimal(tidb_datatype::Decimal::from_int(3))
            ],
        ],
        "the derived aggregate's own output"
    );

    let counted = rows(
        &mut session,
        "SELECT * FROM (SELECT grp, COUNT(*) AS c FROM g GROUP BY grp) d ORDER BY grp",
    );
    assert_eq!(
        counted,
        vec![
            vec![Datum::Int(100), Datum::Int(2)],
            vec![Datum::Int(200), Datum::Int(1)],
        ]
    );

    let cte = rows(
        &mut session,
        "WITH d AS (SELECT grp, SUM(id) AS s FROM g GROUP BY grp) SELECT * FROM d ORDER BY grp",
    );
    assert_eq!(cte.len(), 2, "{cte:?}");

    // The live shape: a THREE-column table whose derived select prunes the
    // primary key away — the pruned cop scan must not shift the aggregate's
    // input columns.
    session
        .node_conn()
        .execute_write("INSERT INTO p33 VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,2,50)")
        .expect("seed");
    let pruned = rows(
        &mut session,
        "SELECT * FROM (SELECT gg, SUM(vv) AS t FROM p33 GROUP BY gg) s ORDER BY gg",
    );
    assert_eq!(
        pruned,
        vec![
            vec![
                Datum::Int(1),
                Datum::Decimal(tidb_datatype::Decimal::from_int(30))
            ],
            vec![
                Datum::Int(2),
                Datum::Decimal(tidb_datatype::Decimal::from_int(120))
            ],
        ],
        "the pruned-pk derived aggregate"
    );
    let counted = rows(
        &mut session,
        "SELECT * FROM (SELECT gg, COUNT(*) AS c FROM p33 GROUP BY gg) s ORDER BY gg",
    );
    assert_eq!(
        counted,
        vec![
            vec![Datum::Int(1), Datum::Int(2)],
            vec![Datum::Int(2), Datum::Int(3)],
        ]
    );
}

/// Go `setTxnSource` (`doCommitWithRetry`): `tidb_cdc_write_source` marks
/// what a transaction writes, so TiCDC does not send it back.
#[test]
fn a_commit_carries_the_sessions_cdc_write_source() {
    let (mut session, node) = open_session();
    let last = |node: &MockNode| {
        let sent = node.sent.lock().unwrap();
        sent.iter().rev().find(|sent| sent.kind == "prewrite").map(|sent| sent.context.txn_source)
    };
    let mut run = |sql: &str| session.node_conn().execute_write(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
    run("INSERT INTO t (id) VALUES (101)");
    assert_eq!(last(&node), Some(0));
    run("SET tidb_cdc_write_source = 3");
    run("INSERT INTO t (id) VALUES (102)");
    assert_eq!(last(&node), Some(3));
    run("SET tidb_cdc_write_source = 0");
    run("INSERT INTO t (id) VALUES (103)");
    assert_eq!(last(&node), Some(0));
    run("SET tidb_cdc_write_source = 2");
    session.node_conn().control_transaction("BEGIN").expect("begin");
    session.node_conn().execute_write("INSERT INTO t (id) VALUES (104)").expect("insert");
    session.node_conn().control_transaction("COMMIT").expect("commit");
    assert_eq!(last(&node), Some(2));
}

/// A stored generated column is read as stored, not computed again.
#[test]
fn a_stored_generated_value_is_decoded_not_recomputed() {
    let (mut session, _node) = open_session_with_tables(&[
        "CREATE TABLE gen (id BIGINT PRIMARY KEY, v BIGINT AS (id + 10) VIRTUAL, s BIGINT AS (id + 20) STORED)",
    ]);
    let schema = session.node().latest_info_schema();
    let table = schema.table_by_name("app", "gen").expect("the table exists");
    let key = tidb_tablecodec::table_key::encode_row_key_with_handle(
        table.meta().read().id,
        &tidb_tablecodec::table_key::TableHandle::Int(9),
    );
    let row = tidb_tablecodec::encode_table_row(None, &[Datum::Int(999)], &[3], true, None).unwrap();
    session.node().put_key_for_test(&key, &row).unwrap();
    assert_eq!(
        rows(&mut session, "SELECT * FROM gen"),
        vec![vec![Datum::Int(9), Datum::Int(19), Datum::Int(999)]]
    );
}

#[test]
fn hash_join_preserves_the_planned_comparison_collation() {
    let (mut session, _node) = open_session_with_tables(&[
        "CREATE TABLE ci (id BIGINT PRIMARY KEY, c VARCHAR(32) COLLATE utf8mb4_general_ci)",
    ]);
    session.node_conn().execute_write("INSERT INTO ci (id,c) VALUES (1,'B'),(2,'b')").unwrap();
    for (comparison, expected) in [
        ("a.c = b.c", 4),
        ("a.c COLLATE utf8mb4_bin = b.c COLLATE utf8mb4_bin", 2),
    ] {
        assert_eq!(
            rows(&mut session, &format!("SELECT COUNT(*) FROM ci a JOIN ci b ON {comparison}")),
            vec![vec![Datum::Int(expected)]],
            "{comparison}"
        );
    }
}

/// Go's `_tidb_rowid`: two sessions draw the hidden handles of a table
/// without a primary key from one allocator.
#[test]
fn non_clustered_tables_share_the_hidden_rowid_allocator() {
    let (mut first, node) = open_session();
    let mut second = open_session_on(&node);
    for (session, value) in [(&mut first, 10), (&mut second, 20)] {
        session.node_conn().control_transaction("BEGIN").unwrap();
        session.node_conn().execute_write(&format!("INSERT INTO hnd (v) VALUES ({value})")).unwrap();
    }
    for session in [&mut first, &mut second] {
        session.node_conn().control_transaction("COMMIT").unwrap();
    }
    assert_eq!(node.rows(), 2, "peer sessions must not overwrite rowids");
}
